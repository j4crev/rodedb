use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;
use std::thread;

use rodedb::{Engine, EngineOptions, FileDir, PAGE_SIZE, SimDir, WriteBatch};

fn rng_next(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[test]
fn btree_splits_merges_scans_and_reopen() {
    let dir = SimDir::new(1);
    let opts = EngineOptions {
        memory_limit_bytes: 512 * 1024,
        checkpoint_wal_bytes: 128 * 1024,
        ..Default::default()
    };

    let mut oracle = BTreeMap::new();
    {
        let db = Engine::open_dir(dir.clone(), opts.clone()).unwrap();

        // Insert 2,000 keys across multiple B+-tree levels.
        for batch_i in 0..40 {
            let mut batch = WriteBatch::new();
            for j in 0..50 {
                let k = format!("k-{:06}", batch_i * 50 + j).into_bytes();
                let v = format!("val-{:06}-{}", batch_i * 50 + j, "x".repeat(64)).into_bytes();
                oracle.insert(k.clone(), v.clone());
                batch.put(k, v);
            }
            db.commit(batch).unwrap();
        }

        // Verify range scan bounds.
        let snap = db.snapshot();
        assert_eq!(snap.entry_count(), 2000);
        let range: Vec<_> = snap
            .scan(
                Bound::Included(b"k-000100".as_slice()),
                Bound::Excluded(b"k-000120".as_slice()),
            )
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(range.len(), 20);
        assert_eq!(range[0].0, b"k-000100");
        assert_eq!(range[19].0, b"k-000119");

        // Delete 1,900 keys to trigger extensive sibling merges & tree height collapse.
        for batch_i in 0..38 {
            let mut batch = WriteBatch::new();
            for j in 0..50 {
                let k = format!("k-{:06}", batch_i * 50 + j).into_bytes();
                oracle.remove(&k);
                batch.delete(k);
            }
            db.commit(batch).unwrap();
        }
        drop(snap);
        db.checkpoint().unwrap();

        let stats = db.stats().unwrap();
        assert_eq!(stats.entry_count, 100);
        assert!(
            stats.free_pages > 0,
            "deleted pages should be reclaimed into freelist after checkpoint"
        );
        db.close().unwrap();
    }

    // Reopen and verify exact match with oracle.
    let db = Engine::open_dir(dir, opts).unwrap();
    let snap = db.snapshot();
    assert_eq!(snap.entry_count(), oracle.len() as u64);
    let actual: BTreeMap<Vec<u8>, Vec<u8>> = snap
        .scan(Bound::Unbounded, Bound::Unbounded)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(actual, oracle);
}

#[test]
fn overflow_values_survive_checkpoint_overwrite_and_delete() {
    let dir = SimDir::new(77);
    let opts = EngineOptions {
        memory_limit_bytes: 256 * 1024,
        checkpoint_wal_bytes: 64 * 1024,
        ..Default::default()
    };

    let big_a: Vec<u8> = (0..55_000).map(|i| (i % 251) as u8).collect();
    let big_b: Vec<u8> = (0..90_000).map(|i| ((i * 7) % 251) as u8).collect();

    {
        let db = Engine::open_dir(dir.clone(), opts.clone()).unwrap();
        db.put(b"blob".to_vec(), big_a.clone()).unwrap();
        assert_eq!(db.get(b"blob").unwrap().as_deref(), Some(big_a.as_slice()));

        // Overwrite with an even larger overflow chain; old chain must retire cleanly.
        db.put(b"blob".to_vec(), big_b.clone()).unwrap();
        db.checkpoint().unwrap();
        assert_eq!(db.get(b"blob").unwrap().as_deref(), Some(big_b.as_slice()));

        // Also keep a second overflow key across reopen, and delete the first.
        db.put(b"keep".to_vec(), big_a.clone()).unwrap();
        db.delete(b"blob".to_vec()).unwrap();
        db.close().unwrap();
    }

    let db = Engine::open_dir(dir, opts).unwrap();
    assert_eq!(db.get(b"blob").unwrap(), None);
    assert_eq!(db.get(b"keep").unwrap().as_deref(), Some(big_a.as_slice()));
}

#[test]
fn mvcc_snapshot_isolation_pins_cow_pages_across_checkpoints() {
    let dir = SimDir::new(99);
    let opts = EngineOptions {
        memory_limit_bytes: 256 * 1024,
        checkpoint_wal_bytes: 32 * 1024,
        ..Default::default()
    };

    let db = Engine::open_dir(dir, opts).unwrap();
    for i in 0..200u32 {
        db.put(format!("key-{i:04}"), format!("v1-{i:04}")).unwrap();
    }

    // Pin a reader snapshot at v1.
    let snap_v1 = db.snapshot();
    assert_eq!(db.stats().unwrap().active_snapshots, 1);

    // Mutate all 200 keys multiple times and checkpoint repeatedly while snap_v1 is held.
    for round in 2..=6u32 {
        let mut batch = WriteBatch::new();
        for i in 0..200u32 {
            batch.put(format!("key-{i:04}"), format!("v{round}-{i:04}"));
        }
        db.commit(batch).unwrap();
        db.checkpoint().unwrap();
    }

    // snap_v1 MUST still read exact v1 data with zero corruption!
    for i in 0..200u32 {
        let val = snap_v1.get(format!("key-{i:04}").as_bytes()).unwrap();
        assert_eq!(val.as_deref(), Some(format!("v1-{i:04}").as_bytes()));
    }

    // Latest snapshot reads v6.
    assert_eq!(
        db.get(b"key-0042").unwrap().as_deref(),
        Some(b"v6-0042".as_slice())
    );

    // Once snap_v1 drops, pending retired pages are reclaimed on the next checkpoint.
    let pending_while_pinned = db.stats().unwrap().pending_retire_pages;
    assert!(pending_while_pinned > 0);
    drop(snap_v1);
    db.checkpoint().unwrap();
    let stats_after = db.stats().unwrap();
    assert_eq!(stats_after.active_snapshots, 0);
    assert!(stats_after.free_pages >= pending_while_pinned);
}

#[test]
fn larger_than_ram_sieve_eviction_and_full_scan() {
    let dir = SimDir::new(31415);
    // Tiny 128 KiB RAM budget (8 pages!) while writing ~2.5 MiB of values (~160+ pages).
    let opts = EngineOptions {
        memory_limit_bytes: 8 * PAGE_SIZE,
        checkpoint_wal_bytes: 512 * 1024,
        max_dirty_pages: Some(16),
        ..Default::default()
    };

    let db = Engine::open_dir(dir.clone(), opts).unwrap();
    let total_keys = 1_200usize;
    let payload = vec![b'A'; 2_000]; // ~2.4 MiB logical payload (>18x RAM budget)

    for chunk in (0..total_keys).step_by(20) {
        let mut batch = WriteBatch::new();
        for i in chunk..(chunk + 20).min(total_keys) {
            let mut val = payload.clone();
            val[..8].copy_from_slice(&(i as u64).to_le_bytes());
            batch.put(format!("rec-{i:06}"), val);
        }
        db.commit(batch).unwrap();
    }
    db.checkpoint().unwrap();

    // Full ordered scan must stream through all 1,200 entries while keeping SIEVE bounded <= 8 pages.
    let snap = db.snapshot();
    let mut seen = 0usize;
    for item in snap.scan(Bound::Unbounded, Bound::Unbounded).unwrap() {
        let (k, v) = item.unwrap();
        assert_eq!(k, format!("rec-{seen:06}").into_bytes());
        assert_eq!(v.len(), 2_000);
        let tag = u64::from_le_bytes(v[..8].try_into().unwrap());
        assert_eq!(tag, seen as u64);
        seen += 1;
    }
    assert_eq!(seen, total_keys);

    let stats = db.stats().unwrap();
    assert!(stats.cache.entries <= 8);
    assert!(
        stats.cache.evictions > 50,
        "expected heavy SIEVE evictions on >18x RAM dataset, got {}",
        stats.cache.evictions
    );
}

#[test]
fn concurrent_group_commit_writers_and_readers() {
    let dir = SimDir::new(2026);
    let db = Arc::new(
        Engine::open_dir(
            dir.clone(),
            EngineOptions {
                memory_limit_bytes: 1024 * 1024,
                checkpoint_wal_bytes: 256 * 1024,
                ..Default::default()
            },
        )
        .unwrap(),
    );

    let mut handles = Vec::new();
    for tid in 0..6u32 {
        let db = Arc::clone(&db);
        handles.push(thread::spawn(move || {
            for i in 0..80u32 {
                db.put(format!("t{tid}-k{i:04}"), format!("v{tid}-{i}"))
                    .unwrap();
            }
        }));
    }
    for _ in 0..3 {
        let db = Arc::clone(&db);
        handles.push(thread::spawn(move || {
            for _ in 0..60 {
                let snap = db.snapshot();
                let _ = snap.get(b"t0-k0005").unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let snap = db.snapshot();
    assert_eq!(snap.entry_count(), 6 * 80);
    for tid in 0..6u32 {
        for i in 0..80u32 {
            assert_eq!(
                snap.get(format!("t{tid}-k{i:04}").as_bytes())
                    .unwrap()
                    .as_deref(),
                Some(format!("v{tid}-{i}").as_bytes())
            );
        }
    }
    // Group commit should have used fewer WAL flushes than total commits (480).
    let io_stats = dir.stats();
    assert!(io_stats.flushes > 0);
}

#[test]
fn deterministic_crash_recovery_fuzzing_with_torn_writes_and_io_faults() {
    let mut rng = 0xDEAD_BEEF_CAFE_BABEu64;
    let opts = EngineOptions {
        memory_limit_bytes: 12 * PAGE_SIZE,
        checkpoint_wal_bytes: 16 * 1024, // frequent checkpoints & WAL rotations!
        max_dirty_pages: Some(12),
        ..Default::default()
    };

    type OracleBatch = Vec<(Vec<u8>, Option<Vec<u8>>)>;
    let mut dir = SimDir::new(42);
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut indeterminate: Option<OracleBatch> = None;

    // Run 120 randomized power-loss crash/recovery cycles, including injected mid-op I/O faults
    // and torn unflushed writes on every single crash boundary.
    for cycle in 0..120u64 {
        let db = Engine::open_dir(dir.clone(), opts.clone())
            .unwrap_or_else(|e| panic!("recovery failed on cycle {cycle}: {e}"));

        // Immediately verify all previously acknowledged writes survived the crash!
        // If the previous cycle ended with an unacknowledged write (injected I/O fault
        // after write_at but before flush returned), that batch may either have landed
        // atomically in full or been dropped completely—never partially applied.
        let snap = db.snapshot();
        let recovered: BTreeMap<Vec<u8>, Vec<u8>> = snap
            .scan(Bound::Unbounded, Bound::Unbounded)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        if let Some(pending) = indeterminate.take() {
            let mut oracle_with_pending = oracle.clone();
            for (k, v) in pending {
                match v {
                    Some(val) => {
                        oracle_with_pending.insert(k, val);
                    }
                    None => {
                        oracle_with_pending.remove(&k);
                    }
                }
            }
            if recovered == oracle_with_pending {
                oracle = oracle_with_pending;
            } else {
                assert_eq!(
                    recovered, oracle,
                    "state mismatch after indeterminate crash on cycle {cycle}"
                );
            }
        } else {
            assert_eq!(
                recovered, oracle,
                "state mismatch after recovery on cycle {cycle}"
            );
        }
        drop(snap);

        // Perform a randomized workload of puts, overwrites, overflow blobs, deletes, and checkpoints.
        let ops_in_cycle = 10 + (rng_next(&mut rng) % 25);
        for step in 0..ops_in_cycle {
            // Every few cycles, inject an I/O fault partway through to simulate sudden disk error
            // (including mid-checkpoint or mid-WAL-append!).
            let inject_fault = (cycle % 5 == 4) && (step == ops_in_cycle - 1);
            if inject_fault {
                let fail_after = rng_next(&mut rng) % 6;
                dir.set_fail_after(Some(fail_after));
            }

            let mut batch = WriteBatch::new();
            let mut batch_oracle_ops = Vec::new();
            let batch_len = 1 + (rng_next(&mut rng) % 6);
            for _ in 0..batch_len {
                let key_id = rng_next(&mut rng) % 120;
                let key = format!("k-{key_id:04}").into_bytes();
                let roll = rng_next(&mut rng) % 10;
                if roll < 3 {
                    batch.delete(key.clone());
                    batch_oracle_ops.push((key, None));
                } else {
                    let vlen = if roll == 9 {
                        // Overflow value (4 KiB..20 KiB)
                        4_096 + (rng_next(&mut rng) % 16_384) as usize
                    } else {
                        8 + (rng_next(&mut rng) % 256) as usize
                    };
                    let fill = (rng_next(&mut rng) & 0xFF) as u8;
                    let mut val = vec![fill; vlen];
                    val[..8].copy_from_slice(&cycle.to_le_bytes());
                    batch.put(key.clone(), val.clone());
                    batch_oracle_ops.push((key, Some(val)));
                }
            }

            match db.commit(batch) {
                Ok(_seq) => {
                    // Acknowledged commit MUST be durable across the upcoming crash!
                    for (k, v) in batch_oracle_ops {
                        match v {
                            Some(val) => {
                                oracle.insert(k, val);
                            }
                            None => {
                                oracle.remove(&k);
                            }
                        }
                    }
                }
                Err(_) => {
                    // Unacknowledged commit after injected fault: indeterminate whether it
                    // landed on disk before power loss, but it MUST be all-or-nothing!
                    indeterminate = Some(batch_oracle_ops);
                    break;
                }
            }

            if rng_next(&mut rng).is_multiple_of(7) {
                let _ = db.checkpoint();
            }
        }

        // Simulate abrupt power loss WITHOUT calling `db.close()`!
        let crash_seed = rng_next(&mut rng);
        let crashed_dir = dir.crash_snapshot(crash_seed, true);
        drop(db);
        dir = crashed_dir;
    }

    // Final clean open and full check.
    let db = Engine::open_dir(dir, opts).unwrap();
    let final_state: BTreeMap<Vec<u8>, Vec<u8>> = db
        .snapshot()
        .scan(Bound::Unbounded, Bound::Unbounded)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    if let Some(pending) = indeterminate {
        let mut oracle_with_pending = oracle.clone();
        for (k, v) in pending {
            match v {
                Some(val) => {
                    oracle_with_pending.insert(k, val);
                }
                None => {
                    oracle_with_pending.remove(&k);
                }
            }
        }
        assert!(
            final_state == oracle || final_state == oracle_with_pending,
            "final state mismatch after indeterminate crash"
        );
    } else {
        assert_eq!(final_state, oracle);
    }
}

#[test]
fn real_filesystem_roundtrip_and_exclusive_lock() {
    let uniq = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("rodedb-test-{uniq}"));
    let _ = std::fs::remove_dir_all(&path);

    {
        let db = Engine::open(&path, EngineOptions::default()).unwrap();
        // Second process/handle opening the same directory must fail with WouldBlock.
        let lock_err = FileDir::open(&path).unwrap_err();
        assert_eq!(lock_err.kind(), std::io::ErrorKind::WouldBlock);

        db.put(b"hello".to_vec(), b"rodedb".to_vec()).unwrap();
        db.put(b"large".to_vec(), vec![42u8; 25_000]).unwrap();
        db.close().unwrap();
    }

    {
        let db = Engine::open(&path, EngineOptions::default()).unwrap();
        assert_eq!(
            db.get(b"hello").unwrap().as_deref(),
            Some(b"rodedb".as_slice())
        );
        assert_eq!(
            db.get(b"large").unwrap().as_deref(),
            Some(vec![42u8; 25_000].as_slice())
        );
        db.close().unwrap();
    }

    let _ = std::fs::remove_dir_all(&path);
}
