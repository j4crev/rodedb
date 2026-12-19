use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;
use std::thread;

use rodedb::{
    ColumnDef, ColumnType, EngineOptions, Error, JsonValue, RowChangeKind, SimDir, SortDir, Store,
    TableBuilder, Value,
};

fn orders_schema() -> TableBuilder {
    TableBuilder::new("orders")
        .column(ColumnDef::new("id", ColumnType::UInt))
        .column(ColumnDef::new("org_id", ColumnType::UInt))
        .column(ColumnDef::new("status", ColumnType::Text))
        .column(ColumnDef::new("created_at", ColumnType::Timestamp))
        .column(ColumnDef::new("meta", ColumnType::Json).nullable())
        .primary_key(&[("id", SortDir::Asc)])
        .index(
            "idx_org_status_time",
            &[
                ("org_id", SortDir::Asc),
                ("status", SortDir::Asc),
                ("created_at", SortDir::Desc),
            ],
            false,
        )
}

#[test]
fn relational_jsonb_composite_desc_index_and_reopen() {
    let dir = SimDir::new(101);
    let opts = EngineOptions::default();

    {
        let store = Store::open_dir(dir.clone(), opts.clone()).unwrap();
        store.create_table(orders_schema()).unwrap();

        let mut meta = BTreeMap::new();
        meta.insert("currency".into(), JsonValue::String("USD".into()));
        meta.insert("cents".into(), JsonValue::Int(4999));

        store
            .transact(|tx| {
                tx.put(
                    "orders",
                    vec![
                        Value::UInt(1),
                        Value::UInt(42),
                        Value::Text("open".into()),
                        Value::Timestamp(1_000),
                        Value::Json(JsonValue::Object(meta.clone())),
                    ],
                )?;
                tx.put(
                    "orders",
                    vec![
                        Value::UInt(2),
                        Value::UInt(42),
                        Value::Text("open".into()),
                        Value::Timestamp(3_000),
                        Value::Null,
                    ],
                )?;
                tx.put(
                    "orders",
                    vec![
                        Value::UInt(3),
                        Value::UInt(42),
                        Value::Text("open".into()),
                        Value::Timestamp(2_000),
                        Value::Null,
                    ],
                )?;
                tx.put(
                    "orders",
                    vec![
                        Value::UInt(4),
                        Value::UInt(99),
                        Value::Text("open".into()),
                        Value::Timestamp(5_000),
                        Value::Null,
                    ],
                )?;
                Ok(())
            })
            .unwrap();

        // Prefix query `(org_id = 42, status = "open")` must return newest-first (`created_at DESC`)!
        let mut tx = store.begin();
        let open_42 = tx
            .find_by_index_prefix(
                "orders",
                "idx_org_status_time",
                &[Value::UInt(42), Value::Text("open".into())],
                None,
            )
            .unwrap();
        let ids: Vec<u64> = open_42
            .iter()
            .map(|r| match r.values[0] {
                Value::UInt(id) => id,
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(ids, vec![2, 3, 1]);

        // Verify JSONB path query on order 1.
        let Value::Json(ref doc) = open_42[2].values[4] else {
            panic!("expected JSONB");
        };
        assert_eq!(
            doc.get_path(&["currency"]),
            Some(&JsonValue::String("USD".into()))
        );

        // Patch order 3 -> status = "closed"; it must disappear from `idx_org_status_time(42, "open")`!
        tx.patch(
            "orders",
            &[Value::UInt(3)],
            &[("status", Value::Text("closed".into()))],
        )
        .unwrap();
        let after_patch = tx
            .find_by_index_prefix(
                "orders",
                "idx_org_status_time",
                &[Value::UInt(42), Value::Text("open".into())],
                None,
            )
            .unwrap();
        assert_eq!(after_patch.len(), 2);
        tx.commit().unwrap();
        store.close().unwrap();
    }

    // Reopen from disk and verify catalog, indexes, and rows survived intact.
    let store = Store::open_dir(dir, opts).unwrap();
    let mut tx = store.begin();
    let closed = tx
        .find_by_index_prefix(
            "orders",
            "idx_org_status_time",
            &[Value::UInt(42), Value::Text("closed".into())],
            None,
        )
        .unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].values[0], Value::UInt(3));
}

#[test]
fn online_schema_epochs_and_live_index_backfill() {
    let dir = SimDir::new(202);
    let store = Store::open_dir(dir.clone(), EngineOptions::default()).unwrap();

    store
        .create_table(
            TableBuilder::new("users")
                .column(ColumnDef::new("id", ColumnType::UInt))
                .column(ColumnDef::new("email", ColumnType::Text))
                .primary_key(&[("id", SortDir::Asc)]),
        )
        .unwrap();

    // Insert 2 rows at schema_epoch = 1.
    store
        .transact(|tx| {
            tx.put(
                "users",
                vec![Value::UInt(1), Value::Text("ada@ex.com".into())],
            )?;
            tx.put(
                "users",
                vec![Value::UInt(2), Value::Text("bob@ex.com".into())],
            )?;
            Ok(())
        })
        .unwrap();

    // Online O(1) ADD COLUMN (epoch 2 & 3) without rewriting rows on disk.
    assert_eq!(
        store
            .add_column(
                "users",
                ColumnDef::new("plan", ColumnType::Text).with_default(Value::Text("free".into())),
            )
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .add_column("users", ColumnDef::new("note", ColumnType::Text).nullable())
            .unwrap(),
        3
    );

    // Backfill a UNIQUE index on `email` across existing rows!
    store
        .create_index("users", "idx_email", &[("email", SortDir::Asc)], true)
        .unwrap();

    let mut tx = store.begin();
    let ada = tx.get("users", &[Value::UInt(1)]).unwrap().unwrap();
    assert_eq!(ada.epoch, 1); // still epoch 1 on disk!
    assert_eq!(ada.values[2], Value::Text("free".into())); // default coerced lazily!
    assert_eq!(ada.values[3], Value::Null);

    // Backfilled unique index finds bob immediately.
    let found = tx
        .find_by_index_prefix(
            "users",
            "idx_email",
            &[Value::Text("bob@ex.com".into())],
            None,
        )
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].values[0], Value::UInt(2));

    // Inserting a duplicate email must be rejected by the backfilled unique index!
    let dup = tx.put(
        "users",
        vec![
            Value::UInt(3),
            Value::Text("ada@ex.com".into()),
            Value::Text("pro".into()),
            Value::Null,
        ],
    );
    assert!(matches!(dup, Err(Error::UniqueViolation { .. })));
}

#[test]
fn ssi_prevents_write_skew_and_phantom_reads_while_allowing_disjoint_tenants() {
    let dir = SimDir::new(303);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();

    // --- 1. Classic Write-Skew (Doctors-on-Call) ---
    store
        .create_table(
            TableBuilder::new("doctors")
                .column(ColumnDef::new("id", ColumnType::UInt))
                .column(ColumnDef::new("on_call", ColumnType::Bool))
                .primary_key(&[("id", SortDir::Asc)])
                .index("idx_on_call", &[("on_call", SortDir::Asc)], false),
        )
        .unwrap();

    store
        .transact(|tx| {
            tx.put("doctors", vec![Value::UInt(1), Value::Bool(true)])?;
            tx.put("doctors", vec![Value::UInt(2), Value::Bool(true)])?;
            Ok(())
        })
        .unwrap();

    // T1 and T2 both start at the same snapshot and see 2 doctors on call.
    let mut t1 = store.begin();
    let mut t2 = store.begin();

    let on_call_1 = t1
        .find_by_index_prefix("doctors", "idx_on_call", &[Value::Bool(true)], None)
        .unwrap();
    let on_call_2 = t2
        .find_by_index_prefix("doctors", "idx_on_call", &[Value::Bool(true)], None)
        .unwrap();
    assert_eq!(on_call_1.len(), 2);
    assert_eq!(on_call_2.len(), 2);

    // T1 takes doctor 1 off call; T2 takes doctor 2 off call.
    t1.patch(
        "doctors",
        &[Value::UInt(1)],
        &[("on_call", Value::Bool(false))],
    )
    .unwrap();
    t2.patch(
        "doctors",
        &[Value::UInt(2)],
        &[("on_call", Value::Bool(false))],
    )
    .unwrap();

    // T1 commits first -> succeeds!
    t1.commit().unwrap();
    // T2 MUST conflict under SSI (preventing 0 doctors on call)!
    assert!(matches!(t2.commit(), Err(Error::Conflict(_))));

    // --- 2. Phantom-Read Prevention & Disjoint Tenant Concurrency ---
    store.create_table(orders_schema()).unwrap();

    let mut tx_org42 = store.begin();
    let mut tx_org42_phantom = store.begin();
    let mut tx_org99 = store.begin();

    // tx_org42 scans org 42 open orders (empty right now).
    assert!(
        tx_org42
            .find_by_index_prefix(
                "orders",
                "idx_org_status_time",
                &[Value::UInt(42), Value::Text("open".into())],
                None,
            )
            .unwrap()
            .is_empty()
    );
    // tx_org99 scans & inserts into org 99 (completely disjoint tenant!).
    assert!(
        tx_org99
            .find_by_index_prefix(
                "orders",
                "idx_org_status_time",
                &[Value::UInt(99), Value::Text("open".into())],
                None,
            )
            .unwrap()
            .is_empty()
    );
    tx_org99
        .put(
            "orders",
            vec![
                Value::UInt(9901),
                Value::UInt(99),
                Value::Text("open".into()),
                Value::Timestamp(10),
                Value::Null,
            ],
        )
        .unwrap();
    tx_org99.commit().unwrap();

    // tx_org42_phantom inserts a NEW open order into org 42 and commits!
    tx_org42_phantom
        .put(
            "orders",
            vec![
                Value::UInt(4201),
                Value::UInt(42),
                Value::Text("open".into()),
                Value::Timestamp(20),
                Value::Null,
            ],
        )
        .unwrap();
    tx_org42_phantom.commit().unwrap();

    // Now tx_org42 tries to write based on its stale empty scan -> MUST conflict (phantom)!
    tx_org42
        .put(
            "orders",
            vec![
                Value::UInt(4202),
                Value::UInt(42),
                Value::Text("open".into()),
                Value::Timestamp(30),
                Value::Null,
            ],
        )
        .unwrap();
    assert!(matches!(tx_org42.commit(), Err(Error::Conflict(_))));

    // Verify disjoint tenants truly do NOT conflict when concurrent:
    let mut a = store.begin();
    let mut b = store.begin();
    let _ = a
        .find_by_index_prefix("orders", "idx_org_status_time", &[Value::UInt(42)], None)
        .unwrap();
    let _ = b
        .find_by_index_prefix("orders", "idx_org_status_time", &[Value::UInt(99)], None)
        .unwrap();
    a.put(
        "orders",
        vec![
            Value::UInt(4203),
            Value::UInt(42),
            Value::Text("open".into()),
            Value::Timestamp(40),
            Value::Null,
        ],
    )
    .unwrap();
    b.put(
        "orders",
        vec![
            Value::UInt(9902),
            Value::UInt(99),
            Value::Text("open".into()),
            Value::Timestamp(40),
            Value::Null,
        ],
    )
    .unwrap();
    a.commit().unwrap();
    b.commit().unwrap(); // Zero conflict!
}

#[test]
fn surgical_range_invalidation_and_change_feed_for_bebox_cache() {
    let dir = SimDir::new(404);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store.create_table(orders_schema()).unwrap();

    // Seed initial orders for org 42 and org 99.
    store
        .transact(|tx| {
            tx.put(
                "orders",
                vec![
                    Value::UInt(1),
                    Value::UInt(42),
                    Value::Text("open".into()),
                    Value::Timestamp(100),
                    Value::Null,
                ],
            )?;
            tx.put(
                "orders",
                vec![
                    Value::UInt(2),
                    Value::UInt(99),
                    Value::Text("open".into()),
                    Value::Timestamp(100),
                    Value::Null,
                ],
            )?;
            Ok(())
        })
        .unwrap();

    // Simulate two cached GET endpoints capturing their ReadSets.
    let (_, _, rs_org42_open) = store
        .transact(|tx| {
            tx.find_by_index_prefix(
                "orders",
                "idx_org_status_time",
                &[Value::UInt(42), Value::Text("open".into())],
                None,
            )
        })
        .unwrap();
    let (_, _, rs_org99_open) = store
        .transact(|tx| {
            tx.find_by_index_prefix(
                "orders",
                "idx_org_status_time",
                &[Value::UInt(99), Value::Text("open".into())],
                None,
            )
        })
        .unwrap();

    let sub = store.subscribe_changes();

    // Event 1: Insert an open order in org 99 -> invalidates ONLY org 99 cache!
    store
        .transact(|tx| {
            tx.put(
                "orders",
                vec![
                    Value::UInt(3),
                    Value::UInt(99),
                    Value::Text("open".into()),
                    Value::Timestamp(200),
                    Value::Null,
                ],
            )
        })
        .unwrap();
    let ev1 = sub.try_recv().expect("expected change event 1");
    assert_eq!(ev1.changes.len(), 1);
    assert_eq!(ev1.changes[0].kind, RowChangeKind::Put);
    assert!(rs_org99_open.intersects_change(&ev1));
    assert!(!rs_org42_open.intersects_change(&ev1));

    // Event 2: Insert a CLOSED order in org 42 -> does NOT invalidate org 42 OPEN cache!
    store
        .transact(|tx| {
            tx.put(
                "orders",
                vec![
                    Value::UInt(4),
                    Value::UInt(42),
                    Value::Text("closed".into()),
                    Value::Timestamp(250),
                    Value::Null,
                ],
            )
        })
        .unwrap();
    let ev2 = sub.try_recv().expect("expected change event 2");
    assert!(!rs_org42_open.intersects_change(&ev2));
    assert!(!rs_org99_open.intersects_change(&ev2));

    // Event 3: Close order 1 in org 42 (leaves the "open" index slice) -> MUST invalidate org 42 OPEN cache!
    store
        .transact(|tx| {
            tx.patch(
                "orders",
                &[Value::UInt(1)],
                &[("status", Value::Text("closed".into()))],
            )
        })
        .unwrap();
    let ev3 = sub.try_recv().expect("expected change event 3");
    assert!(rs_org42_open.intersects_change(&ev3));
    assert!(!rs_org99_open.intersects_change(&ev3));
}

#[test]
fn shadow_overlay_runs_multi_step_writes_without_mutating_live_store() {
    let dir = SimDir::new(505);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store.create_table(orders_schema()).unwrap();

    store
        .transact(|tx| {
            tx.put(
                "orders",
                vec![
                    Value::UInt(1),
                    Value::UInt(42),
                    Value::Text("open".into()),
                    Value::Timestamp(100),
                    Value::Null,
                ],
            )
        })
        .unwrap();

    // Shadow transaction performs inserts, patches, index reads, and deletes in isolation.
    let mut shadow = store.begin_shadow();
    shadow
        .put(
            "orders",
            vec![
                Value::UInt(2),
                Value::UInt(42),
                Value::Text("open".into()),
                Value::Timestamp(200),
                Value::Null,
            ],
        )
        .unwrap();
    shadow.delete("orders", &[Value::UInt(1)]).unwrap();

    let shadow_rows = shadow
        .find_by_index_prefix(
            "orders",
            "idx_org_status_time",
            &[Value::UInt(42), Value::Text("open".into())],
            None,
        )
        .unwrap();
    assert_eq!(shadow_rows.len(), 1);
    assert_eq!(shadow_rows[0].values[0], Value::UInt(2));
    let rs = shadow.finish_shadow();
    assert!(!rs.is_empty());

    // Live store MUST be completely untouched!
    let mut live = store.begin();
    let live_rows = live
        .scan_table("orders", Bound::Unbounded, Bound::Unbounded, None)
        .unwrap();
    assert_eq!(live_rows.len(), 1);
    assert_eq!(live_rows[0].values[0], Value::UInt(1));
}

#[test]
fn concurrent_ssi_bank_transfers_preserve_total_conservation() {
    let dir = SimDir::new(606);
    let store = Arc::new(Store::open_dir(dir, EngineOptions::default()).unwrap());

    store
        .create_table(
            TableBuilder::new("accounts")
                .column(ColumnDef::new("id", ColumnType::UInt))
                .column(ColumnDef::new("balance", ColumnType::Int))
                .primary_key(&[("id", SortDir::Asc)]),
        )
        .unwrap();

    let num_accounts = 16u64;
    let initial_balance = 1_000i64;
    store
        .transact(|tx| {
            for id in 0..num_accounts {
                tx.put(
                    "accounts",
                    vec![Value::UInt(id), Value::Int(initial_balance)],
                )?;
            }
            Ok(())
        })
        .unwrap();

    let mut handles = Vec::new();
    for tid in 0..6u64 {
        let store = Arc::clone(&store);
        handles.push(thread::spawn(move || {
            let mut rng = 0x9999_0000 + tid * 31;
            for _ in 0..50 {
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                let from = (rng >> 32) % num_accounts;
                let to = ((rng >> 16) % (num_accounts - 1) + from + 1) % num_accounts;
                let amt = ((rng % 25) + 1) as i64;

                store
                    .transact_with_retries(64, |tx| {
                        let a = tx.get("accounts", &[Value::UInt(from)])?.unwrap();
                        let b = tx.get("accounts", &[Value::UInt(to)])?.unwrap();
                        let (Value::Int(ba), Value::Int(bb)) = (&a.values[1], &b.values[1]) else {
                            unreachable!();
                        };
                        if *ba >= amt {
                            tx.patch(
                                "accounts",
                                &[Value::UInt(from)],
                                &[("balance", Value::Int(ba - amt))],
                            )?;
                            tx.patch(
                                "accounts",
                                &[Value::UInt(to)],
                                &[("balance", Value::Int(bb + amt))],
                            )?;
                        }
                        Ok(())
                    })
                    .unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    // Total balance across all accounts MUST remain exactly `num_accounts * initial_balance`!
    let mut tx = store.begin();
    let all = tx
        .scan_table("accounts", Bound::Unbounded, Bound::Unbounded, None)
        .unwrap();
    let total: i64 = all
        .iter()
        .map(|r| match r.values[1] {
            Value::Int(b) => b,
            _ => unreachable!(),
        })
        .sum();
    assert_eq!(total, num_accounts as i64 * initial_balance);
}

#[test]
fn concurrent_ddl_invalidates_inflight_tx_commit() {
    let dir = SimDir::new(707);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store
        .create_table(
            TableBuilder::new("items")
                .column(ColumnDef::new("id", ColumnType::UInt))
                .column(ColumnDef::new("sku", ColumnType::Text))
                .primary_key(&[("id", SortDir::Asc)]),
        )
        .unwrap();

    let mut tx = store.begin();
    tx.put("items", vec![Value::UInt(1), Value::Text("SKU-1".into())])
        .unwrap();

    // Concurrent DDL adds a secondary index before `tx` commits!
    store
        .create_index("items", "idx_sku", &[("sku", SortDir::Asc)], true)
        .unwrap();

    // `tx` started before `idx_sku` existed, so it MUST conflict instead of writing an unindexed row!
    assert!(matches!(tx.commit(), Err(Error::Conflict(_))));
}

#[test]
fn unique_index_concurrent_race_and_limit_tightened_range_invalidation() {
    let dir = SimDir::new(808);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();

    // 1. Concurrent UNIQUE insert race -> Conflict -> Retry -> UniqueViolation.
    store
        .create_table(
            TableBuilder::new("accounts")
                .column(ColumnDef::new("id", ColumnType::UInt))
                .column(ColumnDef::new("email", ColumnType::Text))
                .primary_key(&[("id", SortDir::Asc)])
                .index("idx_email", &[("email", SortDir::Asc)], true),
        )
        .unwrap();

    let mut t1 = store.begin();
    let mut t2 = store.begin();
    t1.put(
        "accounts",
        vec![Value::UInt(1), Value::Text("dup@ex.com".into())],
    )
    .unwrap();
    t2.put(
        "accounts",
        vec![Value::UInt(2), Value::Text("dup@ex.com".into())],
    )
    .unwrap();
    t1.commit().unwrap();
    assert!(matches!(t2.commit(), Err(Error::Conflict(_))));

    let retry = store.transact(|tx| {
        tx.put(
            "accounts",
            vec![Value::UInt(2), Value::Text("dup@ex.com".into())],
        )
    });
    assert!(matches!(retry, Err(Error::UniqueViolation { .. })));

    // 2. Limit-tightened IndexRangeDep: inserting older items beyond top-2 does NOT invalidate!
    store.create_table(orders_schema()).unwrap();
    store
        .transact(|tx| {
            for (id, ts) in [(1, 1000), (2, 2000), (3, 3000)] {
                tx.put(
                    "orders",
                    vec![
                        Value::UInt(id),
                        Value::UInt(42),
                        Value::Text("open".into()),
                        Value::Timestamp(ts),
                        Value::Null,
                    ],
                )?;
            }
            Ok(())
        })
        .unwrap();

    // Top-2 newest open orders for org 42 are ts=3000 and ts=2000.
    let (top2, _, rs_top2) = store
        .transact(|tx| {
            tx.find_by_index_prefix(
                "orders",
                "idx_org_status_time",
                &[Value::UInt(42), Value::Text("open".into())],
                Some(2),
            )
        })
        .unwrap();
    assert_eq!(top2.len(), 2);
    assert_eq!(top2[0].values[0], Value::UInt(3));
    assert_eq!(top2[1].values[0], Value::UInt(2));

    let sub = store.subscribe_changes();

    // Inserting an older order (ts = 500) falls AFTER ts = 2000 in DESC order -> NO invalidation!
    store
        .transact(|tx| {
            tx.put(
                "orders",
                vec![
                    Value::UInt(4),
                    Value::UInt(42),
                    Value::Text("open".into()),
                    Value::Timestamp(500),
                    Value::Null,
                ],
            )
        })
        .unwrap();
    let ev_older = sub.try_recv().unwrap();
    assert!(!rs_top2.intersects_change(&ev_older));

    // Inserting a newer order (ts = 4000) falls BEFORE ts = 2000 -> MUST invalidate top-2!
    store
        .transact(|tx| {
            tx.put(
                "orders",
                vec![
                    Value::UInt(5),
                    Value::UInt(42),
                    Value::Text("open".into()),
                    Value::Timestamp(4000),
                    Value::Null,
                ],
            )
        })
        .unwrap();
    let ev_newer = sub.try_recv().unwrap();
    assert!(rs_top2.intersects_change(&ev_newer));
}

#[test]
fn store_crash_recovery_preserves_catalog_epochs_and_secondary_indexes() {
    let mut dir = SimDir::new(909);
    let opts = EngineOptions {
        memory_limit_bytes: 256 * 1024,
        checkpoint_wal_bytes: 16 * 1024,
        ..Default::default()
    };

    {
        let store = Store::open_dir(dir.clone(), opts.clone()).unwrap();
        store.create_table(orders_schema()).unwrap();
        for i in 1..=40u64 {
            store
                .transact(|tx| {
                    tx.put(
                        "orders",
                        vec![
                            Value::UInt(i),
                            Value::UInt(i % 4),
                            Value::Text(if i % 2 == 0 { "open" } else { "closed" }.into()),
                            Value::Timestamp((i * 100) as i64),
                            Value::Null,
                        ],
                    )
                })
                .unwrap();
        }
        store
            .add_column(
                "orders",
                ColumnDef::new("priority", ColumnType::Int).with_default(Value::Int(0)),
            )
            .unwrap();
        store
            .transact(|tx| {
                tx.patch("orders", &[Value::UInt(2)], &[("priority", Value::Int(5))])?;
                tx.delete("orders", &[Value::UInt(4)])?;
                Ok(())
            })
            .unwrap();

        // Sudden power loss without calling `store.close()`.
        let crashed = dir.crash_snapshot(12345, true);
        drop(store);
        dir = crashed;
    }

    let store = Store::open_dir(dir, opts).unwrap();
    assert_eq!(store.catalog().table("orders").unwrap().schema_epoch, 2);

    let mut tx = store.begin();
    // Row 2 upgraded to epoch 2 with priority = 5; row 6 stayed epoch 1 with default priority = 0; row 4 deleted.
    assert_eq!(
        tx.get("orders", &[Value::UInt(2)]).unwrap().unwrap().values[5],
        Value::Int(5)
    );
    assert_eq!(
        tx.get("orders", &[Value::UInt(6)]).unwrap().unwrap().values[5],
        Value::Int(0)
    );
    assert_eq!(tx.get("orders", &[Value::UInt(4)]).unwrap(), None);

    // Secondary index for org 0 open orders must not include deleted row 4.
    let org0_open = tx
        .find_by_index_prefix(
            "orders",
            "idx_org_status_time",
            &[Value::UInt(0), Value::Text("open".into())],
            None,
        )
        .unwrap();
    assert_eq!(org0_open.len(), 9); // 10 multiples of 4 in 1..=40 minus deleted id=4
    assert!(org0_open.iter().all(|r| r.values[0] != Value::UInt(4)));
}

#[test]
fn tx_checkpoint_and_rollback_to_preserve_prior_writes() {
    let dir = SimDir::new(777);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store.create_table(orders_schema()).unwrap();

    let mut tx = store.begin();
    // Write before checkpoint.
    tx.put(
        "orders",
        vec![
            Value::UInt(1),
            Value::UInt(10),
            Value::Text("kept".into()),
            Value::Timestamp(10),
            Value::Null,
        ],
    )
    .unwrap();
    let cp = tx.checkpoint();

    // Write after checkpoint, then roll back only to checkpoint.
    tx.put(
        "orders",
        vec![
            Value::UInt(2),
            Value::UInt(10),
            Value::Text("reverted".into()),
            Value::Timestamp(20),
            Value::Null,
        ],
    )
    .unwrap();
    assert!(tx.get("orders", &[Value::UInt(2)]).unwrap().is_some());

    tx.rollback_to(cp);
    assert_eq!(
        tx.get("orders", &[Value::UInt(1)]).unwrap().unwrap().values[2],
        Value::Text("kept".into())
    );
    assert_eq!(tx.get("orders", &[Value::UInt(2)]).unwrap(), None);

    // Committing after partial rollback persists only row 1.
    tx.commit().unwrap();
    let mut reader = store.begin();
    assert!(reader.get("orders", &[Value::UInt(1)]).unwrap().is_some());
    assert!(reader.get("orders", &[Value::UInt(2)]).unwrap().is_none());
}

#[test]
fn change_subscription_is_bounded_and_signals_lag() {
    use rodedb::ChangeRecvError;

    let dir = SimDir::new(778);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store.create_table(orders_schema()).unwrap();

    let sub = store.subscribe_changes_with_capacity(3);
    assert_eq!(sub.capacity(), 3);
    assert_eq!(sub.take_lagged(), 0);
    assert!(sub.try_recv_event().is_none());

    // Publish 6 commits without draining -> oldest 3 evicted, newest 3 retained.
    for id in 1u64..=6 {
        store
            .transact(|tx| {
                tx.put(
                    "orders",
                    vec![
                        Value::UInt(id),
                        Value::UInt(10),
                        Value::Text("open".into()),
                        Value::Timestamp(id as i64),
                        Value::Null,
                    ],
                )
            })
            .unwrap();
    }

    assert_eq!(sub.try_recv_event(), Some(Err(ChangeRecvError::Lagged(3))));
    let mut seen_ids = Vec::new();
    for _ in 0..3 {
        let ev = sub.try_recv_event().unwrap().unwrap();
        seen_ids.push(ev.changes[0].new_row.as_ref().unwrap().values[0].clone());
    }
    assert_eq!(
        seen_ids,
        vec![Value::UInt(4), Value::UInt(5), Value::UInt(6)]
    );
    assert!(sub.try_recv_event().is_none());

    // Backward-compatible recv/try_recv preserve lag count for take_lagged().
    for id in 7u64..=11 {
        store
            .transact(|tx| {
                tx.put(
                    "orders",
                    vec![
                        Value::UInt(id),
                        Value::UInt(10),
                        Value::Text("open".into()),
                        Value::Timestamp(id as i64),
                        Value::Null,
                    ],
                )
            })
            .unwrap();
    }
    let first_compat = sub.try_recv().unwrap();
    assert_eq!(
        first_compat.changes[0].new_row.as_ref().unwrap().values[0],
        Value::UInt(9)
    );
    assert_eq!(sub.take_lagged(), 2);
    assert_eq!(sub.take_lagged(), 0);

    // Zero capacity clamps to 1.
    let tiny = store.subscribe_changes_with_capacity(0);
    assert_eq!(tiny.capacity(), 1);
    store
        .transact(|tx| {
            tx.put(
                "orders",
                vec![
                    Value::UInt(12),
                    Value::UInt(10),
                    Value::Text("open".into()),
                    Value::Timestamp(12),
                    Value::Null,
                ],
            )
        })
        .unwrap();
    store
        .transact(|tx| {
            tx.put(
                "orders",
                vec![
                    Value::UInt(13),
                    Value::UInt(10),
                    Value::Text("open".into()),
                    Value::Timestamp(13),
                    Value::Null,
                ],
            )
        })
        .unwrap();

    // Closing the store surfaces Lagged, drains remaining buffered event, then returns Closed.
    drop(store);
    assert_eq!(tiny.recv_event(), Err(ChangeRecvError::Lagged(1)));
    let last = tiny.recv_event().unwrap();
    assert_eq!(
        last.changes[0].new_row.as_ref().unwrap().values[0],
        Value::UInt(13)
    );
    assert_eq!(tiny.recv_event(), Err(ChangeRecvError::Closed));
    // `sub` held [10, 11] then received 12 and 13 (capacity 3 -> [11, 12, 13], lagged 1).
    let remaining: Vec<Value> = std::iter::from_fn(|| sub.recv())
        .map(|ev| ev.changes[0].new_row.as_ref().unwrap().values[0].clone())
        .collect();
    assert_eq!(
        remaining,
        vec![Value::UInt(11), Value::UInt(12), Value::UInt(13)]
    );
    assert_eq!(sub.take_lagged(), 1);
    assert!(sub.recv().is_none());
}
