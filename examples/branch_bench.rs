use std::hint::black_box;
use std::time::Instant;

use rodedb::{EngineOptions, SimDir, Store, Value};

fn main() {
    let store = Store::open_dir(SimDir::new(42), EngineOptions::default()).expect("open store");
    store
        .exec_ddl(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, owner INTEGER, title TEXT, qty INTEGER);
             CREATE INDEX idx_owner ON items (owner);",
        )
        .expect("ddl");

    const ROWS: i64 = 5_000;
    {
        let mut tx = store.begin();
        for i in 0..ROWS {
            tx.query_sql(
                "INSERT INTO items (id, owner, title, qty) VALUES ($1, $2, $3, $4)",
                &[
                    Value::Int(i),
                    Value::Int(i % 100),
                    Value::Text(format!("item-{i}")),
                    Value::Int(10),
                ],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }

    // 1. Hot-path point SELECT throughput.
    const READS: i64 = 10_000;
    let t0 = Instant::now();
    for i in 0..READS {
        let (res, _, _) = store
            .query_sql(
                "SELECT id, qty FROM items WHERE id = $1",
                &[Value::Int(i % ROWS)],
            )
            .unwrap();
        assert_eq!(res.rows.len(), 1);
    }
    let read_ops_s = (READS as f64 / t0.elapsed().as_secs_f64()) as u64;

    // 2. Shadow-overlay single-tx DML throughput.
    const SHADOWS: i64 = 2_000;
    let t1 = Instant::now();
    for i in 0..SHADOWS {
        let mut tx = store.begin_shadow();
        tx.query_sql(
            "UPDATE items SET qty = qty + 1 WHERE id = $1",
            &[Value::Int(i % ROWS)],
        )
        .unwrap();
        let _ = tx.finish_shadow();
    }
    let shadow_ops_s = (SHADOWS as f64 / t1.elapsed().as_secs_f64()) as u64;

    // 3. Persistent CoW Branch benchmark: bulk-fork 100 branches, run 25 updates + 25 reads each, diff.
    const BRANCHES: usize = 100;
    const OPS_PER_BRANCH: i64 = 25;
    let t_fork = Instant::now();
    let bsnap = store.snapshot_for_branch();
    let mut branches: Vec<_> = (0..BRANCHES)
        .map(|_| store.fork_branch_from_snapshot(&bsnap))
        .collect();
    drop(bsnap);
    let fork_total_us = t_fork.elapsed().as_micros() as u64;
    let fork_avg_ns = (t_fork.elapsed().as_nanos() / BRANCHES as u128) as u64;

    let t_mut = Instant::now();
    for (b_idx, br) in branches.iter_mut().enumerate() {
        for m in 0..OPS_PER_BRANCH {
            let id = ((b_idx as i64) * 17 + m) % ROWS;
            br.exec_sql(
                "UPDATE items SET qty = qty + 1 WHERE id = $1",
                &[Value::Int(id)],
            )
            .unwrap();
        }
    }
    let branch_update_s =
        ((BRANCHES as i64 * OPS_PER_BRANCH) as f64 / t_mut.elapsed().as_secs_f64()) as u64;

    let t_read = Instant::now();
    for (b_idx, br) in branches.iter_mut().enumerate() {
        for m in 0..OPS_PER_BRANCH {
            let id = ((b_idx as i64) * 17 + m) % ROWS;
            let (res, _, _) = br
                .query_sql("SELECT id, qty FROM items WHERE id = $1", &[Value::Int(id)])
                .unwrap();
            assert_eq!(res.rows.len(), 1);
        }
    }
    let branch_read_s =
        ((BRANCHES as i64 * OPS_PER_BRANCH) as f64 / t_read.elapsed().as_secs_f64()) as u64;

    let t_diff = Instant::now();
    let mut total_diff = 0usize;
    for br in &branches {
        total_diff += black_box(br.diff().len());
    }
    let diff_avg_us = (t_diff.elapsed().as_micros() / BRANCHES as u128) as u64;

    println!(
        "RESULT system=rodedb scenario=post-phase2 rows={ROWS} point_select_s={read_ops_s} shadow_update_s={shadow_ops_s}"
    );
    println!(
        "RESULT system=rodedb scenario=cow-branch rows={ROWS} branches={BRANCHES} \
         fork_total_us={fork_total_us} fork_avg_ns={fork_avg_ns} \
         branch_update_s={branch_update_s} branch_read_s={branch_read_s} \
         diff_avg_us={diff_avg_us} total_diff={total_diff}"
    );
}
