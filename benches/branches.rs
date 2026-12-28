//! Measures what branches cost: `cargo bench --bench branches`.
//!
//! Everything goes through the public API, and every write waits for a sync, as in the
//! server. The data fits in the operating system's cache.

use std::ops::Bound;
use std::path::Path;
use std::time::{Duration, Instant};

use rand::{rngs::StdRng, Rng, SeedableRng};
use tortoise_datastore::{Branch, LsmEngine, OnConflict};

const RECORDS: usize = 200_000;
const BRANCHES: usize = 10_000;
const VALUE_LEN: usize = 100;

fn key(i: usize) -> String {
    format!("key{:08}", i)
}

fn value(rng: &mut StdRng) -> String {
    let random = rng.gen::<u128>();
    format!("{:0>width$}", random, width = VALUE_LEN)
}

fn disk_use(dir: &Path) -> u64 {
    let entries = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap());
    entries
        .map(|e| match e.metadata().unwrap() {
            meta if meta.is_dir() => disk_use(&e.path()),
            meta => meta.len(),
        })
        .sum()
}

/// Memory of this process in MB, where the system tells.
fn memory() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = status.lines().find(|line| line.starts_with("VmRSS:"));
    line.and_then(|line| line.split_whitespace().nth(1)?.parse::<u64>().ok())
        .map_or(0, |kb| kb / 1024)
}

fn report(what: &str, mut times: Vec<Duration>) {
    times.sort();
    let at = |part: f64| times[((times.len() - 1) as f64 * part) as usize].as_secs_f64() * 1e6;
    println!(
        "{:<44} median {:>7.0} us, p99 {:>7.0} us",
        what,
        at(0.5),
        at(0.99)
    );
}

async fn put_all(branch: &Branch, writes: Vec<(String, String)>) {
    let tasks: Vec<_> = writes
        .chunks(writes.len().div_ceil(512).max(1))
        .map(|chunk| {
            let (branch, chunk) = (branch.clone(), chunk.to_vec());
            tokio::spawn(async move {
                for (key, value) in chunk {
                    branch
                        .put(key.try_into().unwrap(), value.into())
                        .await
                        .unwrap();
                }
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }
}

async fn reads(what: &str, branches: &[Branch], rng: &mut StdRng) {
    let mut gets = Vec::new();
    let mut scans = Vec::new();
    for i in 0..5_000 {
        let branch = &branches[rng.gen_range(0..branches.len())];
        let start = Instant::now();
        let found = branch.get(key(rng.gen_range(0..RECORDS))).await.unwrap();
        gets.push(start.elapsed());
        assert!(found.is_some());
        if i % 10 == 0 {
            let from = Bound::Included(key(rng.gen_range(0..RECORDS - 100)));
            let start = Instant::now();
            let found = branch.scan(from, Bound::Unbounded, 100).await.unwrap();
            scans.push(start.elapsed());
            assert_eq!(found.len(), 100);
        }
    }
    report(&format!("{}: get", what), gets);
    report(&format!("{}: scan 100 keys", what), scans);
}

#[tokio::main]
async fn main() {
    let rng = &mut StdRng::seed_from_u64(1);
    let dir = tempfile::tempdir().unwrap();
    let engine = LsmEngine::open(dir.path()).unwrap();
    let main = engine.main();

    let start = Instant::now();
    let records = (0..RECORDS).map(|i| (key(i), value(rng))).collect();
    put_all(&main, records).await;
    println!(
        "{} synced writes from 512 clients: {:.0}/s",
        RECORDS,
        RECORDS as f64 / start.elapsed().as_secs_f64()
    );
    let disk = |engine: &LsmEngine| {
        println!(
            "  {} branches, {} MB on disk, {} MB memory",
            engine.branches().len(),
            disk_use(dir.path()) / 1_000_000,
            memory()
        );
    };
    disk(&engine);
    reads("no branches", std::slice::from_ref(&main), rng).await;

    let mut times = Vec::new();
    let mut branches = Vec::new();
    for i in 0..BRANCHES {
        let start = Instant::now();
        let branch = main
            .create_branch(format!("b{}", i).parse().unwrap())
            .await
            .unwrap();
        times.push(start.elapsed());
        // Ten changes each, with many branches at work at once.
        let writes = (0..10)
            .map(|_| (key(rng.gen_range(0..RECORDS)), value(rng)))
            .collect::<Vec<_>>();
        put_all(&branch, writes).await;
        branches.push(branch);
    }
    report("create a branch, synced", times);
    disk(&engine);
    reads("10,000 branches with 10 changes", &branches, rng).await;
    reads("main beside them", std::slice::from_ref(&main), rng).await;

    // One attempt of an agent from start to end.
    let (mut attempts, mut merges, mut drops) = (Vec::new(), Vec::new(), Vec::new());
    for i in 0..300 {
        let start = Instant::now();
        let branch = main
            .create_branch(format!("try{}", i).parse().unwrap())
            .await
            .unwrap();
        let writes = (0..100)
            .map(|_| (key(rng.gen_range(0..RECORDS)), value(rng)))
            .collect();
        put_all(&branch, writes).await;
        let merge = Instant::now();
        branch.merge(OnConflict::Fail).await.unwrap();
        merges.push(merge.elapsed());
        let drop = Instant::now();
        branch.drop_branch().await.unwrap();
        drops.push(drop.elapsed());
        attempts.push(start.elapsed());
    }
    report("merge 100 changes", merges);
    report("drop a branch", drops);
    report("branch, 100 changes, merge, drop", attempts);

    // Main is rewritten once while all those branches stay open.
    let start = Instant::now();
    let records = (0..RECORDS).map(|i| (key(i), value(rng))).collect();
    put_all(&main, records).await;
    println!(
        "main rewritten beside them: {:.0} writes/s",
        RECORDS as f64 / start.elapsed().as_secs_f64()
    );
    disk(&engine);
    reads("10,000 old branches", &branches, rng).await;
    reads("main beside them", std::slice::from_ref(&main), rng).await;

    drop((branches, main, engine));
    let start = Instant::now();
    let engine = LsmEngine::open(dir.path()).unwrap();
    println!("open again: {} ms", start.elapsed().as_millis());
    disk(&engine);
}
