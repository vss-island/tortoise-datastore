//! `cargo bench` measures branches over a store with a million records.

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};
use tortoise_branches::{BranchId, Merged, Options, Store, MAIN};

const RECORDS: u64 = 1_000_000;
const CHANGES: usize = 100;
const READS: usize = 20_000;

fn key(i: u64) -> Vec<u8> {
    format!("key{i:012}").into_bytes()
}

fn options(sync: bool) -> Options {
    Options {
        sync,
        ..Options::default()
    }
}

fn micros(d: Duration) -> f64 {
    d.as_nanos() as f64 / 1000.0
}

/// Median and 99th percentile in microseconds.
fn time(n: usize, mut f: impl FnMut(usize)) -> String {
    let mut times: Vec<Duration> = (0..n)
        .map(|i| {
            let start = Instant::now();
            f(i);
            start.elapsed()
        })
        .collect();
    times.sort();
    format!(
        "{:.1} / {:.1}",
        micros(times[n / 2]),
        micros(times[n * 99 / 100])
    )
}

fn memory_mb() -> u64 {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with("VmRSS")).unwrap();
    line.split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u64>()
        .unwrap()
        / 1024
}

fn disk_mb(dir: &Path) -> u64 {
    let files = fs::read_dir(dir).unwrap();
    files
        .map(|f| f.unwrap().metadata().unwrap().len())
        .sum::<u64>()
        / 1_000_000
}

fn load(dir: &Path, rng: &mut StdRng) -> Store {
    let store = Store::open(dir, options(false)).unwrap();
    for start in (0..RECORDS).step_by(10_000) {
        let batch = (start..start + 10_000).map(|i| {
            let mut value = vec![0u8; 100];
            rng.fill(&mut value[..]);
            (key(i).into(), Some(value.into()))
        });
        store.write(MAIN, batch.collect()).unwrap();
    }
    store.compact(MAIN).unwrap();
    store
}

fn reads(store: &Store, ids: &[BranchId], rng: &mut StdRng) -> (String, String) {
    let get = time(READS, |_| {
        let id = *ids.choose(rng).unwrap();
        assert!(store
            .get(id, &key(rng.gen_range(0..RECORDS)))
            .unwrap()
            .is_some());
    });
    let scan = time(READS / 10, |_| {
        let id = *ids.choose(rng).unwrap();
        let start = key(rng.gen_range(0..RECORDS - 200));
        assert_eq!(store.scan(id, &start, 100).unwrap().len(), 100);
    });
    (get, scan)
}

/// Each branch changes its own records, so that merges don't conflict.
fn change(store: &Store, id: BranchId, n: usize) {
    for c in 0..CHANGES {
        let i = (n * CHANGES + c) as u64 * 7919 % RECORDS;
        store.put(id, &key(i), &[7; 100]).unwrap();
    }
}

fn main() {
    let mut rng = StdRng::seed_from_u64(1);
    let dir = tempfile::tempdir().unwrap();
    let start = Instant::now();
    let store = load(dir.path(), &mut rng);
    println!(
        "loaded {RECORDS} records in {:.1?}, {} MB on disk",
        start.elapsed(),
        disk_mb(dir.path())
    );
    println!("times are median / 99th percentile in microseconds\n");
    let (get, scan) = reads(&store, &[MAIN], &mut rng);
    println!(
        "no branches: get {get}, scan of 100 {scan}, memory {} MB",
        memory_mb()
    );

    println!("\nwide: branches of main, {CHANGES} changes each, no sync");
    let mut ids = Vec::new();
    for count in [100, 1_000, 10_000] {
        let more = count - ids.len();
        let create = time(more, |_| ids.push(store.create_branch(MAIN).unwrap()));
        for (n, &id) in ids.iter().enumerate().skip(count - more) {
            change(&store, id, n);
        }
        let (get, scan) = reads(&store, &ids, &mut rng);
        println!(
            "{count}: create {create}, get {get}, scan of 100 {scan}, memory {} MB, disk {} MB",
            memory_mb(),
            disk_mb(dir.path())
        );
    }
    drop(store);
    let start = Instant::now();
    let store = Store::open(dir.path(), options(false)).unwrap();
    println!("reopen with 10000 branches: {:.1?}", start.elapsed());
    let merge = time(1_000, |i| {
        assert_eq!(store.merge(ids[i]).unwrap(), Merged::Done(CHANGES))
    });
    println!("merge {CHANGES} changes: {merge}");
    println!(
        "drop: {}",
        time(ids.len(), |i| store.drop_branch(ids[i]).unwrap())
    );

    println!("\ndeep: every branch made from the one before, one change each");
    let mut last = MAIN;
    for depth in 1..=10_000u64 {
        last = store.create_branch(last).unwrap();
        store.put(last, &key(depth), b"deep").unwrap();
        if [1, 100, 1_000, 10_000].contains(&depth) {
            let (get, scan) = reads(&store, &[last], &mut rng);
            println!("depth {depth}: get {get}, scan of 100 {scan}");
        }
    }
    drop(store);

    println!("\nsynced to disk before confirming: create a branch, 10 changes, read, drop");
    let store = Store::open(dir.path(), options(true)).unwrap();
    for agents in [1, 8, 64] {
        let rounds = 1_920 / agents;
        let start = Instant::now();
        std::thread::scope(|scope| {
            for agent in 0..agents as u64 {
                let store = &store;
                scope.spawn(move || {
                    for round in 0..rounds as u64 {
                        let id = store.create_branch(MAIN).unwrap();
                        let changes = (0..10).map(|c| {
                            (
                                key(agent * 10_000 + round * 10 + c).into(),
                                Some([1; 100].into()),
                            )
                        });
                        store.write(id, changes.collect()).unwrap();
                        store.get(id, &key(round)).unwrap();
                        store.drop_branch(id).unwrap();
                    }
                });
            }
        });
        let rate = (rounds * agents) as f64 / start.elapsed().as_secs_f64();
        println!("{agents} agents at once: {rate:.0} branches per second in total");
    }
}
