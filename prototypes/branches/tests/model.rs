//! Compares the store with plain maps that are copied for every branch.

use std::collections::BTreeMap;
use std::fs;

use rand::{rngs::StdRng, seq::IteratorRandom, Rng, SeedableRng};
use tortoise_branches::{BranchId, Merged, Options, Store, Value, MAIN};

type Map = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone, Default)]
struct Branch {
    parent: BranchId,
    now: Map,
    base: Map,
}

type Model = BTreeMap<BranchId, Branch>;

const KEYS: u32 = 60;

fn key(rng: &mut StdRng) -> Vec<u8> {
    format!("k{:03}", rng.gen_range(0..KEYS)).into_bytes()
}

fn check(store: &Store, model: &Model) {
    assert_eq!(store.branch_count(), model.len());
    for (&id, branch) in model {
        let scanned: Map = store
            .scan(id, b"", usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        assert_eq!(scanned, branch.now, "scan of branch {id}");
        for i in 0..KEYS {
            let key = format!("k{i:03}").into_bytes();
            let value = store.get(id, &key).unwrap().map(|v| v.to_vec());
            assert_eq!(value.as_ref(), branch.now.get(&key), "get in branch {id}");
        }
        let expected = changes(&branch.base, &branch.now);
        let found: Vec<_> = store.diff(id).unwrap().into_iter().map(plain).collect();
        if id != MAIN {
            assert_eq!(found, expected, "diff of branch {id}");
        }
    }
}

fn plain((key, value): (std::sync::Arc<[u8]>, Value)) -> (Vec<u8>, Option<Vec<u8>>) {
    (key.to_vec(), value.map(|v| v.to_vec()))
}

fn changes(base: &Map, now: &Map) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let mut keys: Vec<_> = base.keys().chain(now.keys()).cloned().collect();
    keys.sort();
    keys.dedup();
    keys.into_iter()
        .filter(|k| base.get(k) != now.get(k))
        .map(|k| (k.clone(), now.get(&k).cloned()))
        .collect()
}

/// Does one random thing to both. Returns whether the merge had conflicts.
fn step(store: &Store, model: &mut Model, rng: &mut StdRng, n: usize) -> Option<bool> {
    let id = *model.keys().choose(rng).unwrap();
    match rng.gen_range(0..100) {
        0..=59 => {
            let mut batch = Vec::new();
            for i in 0..rng.gen_range(1..6) {
                let key = key(rng);
                let value = rng.gen_bool(0.7).then(|| format!("{n}-{i}").into_bytes());
                let now = &mut model.get_mut(&id).unwrap().now;
                match &value {
                    Some(value) => now.insert(key.clone(), value.clone()),
                    None => now.remove(&key),
                };
                batch.push((key.into(), value.map(Into::into)));
            }
            store.write(id, batch).unwrap();
        }
        60..=74 if model.len() < 12 => {
            let new = store.create_branch(id).unwrap();
            let now = model[&id].now.clone();
            let branch = Branch {
                parent: id,
                base: now.clone(),
                now,
            };
            assert!(model.insert(new, branch).is_none());
        }
        75..=89 if id != MAIN => {
            let child = model[&id].clone();
            let Some(parent) = model.get_mut(&child.parent) else {
                assert!(store.merge(id).is_err());
                return None;
            };
            let mut merged = parent.now.clone();
            let mut count = 0;
            let mut conflicts = Vec::new();
            for (key, value) in changes(&child.base, &child.now) {
                let current = parent.now.get(&key);
                if current == value.as_ref() {
                    continue;
                }
                if current != child.base.get(&key) {
                    conflicts.push(key.into());
                    continue;
                }
                count += 1;
                match value {
                    Some(value) => merged.insert(key, value),
                    None => merged.remove(&key),
                };
            }
            let result = store.merge(id).unwrap();
            if conflicts.is_empty() {
                assert_eq!(result, Merged::Done(count));
                parent.now = merged;
                model.get_mut(&id).unwrap().base = child.now;
                return Some(false);
            }
            assert_eq!(result, Merged::Conflicts(conflicts));
            return Some(true);
        }
        90..=95 if id != MAIN => {
            store.drop_branch(id).unwrap();
            model.remove(&id);
        }
        96..=99 => store.compact(id).unwrap(),
        _ => {}
    }
    None
}

fn new_model() -> Model {
    BTreeMap::from([(MAIN, Branch::default())])
}

fn options() -> Options {
    Options {
        sync: false,
        flush_at: 15,
        delete_unused_files: true,
    }
}

#[test]
fn matches_the_model_across_restarts() {
    let (mut clean, mut conflicted) = (0, 0);
    for seed in 0..20 {
        let dir = tempfile::tempdir().unwrap();
        let mut rng = StdRng::seed_from_u64(seed);
        let mut model = new_model();
        for round in 0..6 {
            let store = Store::open(dir.path(), options()).unwrap();
            check(&store, &model);
            for n in 0..150 {
                match step(&store, &mut model, &mut rng, round * 1000 + n) {
                    Some(true) => conflicted += 1,
                    Some(false) => clean += 1,
                    None => {}
                }
                if n % 10 == 0 {
                    check(&store, &model);
                }
            }
            check(&store, &model);
        }
    }
    assert!(
        clean > 100 && conflicted > 100,
        "{clean} clean, {conflicted} conflicted"
    );
}

/// A crash can cut the log anywhere. What is left must be a state that the
/// store really had, up to the last entry that is whole.
#[test]
fn recovers_from_a_log_cut_at_any_point() {
    for seed in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        let options = Options {
            delete_unused_files: false,
            ..options()
        };
        let store = Store::open(dir.path(), options.clone()).unwrap();
        let log = dir.path().join("log");
        let mut rng = StdRng::seed_from_u64(seed);
        let mut model = new_model();
        let mut history = vec![(0, model.clone())];
        for n in 0..120 {
            step(&store, &mut model, &mut rng, n);
            history.push((fs::metadata(&log).unwrap().len(), model.clone()));
        }
        drop(store);
        let bytes = fs::read(&log).unwrap();
        for _ in 0..200 {
            let cut = rng.gen_range(0..=bytes.len());
            fs::write(&log, &bytes[..cut]).unwrap();
            let store = Store::open(dir.path(), options.clone()).unwrap();
            // An automatic flush adds a second entry that changes no data, so
            // a cut before it already has the step's result.
            let at = history.partition_point(|(len, _)| *len <= cut as u64) - 1;
            let same = |model: &Model| {
                store.branch_count() == model.len()
                    && model.iter().all(|(&id, branch)| {
                        store.scan(id, b"", usize::MAX).is_ok_and(|records| {
                            records.len() == branch.now.len()
                                && records.iter().all(|(k, v)| {
                                    branch.now.get(&k[..]).is_some_and(|b| **b == **v)
                                })
                        })
                    })
            };
            let after = history.get(at + 1);
            assert!(
                same(&history[at].1) || after.is_some_and(|(_, model)| same(model)),
                "seed {seed}, cut at {cut}"
            );
        }
    }
}

#[test]
fn dropping_branches_deletes_their_files() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), options()).unwrap();
    let files = || {
        fs::read_dir(dir.path())
            .unwrap()
            .filter(|f| {
                f.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|e| e == "table")
            })
            .count()
    };
    let fill = |id| {
        for i in 0..40 {
            store.put(id, format!("k{i}").as_bytes(), b"v").unwrap();
        }
    };
    fill(MAIN);
    let before = files();
    let child = store.create_branch(MAIN).unwrap();
    fill(child);
    let grandchild = store.create_branch(child).unwrap();
    let with_branches = files();
    assert!(with_branches > before);
    store.drop_branch(child).unwrap();
    assert_eq!(files(), with_branches, "the grandchild still needs them");
    assert_eq!(store.scan(grandchild, b"", 100).unwrap().len(), 40);
    store.drop_branch(grandchild).unwrap();
    assert_eq!(files(), before);
}

#[test]
fn concurrent_agents_keep_their_changes_apart() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), options()).unwrap();
    for i in 0..200 {
        store
            .put(MAIN, format!("shared{i:03}").as_bytes(), b"0")
            .unwrap();
    }
    std::thread::scope(|scope| {
        for agent in 0..8 {
            let store = &store;
            scope.spawn(move || {
                for round in 0..20 {
                    let id = store.create_branch(MAIN).unwrap();
                    let own = format!("agent{agent}-{round}");
                    store.put(id, own.as_bytes(), b"done").unwrap();
                    store.put(id, b"shared000", own.as_bytes()).unwrap();
                    assert_eq!(
                        &*store.get(id, b"shared000").unwrap().unwrap(),
                        own.as_bytes()
                    );
                    store.put(id, b"shared000", b"0").unwrap();
                    if round % 2 == 0 {
                        assert_eq!(store.merge(id).unwrap(), Merged::Done(1));
                    }
                    store.drop_branch(id).unwrap();
                }
            });
        }
    });
    assert_eq!(store.scan(MAIN, b"agent", 1000).unwrap().len(), 80 + 200);
    assert_eq!(&*store.get(MAIN, b"shared000").unwrap().unwrap(), b"0");
    assert_eq!(store.branch_count(), 1);
}
