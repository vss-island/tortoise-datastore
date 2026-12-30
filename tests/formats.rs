//! Stores as earlier versions left them, which every later version has to read.
//!
//! Add one for each version that changes what is stored, and never change the ones that are
//! there. This writes six for the current version, to `tests/formats/NAME`, and to that with:
//!
//! - `-long-log`: The log has never been shortened, so it has all kinds of changes in it.
//! - `-emptied`: Everything was deleted, which leaves a data file without records.
//! - `-copy`: The store was a copy of another one.
//! - `-distances`: Sets of vectors that are not compared by cosine.
//! - `-indexes`: Stored indexes, one of them only in a branch.
//!
//! ```sh
//! TORTOISE_FORMAT=NAME cargo test --test formats -- --ignored
//! ```

use std::collections::BTreeMap;
use std::fs;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use serde_json::{json, Value};
use tortoise_datastore::{
    key_range, Attributes, Condition, Definition, Distance, Edit, Element, Follower, Indexed,
    LsmEngine, Nearest, OnConflict, Options, PageLimit, Part, SetName, Shape, Stage, Update,
    Vector, VectorSet,
};

fn folder() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/formats")
}

/// Small enough that a few hundred changes use everything that is stored.
fn options() -> Options {
    Options {
        max_recent_records: 50,
        max_recent_in_main: 50,
        max_recent_memory: 60_000,
        max_log_growth: 20_000,
        ..Options::default()
    }
}

/// Everything in each branch, with timestamps, and what each branch changed.
async fn contents(engine: &LsmEngine) -> Value {
    let mut branches = BTreeMap::new();
    for info in engine.branches() {
        let branch = engine.branch(info.name.clone());
        let all = branch.scan(Bound::Unbounded, Bound::Unbounded, usize::MAX);
        let records: Vec<_> = all
            .await
            .unwrap()
            .into_iter()
            .map(|r| json!([r.key, r.value, r.timestamp.to_string()]))
            .collect();
        let changes = branch.changes(Bound::Unbounded, usize::MAX).await.unwrap();
        let mut found = json!({ "parent": info.parent, "records": records, "changes": changes });
        if let Some(at) = info.expires_at {
            found["expires_at"] = json!(at);
        }
        branches.insert(info.name, found);
    }
    json!(branches)
}

fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to.join("sst")).unwrap();
    for file in [from.to_path_buf(), from.join("sst")]
        .iter()
        .flat_map(|dir| fs::read_dir(dir).unwrap())
    {
        let path = file.unwrap().path();
        if path.is_file() && !path.ends_with("LOCK") {
            fs::copy(&path, to.join(path.strip_prefix(from).unwrap())).unwrap();
        }
    }
}

#[tokio::test]
async fn reads_the_stores_of_earlier_versions() {
    let (mut stores, mut with_vectors, mut with_distances) = (0, 0, 0);
    let mut with_indexes = 0;
    for store in fs::read_dir(folder()).unwrap() {
        let store = store.unwrap().path();
        let expected = fs::read_to_string(store.join("expected.json")).unwrap();
        let expected: Value = serde_json::from_str(&expected).unwrap();
        let dir = tempfile::tempdir().unwrap();
        copy(&store, dir.path());

        let engine = LsmEngine::open_with(dir.path(), options()).unwrap();
        assert_eq!(contents(&engine).await, expected, "{}", store.display());
        with_vectors += usize::from(check_vectors(&engine));
        with_distances += usize::from(check_distances(&engine));
        with_indexes += usize::from(check_indexes(&engine));
        // Changes enough to write new files and a new log.
        for i in 0..400 {
            let key = format!("new{:03}", i);
            engine
                .put(key.clone().try_into().unwrap(), "x".repeat(50).into())
                .await
                .unwrap();
            engine.delete(key).await.unwrap();
        }
        assert_eq!(contents(&engine).await, expected, "{}", store.display());
        drop(engine);
        let engine = LsmEngine::open_with(dir.path(), options()).unwrap();
        assert_eq!(contents(&engine).await, expected, "{}", store.display());
        check_vectors(&engine);
        check_distances(&engine);
        check_indexes(&engine);
        stores += 1;
    }
    assert!(stores >= 25 && with_vectors >= 2 && with_distances >= 1);
    assert!(with_indexes >= 1);
}

#[tokio::test]
#[ignore = "writes stores for the current version"]
async fn write_stores() {
    let name = std::env::var("TORTOISE_FORMAT").expect("TORTOISE_FORMAT is the name");
    write(&folder().join(&name), options()).await;
    let long_log = Options {
        max_log_growth: 1 << 30,
        ..options()
    };
    write(&folder().join(format!("{}-long-log", name)), long_log).await;
    write_emptied(&folder().join(format!("{}-emptied", name))).await;
}

/// In a copy, several batches of the first store can be saved as one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes a store for the current version"]
async fn write_a_copy() {
    let name = std::env::var("TORTOISE_FORMAT").expect("TORTOISE_FORMAT is the name");
    let store = folder().join(format!("{}-copy", name));
    assert!(!store.exists(), "never change a store that is there");
    let long_log = Options {
        max_log_growth: 1 << 30,
        ..options()
    };
    let (from, dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let engine = LsmEngine::open_with(from.path(), options()).unwrap();
    let mut follower = Follower::open(dir.path(), long_log).unwrap();
    let mut feed = engine.feed(follower.reconnect(), 1 << 30).await.unwrap();
    follower.begin(feed.history()).unwrap();
    let branch = engine.main().create_branch("b".parse().unwrap()).await;
    let branch = branch.unwrap();
    for i in 0..230 {
        let branch = [engine.main(), branch.clone()][i % 2].clone();
        let key = format!("key{:03}", i % 150);
        let value = format!("value {i}").into();
        branch.put(key.try_into().unwrap(), value).await.unwrap();
    }
    while let Ok(part) = tokio::time::timeout(Duration::from_secs(1), feed.next()).await {
        tokio::task::block_in_place(|| match part.unwrap().unwrap() {
            Part::File(file) => follower.receive_file(file.stamp(), file.open().unwrap()),
            Part::State(lines) => follower.receive_state(&lines),
            Part::Complete(next_batch) => follower.complete(next_batch),
            Part::Batch(batch) => follower.apply(batch.number, batch.lines.clone(), || {}),
        })
        .unwrap();
    }
    follower.finish().unwrap();
    let expected = contents(&engine).await;
    assert_eq!(contents(follower.engine()).await, expected);
    drop(follower);
    let log = fs::read(dir.path().join("wal.log")).unwrap();
    assert!(String::from_utf8_lossy(&log).contains("{\"joined\":"));
    copy(dir.path(), &store);
    let expected = serde_json::to_string(&expected).unwrap();
    fs::write(store.join("expected.json"), expected + "\n").unwrap();
}

fn vector(i: usize) -> Vector {
    let angle = i as f32 * 0.03;
    Vector::new(vec![angle.cos(), angle.sin()]).unwrap()
}

/// 90 vectors in the second set with this name.
async fn put_vectors(branch: tortoise_datastore::Branch) {
    let name: SetName = "set".parse().unwrap();
    let shape = Shape {
        dimensions: 2,
        distance: Distance::Cosine,
    };
    let first = Definition::next(None, shape);
    let second = Definition {
        generation: 2,
        ..first
    };
    for definition in [first, first.dropped(), second] {
        let value = definition.to_value();
        branch.put(name.key(), value).await.unwrap();
        let Some(set) = VectorSet::new(name.clone(), definition) else {
            continue;
        };
        for i in 0..90 {
            let element = Element {
                vector: vector(i),
                attributes: Attributes::new(format!("{{\"i\":{i}}}")).unwrap(),
            };
            let key = set.key(&format!("element{i:03}")).unwrap();
            branch.put(key, element.to_value()).await.unwrap();
        }
    }
}

/// Returns false if the store is from before there were vectors.
fn check_vectors(engine: &LsmEngine) -> bool {
    let branch = engine.branch("vectors".parse().unwrap());
    let Ok(snapshot) = branch.snapshot() else {
        return false;
    };
    let stop = AtomicBool::new(false);
    let set = snapshot.vector_set("set".parse().unwrap()).unwrap();
    let set = set.expect("the branch has the set");
    assert_eq!(snapshot.count_vectors(&set, &stop).unwrap(), 90);
    let query = Nearest {
        vector: vector(40),
        count: 1,
        min_score: None,
        filter: Some(".i < 100".parse().unwrap()),
        with_attributes: true,
    };
    let hits = snapshot.nearest(&set, &query, &stop).unwrap();
    assert_eq!(hits[0].element, "element040");
    true
}

const DISTANCES: [Distance; 2] = [Distance::Dot, Distance::Euclidean];

fn set_with(distance: Distance) -> VectorSet {
    let shape = Shape {
        dimensions: 2,
        distance,
    };
    let name = distance.to_string().parse().unwrap();
    VectorSet::new(name, Definition::next(None, shape)).unwrap()
}

#[tokio::test]
#[ignore = "writes a store for the current version"]
async fn write_distances() {
    let name = std::env::var("TORTOISE_FORMAT").expect("TORTOISE_FORMAT is the name");
    let store = folder().join(format!("{}-distances", name));
    assert!(!store.exists(), "never change a store that is there");
    let dir = tempfile::tempdir().unwrap();
    let engine = LsmEngine::open_with(dir.path(), options()).unwrap();
    let main = engine.main();
    let branch = main.create_branch("distances".parse().unwrap()).await;
    let branch = branch.unwrap();
    for set in DISTANCES.map(set_with) {
        let definition = Definition::next(None, set.shape);
        let value = definition.to_value();
        branch.put(set.name.key(), value).await.unwrap();
        for i in 0..90 {
            let numbers = vector(i).numbers().iter().map(|n| n * i as f32).collect();
            let element = Element {
                vector: Vector::new(numbers).unwrap(),
                attributes: Attributes::default(),
            };
            let key = set.key(&format!("element{i:03}")).unwrap();
            branch.put(key, element.to_value()).await.unwrap();
        }
    }
    assert!(check_distances(&engine));
    let expected = contents(&engine).await;
    drop((engine, main, branch));
    copy(dir.path(), &store);
    let expected = serde_json::to_string(&expected).unwrap();
    fs::write(store.join("expected.json"), expected + "\n").unwrap();
}

/// Returns false if the store is from before there were such sets.
fn check_distances(engine: &LsmEngine) -> bool {
    let branch = engine.branch("distances".parse().unwrap());
    let Ok(snapshot) = branch.snapshot() else {
        return false;
    };
    let stop = AtomicBool::new(false);
    for (distance, score) in DISTANCES.into_iter().zip([40.0 * 40.0, 0.0]) {
        let name = distance.to_string().parse().unwrap();
        let set = snapshot.vector_set(name).unwrap().unwrap();
        assert_eq!(set, set_with(distance));
        let numbers = vector(40).numbers().iter().map(|n| n * 40.0).collect();
        let query = Nearest {
            vector: Vector::new(numbers).unwrap(),
            count: 90,
            min_score: None,
            filter: None,
            with_attributes: true,
        };
        let hits = snapshot.nearest(&set, &query, &stop).unwrap();
        assert_eq!(hits.len(), 90);
        let hit = hits.iter().find(|hit| hit.element == "element040").unwrap();
        assert!((hit.score - score).abs() < 1e-3, "{hit:?}");
    }
    true
}

#[tokio::test]
#[ignore = "writes a store for the current version"]
async fn write_indexes() {
    let name = std::env::var("TORTOISE_FORMAT").expect("TORTOISE_FORMAT is the name");
    let store = folder().join(format!("{}-indexes", name));
    assert!(!store.exists(), "never change a store that is there");
    let dir = tempfile::tempdir().unwrap();
    let engine = LsmEngine::open_with(dir.path(), options()).unwrap();
    let main = engine.main();
    let indexed = |field: &str, prefix: &str| Indexed::new(field.into(), prefix.into()).unwrap();
    let mut branch = None;
    for i in 0..120 {
        if i == 40 {
            main.create_index(indexed("tags", "")).await.unwrap();
        }
        if i == 60 {
            let created = main.create_branch("indexes".parse().unwrap()).await;
            let created = created.unwrap();
            created.create_index(indexed("size", "k1")).await.unwrap();
            branch = Some(created);
        }
        let tags: Vec<String> = match i {
            // More than an index keeps apart.
            90 => (0..200).map(|tag| tag.to_string()).collect(),
            _ => vec!["all".to_string(), (i % 7).to_string()],
        };
        let value = json!({ "tags": tags, "size": i % 5 }).to_string();
        let to = branch.as_ref().filter(|_| i % 2 == 0).unwrap_or(&main);
        let key = format!("k{:03}", i * 37 % 200);
        to.put(key.parse().unwrap(), value.into()).await.unwrap();
    }
    assert!(check_indexes(&engine));
    let expected = contents(&engine).await;
    drop((engine, main, branch));
    copy(dir.path(), &store);
    let expected = serde_json::to_string(&expected).unwrap();
    fs::write(store.join("expected.json"), expected + "\n").unwrap();
}

/// Returns false if the store is from before there were stored indexes.
fn check_indexes(engine: &LsmEngine) -> bool {
    let Ok(snapshot) = engine.branch("indexes".parse().unwrap()).snapshot() else {
        return false;
    };
    let stop = AtomicBool::new(false);
    for (snapshot, count) in [(engine.main().snapshot().unwrap(), 1), (snapshot, 2)] {
        assert_eq!(snapshot.indexes().len(), count);
        for index in snapshot.indexes() {
            assert_eq!(index.stage, Stage::Ready);
            let (field, prefix) = (index.of.field(), index.of.prefix());
            let range = match prefix {
                "" => (Bound::Included("\u{1}".to_string()), Bound::Unbounded),
                _ => key_range(Some(prefix.to_string()), None, None),
            };
            let (start, end) = range;
            let all = snapshot.scan_page(start.clone(), end.clone(), PageLimit::MAX);
            let all = all.unwrap().items;
            for text in ["all", "0", "3", "199", "none"] {
                let condition = Condition {
                    field: field.into(),
                    text: text.into(),
                };
                let (start, end) = (start.clone(), end.clone());
                let found = snapshot.scan_matches(start, end, &condition, PageLimit::MAX, &stop);
                let expected = all.iter().filter(|record| condition.holds(record)).cloned();
                assert_eq!(found.unwrap().items, expected.collect::<Vec<_>>(), "{text}");
            }
        }
    }
    true
}

async fn write_emptied(store: &Path) {
    assert!(!store.exists(), "never change a store that is there");
    let dir = tempfile::tempdir().unwrap();
    let options = Options {
        // Else the first file has fewer records, and the last deletes stay in the log.
        max_recent_memory: 1 << 30,
        ..options()
    };
    let engine = LsmEngine::open_with(dir.path(), options).unwrap();
    for i in 0..51 {
        let value = "v".repeat(1000).into();
        engine
            .put(format!("key{:03}", i).try_into().unwrap(), value)
            .await
            .unwrap();
    }
    for i in 0..51 {
        engine.delete(format!("key{:03}", i)).await.unwrap();
    }
    // The files are written and merged in the background, until only an empty one is left.
    let is_emptied = || {
        let files = fs::read_dir(dir.path().join("sst")).unwrap();
        let sizes = files.map(|file| file.unwrap().metadata().unwrap().len());
        sizes.sum::<u64>() < 1000
    };
    while !is_emptied() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let expected = contents(&engine).await;
    drop(engine);
    copy(dir.path(), store);
    let expected = serde_json::to_string(&expected).unwrap();
    fs::write(store.join("expected.json"), expected + "\n").unwrap();
}

async fn write(store: &Path, options: Options) {
    assert!(!store.exists(), "never change a store that is there");
    let dir = tempfile::tempdir().unwrap();
    let engine = LsmEngine::open_with(dir.path(), options).unwrap();
    let main = engine.main();
    let put = |branch: tortoise_datastore::Branch, value: &'static str, keys: Vec<usize>| async move {
        for i in keys {
            let value = format!("{} \"{}\" \u{e9}\n", value, i);
            branch
                .put(format!("key{:03}", i).try_into().unwrap(), value.into())
                .await
                .unwrap();
        }
    };
    put(main.clone(), "first", (0..300).collect()).await;
    let merged = main.create_branch("merged".parse().unwrap()).await.unwrap();
    put(merged.clone(), "merged", (0..300).step_by(3).collect()).await;
    let nested = merged
        .create_branch("nested".parse().unwrap())
        .await
        .unwrap();
    for i in (0..300).step_by(7) {
        nested.delete(format!("key{:03}", i)).await.unwrap();
    }
    put(main.clone(), "second", (0..300).step_by(5).collect()).await;
    merged.merge(OnConflict::UseBranch).await.unwrap();
    let dropped = main
        .create_branch("dropped".parse().unwrap())
        .await
        .unwrap();
    put(dropped.clone(), "dropped", (0..80).collect()).await;
    dropped.drop_branch().await.unwrap();
    // Not text. Enough of them to be in a data file, a large branch and the log.
    let mixed = main.create_branch("mixed".parse().unwrap()).await.unwrap();
    for i in 0..130u8 {
        let value = [&[i, 0xff, b'\t', b'\n', 0], "\u{e9}".as_bytes()].concat();
        let key = format!("bytes{:03}", i);
        mixed
            .put(key.clone().try_into().unwrap(), value.into())
            .await
            .unwrap();
        if i % 10 == 0 {
            main.put(key.try_into().unwrap(), vec![i, 0xfe].into())
                .await
                .unwrap();
        }
    }
    let vectors = main.create_branch("vectors".parse().unwrap()).await;
    put_vectors(vectors.unwrap()).await;
    // The last changes are only in the log.
    put(main.clone(), "last", (100..110).collect()).await;
    main.delete("key001".into()).await.unwrap();
    put(nested, "last", (200..210).collect()).await;

    let refreshed = main
        .create_branch("refreshed".parse().unwrap())
        .await
        .unwrap();
    // The branch doesn't have these, though they are among the recent records it came from.
    put(main.clone(), "later", (300..310).collect()).await;
    put(refreshed.clone(), "own", (0..60).step_by(4).collect()).await;
    let unrefreshed = main
        .create_branch("unrefreshed".parse().unwrap())
        .await
        .unwrap();
    put(main.clone(), "later", (310..320).collect()).await;
    refreshed.refresh(OnConflict::Fail).await.unwrap();
    put(refreshed.clone(), "after", (20..30).collect()).await;
    let changes = vec![
        Edit::Set("both".parse().unwrap(), "one".into()),
        Edit::Delete("key002".into()),
    ];
    let update = Update::new(Vec::new(), changes).unwrap();
    main.update(update).await.unwrap();
    // Each keeps what it started with, until that takes up too much memory together.
    for i in 0..30 {
        put(main.clone(), "between", (i * 9..i * 9 + 9).collect()).await;
        let name = format!("kept{:02}", i).parse().unwrap();
        let kept = main.create_branch(name).await.unwrap();
        put(kept, "kept", (i..i + 3).collect()).await;
    }
    // Not for a long time, so that the store stays the same.
    for (name, at) in [("expiring", Some(4_000_000_000)), ("lasting", None)] {
        let name = name.parse().unwrap();
        let branch = main.create_branch_until(name, Some(3_900_000_000)).await;
        branch.unwrap().expire(at).await.unwrap();
    }
    // More than fits into one part of the saved state.
    for round in ["a", "b", "c"] {
        for i in 0..6 {
            let value = round.repeat(50_000);
            main.put(format!("large{}", i).try_into().unwrap(), value.into())
                .await
                .unwrap();
        }
    }

    let expected = contents(&engine).await;
    drop((engine, main, merged, dropped, refreshed, unrefreshed));
    copy(dir.path(), store);
    let expected = serde_json::to_string(&expected).unwrap();
    fs::write(store.join("expected.json"), expected + "\n").unwrap();
}
