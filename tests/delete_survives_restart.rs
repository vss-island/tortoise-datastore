use std::fs::{self, File};
use std::ops::Bound;
use tortoise_datastore::LsmEngine;

// The engine finds its data files relative to the working directory, which the whole process
// shares, so this test has a file to itself.
#[actix_web::test]
async fn deletes_hold_across_flush_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("sst")).unwrap();
    File::create(dir.path().join("wal.log")).unwrap();
    std::env::set_current_dir(dir.path()).unwrap();

    let key = |i: usize| format!("k{:04}", i);
    let engine = LsmEngine::open(dir.path()).unwrap();
    for i in 0..1500 {
        engine.put(key(i), "v".into()).await.unwrap();
        // Holds for every write, including the one that triggers the flush.
        assert!(engine.get(key(i)).await.unwrap().is_some());
    }
    assert!(dir.path().join("sst/1.log").exists());

    // These values are in a data file, and their delete markers are only in the log.
    for i in 0..10 {
        assert!(engine.delete(key(i)).await.unwrap());
    }
    check(&engine, 10).await;
    drop(engine);
    let engine = LsmEngine::open(dir.path()).unwrap();
    check(&engine, 10).await;

    // Push the delete markers into a data file of their own.
    for i in 1500..3000 {
        engine.put(key(i), "v".into()).await.unwrap();
    }
    assert!(dir.path().join("sst/2.log").exists());
    drop(engine);
    let engine = LsmEngine::open(dir.path()).unwrap();
    check(&engine, 10).await;
}

async fn check(engine: &LsmEngine, deleted: usize) {
    assert!(engine.get("k0000".into()).await.unwrap().is_none());
    let records = engine
        .scan(Bound::Unbounded, Bound::Excluded("k1500".into()), 5000)
        .await
        .unwrap();
    assert_eq!(records.len(), 1500 - deleted);
    assert_eq!(records[0].key, format!("k{:04}", deleted));
    assert!(records.windows(2).all(|pair| pair[0].key < pair[1].key));
}
