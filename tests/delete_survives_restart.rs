use std::ops::Bound;
use tortoise_datastore::{LsmEngine, Options};

#[actix_web::test]
async fn deletes_hold_across_flush_and_restart() {
    let dir = tempfile::tempdir().unwrap();

    let options = Options {
        max_recent_in_main: 1000,
        ..Options::default()
    };
    let key = |i: usize| format!("k{:04}", i);
    let engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
    for i in 0..1500 {
        engine
            .put(key(i).try_into().unwrap(), "v".into())
            .await
            .unwrap();
        // Holds for every write, including the one that triggers the flush.
        assert!(engine.get(key(i)).await.unwrap().is_some());
    }
    assert!(dir.path().join("sst/1.sst").exists());

    // These values are in a data file, and their delete markers are only in the log.
    for i in 0..10 {
        assert!(engine.delete(key(i)).await.unwrap());
    }
    check(&engine, 10).await;
    drop(engine);
    let engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
    check(&engine, 10).await;

    // Push the delete markers into a data file of their own.
    for i in 1500..3000 {
        engine
            .put(key(i).try_into().unwrap(), "v".into())
            .await
            .unwrap();
    }
    assert!(dir.path().join("sst/2.sst").exists());
    drop(engine);
    let engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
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

#[actix_web::test]
async fn an_unsorted_log_with_overwrites_and_deletes_is_restored() {
    let dir = tempfile::tempdir().unwrap();
    let engine = LsmEngine::open(dir.path()).unwrap();
    for (key, value) in [("c", "1"), ("a", "1"), ("b", "1"), ("c", "2")] {
        engine
            .put(key.parse().unwrap(), value.into())
            .await
            .unwrap();
    }
    engine.delete("a".into()).await.unwrap();
    engine.delete("b".into()).await.unwrap();
    engine.put("b".parse().unwrap(), "2".into()).await.unwrap();
    drop(engine);

    let engine = LsmEngine::open(dir.path()).unwrap();
    let records = engine
        .scan(Bound::Unbounded, Bound::Unbounded, 10)
        .await
        .unwrap();
    let found: Vec<_> = records
        .iter()
        .map(|r| (r.key.as_str(), r.value.as_ref().unwrap().as_text().unwrap()))
        .collect();
    assert_eq!(found, [("b", "2"), ("c", "2")]);
    // Already deleted before the restart.
    assert!(!engine.delete("a".into()).await.unwrap());
}
