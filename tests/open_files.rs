//! A test of its own, because the limit it sets holds for the whole process.
#![cfg(unix)]

use tortoise_datastore::{BranchName, LsmEngine, Options};

fn name(number: usize) -> BranchName {
    format!("b{number}").parse().unwrap()
}

#[tokio::test]
async fn works_with_more_branches_than_open_files() {
    // SAFETY: the calls only access `limit`, which is valid throughout.
    unsafe {
        let mut limit = std::mem::zeroed();
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit), 0);
        limit.rlim_cur = 100;
        assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &limit), 0);
    }
    let options = Options {
        max_recent_records: 5,
        ..Options::default()
    };
    let dir = tempfile::tempdir().unwrap();
    let engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
    for b in 0..200 {
        let branch = engine.main().create_branch(name(b)).await.unwrap();
        for k in 0..12 {
            branch
                .put(format!("k{k}").try_into().unwrap(), format!("{b}").into())
                .await
                .unwrap();
        }
    }
    drop(engine);
    assert!(std::fs::read_dir(dir.path().join("sst")).unwrap().count() > 200);

    let engine = LsmEngine::open_with(dir.path(), options).unwrap();
    for b in 0..200 {
        for k in 0..12 {
            let found = engine.branch(name(b)).get(format!("k{k}")).await;
            assert_eq!(found.unwrap().unwrap().value, Some(b.to_string().into()));
        }
    }
}
