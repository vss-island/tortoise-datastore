//! Whatever is done to a store, nothing of it stays behind: no open files, threads or memory.
//! This has a process of its own, because it counts what the whole process has.
#![cfg(target_os = "linux")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

use tortoise_datastore::{LsmEngine, OnConflict, Options};

mod client;

struct Counting;

static ALLOCATED: AtomicIsize = AtomicIsize::new(0);

// SAFETY: this only counts, and leaves all the work to the allocator of the system.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.fetch_add(layout.size() as isize, SeqCst);
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        ALLOCATED.fetch_sub(layout.size() as isize, SeqCst);
        System.dealloc(at, layout)
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

#[derive(Debug, Clone, Copy, PartialEq)]
struct Usage {
    files: usize,
    threads: usize,
    memory: isize,
}

fn usage() -> Usage {
    let count = |path| std::fs::read_dir(path).unwrap().count();
    Usage {
        files: count("/proc/self/fd"),
        threads: count("/proc/self/task"),
        memory: ALLOCATED.load(SeqCst),
    }
}

/// Waits until no more is in use than `before`, because threads and connections end by
/// themselves.
async fn assert_back_to(before: Usage, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let now = usage();
        if now.files <= before.files
            && now.threads <= before.threads
            && now.memory <= before.memory + 200_000
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: {before:?} became {now:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn options() -> Options {
    Options {
        max_recent_records: 50,
        max_recent_in_main: 50,
        max_log_growth: 20_000,
        max_quick_merge: 20,
        ..Options::default()
    }
}

/// Uses everything that opens files, starts threads or keeps a state.
async fn use_store(dir: &std::path::Path, round: usize) {
    let engine = LsmEngine::open_with(dir, options()).unwrap();
    let main = engine.main();
    for b in 0..5 {
        let branch = main
            .create_branch(format!("b{b}").parse().unwrap())
            .await
            .unwrap();
        for i in 0..60 {
            let value = vec![b'v'; 200];
            branch
                .put(format!("{b}/{i}").parse().unwrap(), value.into())
                .await
                .unwrap();
        }
        branch.merge(OnConflict::Fail).await.unwrap();
        main.delete(format!("{b}/0")).await.unwrap();
        branch.refresh(OnConflict::Fail).await.unwrap();
        branch.drop_branch().await.unwrap();
    }
    let to = dir.join(format!("backup{round}"));
    engine.backup(&to).await.unwrap();
    assert!(engine.backup(&to).await.is_err());
    std::fs::remove_dir_all(&to).unwrap();
    assert!(LsmEngine::open(dir).is_err(), "it is open already");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_stays_behind() {
    let dir = tempfile::tempdir().unwrap();
    // The first rounds start threads for blocking work and set up what is only made once.
    let broken = tempfile::tempdir().unwrap();
    std::fs::write(broken.path().join("wal.log"), "nonsense\n").unwrap();
    let mut before = None;
    for round in 0..14 {
        use_store(dir.path(), round).await;
        for _ in 0..10 {
            assert!(LsmEngine::open(broken.path()).is_err());
        }
        if round == 3 {
            before = Some(usage());
        }
    }
    assert_back_to(before.unwrap(), "opening and using a store").await;

    // While a store is open, what branches and connections took up is free again as well.
    let server = client::Server::start(None).await;
    let mut before = None;
    for round in 0..12 {
        let mut clients = Vec::new();
        for i in 0..50 {
            let mut client = server.connect().await;
            client.expect(&["MULTI"], "OK").await;
            let value = "v".repeat(5000);
            client.expect(&["SET", "k", &value], "QUEUED").await;
            if i % 2 == 0 {
                client.expect(&["EXEC"], "[OK]").await;
            }
            clients.push(client);
        }
        drop(clients);
        let main = server.engine.main();
        for b in 0..50 {
            let name = format!("r{round}-{b}").parse().unwrap();
            let branch = main.create_branch(name).await.unwrap();
            branch
                .put("own".parse().unwrap(), vec![b'v'; 5000].into())
                .await
                .unwrap();
            branch.drop_branch().await.unwrap();
        }
        if round == 3 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            before = Some(usage());
        }
    }
    assert_back_to(before.unwrap(), "connections and branches").await;
}
