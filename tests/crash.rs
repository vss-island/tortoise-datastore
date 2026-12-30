//! Kills a process that is writing at full speed and checks that every write it
//! confirmed is still there. This covers a crash of the server, not a power loss.
#![cfg(unix)]

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::ops::Bound;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use tortoise_datastore::{Edit, Expected, LsmEngine, Merged, OnConflict, Options, Update, Updated};

const DIR_VARIABLE: &str = "TORTOISE_CRASH_TEST_DIR";
const ROUND_VARIABLE: &str = "TORTOISE_CRASH_TEST_ROUND";
const ROUNDS: usize = 10;
const WRITERS: usize = 32;

/// Writes data files often enough for the short time that there is.
fn open(dir: impl AsRef<Path>) -> LsmEngine {
    let options = Options {
        max_recent_in_main: 1000,
        ..Options::default()
    };
    LsmEngine::open_with(dir.as_ref(), options).unwrap()
}

/// Not a test by itself: `confirmed_writes_survive_a_kill` runs it in a new process.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "runs as the child process of the crash test"]
async fn crash_test_writer() {
    let dir = std::env::var(DIR_VARIABLE).expect("started by the crash test");
    let round = std::env::var(ROUND_VARIABLE).unwrap();
    let engine = open(dir);
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let engine = engine.clone();
            let round = round.clone();
            tokio::spawn(async move {
                for i in 0..u64::MAX {
                    let key = format!("{}-{}-{}", round, writer, i);
                    engine
                        .put(key.clone().try_into().unwrap(), key.clone().into())
                        .await
                        .unwrap();
                    // One write call, so a kill cannot leave a mangled line behind.
                    let line = format!("confirmed {}\n", key);
                    std::io::stderr().write_all(line.as_bytes()).unwrap();
                }
            })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap();
    }
}

/// Runs the writer and returns what it confirmed. Kills it after `run_for`, but on a slow
/// machine not before it has confirmed `at_least` this many things, or the test proves little.
fn write_until_killed(
    writer: &str,
    dir: &Path,
    round: usize,
    run_for: Duration,
    at_least: usize,
) -> Vec<String> {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", writer, "--nocapture"])
        .env(DIR_VARIABLE, dir)
        .env(ROUND_VARIABLE, round.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut confirmed = Vec::new();
    let mut deadline = None;
    for line in BufReader::new(child.stderr.take().unwrap()).lines() {
        if let Some(key) = line.unwrap().strip_prefix("confirmed ") {
            confirmed.push(key.to_string());
            let deadline = *deadline.get_or_insert_with(|| Instant::now() + run_for);
            if Instant::now() >= deadline && confirmed.len() >= at_least {
                // SIGKILL. Keep reading, to collect what was confirmed before it.
                let _ = child.kill();
            }
        }
    }
    child.wait().unwrap();
    confirmed
}

async fn count_lost(engine: &LsmEngine, keys: impl IntoIterator<Item = &String>) -> usize {
    let mut lost = 0;
    for key in keys {
        if engine.get(key.clone()).await.unwrap().is_none() {
            lost += 1;
        }
    }
    lost
}

#[tokio::test]
async fn confirmed_writes_survive_a_kill() {
    let dir = tempfile::tempdir().unwrap();
    let mut confirmed = HashSet::new();
    for round in 0..ROUNDS {
        // Different lengths, so the kills land at different points.
        let run_for = Duration::from_millis(100 + 37 * round as u64);
        let keys = write_until_killed("crash_test_writer", dir.path(), round, run_for, 600);
        assert!(!keys.is_empty(), "round {} confirmed nothing", round);

        let engine = open(dir.path());
        assert_eq!(count_lost(&engine, &keys).await, 0, "round {}", round);
        confirmed.extend(keys);
    }
    // Later rounds merged data files, which must not lose earlier writes.
    let engine = open(dir.path());
    assert_eq!(count_lost(&engine, &confirmed).await, 0);
    // Enough to have crossed many flushes, or the test proves little.
    assert!(confirmed.len() > 5000, "only {} writes", confirmed.len());
    println!("{} confirmed writes, none lost", confirmed.len());
}

const KEYS_PER_BRANCH: usize = 5;

/// Small limits, so that kills also land in flushes, merges of files and log rewrites.
fn open_small(dir: impl AsRef<Path>) -> LsmEngine {
    let options = Options {
        max_recent_records: 50,
        max_recent_in_main: 50,
        max_recent_bytes: 1024 * 1024,
        max_log_growth: 20_000,
        max_open_files: 4,
        ..Options::default()
    };
    LsmEngine::open_with(dir.as_ref(), options).unwrap()
}

fn confirm(what: String) {
    let line = format!("confirmed {}\n", what);
    std::io::stderr().write_all(line.as_bytes()).unwrap();
}

/// Not a test by itself: `branches_survive_a_kill` runs it in a new process.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "runs as the child process of the crash test"]
async fn crash_test_brancher() {
    let dir = std::env::var(DIR_VARIABLE).expect("started by the crash test");
    let round = std::env::var(ROUND_VARIABLE).unwrap();
    let engine = open_small(dir);
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let main = engine.main();
            let round = round.clone();
            tokio::spawn(async move {
                for i in 0..u64::MAX {
                    let name = format!("{}-{}-{}", round, writer, i);
                    let branch = main.create_branch(name.parse().unwrap()).await.unwrap();
                    for k in 0..KEYS_PER_BRANCH {
                        let key = format!("{}/{}", name, k);
                        branch
                            .put(key.try_into().unwrap(), name.clone().into())
                            .await
                            .unwrap();
                    }
                    confirm(format!("written {}", name));
                    // One in ten stays, unmerged.
                    if i % 10 == 0 {
                        continue;
                    }
                    let merged = branch.merge(OnConflict::Fail).await.unwrap();
                    assert_eq!(merged, Merged::Done(KEYS_PER_BRANCH));
                    confirm(format!("merged {}", name));
                    branch.drop_branch().await.unwrap();
                    confirm(format!("dropped {}", name));
                }
            })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap();
    }
}

#[tokio::test]
async fn branches_survive_a_kill() {
    let dir = tempfile::tempdir().unwrap();
    let mut confirmed: Vec<(String, String)> = Vec::new();
    for round in 0..ROUNDS / 2 {
        let run_for = Duration::from_millis(100 + 37 * round as u64);
        let lines = write_until_killed("crash_test_brancher", dir.path(), round, run_for, 500);
        assert!(!lines.is_empty(), "round {} confirmed nothing", round);
        confirmed.extend(lines.iter().map(|line| {
            let (what, name) = line.split_once(' ').unwrap();
            (what.to_string(), name.to_string())
        }));

        let engine = open_small(dir.path());
        let merged = count_keys(&engine, "main").await;
        let branches: HashSet<String> = engine
            .branches()
            .into_iter()
            .map(|b| b.name.to_string())
            .collect();
        for (name, count) in &merged {
            assert_eq!(*count, KEYS_PER_BRANCH, "half of {} was merged", name);
        }
        for (what, name) in &confirmed {
            match what.as_str() {
                "merged" => assert!(merged.contains_key(name), "lost the merge of {}", name),
                "dropped" => assert!(!branches.contains(name), "{} is back", name),
                _ => assert!(
                    merged.contains_key(name)
                        || count_keys(&engine, name).await.get(name) == Some(&KEYS_PER_BRANCH),
                    "lost writes to {}",
                    name
                ),
            }
        }
    }
    let merged = confirmed.iter().filter(|(what, _)| what == "merged");
    let merged = merged.count();
    assert!(merged > 500, "only {} merges", merged);
    println!("{} confirmed merges, none lost", merged);
}

/// How many keys the branch has for each name in the first part of the key.
async fn count_keys(engine: &LsmEngine, branch: &str) -> HashMap<String, usize> {
    let records = engine
        .branch(branch.parse().unwrap())
        .scan(Bound::Unbounded, Bound::Unbounded, usize::MAX)
        .await
        .unwrap();
    let mut counts = HashMap::new();
    for record in records {
        let name = record.key.split('/').next().unwrap().to_string();
        assert_eq!(record.value, Some(name.as_str().into()));
        *counts.entry(name).or_default() += 1;
    }
    counts
}

/// Not a test by itself: `updates_survive_a_kill_whole` runs it in a new process.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "runs as the child process of the crash test"]
async fn crash_test_updater() {
    let dir = std::env::var(DIR_VARIABLE).expect("started by the crash test");
    let engine = open_small(dir);
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let main = engine.main();
            tokio::spawn(async move {
                let keys: Vec<_> = (0..KEYS_PER_BRANCH)
                    .map(|k| format!("{}/{}", writer, k))
                    .collect();
                // Goes on from where the last round was killed.
                let found = main.get(keys[0].clone()).await.unwrap();
                let mut expected = found
                    .as_ref()
                    .and_then(|record| record.version())
                    .map_or(Expected::Missing, Expected::Version);
                let last = found.map_or(0, |r| {
                    r.value.unwrap().as_text().unwrap().parse::<u64>().unwrap()
                });
                for i in last + 1.. {
                    let conditions = vec![(keys[0].clone(), expected)];
                    let changes = keys
                        .iter()
                        .map(|key| Edit::Set(key.parse().unwrap(), i.to_string().into()))
                        .collect();
                    let update = Update::new(conditions, changes).unwrap();
                    let updated = main.update(update).await.unwrap();
                    let Updated::Done { versions, .. } = updated else {
                        panic!("nobody else writes these keys: {:?}", updated);
                    };
                    confirm(format!("{} {}", writer, i));
                    expected = Expected::Version(versions[0].version.unwrap());
                }
            })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap();
    }
}

#[tokio::test]
async fn updates_survive_a_kill_whole() {
    let dir = tempfile::tempdir().unwrap();
    let mut confirmed: HashMap<String, u64> = HashMap::new();
    for round in 0..ROUNDS / 2 {
        let run_for = Duration::from_millis(100 + 37 * round as u64);
        let lines = write_until_killed("crash_test_updater", dir.path(), round, run_for, 100);
        assert!(!lines.is_empty(), "round {} confirmed nothing", round);
        for line in lines {
            let (writer, i) = line.split_once(' ').unwrap();
            let last = confirmed.entry(writer.to_string()).or_default();
            *last = (*last).max(i.parse().unwrap());
        }

        let main = open_small(dir.path()).main();
        for (writer, last) in &confirmed {
            let mut found = HashSet::new();
            for k in 0..KEYS_PER_BRANCH {
                let record = main.get(format!("{}/{}", writer, k)).await.unwrap();
                found.insert(
                    record
                        .unwrap()
                        .value
                        .unwrap()
                        .as_text()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap(),
                );
            }
            assert_eq!(found.len(), 1, "half of an update by {}", writer);
            assert!(found.iter().all(|i| i >= last), "lost one by {}", writer);
        }
    }
    let count: u64 = confirmed.values().sum();
    assert!(count > 200, "only {} updates", count);
    println!("{} confirmed updates, none lost or split", count);
}
