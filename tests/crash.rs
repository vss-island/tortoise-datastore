//! Kills a process that is writing at full speed and checks that every write it
//! confirmed is still there. This covers a crash of the server, not a power loss.
#![cfg(unix)]

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use tortoise_datastore::LsmEngine;

const DIR_VARIABLE: &str = "TORTOISE_CRASH_TEST_DIR";
const ROUND_VARIABLE: &str = "TORTOISE_CRASH_TEST_ROUND";
const ROUNDS: usize = 10;
const WRITERS: usize = 32;

/// Not a test by itself: `confirmed_writes_survive_a_kill` runs it in a new process.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "runs as the child process of the crash test"]
async fn crash_test_writer() {
    let dir = std::env::var(DIR_VARIABLE).expect("started by the crash test");
    let round = std::env::var(ROUND_VARIABLE).unwrap();
    let engine = LsmEngine::open(dir).unwrap();
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let engine = engine.clone();
            let round = round.clone();
            tokio::spawn(async move {
                for i in 0.. {
                    let key = format!("{}-{}-{}", round, writer, i);
                    engine.set(key.clone(), key.clone(), 1).await.unwrap();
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

/// Runs the writer, kills it after `run_for`, and returns the keys it confirmed.
fn write_until_killed(dir: &Path, round: usize, run_for: Duration) -> Vec<String> {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "crash_test_writer", "--nocapture"])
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
            if Instant::now() >= deadline {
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
        let keys = write_until_killed(dir.path(), round, run_for);
        assert!(!keys.is_empty(), "round {} confirmed nothing", round);

        let engine = LsmEngine::open(dir.path()).unwrap();
        assert_eq!(count_lost(&engine, &keys).await, 0, "round {}", round);
        confirmed.extend(keys);
    }
    // Later rounds merged data files, which must not lose earlier writes.
    let engine = LsmEngine::open(dir.path()).unwrap();
    assert_eq!(count_lost(&engine, &confirmed).await, 0);
    // Enough to have crossed many flushes, or the test proves little.
    assert!(confirmed.len() > 5000, "only {} writes", confirmed.len());
    println!("{} confirmed writes, none lost", confirmed.len());
}
