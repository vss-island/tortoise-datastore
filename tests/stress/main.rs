//! Drives the real server with many clients at once, kills it again and again, and compares
//! every answer with a simple model of what it should be.
//!
//! `cargo test` runs it for a few seconds. For a long run, which is what finds rare bugs:
//!
//! ```sh
//! TORTOISE_STRESS_SECONDS=3600 cargo test --release --test stress -- --nocapture
//! ```
//!
//! Other settings, with their defaults:
//!
//! - `TORTOISE_STRESS_WORKERS=8`: clients, each with its own branches and its own keys in main.
//! - `TORTOISE_STRESS_BRANCHES=20`: the most branches of each worker.
//! - `TORTOISE_STRESS_KEYS=2000`: the most keys of each worker in each branch.
//! - `TORTOISE_STRESS_KILL_EVERY=3`: average seconds between two kills or stops.
//! - `TORTOISE_STRESS_RACES=4`: how many of 1,000 steps are several requests at once, 500 at most.
//! - `TORTOISE_STRESS_SEED`: repeats the choices of an earlier run, though not its timing.
//! - `TORTOISE_STRESS_DIR`: folder for the data, by default the one for temporary files.
//!
//! What it checks:
//!
//! - Workers read, write, scan, branch, merge and drop. Each answer has to be the exact one.
//! - The same for sets of vectors, which they also search by similarity, with each kind of
//!   distance, and by words.
//! - They ask which keys have changed. None may be missing, also if a client waits for it.
//! - Now and then a worker sends several at once: a large merge, and changes to both branches.
//!   Some order of them has to explain all answers and what is there afterwards.
//! - They also move amounts between shared accounts, which shows lost and half-made updates.
//! - After each kill or stop, every branch has to hold everything that was confirmed, and all
//!   or nothing of the one request that each worker was waiting for.
//! - Each backup is started as a server of its own. It has to show one single moment. Some are
//!   kept for a while, and later ones that share files with them must not change them.
//!
//! - A second server is a live copy of the first. Now and then a backup of it is checked in the
//!   same way: it may be late, but never out of order. It is killed too, its connection is cut,
//!   and it takes over: with everything if the first server was stopped, and with one single
//!   moment shortly before the end if that was killed.
//!
//! It kills the server, not the machine, so it doesn't show what a power loss does. When it
//! finds something it says so, and keeps the data folder as it was at that moment.
#![cfg(unix)]

mod api;
mod check;
mod live_copy;
mod model;
mod race;
mod resp;
mod server;
mod vectors;
mod worker;

use std::collections::BTreeMap;
use std::fs;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rand::{rngs::StdRng, Rng, SeedableRng};

use api::{Answer, Ask};
use check::{first_accounts, matching, Problem};
use live_copy::LiveCopy;
use model::{Model, MAIN};
use resp::Client;
use server::Server;
use worker::{common_moment, moment, History, Moment, Worker};

#[derive(Debug, Clone)]
pub struct Config {
    pub seconds: u64,
    pub workers: usize,
    pub branches: usize,
    pub keys: usize,
    pub kill_every: u64,
    pub races: u32,
    pub seed: u64,
}

fn setting(name: &str, default: u64) -> u64 {
    let name = format!("TORTOISE_STRESS_{name}");
    match std::env::var(&name) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be a whole number")),
        Err(_) => default,
    }
}

impl Config {
    fn load() -> Config {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        Config {
            seconds: setting("SECONDS", 12),
            workers: setting("WORKERS", 8).clamp(1, 100) as usize,
            branches: setting("BRANCHES", 20).max(1) as usize,
            keys: setting("KEYS", 2000).max(1) as usize,
            kill_every: setting("KILL_EVERY", 3).max(1),
            // The other steps make the branches that they need.
            races: setting("RACES", 4).min(500) as u32,
            seed: setting("SEED", now.as_secs()),
        }
    }
}

#[derive(Default)]
struct Slowest {
    read: Duration,
    write: Duration,
    check: Duration,
    start: Duration,
}

/// What the workers and the threads that kill and back up know in common.
pub struct Shared {
    pub config: Config,
    /// Counts the servers so far, with the address of the current one.
    current: Mutex<(u64, String)>,
    started: Condvar,
    pub finished: AtomicBool,
    failure: Mutex<Option<String>>,
    /// While there are any, workers keep all of their states.
    pub watchers: AtomicU64,
    /// The most transfers that anyone has seen, and the first server that this is about.
    transfers: Mutex<(u64, u64)>,
    /// For each worker, the moments that the store may have gone back to, when the copy took
    /// over without the last changes. `None` while a worker still has to find out.
    reports: Mutex<Vec<Option<Vec<Moment>>>>,
    copy_checks: AtomicU64,
    takeovers: AtomicU64,
    pub merges: AtomicU64,
    /// Large merges with other requests at the same time.
    pub races: AtomicU64,
    /// Changes that a listener has heard of.
    pub heard: AtomicU64,
    /// Clients that waited for a change.
    pub waits: AtomicU64,
    requests: AtomicU64,
    checks: AtomicU64,
    backups: AtomicU64,
    slowest: Mutex<Slowest>,
}

impl Shared {
    /// Reports the first thing that is wrong, and ends the test.
    pub fn fail(&self, reason: String) {
        self.failure.lock().unwrap().get_or_insert(reason);
        self.finished.store(true, SeqCst);
        self.started.notify_all();
    }

    fn failed(&self) -> bool {
        self.failure.lock().unwrap().is_some()
    }

    fn announce(&self, address: &str) {
        let mut current = self.current.lock().unwrap();
        *current = (current.0 + 1, address.to_string());
        self.started.notify_all();
    }

    pub fn wait_for_server(&self, after: u64) -> Result<(u64, String), String> {
        let current = self.current.lock().unwrap();
        // Also covers a request that failed although nobody killed the server.
        let (current, timeout) = self
            .started
            .wait_timeout_while(current, Duration::from_secs(120), |(number, _)| {
                *number <= after && !self.failed()
            })
            .unwrap();
        if self.failed() {
            return Err("ended because of another failure".to_string());
        }
        if timeout.timed_out() {
            return Err("lost the connection, but the server is still running".to_string());
        }
        Ok(current.clone())
    }

    pub fn is_watched(&self) -> bool {
        self.watchers.load(SeqCst) > 0
    }

    pub fn transfers(&self) -> u64 {
        self.transfers.lock().unwrap().1
    }

    pub fn saw_transfers(&self, total: u64, generation: u64) {
        let mut transfers = self.transfers.lock().unwrap();
        if generation >= transfers.0 {
            transfers.1 = transfers.1.max(total);
        }
    }

    /// Call before announcing a server that may lack the last changes.
    fn go_back(&self, transfers: u64) {
        let next = self.current.lock().unwrap().0 + 1;
        *self.transfers.lock().unwrap() = (next, transfers);
        self.reports.lock().unwrap().fill(None);
    }

    pub fn wants_report(&self, worker: usize) -> bool {
        self.reports.lock().unwrap()[worker].is_none()
    }

    pub fn report(&self, worker: usize, moments: Vec<Moment>) {
        self.reports.lock().unwrap()[worker] = Some(moments);
    }

    fn wait_for_reports(&self) -> Result<Vec<Vec<Moment>>, String> {
        let started = Instant::now();
        loop {
            let reports: Option<Vec<_>> = self.reports.lock().unwrap().iter().cloned().collect();
            match reports {
                Some(reports) => return Ok(reports),
                None if self.failed() => {
                    return Err("ended because of another failure".to_string());
                }
                None if started.elapsed() > Duration::from_secs(120) => {
                    return Err("a worker did not notice the new server".to_string());
                }
                None => thread::sleep(Duration::from_millis(5)),
            }
        }
    }

    /// How many requests were answered so far.
    pub fn requests(&self) -> u64 {
        self.requests.load(SeqCst)
    }

    pub fn answered(&self, took: Duration, is_write: bool) {
        self.requests.fetch_add(1, SeqCst);
        let mut slowest = self.slowest.lock().unwrap();
        let slowest = match is_write {
            true => &mut slowest.write,
            false => &mut slowest.read,
        };
        *slowest = took.max(*slowest);
    }

    pub fn checked(&self, took: Duration) {
        self.checks.fetch_add(1, SeqCst);
        let mut slowest = self.slowest.lock().unwrap();
        slowest.check = took.max(slowest.check);
    }
}

/// Counts from servers that have ended.
#[derive(Default)]
pub struct Totals {
    kills: u64,
    stops: u64,
    interrupted_starts: u64,
    file_merges: f64,
    log_rewrites: f64,
    memory: u64,
    warnings: Vec<String>,
}

impl Totals {
    /// Call before the server ends.
    fn add(&mut self, server: &Server) -> Result<(), String> {
        let metrics = server.metrics()?;
        // Those that are missing count as 0.
        let metric = |name: &str| -> f64 {
            let mut lines = metrics.lines();
            lines
                .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
                .unwrap_or(0.0)
        };
        self.file_merges += metric("tortoise_data_file_merges_total");
        self.log_rewrites += metric("tortoise_log_rewrite_seconds_count");
        self.memory = self.memory.max(server.memory());
        for name in ["log_write", "data_file"] {
            let name = format!("tortoise_{name}_failures_total");
            let count = metric(&name);
            if count > 0.0 {
                return Err(format!("{name} is {count}"));
            }
        }
        Ok(())
    }

    /// Call after it has ended, when it can't log any more.
    fn add_log(&mut self, server: &Server) -> Result<(), String> {
        self.add_problems(&server.problems)
    }

    fn add_problems(&mut self, problems: &Mutex<Vec<String>>) -> Result<(), String> {
        let problems = std::mem::take(&mut *problems.lock().unwrap());
        match problems.iter().find(|line| line.contains(" ERROR ")) {
            Some(error) => Err(format!("the server logged: {error}")),
            None => {
                self.warnings.extend(problems);
                Ok(())
            }
        }
    }
}

fn disk_use(dir: &Path) -> u64 {
    let entries = fs::read_dir(dir).into_iter().flatten().flatten();
    entries
        .map(|entry| match entry.metadata() {
            Ok(meta) if meta.is_dir() => disk_use(&entry.path()),
            Ok(meta) => meta.len(),
            // Deleted in the meantime.
            Err(_) => 0,
        })
        .sum()
}

/// Kills, stops and restarts the server until the time is over, and leaves the last one running.
/// Sometimes the copy takes over instead, and then the data is in another folder.
fn control(
    shared: &Shared,
    data: &mut PathBuf,
    backups: &PathBuf,
    server: &mut Server,
    copy: &Mutex<LiveCopy>,
    totals: &mut Totals,
) -> Result<(), String> {
    let config = &shared.config;
    let mut rng = StdRng::seed_from_u64(config.seed.wrapping_add(1_000_000));
    let started = Instant::now();
    let mut reported = Instant::now();
    loop {
        let is_over = || started.elapsed().as_secs() >= config.seconds;
        // On a slow machine, not before there was something to check.
        let ends = || totals.kills + shared.takeovers.load(SeqCst);
        let enough = || {
            let checks = [&shared.backups, &shared.copy_checks];
            ends() > 2 && checks.iter().all(|count| count.load(SeqCst) > 0)
        };
        // Some come so soon that workers are still checking what the last one left.
        let pause = match rng.gen_bool(0.1) {
            true => rng.gen_range(0..300),
            // Only the first check of a backup is missing, which more kills may never leave time
            // for.
            false if is_over() && ends() > 2 => 20_000,
            false => rng.gen_range(0..config.kill_every * 2000),
        };
        let until = Instant::now() + Duration::from_millis(pause);
        while Instant::now() < until && !(is_over() && enough()) {
            if shared.failed() {
                return Ok(());
            }
            if let Some(status) = server.ended() {
                return Err(format!("the server ended by itself: {status}"));
            }
            thread::sleep(Duration::from_millis(10));
        }
        let seconds = started.elapsed().as_secs();
        if (is_over() && enough()) || seconds > config.seconds + 300 {
            return Ok(());
        }
        if reported.elapsed() > Duration::from_secs(30) {
            reported = Instant::now();
            report(shared, totals, data, seconds);
        }

        if rng.gen_bool(0.2) {
            let mut copy = copy.lock().unwrap();
            if copy.is_complete() {
                totals.add(server)?;
                let by_force = rng.gen();
                let problems = server.problems.clone();
                let done = copy.take_over(shared, server, data, backups, by_force, &mut rng);
                totals.add_problems(&problems)?;
                if !done.map_err(|e| format!("the copy took over, {by_force}: {e}"))? {
                    *server = Server::start(data, Some(backups))?;
                    shared.announce(&server.address);
                }
                continue;
            }
        }
        totals.add(server)?;
        if rng.gen_bool(0.25) {
            server.stop()?;
            totals.stops += 1;
            server::check(data)?;
        } else {
            server.kill();
            totals.kills += 1;
            if rng.gen_bool(0.2) {
                Server::interrupt_start(data, Duration::from_millis(rng.gen_range(0..60)), None)?;
                totals.interrupted_starts += 1;
            }
        }
        totals.add_log(server)?;
        let starting = Instant::now();
        *server = Server::start(data, Some(backups))?;
        let mut slowest = shared.slowest.lock().unwrap();
        slowest.start = slowest.start.max(starting.elapsed());
        drop(slowest);
        shared.announce(&server.address);
    }
}

fn report(shared: &Shared, totals: &Totals, data: &Path, seconds: u64) {
    let slowest = std::mem::take(&mut *shared.slowest.lock().unwrap());
    println!(
        "{seconds} s: {} requests, {} merges, {} races, {} transfers, {} changes heard, {} waits, {} kills, {} stops, {} interrupted \
         starts, {} takeovers, {} checks, {} backups, {} of the copy, {} log rewrites, {} data file merges, {} MB of memory at \
         most, {} MB on disk. Longest since the last report: read {:.0?}, write {:.0?}, start \
         {:.0?}, check {:.0?}",
        shared.requests.load(SeqCst),
        shared.merges.load(SeqCst),
        shared.races.load(SeqCst),
        shared.transfers(),
        shared.heard.load(SeqCst),
        shared.waits.load(SeqCst),
        totals.kills,
        totals.stops,
        totals.interrupted_starts,
        shared.takeovers.load(SeqCst),
        shared.checks.load(SeqCst),
        shared.backups.load(SeqCst),
        shared.copy_checks.load(SeqCst),
        totals.log_rewrites,
        totals.file_merges,
        totals.memory,
        disk_use(data) / 1_000_000,
        slowest.read,
        slowest.write,
        slowest.start,
        slowest.check,
    );
}

/// How many older backups there are, for new ones to share files with.
const KEPT_BACKUPS: usize = 3;

/// The files in a folder and in those in it, with a hash of each.
fn contents(folder: &Path) -> io::Result<BTreeMap<PathBuf, u64>> {
    let mut found = BTreeMap::new();
    for entry in fs::read_dir(folder)? {
        let path = entry?.path();
        if path.is_dir() {
            found.extend(contents(&path)?);
        } else {
            let mut hasher = DefaultHasher::new();
            fs::read(&path)?.hash(&mut hasher);
            found.insert(path, hasher.finish());
        }
    }
    Ok(found)
}

/// Copies a folder, without sharing anything with it.
fn copy(from: &Path, to: &Path) -> io::Result<()> {
    fs::create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let to = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy(&entry.path(), &to)?;
        } else {
            fs::copy(entry.path(), to)?;
        }
    }
    Ok(())
}

/// Makes backups all the time, and checks each of them. Some stay for a while, and nothing that
/// happens to later ones may change them.
fn back_up(shared: &Shared, folder: &Path, histories: &[History]) -> Result<(), String> {
    let mut rng = StdRng::seed_from_u64(shared.config.seed.wrapping_add(2_000_000));
    let mut kept = Vec::new();
    let restored = folder.with_extension("restored");
    let result = back_up_and_keep(shared, folder, &restored, histories, &mut rng, &mut kept);
    result?;
    kept.iter().try_for_each(remove_unchanged)
}

fn remove_unchanged((backup, before): &(PathBuf, BTreeMap<PathBuf, u64>)) -> Result<(), String> {
    let now = contents(backup).map_err(|e| e.to_string())?;
    if now != *before {
        let mut paths = before.keys().chain(now.keys());
        let changed = paths.find(|path| now.get(*path) != before.get(*path));
        return Err(format!("{changed:?} of an older backup has changed"));
    }
    fs::remove_dir_all(backup).map_err(|e| e.to_string())
}

fn back_up_and_keep(
    shared: &Shared,
    folder: &Path,
    restored: &Path,
    histories: &[History],
    rng: &mut StdRng,
    kept: &mut Vec<(PathBuf, BTreeMap<PathBuf, u64>)>,
) -> Result<(), String> {
    let mut generation: u64 = 0;
    while !shared.finished.load(SeqCst) {
        thread::sleep(Duration::from_millis(500));
        let address;
        (generation, address) = shared.wait_for_server(generation.saturating_sub(1))?;
        shared.watchers.fetch_add(1, SeqCst);
        let started = Instant::now();
        let made = Client::new(address).ask(&Ask::Backup);
        let ended = Instant::now();
        let is_current = || shared.current.lock().unwrap().0 == generation;
        let states = settled(shared, histories, is_current);
        shared.watchers.fetch_sub(1, SeqCst);
        let same_server = is_current();

        match made {
            Ok(Answer::Backup(name)) => {
                let backup = folder.join(name);
                server::check(&backup)?;
                // A server can start on the backup itself. Then it changes that one, but not the
                // older ones that have some of the same files.
                let keeps = rng.gen_bool(0.7);
                let mut start_on = &*backup;
                if keeps {
                    let before = contents(&backup).map_err(|e| e.to_string())?;
                    kept.push((backup.clone(), before));
                    copy(&backup, restored).map_err(|e| e.to_string())?;
                    start_on = restored;
                }
                // Else a worker may have started a new history.
                if same_server {
                    let checked = check_backup(start_on, states, started, ended);
                    checked.map_err(|e| format!("backup {}: {e}", start_on.display()))?;
                    shared.backups.fetch_add(1, SeqCst);
                }
                if keeps {
                    fs::remove_dir_all(restored).map_err(|e| e.to_string())?;
                }
            }
            Ok(other) => return Err(format!("making a backup got {other:?}")),
            // One that is complete has to be good, even if nobody heard of it.
            Err(_) => {
                shared.wait_for_server(generation)?;
                for entry in fs::read_dir(folder).map_err(|e| e.to_string())?.flatten() {
                    if !entry.path().to_string_lossy().ends_with(".partial") {
                        server::check(&entry.path())?;
                    }
                }
            }
        }
        for entry in fs::read_dir(folder).map_err(|e| e.to_string())?.flatten() {
            if kept.iter().all(|(backup, _)| *backup != entry.path()) {
                fs::remove_dir_all(entry.path()).map_err(|e| e.to_string())?;
            }
        }
        if kept.len() > KEPT_BACKUPS {
            remove_unchanged(&kept.swap_remove(rng.gen_range(0..kept.len())))?;
        }
    }
    Ok(())
}

/// All states of the workers so far, once no request runs that may lead to another one. Doesn't
/// wait for that any longer than `matters`.
fn settled(shared: &Shared, histories: &[History], matters: impl Fn() -> bool) -> Vec<Vec<Moment>> {
    let settle = |(worker, history): (usize, &History)| loop {
        // Before it reports, a worker doesn't know what it has.
        let knows = !shared.wants_report(worker);
        let states = history.lock().unwrap().clone();
        let is_pending = states.last().is_some_and(|last| last.is_pending);
        if knows && !is_pending || !matters() || shared.failed() {
            return states;
        }
        thread::sleep(Duration::from_millis(1));
    };
    histories.iter().enumerate().map(settle).collect()
}

/// Starts a server with the backup and looks for a moment that it shows. Returns the first one.
fn check_backup(
    backup: &Path,
    states: Vec<Vec<Moment>>,
    started: Instant,
    ended: Instant,
) -> Result<Instant, String> {
    let workers = states.len();
    let server = Server::start(backup, None)?;
    let mut client = Client::new(&server.address);
    let mut found = Vec::new();
    for (worker, moments) in states.into_iter().enumerate() {
        // Numbers the states, to find their times again.
        let models = moments.iter().map(|m| m.model.clone()).enumerate();
        let models: Vec<_> = models
            .map(|(number, mut model)| {
                model.tag = number;
                model
            })
            .collect();
        let matched =
            matching(&mut client, worker, workers, models).map_err(|problem| match problem {
                Problem::Wrong(reason) => format!("worker {worker}: {reason}"),
                Problem::Lost(failure) => format!("lost the restored server: {failure:?}"),
            })?;
        let matched = matched.iter().map(|model| moments[model.tag].clone());
        found.push(matched.collect());
    }
    common_moment(&found, started, ended).ok_or_else(|| {
        "it mixes different moments, or shows one from before or after the backup".to_string()
    })
}

fn set_up_accounts(server: &Server, workers: usize) {
    let ask = Ask::Update {
        branch: MAIN.to_string(),
        conditions: Vec::new(),
        changes: first_accounts(workers),
    };
    let answer = Client::new(&server.address).ask(&ask);
    assert!(matches!(answer, Ok(Answer::Updated(_))), "{answer:?}");
}

#[test]
fn answers_match_a_model_through_kills_and_backups() {
    let config = Config::load();
    println!("{config:?}");
    let dir = match std::env::var_os("TORTOISE_STRESS_DIR") {
        Some(dir) => tempfile::tempdir_in(dir),
        None => tempfile::tempdir(),
    };
    let dir = dir.unwrap();
    let (mut data, backups) = (dir.path().join("data"), dir.path().join("backups"));
    let mut server = Server::start(&data, Some(&backups)).unwrap();
    set_up_accounts(&server, config.workers);

    let shared = Arc::new(Shared {
        config: config.clone(),
        current: Mutex::default(),
        started: Condvar::new(),
        finished: AtomicBool::new(false),
        failure: Mutex::default(),
        watchers: AtomicU64::new(0),
        transfers: Mutex::default(),
        reports: Mutex::new(vec![Some(Vec::new()); config.workers]),
        copy_checks: AtomicU64::new(0),
        takeovers: AtomicU64::new(0),
        merges: AtomicU64::new(0),
        races: AtomicU64::new(0),
        heard: AtomicU64::new(0),
        waits: AtomicU64::new(0),
        requests: AtomicU64::new(0),
        checks: AtomicU64::new(0),
        backups: AtomicU64::new(0),
        slowest: Mutex::default(),
    });
    shared.announce(&server.address);
    let copy = LiveCopy::start(dir.path(), shared.clone()).unwrap();
    let copy = Arc::new(Mutex::new(copy));
    let histories: Vec<History> = (0..config.workers)
        .map(|_| Arc::new(Mutex::new(vec![moment(Model::new())])))
        .collect();
    let mut threads: Vec<_> = histories
        .iter()
        .enumerate()
        .map(|(number, history)| {
            let worker = Worker::new(number, config.seed, shared.clone(), history.clone());
            // A panic, such as from a failed lookup in the model, must end the test too.
            let shared = shared.clone();
            thread::spawn(move || {
                let _guard = FailOnPanic(shared);
                worker.run();
            })
        })
        .collect();
    threads.push({
        let (shared, copy, histories) = (shared.clone(), copy.clone(), histories.clone());
        thread::spawn(move || {
            let _guard = FailOnPanic(shared.clone());
            if let Err(reason) = live_copy::run(&shared, &copy, &histories) {
                shared.fail(format!("the live copy: {reason}"));
            }
        })
    });
    threads.push({
        let (shared, backups, histories) = (shared.clone(), backups.clone(), histories.clone());
        thread::spawn(move || {
            let _guard = FailOnPanic(shared.clone());
            if let Err(reason) = back_up(&shared, &backups, &histories) {
                shared.fail(reason);
            }
        })
    });

    let started = Instant::now();
    let mut totals = Totals::default();
    if let Err(reason) = control(
        &shared,
        &mut data,
        &backups,
        &mut server,
        &copy,
        &mut totals,
    ) {
        shared.fail(reason);
    }
    // Workers check everything once more before they end.
    shared.finished.store(true, SeqCst);
    for thread in threads {
        let _ = thread.join();
    }
    if !shared.failed() {
        let mut copy = copy.lock().unwrap();
        if let Err(reason) = live_copy::check_end(&shared, &mut copy, &histories) {
            shared.fail(format!("the live copy at the end: {reason}"));
        }
    }
    if !shared.failed() {
        let ended = totals
            .add(&server)
            .and_then(|()| server.stop())
            .and_then(|()| totals.add_log(&server))
            .and_then(|()| server::check(&data));
        if let Err(reason) = ended {
            shared.fail(reason);
        }
    }
    server.kill();
    report(&shared, &totals, &data, started.elapsed().as_secs());
    if !totals.warnings.is_empty() {
        let (count, first) = (totals.warnings.len(), &totals.warnings[0]);
        println!("The server logged {count} warnings, the first one: {first}");
    }
    if let Some(reason) = shared.failure.lock().unwrap().take() {
        let kept = dir.keep();
        let seed = config.seed;
        panic!("{reason}\nSeed {seed}. The files are in {}", kept.display());
    }
    assert!(totals.kills + shared.takeovers.load(SeqCst) > 0);
    assert!(shared.backups.load(SeqCst) > 0);
    assert!(shared.merges.load(SeqCst) > 0 && shared.transfers() > 0);
    assert!(shared.copy_checks.load(SeqCst) > 0);
    assert!(shared.heard.load(SeqCst) > 0 && shared.waits.load(SeqCst) > 0);
}

struct FailOnPanic(Arc<Shared>);

impl Drop for FailOnPanic {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.fail("the stress test itself panicked".to_string());
        }
    }
}
