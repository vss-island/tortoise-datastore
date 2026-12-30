//! What SQLite calls anomaly tests: the disk fails, or the power goes, at every point in turn.
//!
//! Each test runs a short script of changes on a disk that `disk::simulated` is in charge of,
//! and knows what the store should hold after each step. The limits are so small that a script
//! also writes data files, merges them, and rewrites the log.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use futures_util::FutureExt;
use rand::{rngs::StdRng, Rng, SeedableRng};
use tempfile::{tempdir, TempDir};

use super::disk::{Disk, Failures};
use super::follow::tests::{connect, take, take_state, MANY};
use super::follow::{Feed, Follower};
use super::index::tests::check_matches;
use super::stored_index::{is_entry, tests::of};
use super::table;
use super::update::Edit;
use super::{BranchName, Expected, LsmEngine, Merged, OnConflict, Options, Update, Updated, Value};
use crate::error::DatastoreError;
use crate::{check_store, Result};

const TINY: Options = Options {
    min_merge_pause: Duration::from_secs(10),
    max_recent_records: 4,
    max_recent_in_main: 12,
    max_recent_bytes: 2_000,
    max_recent_memory: 2_500,
    max_log_growth: 1_500,
    max_open_files: 2,
    max_vector_bytes: 10_000,
    max_block_bytes: 5_000,
    max_quick_merge: 3,
    recover: false,
};
const KEYS: usize = 12;

type Values = BTreeMap<String, Value>;

#[derive(Clone, Debug, PartialEq)]
struct ModelBranch {
    values: Values,
    base: Values,
    expires_at: Option<u64>,
}

/// Every branch other than main is made from main.
type Model = BTreeMap<String, ModelBranch>;

#[derive(Clone, Debug)]
enum Step {
    Update(String, Vec<(String, Option<Value>)>),
    Create(String, Option<u64>),
    Expire(String, Option<u64>),
    Merge(String),
    Refresh(String),
    Drop(String),
    /// Makes the index, or drops it if there is one.
    Index(String),
    Reopen,
}

fn first_model() -> Model {
    let main = ModelBranch {
        values: Values::new(),
        base: Values::new(),
        expires_at: None,
    };
    Model::from([("main".to_string(), main)])
}

/// What the branch changed, on top of `onto`. The branch wins conflicts.
fn combined(branch: &ModelBranch, onto: &Values) -> Values {
    let mut result = onto.clone();
    let keys: BTreeSet<&String> = branch.base.keys().chain(branch.values.keys()).collect();
    for key in keys {
        match (branch.base.get(key), branch.values.get(key)) {
            (before, after) if before == after => {}
            (_, Some(value)) => drop(result.insert(key.clone(), value.clone())),
            (_, None) => drop(result.remove(key)),
        }
    }
    result
}

fn edits(changes: &[(String, Option<Value>)]) -> Vec<Edit> {
    let edit = |(key, value): &(String, Option<Value>)| match value {
        Some(value) => Edit::Set(key.parse().unwrap(), value.clone()),
        None => Edit::Delete(key.clone()),
    };
    changes.iter().map(edit).collect()
}

impl Step {
    /// A step that works on this model.
    fn random(model: &Model, rng: &mut StdRng) -> Step {
        let branches: Vec<&String> = model.keys().filter(|name| *name != "main").collect();
        let any = |rng: &mut StdRng| branches[rng.gen_range(0..branches.len())].clone();
        match rng.gen_range(0..100) {
            0..=2 => Step::Reopen,
            3..=14 if branches.len() < 4 => {
                let free = (0..).map(|i| format!("b{i}"));
                let name = free.into_iter().find(|n| !model.contains_key(n)).unwrap();
                Step::Create(name, rng.gen_bool(0.3).then(|| rng.gen_range(0..100)))
            }
            15..=24 if !branches.is_empty() => Step::Merge(any(rng)),
            25..=31 if !branches.is_empty() => Step::Refresh(any(rng)),
            32..=37 if !branches.is_empty() => Step::Drop(any(rng)),
            41..=45 => {
                let name = model.keys().nth(rng.gen_range(0..model.len())).unwrap();
                Step::Index(name.clone())
            }
            38..=40 if !branches.is_empty() => {
                Step::Expire(any(rng), rng.gen_bool(0.7).then(|| rng.gen_range(0..100)))
            }
            _ => {
                let name = model.keys().nth(rng.gen_range(0..model.len())).unwrap();
                let count = [1, 1, 1, 3, 6][rng.gen_range(0..5)];
                let changes: BTreeMap<String, Option<Value>> = (0..count)
                    .map(|_| {
                        let len = [0, 1, 40, 700][rng.gen_range(0..4)];
                        let letter = rng.gen_range(b'a'..=b'e');
                        let mut value = vec![letter; len];
                        if len == 40 {
                            let json = format!(r#"{{"t":["{}","c"]}}"#, char::from(letter));
                            value.fill(b' ');
                            value[..json.len()].copy_from_slice(json.as_bytes());
                        }
                        let value = rng.gen_bool(0.75).then(|| value.into());
                        (format!("k{:02}", rng.gen_range(0..KEYS)), value)
                    })
                    .collect();
                Step::Update(name.clone(), changes.into_iter().collect())
            }
        }
    }

    fn apply(&self, model: &mut Model) {
        match self {
            Step::Update(name, changes) => {
                let values = &mut model.get_mut(name).unwrap().values;
                for (key, value) in changes {
                    match value {
                        Some(value) => drop(values.insert(key.clone(), value.clone())),
                        None => drop(values.remove(key)),
                    }
                }
            }
            Step::Create(name, expires_at) => {
                let values = model["main"].values.clone();
                let created = ModelBranch {
                    base: values.clone(),
                    values,
                    expires_at: *expires_at,
                };
                model.insert(name.clone(), created);
            }
            Step::Expire(name, at) => model.get_mut(name).unwrap().expires_at = *at,
            Step::Merge(name) => {
                let branch = model.get_mut(name).unwrap();
                let merged = branch.clone();
                branch.base = branch.values.clone();
                let main = model.get_mut("main").unwrap();
                main.values = combined(&merged, &main.values);
            }
            Step::Refresh(name) => {
                let base = model["main"].values.clone();
                let branch = model.get_mut(name).unwrap();
                branch.values = combined(branch, &base);
                branch.base = base;
            }
            Step::Drop(name) => drop(model.remove(name)),
            Step::Index(_) | Step::Reopen => {}
        }
    }

    async fn run(&self, engine: &LsmEngine) -> Result<()> {
        let branch = |name: &str| engine.branch(name.parse().unwrap());
        match self {
            Step::Update(name, changes) => {
                let update = Update::new(Vec::new(), edits(changes))?;
                let updated = branch(name).update(update).await?;
                assert!(matches!(updated, Updated::Done { .. }));
            }
            Step::Create(name, expires_at) => {
                let name = name.parse().unwrap();
                engine.main().create_branch_until(name, *expires_at).await?;
            }
            Step::Expire(name, at) => branch(name).expire(*at).await?,
            Step::Merge(name) => {
                let merged = branch(name).merge(OnConflict::UseBranch).await?;
                assert!(matches!(merged, Merged::Done(_)));
            }
            Step::Refresh(name) => {
                let merged = branch(name).refresh(OnConflict::UseBranch).await?;
                assert!(matches!(merged, Merged::Done(_)));
            }
            Step::Drop(name) => branch(name).drop_branch().await?,
            Step::Index(name) => {
                let branch = branch(name);
                let has_one = !branch.indexes()?.is_empty();
                match has_one {
                    true => branch.drop_index(of("t", "")).await?,
                    false => branch.create_index(of("t", "")).await?,
                };
            }
            Step::Reopen => unreachable!("done by whoever holds the engine"),
        }
        Ok(())
    }
}

/// The steps, and the model before each of them and at the end.
fn script(seed: u64, steps: usize, mut model: Model) -> (Vec<Step>, Vec<Model>) {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut models = vec![model.clone()];
    let steps = (0..steps)
        .map(|_| {
            let step = Step::random(&model, &mut rng);
            step.apply(&mut model);
            models.push(model.clone());
            step
        })
        .collect();
    (steps, models)
}

async fn read_branch(engine: &LsmEngine, name: &str) -> Result<ModelBranch> {
    let branch = engine.branch(name.parse().unwrap());
    let records = branch
        .scan(Bound::Unbounded, Bound::Unbounded, usize::MAX)
        .await?;
    let values: Values = records
        .into_iter()
        .filter(|record| !is_entry(&record.key))
        .map(|record| (record.key, record.value.unwrap()))
        .collect();
    check_matches(&branch, &values)?;
    let mut base = values.clone();
    for change in branch.changes(Bound::Unbounded, usize::MAX).await? {
        assert_eq!(values.get(&change.key), change.after.as_ref());
        match change.before {
            Some(value) => base.insert(change.key, value),
            None => base.remove(&change.key),
        };
    }
    let info = engine
        .branches()
        .into_iter()
        .find(|b| b.name.to_string() == name);
    Ok(ModelBranch {
        values,
        base,
        expires_at: info.and_then(|info| info.expires_at),
    })
}

/// Everything that the store holds, read in every way there is.
async fn read_all(engine: &LsmEngine) -> Result<Model> {
    let mut model = Model::new();
    for info in engine.branches() {
        let name = info.name.to_string();
        let mut found = read_branch(engine, &name).await?;
        for i in 0..KEYS {
            let key = format!("k{i:02}");
            let record = engine.branch(info.name.clone()).get(key.clone()).await?;
            let value = record.and_then(|record| record.value);
            assert_eq!(value.as_ref(), found.values.get(&key), "{name} {key}");
        }
        if info.name == BranchName::main() {
            found.base = Values::new();
        }
        model.insert(name, found);
    }
    Ok(model)
}

/// Opens what a failure left, and checks that it is whole and holds one of these states.
/// Returns which one, and leaves the store as it is after opening and closing it.
async fn check_left(dir: &Path, allowed: &[&Model], context: &str) -> usize {
    // Only so that it doesn't wait for the real disk.
    let _disk = Disk::watch(dir);
    let engine = LsmEngine::open_with(dir, TINY)
        .unwrap_or_else(|e| panic!("{context}: does not open: {e}\n{}", keep(dir)));
    let found = match read_all(&engine).await {
        Ok(found) => found,
        Err(e) => panic!("{context}: can't be read: {e}\n{}", keep(dir)),
    };
    let Some(state) = allowed.iter().position(|model| **model == found) else {
        panic!(
            "{context}: holds {found:#?}\ninstead of {allowed:#?}\n{}",
            keep(dir)
        );
    };
    // It has to be usable, too.
    engine
        .put("new".parse().unwrap(), "v".into())
        .await
        .unwrap();
    engine.delete("new".into()).await.unwrap();
    engine.settle().await;
    drop(engine);
    let checked = crate::check_store(dir).unwrap_or_else(|e| panic!("{context}: {e}"));
    // The thread of the last merge can still hold the files that it has read.
    let deadline = Instant::now() + Duration::from_secs(10);
    while data_files(dir) != checked.data_files {
        assert!(Instant::now() < deadline, "{context}: files nobody uses");
        thread::sleep(Duration::from_millis(1));
    }
    state
}

/// How many data files there are, without the one that is invalid on purpose.
fn data_files(dir: &Path) -> usize {
    let names = fs::read_dir(dir.join("sst")).unwrap();
    names
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".sst") && name != "00.sst")
        .count()
}

/// Copies a store for whoever looks into the failed test.
fn keep(dir: &Path) -> String {
    let copy = tempdir().unwrap().keep();
    for (from, to) in [
        (dir.to_path_buf(), copy.clone()),
        (dir.join("sst"), copy.join("sst")),
    ] {
        let _ = fs::create_dir(&to);
        for entry in fs::read_dir(from).into_iter().flatten().flatten() {
            if entry.path().is_file() {
                let _ = fs::copy(entry.path(), to.join(entry.file_name()));
            }
        }
    }
    format!("The store is kept in {}", copy.display())
}

/// Where a script starts.
#[derive(Clone, Copy, Debug)]
enum Start {
    Empty,
    /// A store of the first version, which gets converted when it is opened.
    Oldest,
}

impl Start {
    fn prepare(self, dir: &Path) -> Model {
        let mut model = first_model();
        if let Start::Oldest = self {
            let line = |key: usize, value: &str, timestamp: usize| {
                format!(
                    "{{\"key\":\"k{key:02}\",\"value\":\"{value}\",\"timestamp\":{timestamp}}}\n"
                )
            };
            fs::create_dir(dir.join("sst")).unwrap();
            fs::write(
                dir.join("sst/1.log"),
                line(1, "old", 1) + &line(2, "old", 1),
            )
            .unwrap();
            fs::write(dir.join("sst/2.log"), line(2, "newer", 2)).unwrap();
            fs::write(dir.join("wal.log"), line(3, "logged", 3)).unwrap();
            let values = &mut model.get_mut("main").unwrap().values;
            for (key, value) in [("k01", "old"), ("k02", "newer"), ("k03", "logged")] {
                values.insert(key.to_string(), value.into());
            }
        }
        model
    }
}

/// What came of a script on a disk that failed.
struct Survived {
    /// How many operations failed.
    failed: usize,
    /// The model of what was confirmed, and what the store may hold instead because a change
    /// failed that could be in the log after all.
    states: Vec<Model>,
}

/// Runs the script, going on after errors as clients would. Checks all that can be read
/// meanwhile, and what is there once the disk works again.
async fn run_on_failing_disk(
    dir: &Path,
    disk: &Disk,
    steps: &[Step],
    first: Model,
    context: &str,
) -> Survived {
    let mut model = first;
    let mut possible: Option<Model> = None;
    let mut engine = LsmEngine::open_with(dir, TINY).ok();
    for (i, step) in steps.iter().enumerate() {
        if matches!(step, Step::Reopen) || engine.is_none() {
            drop(engine.take());
            engine = LsmEngine::open_with(dir, TINY).ok();
            if let Some(engine) = &engine {
                // Opening it has decided what became of a change that failed.
                if let Ok(found) = read_all(engine).await {
                    if possible.as_ref() == Some(&found) {
                        model = found.clone();
                    }
                    assert_eq!(found, model, "{context}: after opening it again");
                    possible = None;
                }
            }
        }
        let Some(engine) = &engine else { continue };
        // After a failure, the rest of the script may not fit any more.
        if matches!(step, Step::Reopen) || !can_run(step, &model) {
            continue;
        }
        let mut changed = model.clone();
        step.apply(&mut changed);
        match step.run(engine).await {
            Ok(()) => {
                // Else a restart could bring back what was reported as failed, and then this.
                model = changed;
                possible = None;
            }
            Err(DatastoreError::NoBranch(name)) => panic!("{context}: lost the branch {name}"),
            Err(_) if changed != model => {
                // Only the first one can be in the log, because nothing is written after it.
                possible.get_or_insert(changed);
            }
            Err(_) => {}
        }
        engine.settle().await;
        // Until something fails, every run is the same. A few reads are enough to fail those too.
        if disk.failed() == 0 && i % 5 > 0 {
            continue;
        }
        if let Ok(found) = read_all(engine).await {
            assert_eq!(found, model, "{context}: after {step:?}");
        }
    }
    let failed = disk.repair();
    if let Some(engine) = &engine {
        let found = read_all(engine).await;
        let found = found.unwrap_or_else(|e| panic!("{context}: reads fail for good: {e}"));
        assert_eq!(found, model, "{context}: once the disk works again");
    }
    drop(engine);
    let mut states = vec![model];
    states.extend(possible);
    Survived { failed, states }
}

/// Whether the branches that the step needs exist.
fn can_run(step: &Step, model: &Model) -> bool {
    match step {
        Step::Create(name, _) => !model.contains_key(name),
        Step::Expire(name, _)
        | Step::Update(name, _)
        | Step::Merge(name)
        | Step::Refresh(name)
        | Step::Drop(name)
        | Step::Index(name) => model.contains_key(name),
        Step::Reopen => true,
    }
}

/// Lets the operations fail one after the other, until the script ends without a failure.
async fn fail_each_operation(start: Start, seed: u64, steps: usize, failures: Failures) {
    let (mut runs, mut unclear) = (0, 0);
    for operation in 0.. {
        let dir = tempdir().unwrap();
        let first = start.prepare(dir.path());
        let (steps, _) = script(seed, steps, first.clone());
        let disk = Disk::watch(dir.path());
        disk.fail_after(operation, failures);
        let context = format!("{start:?}, seed {seed}, {failures:?} at {operation}");
        let survived = run_on_failing_disk(dir.path(), &disk, &steps, first, &context).await;
        let context = format!("{context} ({})", disk.first_failure());
        let states: Vec<&Model> = survived.states.iter().collect();
        unclear += states.len() - 1;

        // The power goes right after that. This must not bring back or lose more.
        let mut rng = StdRng::seed_from_u64(operation as u64);
        let left = tempdir().unwrap();
        disk.lose_power(disk.events(), Some(&mut rng), left.path());
        check_left(left.path(), &states, &format!("{context}, then power loss")).await;

        drop(disk);
        check_left(dir.path(), &states, &context).await;
        runs += 1;
        if survived.failed == 0 {
            break;
        }
    }
    println!("{start:?}, seed {seed}, {failures:?}: {runs} runs, {unclear} with an unclear end");
    assert!(runs > 100, "only {runs} operations");
}

macro_rules! fail_each_operation {
    ($($name:ident: $start:expr, $seed:expr, $failures:expr;)*) => {
        $(#[tokio::test]
        async fn $name() {
            fail_each_operation($start, $seed, 30, $failures).await;
        })*
    };
}

fail_each_operation! {
    survives_one_failure_anywhere: Start::Empty, 1, Failures::Once;
    survives_one_failure_anywhere_in_an_old_store: Start::Oldest, 2, Failures::Once;
    survives_a_disk_that_breaks_anywhere: Start::Empty, 3, Failures::FromThenOn;
    survives_a_disk_that_breaks_anywhere_in_an_old_store: Start::Oldest, 4, Failures::FromThenOn;
    survives_a_disk_that_fills_up_anywhere: Start::Empty, 5, Failures::Full;
    survives_a_disk_that_fills_up_anywhere_in_an_old_store: Start::Oldest, 6, Failures::Full;
}

/// Cuts the power after every event of a script, several times with different damage, and now
/// and then again while the store recovers.
async fn lose_power_anywhere(start: Start, seed: u64, steps: usize) {
    let dir = tempdir().unwrap();
    let first = start.prepare(dir.path());
    let (steps, models) = script(seed, steps, first);
    let disk = Disk::watch(dir.path());
    // For each step, when it was started and when it was confirmed.
    let mut times = Vec::new();
    let mut engine = Some(LsmEngine::open_with(dir.path(), TINY).unwrap());
    for step in &steps {
        let started = disk.events();
        if let Step::Reopen = step {
            drop(engine.take());
            engine = Some(LsmEngine::open_with(dir.path(), TINY).unwrap());
        } else {
            step.run(engine.as_ref().unwrap()).await.unwrap();
        }
        times.push((started, disk.events()));
        // Not always, so that work in the background also overlaps with later steps.
        if times.len() % 3 == 0 {
            engine.as_ref().unwrap().settle().await;
        }
    }
    drop(engine);

    let mut rng = StdRng::seed_from_u64(seed);
    let (mut losses, mut kept) = (0, 0);
    for events in 0..=disk.events() {
        let confirmed = times.iter().filter(|(_, end)| *end <= events).count();
        let started = times.iter().filter(|(start, _)| *start < events).count();
        let allowed: Vec<&Model> = models[confirmed..=started.max(confirmed)].iter().collect();
        for damage in 0..4 {
            let left = tempdir().unwrap();
            let context = format!("{start:?}, seed {seed}, power loss {damage} after {events}");
            let rng = (damage > 0).then_some(&mut rng);
            disk.lose_power(events, rng, left.path());
            losses += 1;
            if (events + damage) % 5 > 0 {
                kept += check_left(left.path(), &allowed, &context).await;
                continue;
            }
            lose_power_again(left, &allowed, &context).await;
        }
    }
    println!("{start:?}, seed {seed}: {losses} losses, {kept} kept an unconfirmed change");
    assert!(kept > 10, "too few unconfirmed changes were kept");
}

/// Cuts the power at some moment while the store that the first power loss left is opened.
async fn lose_power_again(left: TempDir, allowed: &[&Model], context: &str) {
    let disk = Disk::watch(left.path());
    drop(
        LsmEngine::open_with(left.path(), TINY)
            .unwrap_or_else(|e| panic!("{context}: does not open: {e}\n{}", keep(left.path()))),
    );
    let mut rng = StdRng::seed_from_u64(disk.events() as u64);
    for _ in 0..2 {
        let events = rng.gen_range(0..=disk.events());
        let again = tempdir().unwrap();
        disk.lose_power(events, Some(&mut rng), again.path());
        let context = format!("{context}, then after {events} of opening it");
        check_left(again.path(), allowed, &context).await;
    }
}

macro_rules! lose_power_anywhere {
    ($($name:ident: $start:expr, $seed:expr;)*) => {
        $(#[tokio::test]
        async fn $name() {
            lose_power_anywhere($start, $seed, 60).await;
        })*
    };
}

lose_power_anywhere! {
    survives_a_power_loss_anywhere: Start::Empty, 1;
    survives_a_power_loss_anywhere_in_another_script: Start::Empty, 2;
    survives_a_power_loss_anywhere_in_an_old_store: Start::Oldest, 3;
}

/// A store that runs a script, and a copy that follows it on a disk that fails.
struct Copying<'a> {
    dir: &'a Path,
    leader: LsmEngine,
    follower: Option<Follower>,
    feed: Option<Feed>,
}

impl Copying<'_> {
    /// Gets the copy up to date, whatever state it is in.
    async fn catch_up(&mut self) -> Result<()> {
        if self.follower.is_none() {
            self.feed = None;
            self.follower = Some(Follower::open(self.dir, TINY)?);
        }
        let follower = self.follower.as_mut().unwrap();
        let caught_up = async {
            let feed = match &mut self.feed {
                Some(feed) => feed,
                none => {
                    let mut feed = connect(&self.leader, follower, MANY).await?;
                    take_state(&mut feed, follower).await?;
                    none.insert(feed)
                }
            };
            while let Some(part) = feed.next().now_or_never() {
                take(follower, part?.expect("the leader is there"))?;
            }
            follower.finish()
        };
        let caught_up = caught_up.await;
        if caught_up.is_err() {
            self.feed = None;
            // Some batches may still be on their way, and the reads that follow need one state.
            follower.reconnect();
            // As a server would have to.
            if !follower.engine().is_writable() {
                self.follower = None;
            }
        }
        caught_up
    }
}

/// Runs the script. Calls `caught_up` with how many steps are done after each try to get the copy
/// up to date, which a part of the script does without.
async fn run_with_copy<'a>(
    leader: &Path,
    dir: &'a Path,
    steps: &[Step],
    mut caught_up: impl AsyncFnMut(usize, &Copying, Result<()>),
) -> Copying<'a> {
    let mut copying = Copying {
        dir,
        leader: LsmEngine::open_with(leader, TINY).unwrap(),
        follower: None,
        feed: None,
    };
    for (i, step) in steps.iter().enumerate() {
        if let Step::Reopen = step {
            copying.feed = None;
            drop(copying.leader);
            copying.leader = LsmEngine::open_with(leader, TINY).unwrap();
        } else {
            step.run(&copying.leader).await.unwrap();
        }
        copying.leader.settle().await;
        match i * 10 / steps.len() {
            // Misses these, and then gets a new state while it has files from before.
            3..=6 => copying.feed = None,
            8 => copying.follower = None,
            _ => {
                let result = copying.catch_up().await;
                caught_up(i + 1, &copying, result).await;
            }
        }
    }
    copying
}

async fn fail_each_operation_of_a_copy(seed: u64, steps: usize, failures: Failures) {
    let (steps, models) = script(seed, steps, first_model());
    let mut runs = 0;
    for operation in 0.. {
        let (store, dir) = (tempdir().unwrap(), tempdir().unwrap());
        // Only so that it doesn't wait for the real disk.
        let _fast = Disk::watch(store.path());
        let disk = Disk::watch(dir.path());
        disk.fail_after(operation, failures);
        let context = format!("copy, seed {seed}, {failures:?} at {operation}");
        let mut confirmed = 0;
        let check = async |done: usize, copying: &Copying, result: Result<()>| {
            if result.is_ok() {
                confirmed = done;
            }
            let Some(follower) = &copying.follower else {
                return;
            };
            if disk.failed() == 0 && !done.is_multiple_of(5) {
                return;
            }
            if let Ok(found) = read_all(follower.engine()).await {
                assert!(models[confirmed..=done].contains(&found), "{context}");
            }
        };
        let mut copying = run_with_copy(store.path(), dir.path(), &steps, check).await;
        let context = format!("{context} ({})", disk.first_failure());
        let failed = disk.repair();
        let mut result = copying.catch_up().await;
        if result.is_err() {
            // The log has failed, so this was the restart.
            result = copying.catch_up().await;
        }
        result.unwrap_or_else(|e| panic!("{context}: does not recover: {e}"));
        let last = &models[steps.len()];
        let follower = copying.follower.take().unwrap();
        assert_eq!(
            read_all(follower.engine()).await.unwrap(),
            *last,
            "{context}"
        );
        drop((follower, disk));
        check_left(dir.path(), &[last], &context).await;
        runs += 1;
        if failed == 0 {
            break;
        }
    }
    println!("copy, seed {seed}, {failures:?}: {runs} runs");
    assert!(runs > 100, "only {runs} operations");
}

async fn lose_power_anywhere_in_a_copy(seed: u64, steps: usize) {
    let (steps, models) = script(seed, steps, first_model());
    let (store, dir) = (tempdir().unwrap(), tempdir().unwrap());
    let _fast = Disk::watch(store.path());
    let disk = Disk::watch(dir.path());
    // How much had happened when the copy was up to date with this many steps.
    let mut times = vec![(0, 0)];
    let note = async |done: usize, _: &Copying, result: Result<()>| {
        result.unwrap();
        times.push((disk.events(), done));
    };
    let mut copying = run_with_copy(store.path(), dir.path(), &steps, note).await;
    copying.follower = None;
    let mut rng = StdRng::seed_from_u64(seed);
    for events in 0..=disk.events() {
        let before = times.iter().rfind(|(at, _)| *at <= events).unwrap().1;
        let after = times.iter().find(|(at, _)| *at >= events);
        let after = after.map_or(steps.len(), |(_, done)| *done);
        let allowed: Vec<&Model> = models[before..=after.max(before)].iter().collect();
        for damage in 0..3 {
            let left = tempdir().unwrap();
            let context = format!("copy, seed {seed}, power loss {damage} after {events}");
            disk.lose_power(events, (damage > 0).then_some(&mut rng), left.path());
            if (events + damage) % 2 > 0 {
                // It takes over.
                check_left(left.path(), &allowed, &context).await;
                continue;
            }
            let _fast = Disk::watch(left.path());
            let follower = Follower::open(left.path(), TINY)
                .unwrap_or_else(|e| panic!("{context}: {e}\n{}", keep(left.path())));
            let found = read_all(follower.engine()).await.unwrap();
            assert!(allowed.contains(&&found), "{context}: {found:#?}");
            let mut again = Copying {
                dir: left.path(),
                leader: copying.leader.clone(),
                follower: Some(follower),
                feed: None,
            };
            let caught_up = again.catch_up().await;
            caught_up.unwrap_or_else(|e| panic!("{context}: {e}\n{}", keep(left.path())));
            let found = read_all(again.follower.unwrap().engine()).await.unwrap();
            assert_eq!(found, models[steps.len()], "{context}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_survives_one_failure_anywhere() {
    fail_each_operation_of_a_copy(11, 30, Failures::Once).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_survives_a_disk_that_breaks_anywhere() {
    fail_each_operation_of_a_copy(12, 30, Failures::FromThenOn).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_survives_a_disk_that_fills_up_anywhere() {
    fail_each_operation_of_a_copy(21, 40, Failures::Full).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_survives_a_power_loss_anywhere() {
    lose_power_anywhere_in_a_copy(14, 40).await;
}

/// The same with new scripts each time, for as long as `TORTOISE_SOAK_SECONDS` says.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "takes long, see docs/testing.md"]
async fn soak_anomalies() {
    let setting = |name: &str| std::env::var(name).ok().map(|v| v.parse::<u64>().unwrap());
    let length = Duration::from_secs(setting("TORTOISE_SOAK_SECONDS").unwrap_or(60));
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64;
    let mut seed = setting("TORTOISE_SOAK_SEED").unwrap_or(now % 1_000_000_000);
    let deadline = Instant::now() + length;
    while Instant::now() < deadline {
        let start = [Start::Empty, Start::Empty, Start::Oldest][seed as usize / 6 % 3];
        match seed % 6 {
            0 => fail_each_operation(start, seed, 30, Failures::Once).await,
            1 => fail_each_operation(start, seed, 30, Failures::FromThenOn).await,
            2 => fail_each_operation(start, seed, 30, Failures::Full).await,
            3 => lose_power_anywhere(start, seed, 60).await,
            4 => {
                let failures = [Failures::Once, Failures::FromThenOn, Failures::Full];
                let failures = failures[seed as usize / 6 % 3];
                fail_each_operation_of_a_copy(seed, 30, failures).await
            }
            _ => lose_power_anywhere_in_a_copy(seed, 40).await,
        }
        seed += 1;
    }
}

/// A store with a few branches and data files, and what it holds.
async fn finished_store(dir: &Path, seed: u64) -> (LsmEngine, Model) {
    let (steps, models) = script(seed, 80, first_model());
    let mut engine = LsmEngine::open_with(dir, TINY).unwrap();
    for step in &steps {
        if let Step::Reopen = step {
            drop(engine);
            engine = LsmEngine::open_with(dir, TINY).unwrap();
        } else {
            step.run(&engine).await.unwrap();
        }
    }
    engine.settle().await;
    assert!(data_files(dir) > 0);
    (engine, models[steps.len()].clone())
}

#[tokio::test]
async fn a_backup_is_whole_or_not_there_whatever_fails() {
    let store = tempdir().unwrap();
    let (engine, model) = finished_store(store.path(), 7).await;
    let mut failed = 0;
    for failures in [Failures::Once, Failures::FromThenOn, Failures::Full] {
        // How many in a row had nothing to fail any more. Both kinds have to get there.
        let mut done = 0;
        for operation in 0.. {
            let backups = tempdir().unwrap();
            // Every other time there is one before, which has the same data files.
            let before = backups.path().join("a");
            if operation % 2 == 1 {
                engine.backup(&before).await.unwrap();
            }
            let disk = Disk::watch(backups.path());
            disk.fail_after(operation, failures);
            let to = backups.path().join("b");
            let cancelled = AtomicBool::new(false);
            let made = engine.backup_blocking(&to, Some(&before), &cancelled);
            let context = format!("{failures:?} at {operation}: {}", disk.first_failure());
            let is_done = disk.repair() == 0;
            drop(disk);
            if operation % 2 == 1 {
                check_store(&before).unwrap();
            }
            if made.is_ok() {
                check_left(&to, &[&model], &context).await;
            } else {
                failed += 1;
                // Unless removing it fails too.
                assert!(
                    !to.exists() || failures == Failures::FromThenOn,
                    "{context}"
                );
                if failures == Failures::Full {
                    let left = fs::read_dir(backups.path()).unwrap().count();
                    assert_eq!(left, operation % 2, "{context}: takes up space");
                }
            }
            done = if is_done { done + 1 } else { 0 };
            if done == 2 {
                break;
            }
        }
    }
    assert!(failed > 50, "only {failed} failures");
    // The store itself doesn't notice.
    assert_eq!(read_all(&engine).await.unwrap(), model);
}

#[tokio::test]
async fn a_backup_is_whole_or_not_there_after_a_power_loss() {
    let store = tempdir().unwrap();
    let (engine, model) = finished_store(store.path(), 7).await;
    let backups = tempdir().unwrap();
    let disk = Disk::watch(backups.path());
    engine.backup(backups.path().join("a")).await.unwrap();
    let after_first = disk.events();
    let (to, before) = (backups.path().join("b"), backups.path().join("a"));
    let made = engine.backup_blocking(&to, Some(&before), &AtomicBool::new(false));
    let (checked, new) = made.unwrap();
    assert!(new < checked.bytes, "shares nothing");
    let mut rng = StdRng::seed_from_u64(1);
    let mut whole = 0;
    for events in 0..=disk.events() {
        for damage in 0..5 {
            let left = tempdir().unwrap();
            disk.lose_power(events, (damage > 0).then_some(&mut rng), left.path());
            let context = format!("power loss {damage} after {events}");
            for (name, complete) in [("a", after_first), ("b", disk.events())] {
                let copy = left.path().join(name);
                if copy.exists() {
                    check_left(&copy, &[&model], &context).await;
                    whole += 1;
                }
                assert!(
                    events < complete || copy.exists(),
                    "{context}: {name} is lost"
                );
            }
        }
    }
    assert!(whole >= 5);
}

#[tokio::test]
async fn reads_can_start_and_end_at_any_key() {
    let (mut compared, mut files) = (0, 0);
    for seed in 0..10 {
        let dir = tempdir().unwrap();
        let _disk = Disk::watch(dir.path());
        let (engine, model) = finished_store(dir.path(), seed).await;
        files += data_files(dir.path());
        // Also before the first key, and after the last one.
        let keys: Vec<String> = (0..=KEYS).map(|i| format!("k{i:02}")).collect();
        let keys = [&["a".to_string()], &keys[..]].concat();
        for name in model.keys() {
            let branch = engine.branch(name.parse().unwrap());
            let everything = (Bound::Unbounded, Bound::Unbounded);
            let records = branch.scan(everything.0, everything.1, 100).await.unwrap();
            let changes = branch.changes(Bound::Unbounded, 100).await.unwrap();
            compared += changes.len();
            for from in &keys {
                for start in [Bound::Included(from.clone()), Bound::Excluded(from.clone())] {
                    let mut expected = changes.clone();
                    expected.retain(|c| (start.clone(), Bound::Unbounded).contains(&c.key));
                    let found = branch.changes(start.clone(), 100).await.unwrap();
                    assert_eq!(found, expected, "{name} from {start:?}, seed {seed}");
                    for to in keys.iter().filter(|to| *to > from) {
                        for end in [Bound::Included(to.clone()), Bound::Excluded(to.clone())] {
                            let range = (start.clone(), end);
                            let mut expected = records.clone();
                            expected.retain(|record| range.contains(&record.key));
                            let found = branch.scan(range.0, range.1, 100).await.unwrap();
                            assert_eq!(found, expected, "{name}, {from} to {to}, seed {seed}");
                        }
                    }
                }
            }
        }
    }
    assert!(compared > 20, "only {compared} changes");
    // In a single store, merges can have left only one. That depends on their timing.
    assert!(files > 50, "only {files} data files");
}

/// The same script has to end the same, whichever ways there are to save time, and without any.
/// SQLite does this by switching off its query optimizations.
#[tokio::test]
async fn no_shortcut_changes_what_the_store_holds() {
    const NEVER: usize = usize::MAX / 1024;
    let nothing_moves = Options {
        max_recent_records: NEVER,
        max_recent_in_main: NEVER,
        max_recent_bytes: u64::MAX / 1024,
        max_recent_memory: u64::MAX / 1024,
        max_log_growth: u64::MAX / 1024,
        ..TINY
    };
    let enough_memory = Options {
        max_recent_memory: u64::MAX / 1024,
        ..TINY
    };
    let all_at_once = Options {
        max_quick_merge: NEVER,
        ..TINY
    };
    let all_planned = Options {
        max_quick_merge: 0,
        ..TINY
    };
    let _in_use = table::SHORTCUTS_IN_USE.lock().await;
    let mut wrong = Vec::new();
    for (name, options, shortcuts) in [
        ("as usual", TINY, true),
        ("without shortcuts", TINY, false),
        ("without data files", nothing_moves, true),
        ("with enough memory", enough_memory, true),
        ("merges at once", all_at_once, true),
        ("planned merges", all_planned, true),
    ] {
        table::NO_SHORTCUTS.store(!shortcuts, SeqCst);
        for seed in 0..6 {
            let dir = tempdir().unwrap();
            let disk = Disk::watch(dir.path());
            let (steps, models) = script(seed, 250, first_model());
            let mut engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
            for (step, model) in steps.iter().zip(&models[1..]) {
                if let Step::Reopen = step {
                    drop(engine);
                    engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
                } else {
                    step.run(&engine).await.unwrap();
                }
                if rand::random::<u8>() < 10 && read_all(&engine).await.unwrap() != *model {
                    wrong.push((name, seed));
                    break;
                }
            }
            if read_all(&engine).await.unwrap() != models[steps.len()] {
                wrong.push((name, seed));
            }
            // So these tests also cover what happens when memory runs short.
            let is_short = name != "without data files" && name != "with enough memory";
            assert_eq!(disk.has_written(b"flush_base"), is_short, "{name} {seed}");
        }
    }
    table::NO_SHORTCUTS.store(false, SeqCst);
    assert_eq!(wrong, []);
}

/// Many clients at once, whose changes share syncs and overlap with work in the background.
#[tokio::test(flavor = "multi_thread")]
async fn survives_a_power_loss_under_concurrent_writes() {
    const WRITERS: usize = 8;
    const WRITES: usize = 60;
    let dir = tempdir().unwrap();
    let disk = Disk::watch(dir.path());
    let engine = LsmEngine::open_with(dir.path(), TINY).unwrap();
    // For each write, when it was started and when it was confirmed.
    let times = Arc::new(Mutex::new(vec![Vec::new(); WRITERS]));
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let (disk, main, times) = (Arc::clone(&disk), engine.main(), times.clone());
            tokio::spawn(async move {
                for i in 1..=WRITES {
                    let started = disk.events();
                    let changes = ["a", "b"].map(|key| {
                        let value = i.to_string().as_str().into();
                        (format!("{key}{writer}"), Some(value))
                    });
                    let update = Update::new(Vec::new(), edits(&changes)).unwrap();
                    main.update(update).await.unwrap();
                    times.lock().unwrap()[writer].push((started, disk.events()));
                }
            })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap();
    }
    drop(engine);

    let times = times.lock().unwrap().clone();
    let mut rng = StdRng::seed_from_u64(1);
    for events in 0..=disk.events() {
        let left = tempdir().unwrap();
        disk.lose_power(events, Some(&mut rng), left.path());
        let _disk = Disk::watch(left.path());
        let engine = LsmEngine::open_with(left.path(), TINY)
            .unwrap_or_else(|e| panic!("after {events}: {e}\n{}", keep(left.path())));
        for (writer, times) in times.iter().enumerate() {
            let mut found = Vec::new();
            for key in ["a", "b"] {
                let record = engine.get(format!("{key}{writer}")).await.unwrap();
                let value = record.map_or(0, |record| {
                    record.value.unwrap().as_text().unwrap().parse().unwrap()
                });
                found.push(value);
            }
            assert_eq!(found[0], found[1], "half of an update after {events}");
            let confirmed = times.iter().filter(|(_, end)| *end <= events).count();
            let started = times.iter().filter(|(start, _)| *start < events).count();
            assert!(
                (confirmed..=started.max(confirmed)).contains(&found[0]),
                "writer {writer} has {} after {events}, not {confirmed} to {started}\n{}",
                found[0],
                keep(left.path())
            );
        }
    }
}

/// Found by the tests above. The first change is in the log although its sync failed, so it is
/// back after a restart. Whoever was told that the key is gone would be wrong.
#[tokio::test]
async fn confirms_nothing_once_the_log_has_failed() {
    let dir = tempdir().unwrap();
    let disk = Disk::watch(dir.path());
    let engine = LsmEngine::open_with(dir.path(), Options::default()).unwrap();
    engine.settle().await;
    // The write itself works.
    disk.fail_after(1, Failures::Once);
    assert!(engine.put("k".parse().unwrap(), "v".into()).await.is_err());
    assert_eq!(disk.repair(), 1);

    assert!(engine.delete("k".into()).await.is_err());
    let missing = vec![("k".to_string(), Expected::Exists)];
    let update = Update::new(missing, Vec::new()).unwrap();
    assert!(engine.main().update(update).await.is_err());

    drop(engine);
    let engine = LsmEngine::open_with(dir.path(), Options::default()).unwrap();
    assert!(engine.get("k".into()).await.unwrap().is_some());
}

/// Found by the tests above. After a failed sync, the system can keep on showing what it could
/// not save, and count it as saved. So a restarted server saw the change, went on from it, and
/// then lost it in a power loss, together with all that came after.
#[tokio::test]
async fn saves_again_what_a_failed_sync_may_have_lost() {
    for seed in 0..50 {
        let dir = tempdir().unwrap();
        let disk = Disk::watch(dir.path());
        let engine = LsmEngine::open_with(dir.path(), Options::default()).unwrap();
        engine.settle().await;
        engine.put("a".parse().unwrap(), "1".into()).await.unwrap();
        disk.fail_after(1, Failures::Once);
        assert!(engine.put("b".parse().unwrap(), "2".into()).await.is_err());
        drop(engine);

        let engine = LsmEngine::open_with(dir.path(), Options::default()).unwrap();
        assert!(engine.get("b".into()).await.unwrap().is_some());
        engine.put("c".parse().unwrap(), "3".into()).await.unwrap();
        let left = tempdir().unwrap();
        let mut rng = StdRng::seed_from_u64(seed);
        disk.lose_power(disk.events(), Some(&mut rng), left.path());

        let engine = LsmEngine::open_with(left.path(), Options::default())
            .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        for key in ["a", "b", "c"] {
            let found = engine.get(key.into()).await.unwrap();
            assert!(found.is_some(), "seed {seed}: lost {key}");
        }
    }
}
