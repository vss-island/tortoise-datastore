//! Which keys changed lately, for clients that want to hear about it.
//!
//! This is only in memory, and only the latest changes are kept. Each changed key has a number,
//! and a client goes on from the last number that it has got. If some of what came after that is
//! forgotten, or was never known here, the client is told so and reads everything again.
//!
//! The writer adds changes after reads can see them, and before it confirms them. So a client that
//! first gets a position and then reads misses nothing, but can hear about what it has seen already.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::mem::size_of;
use std::ops::Bound;
use std::str::FromStr;
use std::sync::Mutex;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;

use super::branches::Branches;
use super::history::random_hex;
use super::ids::BranchId;
use super::page::PageLimit;
use super::stored_index::is_entry;
use super::wal::Entry;
use super::Record;
use crate::error::DatastoreError;
use crate::Result;

/// How much memory the changes of all branches can take up, estimated.
const MAX_BYTES: usize = 16 * 1024 * 1024;
/// If a single entry changes more than this, clients read everything again.
const MAX_ENTRY_BYTES: usize = MAX_BYTES / 4;
/// What a key, or an entry, takes up in addition to its text.
const OVERHEAD: usize = 64;
/// How many changes to look at before writes get a turn.
const MAX_LOOK: usize = 4096;

/// A moment in the life of a store, to ask what has changed since then. It is only valid until the
/// server stops.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Position {
    run: String,
    number: u64,
}

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.run, self.number)
    }
}

impl FromStr for Position {
    type Err = DatastoreError;

    fn from_str(text: &str) -> Result<Position> {
        let (run, number) = text
            .split_once('-')
            .ok_or(DatastoreError::InvalidPosition)?;
        let number = number.parse();
        Ok(Position {
            run: run.to_string(),
            number: number.map_err(|_| DatastoreError::InvalidPosition)?,
        })
    }
}

/// Keys that changed, each one once, and the position to go on from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangedKeys {
    pub position: Position,
    pub keys: Vec<String>,
}

/// What an entry of the log changes in a branch.
pub enum Changed {
    Keys(Vec<String>),
    /// Too much to list.
    Everything,
}

/// The branch that the entry changes, if it does. To be called before the entry takes effect.
pub fn changed_by(entry: &Entry, branches: &Branches) -> Option<(BranchId, Changed)> {
    match entry {
        Entry::Write { branch, records } => Some((*branch, changed_keys(records.iter()))),
        Entry::Merge { branch, records } => Some((
            branches.by_id(*branch)?.parent,
            changed_keys(records.iter()),
        )),
        Entry::Create { id: branch, .. }
        | Entry::Refresh { branch, .. }
        | Entry::Drop { branch } => Some((*branch, Changed::Everything)),
        _ => None,
    }
}

pub fn changed_keys<'a>(records: impl Iterator<Item = &'a Record>) -> Changed {
    let mut bytes = 0;
    let mut keys = Vec::new();
    for record in records.filter(|record| !is_entry(&record.key)) {
        bytes += record.key.len() + OVERHEAD;
        if bytes > MAX_ENTRY_BYTES {
            return Changed::Everything;
        }
        keys.push(record.key.clone());
    }
    Changed::Keys(keys)
}

pub struct ChangeLog {
    /// Random, because after a restart nobody knows what changed before.
    run: String,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    /// Nothing is kept before the first client asks for a position.
    on: bool,
    /// The number of the last change.
    now: u64,
    /// The last change that is forgotten.
    forgotten: u64,
    bytes: usize,
    /// The last change of each entry, oldest first, and what the entry takes up.
    entries: VecDeque<(BranchId, u64, usize)>,
    branches: HashMap<BranchId, Kept>,
    waiting: HashMap<BranchId, Waiters>,
    next_waiter: u64,
}

#[derive(Default)]
struct Kept {
    /// When the branch was made, or became something else.
    since: u64,
    keys: VecDeque<(u64, String)>,
}

/// Hears of one change, once: the number of the change before it.
type Waiter = oneshot::Sender<u64>;

/// Who waits for a key of a branch, by the prefix that the key must have. There can be thousands,
/// so a change must not have to look at each of them.
#[derive(Default)]
struct Waiters(BTreeMap<String, BTreeMap<u64, Waiter>>);

impl Waiters {
    fn add(&mut self, prefix: &str, number: u64, waiter: Waiter) {
        let same = self.0.entry(prefix.to_string()).or_default();
        same.insert(number, waiter);
    }

    fn remove(&mut self, prefix: &str, number: u64) -> Option<Waiter> {
        let same = self.0.get_mut(prefix)?;
        let removed = same.remove(&number);
        if same.is_empty() {
            self.0.remove(prefix);
        }
        removed
    }

    /// Removes those that wait for this key, and adds them to `woken`.
    fn take(&mut self, key: &str, woken: &mut Vec<Waiter>) {
        let mut longest = key;
        loop {
            let range = (Bound::Unbounded, Bound::Included(longest));
            let Some((prefix, _)) = self.0.range::<str, _>(range).next_back() else {
                return;
            };
            let same = prefix.chars().zip(longest.chars());
            let same = same.take_while(|(a, b)| a == b);
            longest = &longest[..same.map(|(a, _)| a.len_utf8()).sum()];
            // Otherwise it comes after all shorter ones that the key starts with. Those that are
            // longer than what the two have in common would come after it.
            if prefix.len() == longest.len() {
                let found = self.0.remove(longest);
                woken.extend(found.into_iter().flat_map(BTreeMap::into_values));
            }
        }
    }

    fn into_all(self) -> impl Iterator<Item = Waiter> {
        self.0.into_values().flat_map(BTreeMap::into_values)
    }
}

impl Inner {
    fn add(&mut self, branch: BranchId, changed: Changed) {
        let before = self.now;
        let kept = self.branches.entry(branch).or_default();
        let mut bytes = OVERHEAD;
        let mut woken = Vec::new();
        match changed {
            Changed::Everything => {
                self.now += 1;
                kept.since = self.now;
                kept.keys.clear();
                let all = self.waiting.remove(&branch).unwrap_or_default();
                woken.extend(all.into_all());
            }
            Changed::Keys(keys) => {
                let mut waiters = self.waiting.get_mut(&branch);
                for key in keys {
                    if let Some(waiters) = &mut waiters {
                        waiters.take(&key, &mut woken);
                    }
                    self.now += 1;
                    bytes += key.len() + OVERHEAD;
                    kept.keys.push_back((self.now, key));
                }
                if waiters.is_some_and(|waiters| waiters.0.is_empty()) {
                    self.waiting.remove(&branch);
                }
            }
        }
        self.entries.push_back((branch, self.now, bytes));
        self.bytes += bytes;
        for waiter in woken {
            // It may have just stopped waiting.
            let _ = waiter.send(before);
        }
        self.forget_oldest();
    }

    fn forget_oldest(&mut self) {
        while self.bytes > MAX_BYTES {
            let Some((branch, last, bytes)) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= bytes;
            self.forgotten = last;
            let Some(kept) = self.branches.get_mut(&branch) else {
                continue;
            };
            while kept.keys.front().is_some_and(|(number, _)| *number <= last) {
                kept.keys.pop_front();
            }
            if kept.keys.is_empty() {
                // Else one with a few keys now would keep the room for many.
                kept.keys = VecDeque::new();
                if kept.since <= last {
                    self.branches.remove(&branch);
                }
            }
        }
    }

    /// Adds keys that changed after this number, and returns the number of the last one that it
    /// looked at, and whether that was the last one there is.
    fn look(
        &self,
        branch: BranchId,
        after: u64,
        prefix: &str,
        found: &mut Found,
    ) -> Result<(u64, bool)> {
        let kept = self.branches.get(&branch);
        let since = kept.map_or(0, |kept| kept.since);
        if after < self.forgotten.max(since) || after > self.now {
            return Err(DatastoreError::OldPosition);
        }
        let Some(kept) = kept else {
            return Ok((self.now, true));
        };
        let start = kept.keys.partition_point(|(number, _)| *number <= after);
        let mut last = after;
        for (number, key) in kept.keys.range(start..).take(MAX_LOOK) {
            if key.starts_with(prefix) && !found.add(key) {
                return Ok((last, false));
            }
            last = *number;
        }
        match kept.keys.len() - start > MAX_LOOK {
            true => Ok((last, false)),
            false => Ok((self.now, true)),
        }
    }
}

/// The keys for one answer.
struct Found {
    keys: Vec<String>,
    known: HashSet<String>,
    bytes: usize,
    limit: PageLimit,
}

impl Found {
    /// Returns false if there is no room for it.
    fn add(&mut self, key: &str) -> bool {
        if self.known.contains(key) {
            return true;
        }
        let is_full = self.keys.len() >= self.limit.items
            || (self.bytes + key.len() > self.limit.bytes && !self.keys.is_empty());
        if is_full {
            return false;
        }
        self.bytes += key.len();
        self.keys.push(key.to_string());
        self.known.insert(key.to_string());
        true
    }

    fn is_full(&self) -> bool {
        self.keys.len() >= self.limit.items
    }
}

/// Stops waiting when it is dropped.
struct Waiting<'a> {
    log: &'a ChangeLog,
    branch: BranchId,
    prefix: &'a str,
    number: u64,
    woken: oneshot::Receiver<u64>,
}

impl Waiting<'_> {
    /// Returns the number of the last change, or `None` if it has been woken before.
    fn stop(&self) -> Option<u64> {
        let mut inner = self.log.inner.lock().unwrap();
        let waiters = inner.waiting.get_mut(&self.branch)?;
        waiters.remove(self.prefix, self.number)?;
        if waiters.0.is_empty() {
            inner.waiting.remove(&self.branch);
        }
        Some(inner.now)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.stop();
    }
}

impl ChangeLog {
    pub fn new() -> Result<ChangeLog> {
        Ok(ChangeLog {
            run: random_hex(8)?,
            inner: Mutex::default(),
        })
    }

    fn position(&self, number: u64) -> Position {
        Position {
            run: self.run.clone(),
            number,
        }
    }

    /// Where the log is now, or `None` if it is not kept yet.
    pub fn now(&self) -> Option<Position> {
        let inner = self.inner.lock().unwrap();
        inner.on.then(|| self.position(inner.now))
    }

    /// From here on, the writer adds all changes.
    pub fn turn_on(&self) {
        self.inner.lock().unwrap().on = true;
    }

    /// Adds changes that belong together.
    pub fn add(&self, changes: Vec<(BranchId, Changed)>) {
        let mut inner = self.inner.lock().unwrap();
        for (branch, changed) in changes {
            inner.add(branch, changed);
        }
    }

    /// The store has become another one.
    pub fn forget_all(&self) {
        let mut inner = self.inner.lock().unwrap();
        let before = inner.now;
        let waiting = std::mem::take(&mut inner.waiting);
        *inner = Inner {
            on: inner.on,
            now: before + 1,
            forgotten: before + 1,
            next_waiter: inner.next_waiter,
            ..Inner::default()
        };
        for waiter in waiting.into_values().flat_map(Waiters::into_all) {
            let _ = waiter.send(before);
        }
    }

    /// The keys of the branch with this prefix that changed after the position. If there are
    /// none, it waits for one, but not for longer than `wait`.
    pub async fn changed_since(
        &self,
        branch: BranchId,
        position: &Position,
        prefix: &str,
        limit: PageLimit,
        wait: Duration,
    ) -> Result<ChangedKeys> {
        if position.run != self.run {
            return Err(DatastoreError::OldPosition);
        }
        let mut deadline = (!wait.is_zero()).then(|| Instant::now() + wait);
        let mut found = Found {
            keys: Vec::new(),
            known: HashSet::new(),
            bytes: 0,
            limit,
        };
        let mut number = position.number;
        loop {
            let waiting = {
                let mut inner = self.inner.lock().unwrap();
                let (last, is_end) = match inner.look(branch, number, prefix, &mut found) {
                    // Those found so far are right.
                    Err(_) if !found.keys.is_empty() => (number, true),
                    looked => looked?,
                };
                let is_stuck = last == number && !is_end;
                number = last;
                if is_stuck || found.is_full() || (is_end && !found.keys.is_empty()) {
                    break;
                }
                match (is_end, deadline) {
                    (true, None) => break,
                    (true, Some(deadline)) => {
                        let (wake, woken) = oneshot::channel();
                        let number = inner.next_waiter;
                        inner.next_waiter += 1;
                        let waiters = inner.waiting.entry(branch).or_default();
                        waiters.add(prefix, number, wake);
                        let waiting = Waiting {
                            log: self,
                            branch,
                            prefix,
                            number,
                            woken,
                        };
                        Some((waiting, deadline))
                    }
                    (false, _) => None,
                }
            };
            let Some((mut waiting, until)) = waiting else {
                tokio::task::yield_now().await;
                continue;
            };
            // Goes on from right before the change, because nothing else of interest has changed,
            // and what came earlier may be forgotten.
            if let Ok(Ok(before)) = tokio::time::timeout_at(until, &mut waiting.woken).await {
                number = before;
            } else if let Some(now) = waiting.stop() {
                number = now;
                break;
            } else {
                number = waiting.woken.try_recv().unwrap_or(number);
            }
            // The next look finds the change.
            deadline = None;
        }
        Ok(ChangedKeys {
            position: self.position(number),
            keys: found.keys,
        })
    }

    #[cfg(test)]
    fn waiting(&self) -> usize {
        let inner = self.inner.lock().unwrap();
        let waiters = inner.waiting.values().flat_map(|w| w.0.values());
        waiters.map(BTreeMap::len).sum()
    }
}

/// So that `OVERHEAD` is not far too low.
const _: () = assert!(size_of::<(u64, String)>() < OVERHEAD);

#[cfg(test)]
pub(super) mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use rand::{rngs::StdRng, Rng, SeedableRng};
    use tempfile::tempdir;

    use super::super::lsm::tests::{empty_model, random_step, Values, SMALL};
    use super::super::{Branch, BranchName, LsmEngine, Value};
    use super::*;

    const LONG: Duration = Duration::from_secs(60);
    const SHORT: Duration = Duration::from_millis(50);
    const NO_WAIT: Duration = Duration::ZERO;

    fn limit(items: usize) -> PageLimit {
        PageLimit {
            items,
            ..PageLimit::MAX
        }
    }

    fn keys(keys: &[&str]) -> Changed {
        Changed::Keys(keys.iter().map(|key| key.to_string()).collect())
    }

    fn new_log() -> Arc<ChangeLog> {
        let log = ChangeLog::new().unwrap();
        log.turn_on();
        Arc::new(log)
    }

    impl ChangeLog {
        /// The keys and the number of the position, without waiting.
        async fn since(&self, id: BranchId, number: u64, items: usize) -> Option<(String, u64)> {
            let position = self.position(number);
            let changed = self.changed_since(id, &position, "", limit(items), NO_WAIT);
            match changed.await {
                Ok(changed) => Some((changed.keys.join(" "), changed.position.number)),
                Err(DatastoreError::OldPosition) => None,
                Err(e) => panic!("{e}"),
            }
        }
    }

    /// Copies of all branches that are kept up to date with what they say has changed.
    #[derive(Default)]
    pub struct Mirror {
        branches: BTreeMap<BranchName, (Position, Values)>,
        pub reads: usize,
        pub updates: usize,
    }

    async fn all(branch: &Branch) -> Values {
        let records = branch.scan(Bound::Unbounded, Bound::Unbounded, usize::MAX);
        let records = records.await.unwrap().into_iter();
        let records = records.filter(|record| !is_entry(&record.key));
        records.map(|r| (r.key, r.value.unwrap())).collect()
    }

    impl Mirror {
        /// Catches up, and compares the copies with the branches.
        pub async fn check(&mut self, engine: &LsmEngine, rng: &mut StdRng) {
            let names: Vec<_> = engine.branches().into_iter().map(|b| b.name).collect();
            self.branches.retain(|name, _| names.contains(name));
            for name in names {
                let branch = engine.branch(name.clone());
                loop {
                    let Some((position, values)) = self.branches.get_mut(&name) else {
                        let position = branch.position().await.unwrap();
                        let copy = (position, all(&branch).await);
                        self.branches.insert(name.clone(), copy);
                        self.reads += 1;
                        break;
                    };
                    let limit = limit(rng.gen_range(1..20));
                    let changed = branch.changed_since(position, "", limit, NO_WAIT);
                    let changed = match changed.await {
                        Ok(changed) => changed,
                        Err(DatastoreError::OldPosition) => {
                            self.branches.remove(&name);
                            continue;
                        }
                        Err(e) => panic!("{e}"),
                    };
                    *position = changed.position;
                    if changed.keys.is_empty() {
                        break;
                    }
                    self.updates += 1;
                    for key in changed.keys {
                        match branch.get(key.clone()).await.unwrap() {
                            Some(record) => values.insert(key, record.value.unwrap()),
                            None => values.remove(&key),
                        };
                    }
                }
                assert_eq!(self.branches[&name].1, all(&branch).await, "{name}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn copies_of_all_branches_stay_up_to_date() {
        let (mut reads, mut updates) = (0, 0);
        for seed in 0..10 {
            let mut rng = StdRng::seed_from_u64(seed);
            let dir = tempdir().unwrap();
            let mut engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
            let (mut model, mut mirror) = (empty_model(), Mirror::default());
            for step in 0..600 {
                random_step(&engine, &mut model, &mut rng, step).await;
                if rng.gen_bool(0.1) {
                    mirror.check(&engine, &mut rng).await;
                }
                if rng.gen_bool(0.005) {
                    drop(engine);
                    engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
                }
            }
            reads += mirror.reads;
            updates += mirror.updates;
        }
        println!("{reads} reads of a branch, {updates} updates");
        assert!(reads > 100 && updates > 500);
    }

    /// Writes go on all the time, also from merges that are prepared on another thread.
    #[tokio::test(flavor = "multi_thread")]
    async fn whoever_waits_misses_nothing() {
        let dir = tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        let mut followers = Vec::new();
        for items in [1, 3, 1000, 1000] {
            let main = engine.main();
            let mut position = main.position().await.unwrap();
            followers.push(tokio::spawn(async move {
                let mut values = all(&main).await;
                while !values.contains_key("k-end") {
                    let changed = main.changed_since(&position, "k", limit(items), LONG);
                    let changed = changed.await.unwrap();
                    assert!(!changed.keys.is_empty());
                    position = changed.position;
                    for key in changed.keys {
                        match main.get(key.clone()).await.unwrap() {
                            Some(record) => values.insert(key, record.value.unwrap()),
                            None => values.remove(&key),
                        };
                    }
                }
                values
            }));
        }
        let mut writers = Vec::new();
        for writer in 0..4 {
            let engine = engine.clone();
            writers.push(tokio::spawn(async move {
                let main = engine.main();
                for i in 0..200 {
                    let key = format!("k{}", i * (writer + 1) % 50);
                    if i % 20 == 0 {
                        let name: BranchName = format!("b{writer}").parse().unwrap();
                        let branch = main.create_branch(name).await.unwrap();
                        for j in 0..15 {
                            let key = format!("k{writer}-{j}").parse().unwrap();
                            let value = Value::from(format!("{i}").as_str());
                            branch.put(key, value).await.unwrap();
                        }
                        let on_conflict = super::super::OnConflict::UseBranch;
                        branch.merge(on_conflict).await.unwrap();
                        branch.drop_branch().await.unwrap();
                    } else if i % 3 == 0 {
                        main.delete(key).await.unwrap();
                    } else {
                        let value = Value::from(format!("{writer} {i}").as_str());
                        main.put(key.parse().unwrap(), value).await.unwrap();
                    }
                    main.put("other".parse().unwrap(), "x".into())
                        .await
                        .unwrap();
                }
            }));
        }
        for writer in writers {
            writer.await.unwrap();
        }
        let main = engine.main();
        main.put("k-end".parse().unwrap(), "x".into())
            .await
            .unwrap();
        let mut expected = all(&main).await;
        expected.remove("other");
        for follower in followers {
            let mut found = follower.await.unwrap();
            found.remove("other");
            assert_eq!(found, expected);
        }
        assert_eq!(engine.main().change_log().waiting(), 0);
    }

    #[tokio::test]
    async fn answers_have_each_key_once_and_can_be_cut_anywhere() {
        let log = new_log();
        let (a, b) = (BranchId::MAIN, BranchId::MAIN.next());
        log.add(vec![(a, keys(&["x", "y"])), (b, keys(&["z"]))]);
        log.add(vec![(a, keys(&["x", "w"]))]);
        let found = |keys: &str, number| Some((keys.to_string(), number));
        assert_eq!(log.since(a, 0, 9).await, found("x y w", 5));
        assert_eq!(log.since(b, 0, 9).await, found("z", 5));
        assert_eq!(log.since(a, 0, 1).await, found("x", 1));
        assert_eq!(log.since(a, 0, 2).await, found("x y", 4));
        assert_eq!(log.since(a, 4, 1).await, found("w", 5));
        assert_eq!(log.since(a, 5, 1).await, found("", 5));
        assert_eq!(log.since(a, 6, 1).await, None);

        // A single key can be larger than a page.
        let position = log.position(0);
        let tiny = PageLimit { items: 9, bytes: 0 };
        let changed = log.changed_since(a, &position, "", tiny, NO_WAIT).await;
        assert_eq!(changed.unwrap().keys, ["x"]);
        // More than what is looked at in one go.
        let many: Vec<_> = (0..3 * MAX_LOOK).map(|i| format!("n{i}")).collect();
        log.add(vec![(a, Changed::Keys(many)), (a, keys(&["last"]))]);
        let changed = log.changed_since(a, &position, "l", limit(9), LONG).await;
        assert_eq!(changed.unwrap().keys, ["last"]);
    }

    #[tokio::test]
    async fn forgets_the_oldest_changes_and_says_so() {
        let log = new_log();
        let (a, b) = (BranchId::MAIN, BranchId::MAIN.next());
        log.add(vec![(a, keys(&["first"])), (b, keys(&["first"]))]);
        log.add(vec![(b, Changed::Everything)]);
        assert_eq!(log.since(b, 2, 9).await, None);
        assert_eq!(log.since(b, 3, 9).await, Some((String::new(), 3)));

        let position = log.position(3);
        let (waiting, ()) = tokio::join!(
            log.changed_since(b, &position, "wanted", limit(9), LONG),
            async {
                // So many that the position is forgotten in the meantime.
                let mut number = 3;
                while log.inner.lock().unwrap().forgotten <= 3 {
                    log.add(vec![(a, keys(&["x"; 100])), (b, keys(&["other"]))]);
                    number += 101;
                    tokio::task::yield_now().await;
                }
                let inner = log.inner.lock().unwrap();
                assert!(inner.bytes <= MAX_BYTES && inner.bytes > MAX_BYTES * 9 / 10);
                assert_eq!(inner.now, number);
                drop(inner);
                log.add(vec![(b, keys(&["wanted"]))]);
            }
        );
        assert_eq!(waiting.unwrap().keys, ["wanted"]);
        assert_eq!(log.since(a, 3, 9).await, None);

        // What is not in use any more leaves nothing.
        log.add(vec![(b, Changed::Everything)]);
        while log.inner.lock().unwrap().branches.contains_key(&b) {
            log.add(vec![(a, keys(&["x"; 100]))]);
        }
        log.forget_all();
        assert_eq!(log.inner.lock().unwrap().bytes, 0);
        let now = log.now().unwrap().number;
        assert_eq!(log.since(a, now - 1, 9).await, None);
        assert_eq!(log.since(a, now, 9).await, Some((String::new(), now)));
        assert_ne!(new_log().run, log.run);
    }

    #[tokio::test]
    async fn waits_no_longer_than_asked_and_leaves_nothing_behind() {
        let log = new_log();
        let id = BranchId::MAIN;
        let position = log.position(0);
        let wait = |prefix, time| log.changed_since(id, &position, prefix, limit(9), time);
        let (changed, ()) = tokio::join!(wait("a", SHORT), async {
            tokio::task::yield_now().await;
            log.add(vec![(id, keys(&["b"]))]);
        });
        // The next question goes on from there.
        assert_eq!(changed.unwrap().position.number, 1);

        let given_up = tokio::time::timeout(SHORT, wait("a", LONG)).await;
        assert!(given_up.is_err());
        assert_eq!(log.waiting(), 0);
        for change in [true, false] {
            let (changed, ()) = tokio::join!(wait("a", LONG), async {
                tokio::task::yield_now().await;
                match change {
                    true => log.add(vec![(id, Changed::Everything)]),
                    false => log.forget_all(),
                }
            });
            assert!(changed.is_err());
            assert_eq!(log.waiting(), 0);
        }
    }

    /// Few letters, so that many prefixes fit, and one with several bytes.
    #[test]
    fn a_key_wakes_exactly_those_whose_prefix_it_has() {
        let mut rng = StdRng::seed_from_u64(1);
        let mut text = |most| -> String {
            let letters = ['a', 'b', '\u{e9}', '\u{ea}'];
            let len = rng.gen_range(0..=most);
            (0..len).map(|_| letters[rng.gen_range(0..4)]).collect()
        };
        let mut all_woken = 0;
        for _ in 0..2000 {
            let mut waiters = Waiters::default();
            let mut waiting: Vec<_> = (0..12)
                .map(|number| {
                    let (wake, woken) = oneshot::channel();
                    let prefix = text(4);
                    waiters.add(&prefix, number, wake);
                    (prefix, number, woken)
                })
                .collect();
            let key = text(6);
            let mut woken = Vec::new();
            waiters.take(&key, &mut woken);
            all_woken += woken.len();
            woken.into_iter().for_each(|w| w.send(7).unwrap());
            for (prefix, number, woken) in &mut waiting {
                let is_woken = woken.try_recv().is_ok();
                assert_eq!(is_woken, key.starts_with(&*prefix), "{key:?} {prefix:?}");
                assert_eq!(waiters.remove(prefix, *number).is_some(), !is_woken);
            }
            assert!(waiters.0.is_empty());
        }
        assert!(all_woken > 2000);
    }

    #[test]
    fn only_reads_positions_that_it_made() {
        for wrong in ["", "5", "a-", "a-b", "a--1", "a-1-2"] {
            assert!(wrong.parse::<Position>().is_err(), "{wrong:?}");
        }
        let position = new_log().now().unwrap();
        assert_eq!(position.to_string().parse::<Position>().unwrap(), position);
    }
}
