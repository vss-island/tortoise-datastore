//! Sends random requests, one at a time, and compares each answer with the model.

use std::collections::VecDeque;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};

use crate::api::{short, Answer, Ask, Condition, Failure};
use crate::check::{branches_of, matching, prefix_of, transfer_branch, Accounts, Problem};
use crate::model::{changes, first_page, Bytes, Held, Merge, Model, OnConflict, Text, MAIN};
use crate::race;
use crate::resp::Client;
use crate::{Config, Shared};

/// The limit of the server.
const MAX_CHANGES: usize = 1000;
/// Far below the limit, so that this doesn't take too long.
const MAX_UPDATE_BYTES: usize = 256 * 1024;

/// A state that the store may have been in, from when it could first have been true until it
/// was certainly over.
#[derive(Clone)]
pub struct Moment {
    pub model: Model,
    pub from: Instant,
    pub until: Option<Instant>,
    /// Whether the request that leads to it still runs, so it may turn out to be wrong.
    pub is_pending: bool,
}

/// Oldest first. Holds only the current state, and the one that a running request leads to,
/// except during a backup.
pub type History = Arc<Mutex<Vec<Moment>>>;

pub fn moment(model: Model) -> Moment {
    Moment {
        model,
        from: Instant::now(),
        until: None,
        is_pending: false,
    }
}

pub struct Worker {
    number: usize,
    config: Config,
    shared: Arc<Shared>,
    history: History,
    rng: StdRng,
    keys: Vec<Text>,
    model: Model,
    address: String,
    client: Client,
    generation: u64,
    /// Versions that a key once had in a branch, and never has again.
    old_versions: VecDeque<(String, Text, Text)>,
    written: u64,
    last_answer: Instant,
    /// The last requests, to show when something is wrong.
    recent: VecDeque<String>,
}

fn holds(condition: &Condition, held: Option<&Held>) -> bool {
    match condition {
        Condition::Missing => held.is_none(),
        Condition::Exists => held.is_some(),
        Condition::Version(version) => {
            held.is_some_and(|held| held.version.as_ref() == Some(version))
        }
    }
}

type Checked = Result<(), String>;

fn same<T: PartialEq + std::fmt::Debug>(found: T, expected: T) -> Checked {
    if found == expected {
        return Ok(());
    }
    Err(format!(
        "got {}, expected {}",
        short(&found, 300),
        short(&expected, 300)
    ))
}

fn wrong(answer: &Answer) -> Checked {
    Err(format!("got {}", short(answer, 300)))
}

/// Versions of a key only go up in a branch.
fn newer(version: &str, old: Option<&Text>) -> Checked {
    let time = |version: &str| {
        let time = version.split('-').next().unwrap_or_default();
        u128::from_str_radix(time, 16).map_err(|e| format!("version {version}: {e}"))
    };
    match old {
        Some(old) if time(version)? <= time(old)? => {
            Err(format!("the new version {version} isn't newer than {old}"))
        }
        _ => time(version).map(|_| ()),
    }
}

impl Worker {
    pub fn new(number: usize, seed: u64, shared: Arc<Shared>, history: History) -> Worker {
        // Keys that are hard to escape, or to sort.
        let endings = [
            "",
            "/",
            "//x",
            " ",
            "?a=b&c",
            "%2F",
            "é",
            "\u{10FFFF}",
            "\"\\\n",
            "/../x",
        ];
        let prefix = prefix_of(number);
        let keys = (0..shared.config.keys)
            .map(|i| format!("{prefix}{:04}{}", i, endings[i % endings.len()]).into())
            .collect();
        let model = history.lock().unwrap()[0].model.clone();
        Worker {
            number,
            config: shared.config.clone(),
            shared,
            history,
            rng: StdRng::seed_from_u64(seed.wrapping_add(number as u64)),
            keys,
            model,
            address: String::new(),
            client: Client::new(""),
            generation: 0,
            old_versions: VecDeque::new(),
            written: 0,
            last_answer: Instant::now(),
            recent: VecDeque::new(),
        }
    }

    /// Works until the end of the test, or until something is wrong.
    pub fn run(mut self) {
        let result = self.reconnect().and_then(|()| {
            while !self.shared.finished.load(SeqCst) {
                self.step()?;
            }
            // The last check of everything. It keeps the earlier states, because a backup that is
            // still running may show one of them.
            self.note("check everything at the end".to_string());
            self.settle(vec![self.model.clone()])
        });
        if let Err(reason) = result {
            let requests: Vec<_> = self.recent.into();
            let requests = requests.join("\n  ");
            let number = self.number;
            self.shared.fail(format!(
                "worker {number}: {reason}\nIts last requests:\n  {requests}"
            ));
        }
    }

    fn step(&mut self) -> Checked {
        // These take much longer than the others.
        if self.rng.gen_ratio(self.config.races, 1000) {
            return self.race();
        }
        match self.rng.gen_range(0..100) {
            0..=24 => self.get(),
            25..=44 => self.put_or_delete(),
            45..=61 => self.update(),
            62 => {
                let branch = self.branch();
                self.change_many(&branch)
            }
            63..=71 => self.scan(),
            72..=75 => self.list_changes(),
            76..=81 => self.create(),
            82..=88 => self.merge(),
            89..=91 => self.drop_branch(),
            92..=97 => self.transfer(),
            _ => self.transfer_in_a_branch(),
        }
    }

    // Choices.

    fn branch(&mut self) -> String {
        if self.rng.gen_bool(0.15) {
            return MAIN.to_string();
        }
        if self.rng.gen_bool(0.02) {
            return self.any_name();
        }
        let index = self.rng.gen_range(0..self.model.branches.len());
        self.model.branches.keys().nth(index).unwrap().clone()
    }

    /// Whether or not there is such a branch.
    fn any_name(&mut self) -> String {
        let number = self.rng.gen_range(0..self.config.branches);
        format!("{}{number}", branches_of(self.number))
    }

    fn key(&mut self) -> Text {
        // A tenth of the keys get half of the requests.
        let few = self.keys.len().div_ceil(10);
        let count = if self.rng.gen() { few } else { self.keys.len() };
        self.keys[self.rng.gen_range(0..count)].clone()
    }

    fn value(&mut self) -> Bytes {
        self.written += 1;
        let written = self.written;
        if self.rng.gen_bool(0.2) {
            // Not text. Some of the bytes mean something in the protocol or in the log.
            let mut bytes = written.to_string().into_bytes();
            let len = self.rng.gen_range(0..200);
            bytes.extend((0..len).map(|_| match self.rng.gen_bool(0.3) {
                true => b"\r\n\t\0$*\"\\\xff\xc3"[self.rng.gen_range(0..10)],
                false => self.rng.gen(),
            }));
            return bytes.into();
        }
        let fill = |len: usize| format!("{written} {}", "v".repeat(len)).into();
        match self.rng.gen_range(0..1000) {
            // The same few values again, for merges of equal changes.
            0..=199 => ["", "same", "\u{0}\n\"é"][self.rng.gen_range(0..3)].into(),
            200..=994 => fill(self.rng.gen_range(0..200)),
            995..=998 => fill(self.rng.gen_range(0..50_000)),
            _ => fill(MAX_UPDATE_BYTES - 30),
        }
    }

    /// A condition on a key, which may or may not hold. `None` if the model can't tell.
    fn condition(&mut self, branch: &str, key: &Text) -> Option<Condition> {
        let held = self.model.branches.get(branch)?.values.get(key);
        let version = held.and_then(|held| held.version.clone());
        match self.rng.gen_range(0..10) {
            0 => Some(Condition::Missing),
            1 => Some(Condition::Exists),
            2..=3 => {
                let mut old = self.old_versions.iter();
                let old = old.find(|(b, k, _)| b == branch && k == key);
                old.map(|(_, _, version)| Condition::Version(version.clone()))
            }
            _ if held.is_none() => Some(Condition::Missing),
            _ => version.map(Condition::Version),
        }
    }

    fn remember_old(&mut self, branch: &str, key: &Text) {
        let held = self.model.branches.get(branch);
        let held = held.and_then(|branch| branch.values.get(key));
        if let Some(version) = held.and_then(|held| held.version.clone()) {
            self.old_versions
                .push_front((branch.to_string(), key.clone(), version));
            self.old_versions.truncate(100);
        }
    }

    // Requests that change nothing.

    fn get(&mut self) -> Checked {
        let (branch, key) = (self.branch(), self.key());
        let ask = Ask::Get {
            branch: branch.clone(),
            key: key.clone(),
        };
        self.read(ask, |model, answer| {
            let Some(branch) = model.branches.get_mut(&branch) else {
                return same(answer, &Answer::NoBranch);
            };
            let Some(held) = branch.values.get(&key) else {
                return same(answer, &Answer::NoKey);
            };
            let Answer::Value(value, version) = answer else {
                return wrong(answer);
            };
            same(value, &held.value)?;
            branch.values.check_version(&key, version.as_deref())
        })
    }

    fn scan(&mut self) -> Checked {
        let (branch, mut start, mut end) = (self.branch(), self.key(), self.key());
        // Now and then the range is the wrong way round, and so empty.
        if start > end && self.rng.gen_bool(0.9) {
            std::mem::swap(&mut start, &mut end);
        }
        let start = self.rng.gen::<bool>().then_some(start);
        let end = self.rng.gen::<bool>().then_some(end);
        let limit = self.rng.gen_range(1..=1000);
        let ask = Ask::Scan {
            branch: branch.clone(),
            prefix: prefix_of(self.number),
            start: start.clone(),
            end: end.clone(),
            limit,
        };
        self.read(ask, |model, answer| {
            let Some(branch) = model.branches.get_mut(&branch) else {
                return same(answer, &Answer::NoBranch);
            };
            let Answer::Keys(items, found_next) = answer else {
                return wrong(answer);
            };
            let expected = branch
                .values
                .iter()
                .filter(|(key, _)| start.as_ref().is_none_or(|start| *key >= start))
                .filter(|(key, _)| end.as_ref().is_none_or(|end| *key < end))
                .map(|(key, held)| (key, &held.value, key.len() + held.value.len()));
            let (count, next) = first_page(expected.clone().map(|(k, _, len)| (k, len)), limit);
            same(items.len(), count)?;
            for (item, (key, value, _)) in items.iter().zip(expected) {
                same((&item.key, &item.value), (key, value))?;
            }
            same(found_next.as_ref(), next)?;
            for item in items {
                branch
                    .values
                    .check_version(&item.key, Some(&item.version))?;
            }
            Ok(())
        })
    }

    fn list_changes(&mut self) -> Checked {
        let (branch, start) = (self.branch(), self.key());
        let limit = self.rng.gen_range(1..=1000);
        // In main this also lists what others changed, so it can't be compared.
        if branch == MAIN {
            return Ok(());
        }
        let ask = Ask::Changes {
            branch: branch.clone(),
            start: Some(start.clone()),
            limit,
        };
        self.read(ask, |model, answer| {
            let Some(branch) = model.branches.get(&branch) else {
                return same(answer, &Answer::NoBranch);
            };
            let mut expected = changes(&branch.base, &branch.values);
            expected.retain(|change| change.key >= start);
            let sizes = expected.iter().map(|change| {
                let values = [&change.before, &change.after].into_iter().flatten();
                let bytes: usize = values.map(|value| value.len()).sum();
                (&change.key, change.key.len() + bytes)
            });
            let (count, next) = first_page(sizes, limit);
            let next = next.cloned();
            expected.truncate(count);
            same(answer, &Answer::Changes(expected, next))
        })
    }

    // Requests that change something.

    fn put_or_delete(&mut self) -> Checked {
        let (branch, key) = (self.branch(), self.key());
        let value = self.rng.gen_bool(0.75).then(|| self.value());
        let condition = match self.rng.gen_bool(0.3) {
            true => self.condition(&branch, &key),
            false => None,
        };
        let ask = Ask::Set {
            branch: branch.clone(),
            key: key.clone(),
            value: value.clone(),
            condition: condition.clone(),
        };
        let mut after = self.model.clone();
        let Some(values) = after.branches.get_mut(&branch).map(|b| &mut b.values) else {
            return self.expect(ask, Answer::NoBranch);
        };
        if condition.is_some_and(|condition| !holds(&condition, values.get(&key))) {
            return self.expect(ask, Answer::Refused(Vec::new()));
        }
        if !values.set(&key, value.clone()) {
            return self.expect(ask, Answer::NoKey);
        }
        self.remember_old(&branch, &key);
        self.write(ask, after, |before, after, answer| {
            let Answer::Set(version) = answer else {
                return wrong(answer).map(|()| false);
            };
            if value.is_none() {
                return same(version, &None).map(|()| true);
            }
            let old = before.branches[&branch].values.get(&key);
            let old = old.and_then(|old| old.version.as_ref());
            newer(version.as_deref().unwrap_or(""), old)?;
            let values = &mut after.branches[&branch].values;
            values
                .check_version(&key, version.as_deref())
                .map(|()| true)
        })
    }

    /// Changes several keys at once, sometimes only if others are in a certain state.
    fn update(&mut self) -> Checked {
        let branch = self.branch();
        let most = if self.rng.gen_bool(0.05) {
            MAX_CHANGES
        } else {
            20
        };
        let count = self.rng.gen_range(1..=most);
        let mut picked: Vec<Text> = (0..count).map(|_| self.key()).collect();
        picked.sort();
        picked.dedup();
        picked.shuffle(&mut self.rng);
        let (mut list, mut bytes) = (Vec::new(), 0);
        for key in picked {
            let value = self.rng.gen_bool(0.8).then(|| self.value());
            // The names around them, and six bytes for a character that needs an escape.
            bytes += 60 + key.len() * 6 + value.as_ref().map_or(0, |value| value.len() + 20);
            if bytes > MAX_UPDATE_BYTES - 10_000 {
                break;
            }
            list.push((key, value));
        }
        if list.is_empty() {
            // The first value was too long. The server refuses to change nothing.
            return Ok(());
        }
        self.send_update(branch, list)
    }

    /// Writes or deletes up to 1,000 keys next to each other.
    fn change_many(&mut self, branch: &str) -> Checked {
        let list = self.many();
        self.send_update(branch.to_string(), list)
    }

    fn many(&mut self) -> Vec<(Text, Option<Bytes>)> {
        let start = self.rng.gen_range(0..self.keys.len());
        let count = self.rng.gen_range(1..=MAX_CHANGES);
        let delete = self.rng.gen_bool(0.4);
        self.written += 1;
        let value: Bytes = format!("many {}", self.written).into();
        let keys = self.keys[start..].iter().take(count);
        keys.map(|key| (key.clone(), (!delete).then(|| value.clone())))
            .collect()
    }

    fn send_update(&mut self, branch: String, list: Vec<(Text, Option<Bytes>)>) -> Checked {
        let (mut conditions, mut refused) = (Vec::new(), Vec::new());
        if self.rng.gen_bool(0.4) {
            for _ in 0..self.rng.gen_range(1..5) {
                let key = self.key();
                let Some(condition) = self.condition(&branch, &key) else {
                    continue;
                };
                let held = self.model.branches[&branch].values.get(&key);
                let version = match &condition {
                    Condition::Missing => None,
                    Condition::Version(version) => Some(version.clone()),
                    // Only for requests about one key.
                    Condition::Exists => continue,
                };
                if !holds(&condition, held) {
                    refused.push((key.clone(), held.cloned()));
                }
                conditions.push((key, version));
            }
        }
        let ask = Ask::Update {
            branch: branch.clone(),
            conditions,
            changes: list.clone(),
        };
        let mut after = self.model.clone();
        let Some(values) = after.branches.get_mut(&branch).map(|b| &mut b.values) else {
            return self.expect(ask, Answer::NoBranch);
        };
        if !refused.is_empty() {
            return self.read(ask, |_, answer| {
                let Answer::Refused(found) = answer else {
                    return wrong(answer);
                };
                same(found.len(), refused.len())?;
                for ((found, version), (key, held)) in found.iter().zip(&refused) {
                    same(found, key)?;
                    match held.as_ref().map(|held| &held.version) {
                        None => same(version, &None)?,
                        Some(None) => same(version.is_some(), true)?,
                        Some(known) => same(version, known)?,
                    }
                }
                Ok(())
            });
        }
        let mut changed = false;
        for (key, value) in &list {
            changed |= values.set(key, value.clone());
            self.remember_old(&branch, key);
        }
        let check = |before: &Model, after: &mut Model, answer: &Answer| {
            let Answer::Updated(found) = answer else {
                return wrong(answer);
            };
            same(found.len(), list.len())?;
            for ((found, version), (key, value)) in found.iter().zip(&list) {
                same(found, key)?;
                if value.is_none() {
                    same(version, &None)?;
                    continue;
                }
                let old = before.branches[&branch].values.get(key);
                let old = old.and_then(|old| old.version.as_ref());
                newer(version.as_deref().unwrap_or(""), old)?;
                let values = &mut after.branches[&branch].values;
                values.check_version(key, version.as_deref())?;
            }
            Ok(())
        };
        if changed {
            return self.write(ask, after, |before, after, answer| {
                check(before, after, answer).map(|()| true)
            });
        }
        self.read(ask, |model, answer| check(&model.clone(), model, answer))
    }

    fn create(&mut self) -> Checked {
        let (name, from) = (self.any_name(), self.branch());
        let ask = Ask::Create {
            name: name.clone(),
            from: from.clone(),
        };
        if !self.model.branches.contains_key(&from) {
            return self.expect(ask, Answer::NoBranch);
        }
        if self.model.branches.contains_key(&name) {
            return self.expect(ask, Answer::BranchExists);
        }
        let mut after = self.model.clone();
        after.create(&name, &from);
        // Versions in the new branch have nothing to do with those of an earlier one.
        self.old_versions.retain(|(branch, _, _)| *branch != name);
        self.change(ask, after, Answer::Created)
    }

    fn merge(&mut self) -> Checked {
        let name = self.branch();
        let (on_conflict, refresh) = (self.policy(), self.rng.gen_bool(0.4));
        let ask = Ask::Merge {
            name: name.clone(),
            on_conflict,
            refresh,
        };
        if name == MAIN {
            return self.expect(ask, Answer::IsMain);
        }
        if !self.model.branches.contains_key(&name) {
            return self.expect(ask, Answer::NoBranch);
        }
        let mut after = self.model.clone();
        match after.merge(&name, on_conflict, refresh) {
            Merge::NoParent => self.expect(ask, Answer::NoParent),
            Merge::Conflicts(listed, total) => self.expect(ask, Answer::Conflicts(listed, total)),
            Merge::Done(count) => {
                self.shared.merges.fetch_add(1, SeqCst);
                if refresh {
                    // It can bring back a version that the branch had before.
                    self.old_versions.retain(|(branch, _, _)| *branch != name);
                }
                self.change(ask, after, Answer::Merged(count))
            }
        }
    }

    fn drop_branch(&mut self) -> Checked {
        let name = self.branch();
        // A fifth of the branches stay for long, and with them what others have deleted since.
        if name.ends_with(['0', '5']) && self.rng.gen_bool(0.95) {
            return Ok(());
        }
        let ask = Ask::Drop { name: name.clone() };
        if name == MAIN {
            return self.expect(ask, Answer::IsMain);
        }
        let mut after = self.model.clone();
        if after.branches.remove(&name).is_none() {
            return self.expect(ask, Answer::NoBranch);
        }
        self.change(ask, after, Answer::Dropped)
    }

    /// Merges a branch with many changes, while other requests change it and its parent.
    fn race(&mut self) -> Checked {
        let name = self.branch();
        let generation = self.generation;
        let list = self.model.list();
        let Some(Some(parent)) = list.get(&name).cloned() else {
            return Ok(());
        };
        for _ in 0..self.rng.gen_range(1..5) {
            self.change_many(&name)?;
        }
        // Conflicts show best whether each request has seen the others.
        let grandparent = list.get(&parent).cloned().flatten();
        for branch in [Some(parent.clone()), grandparent].into_iter().flatten() {
            if self.rng.gen() {
                self.change_many(&branch)?;
            }
        }
        if self.generation != generation {
            return Ok(());
        }
        let mut lanes = vec![vec![self.random_merge(&name)]];
        if self.rng.gen_bool(0.3) {
            lanes[0].push(self.random_merge(&name));
        }
        if self.rng.gen_bool(0.3) {
            // The changes are still on their way to a data file when the branch gets others.
            let update = |changes| Ask::Update {
                branch: name.clone(),
                conditions: Vec::new(),
                changes,
            };
            let most = self.keys.chunks(MAX_CHANGES).take(3).map(|keys| {
                let value: Bytes = "all".into();
                let changes = keys.iter().map(|key| (key.clone(), Some(value.clone())));
                update(changes.collect())
            });
            lanes[0].splice(0..0, most);
        }
        if parent != MAIN && self.rng.gen_bool(0.5) {
            // Changes what the other one starts from, or what it changes.
            lanes.push(vec![self.random_merge(&parent)]);
        }
        for (branch, from) in [(&name, &parent), (&parent, &name)] {
            let mut steps = Vec::new();
            for _ in 0..self.rng.gen_range(0..4) {
                match self.rng.gen_range(0..20) {
                    0 => {
                        steps.push(Ask::Drop {
                            name: branch.clone(),
                        });
                        // Another one with the same name, which has nothing to do with it.
                        steps.push(Ask::Create {
                            name: branch.clone(),
                            from: MAIN.to_string(),
                        });
                    }
                    1 => steps.push(Ask::Create {
                        name: self.any_name(),
                        from: branch.clone(),
                    }),
                    2 => steps.push(self.random_merge(from)),
                    3..=5 => {
                        let many = self.many();
                        steps.push(Ask::Update {
                            branch: branch.clone(),
                            conditions: Vec::new(),
                            changes: many,
                        });
                    }
                    _ => {
                        let missing = self.rng.gen_bool(0.3).then(|| (self.key(), None));
                        let mut keys: Vec<_> = (0..5).map(|_| self.key()).collect();
                        keys.sort();
                        keys.dedup();
                        let changes = keys.into_iter().map(|key| {
                            let value = self.rng.gen_bool(0.7).then(|| "raced".into());
                            (key, value)
                        });
                        let changes = changes.collect();
                        steps.push(Ask::Update {
                            branch: branch.clone(),
                            conditions: missing.into_iter().collect(),
                            changes,
                        });
                    }
                }
            }
            lanes.push(steps);
        }

        // A backup that ends now has to wait, to get all states that it may show.
        let shared_history = self.history.clone();
        let mut history = shared_history.lock().unwrap();
        let from = Instant::now();
        let raced = race::run(&self.address, lanes);
        for line in raced.describe() {
            self.note(line);
        }
        let explained = raced.explain(&self.model, from);
        if explained.after.is_empty() {
            return Err("no order of the requests explains the answers".to_string());
        }
        let after = explained.after.iter().map(|moment| moment.model.clone());
        let after: Vec<_> = after.collect();
        self.shared.races.fetch_add(1, SeqCst);
        // Which of the versions are still current isn't known.
        self.old_versions.clear();
        if !self.shared.backing_up.load(SeqCst) {
            history.clear();
        } else if let Some(last) = history.last_mut() {
            // The first of the states between, which is the same, has its end.
            last.until = Some(from);
        }
        history.extend(explained.between);
        let before_these = history.len();
        history.extend(explained.after.iter().cloned());
        drop(history);
        if raced.lost {
            // The next server may make a backup before this is done.
            return self.recover(after);
        }
        // All requests were answered, so this is the same for all states.
        let from = explained.after[0].from;
        self.settle(after)?;
        if self.generation == generation {
            // Only one of them was right, and the next request goes on from that one.
            let mut history = shared_history.lock().unwrap();
            history.truncate(before_these);
            history.push(Moment {
                model: self.model.clone(),
                from,
                until: None,
                is_pending: false,
            });
        }
        Ok(())
    }

    fn random_merge(&mut self, name: &str) -> Ask {
        Ask::Merge {
            name: name.to_string(),
            on_conflict: self.policy(),
            refresh: self.rng.gen_bool(0.4),
        }
    }

    fn policy(&mut self) -> OnConflict {
        let policies = [OnConflict::Fail, OnConflict::Branch, OnConflict::Parent];
        policies[self.rng.gen_range(0..3)]
    }

    /// Finds out which of the states the running server is in.
    fn settle(&mut self, possible: Vec<Model>) -> Checked {
        match matching(
            &mut self.client,
            self.number,
            self.config.workers,
            possible.clone(),
        ) {
            Ok(mut found) => {
                self.model = found.swap_remove(0);
                Ok(())
            }
            Err(Problem::Wrong(reason)) => Err(reason),
            Err(Problem::Lost(_)) => self.recover(possible),
        }
    }

    // Changes to keys that all workers use.

    /// `at_least` is how many transfers had been seen before this could be the current state.
    fn accounts(&mut self, branch: &str, at_least: u64) -> Result<Option<Accounts>, String> {
        self.note(format!("read the accounts in {branch}"));
        let accounts = match Accounts::read(&mut self.client, branch, self.config.workers) {
            Ok(accounts) => accounts,
            Err(Problem::Wrong(reason)) => return Err(reason),
            Err(Problem::Lost(_)) => {
                self.recover(vec![self.model.clone()])?;
                return Ok(None);
            }
        };
        let (total, mine) = (accounts.total(), accounts.transfers[self.number].1);
        same(mine, self.model.transfers)?;
        // Whoever saw them had to wait until they were saved.
        if total < at_least {
            return Err(format!("{total} transfers, after {at_least} were seen"));
        }
        self.shared.transfers.fetch_max(total, SeqCst);
        Ok(Some(accounts))
    }

    /// The new values of two accounts and of this worker's count, with the versions they had.
    fn plan_transfer(&mut self, accounts: &Accounts) -> Vec<(Text, Bytes, Text)> {
        let amount = self.rng.gen_range(1..100);
        let mut pick = accounts.accounts.choose_multiple(&mut self.rng, 2);
        let mut planned = Vec::new();
        for sign in [-1, 1] {
            let (item, balance, count) = pick.next().unwrap();
            let (balance, count) = (balance + sign * amount, count + 1);
            let value = format!("{balance} {count} w{}", self.number).into();
            planned.push((item.key.clone(), value, item.version.clone()));
        }
        let (item, count) = &accounts.transfers[self.number];
        let value = (count + 1).to_string().into();
        planned.push((item.key.clone(), value, item.version.clone()));
        planned
    }

    fn transfer(&mut self) -> Checked {
        let seen = self.shared.transfers.load(SeqCst);
        let Some(accounts) = self.accounts(MAIN, seen)? else {
            return Ok(());
        };
        let planned = self.plan_transfer(&accounts);
        let mine = planned[2].0.clone();
        let mut after = self.model.clone();
        after.transfers += 1;
        let (mut conditions, mut changes) = (Vec::new(), Vec::new());
        for (key, value, version) in planned {
            conditions.push((key.clone(), Some(version)));
            changes.push((key, Some(value)));
        }
        let ask = Ask::Update {
            branch: MAIN.to_string(),
            conditions,
            changes,
        };
        self.write(ask, after, |_, _, answer| match answer {
            Answer::Updated(_) => Ok(true),
            // Nobody else changes the count of this worker.
            Answer::Refused(keys) if keys.iter().all(|(key, _)| *key != mine) => Ok(false),
            other => wrong(other).map(|()| false),
        })
    }

    /// The same with separate writes, in a branch that is then merged.
    fn transfer_in_a_branch(&mut self) -> Checked {
        let name = transfer_branch(self.number);
        let generation = self.generation;
        let seen = self.shared.transfers.load(SeqCst);
        let ask = Ask::Create {
            name: name.clone(),
            from: MAIN.to_string(),
        };
        self.expect(ask, Answer::Created)?;
        if self.generation != generation {
            // A crash came in between, and the branch is gone again.
            return Ok(());
        }
        let Some(accounts) = self.accounts(&name, seen)? else {
            return Ok(());
        };
        for (key, value, _) in self.plan_transfer(&accounts) {
            let ask = Ask::Set {
                branch: name.clone(),
                key,
                value: Some(value),
                condition: None,
            };
            self.read(ask, |_, answer| match answer {
                Answer::Set(Some(_)) => Ok(()),
                other => wrong(other),
            })?;
            if self.generation != generation {
                return Ok(());
            }
        }
        let mut after = self.model.clone();
        after.transfers += 1;
        let ask = Ask::Merge {
            name: name.clone(),
            on_conflict: OnConflict::Fail,
            refresh: false,
        };
        self.write(ask, after, |_, _, answer| match answer {
            Answer::Merged(3) => Ok(true),
            Answer::Conflicts(..) => Ok(false),
            other => wrong(other).map(|()| false),
        })?;
        if self.generation == generation {
            self.expect(Ask::Drop { name }, Answer::Dropped)?;
        }
        Ok(())
    }

    // Sending, and what to do when the server is gone.

    fn note(&mut self, what: String) {
        self.recent.push_back(what);
        if self.recent.len() > 20 {
            self.recent.pop_front();
        }
    }

    fn send(&mut self, ask: &Ask) -> Result<Answer, Failure> {
        self.note(short(ask, 300));
        let started = Instant::now();
        let sent = self.client.ask(ask);
        if let (Ok(answer), Some(last)) = (&sent, self.recent.back_mut()) {
            last.push_str(&format!(" -> {}", short(answer, 100)));
            self.last_answer = Instant::now();
            self.shared.answered(started.elapsed(), ask.is_write());
        }
        sent
    }

    /// Sends a request that doesn't change what the model describes.
    fn read(&mut self, ask: Ask, check: impl FnOnce(&mut Model, &Answer) -> Checked) -> Checked {
        match self.send(&ask) {
            Ok(answer) => {
                check(&mut self.model, &answer)?;
                // It may have told versions, which a backup has to show too.
                let mut history = self.history.lock().unwrap();
                history.last_mut().unwrap().model = self.model.clone();
                Ok(())
            }
            Err(_) => self.recover(vec![self.model.clone()]),
        }
    }

    /// The same if there is only one right answer.
    fn expect(&mut self, ask: Ask, expected: Answer) -> Checked {
        self.read(ask, |_, answer| same(answer, &expected))
    }

    /// Sends a request that leads to the state `after` and has only one right answer.
    fn change(&mut self, ask: Ask, after: Model, expected: Answer) -> Checked {
        self.write(ask, after, |_, _, answer| {
            same(answer, &expected).map(|()| true)
        })
    }

    /// Sends a request that leads to the state `after`. The check is given both states and
    /// tells whether the change was made.
    fn write(
        &mut self,
        ask: Ask,
        after: Model,
        check: impl FnOnce(&Model, &mut Model, &Answer) -> Result<bool, String>,
    ) -> Checked {
        {
            let mut history = self.history.lock().unwrap();
            if !self.shared.backing_up.load(SeqCst) {
                let old = history.len() - 1;
                history.drain(..old);
            }
            history.push(Moment {
                is_pending: true,
                ..moment(after.clone())
            });
        }
        match self.send(&ask) {
            Ok(answer) => {
                let mut after = after;
                let made = check(&self.model, &mut after, &answer)?;
                let mut history = self.history.lock().unwrap();
                let sent = history.pop().unwrap();
                if made {
                    history.last_mut().unwrap().until = Some(Instant::now());
                    // With the versions that the answer told.
                    history.push(Moment {
                        model: after.clone(),
                        is_pending: false,
                        ..sent
                    });
                    self.model = after;
                }
                Ok(())
            }
            Err(Failure::NotSent) => self.recover(vec![self.model.clone()]),
            Err(Failure::Unknown) => self.recover(vec![self.model.clone(), after]),
        }
    }

    /// Waits until there is a server that this worker hasn't lost yet.
    fn reconnect(&mut self) -> Checked {
        let (generation, address) = self.shared.wait_for_server(self.generation)?;
        self.generation = generation;
        self.client = Client::new(address.clone());
        self.address = address;
        Ok(())
    }

    /// After a crash: finds out which of the states the server is in. Everything
    /// that was confirmed has to be there.
    fn recover(&mut self, possible: Vec<Model>) -> Checked {
        self.note(format!(
            "check everything, {} possible states",
            possible.len()
        ));
        // It has been in that state since the crash, which was after the last answer. A backup
        // may show it before this worker notices the crash.
        let from = self.last_answer;
        loop {
            self.reconnect()?;
            let started = Instant::now();
            // What is left of a transfer isn't part of the model.
            let name = transfer_branch(self.number);
            let found = match self.client.ask(&Ask::Drop { name }) {
                Ok(Answer::Dropped | Answer::NoBranch) => matching(
                    &mut self.client,
                    self.number,
                    self.config.workers,
                    possible.clone(),
                ),
                Ok(other) => return wrong(&other),
                Err(failure) => Err(Problem::Lost(failure)),
            };
            match found {
                Ok(mut found) => {
                    self.model = found.swap_remove(0);
                    *self.history.lock().unwrap() = vec![Moment {
                        model: self.model.clone(),
                        from,
                        until: None,
                        is_pending: false,
                    }];
                    self.shared.checked(started.elapsed());
                    return Ok(());
                }
                Err(Problem::Wrong(reason)) => return Err(reason),
                Err(Problem::Lost(_)) => {}
            }
        }
    }
}

/// Finds one moment during the backup at which every worker's part was in one of its given
/// states.
pub fn common_moment(states: &[Vec<Moment>], started: Instant, ended: Instant) -> bool {
    let at = |time: Instant| {
        states.iter().all(|moments| {
            moments
                .iter()
                .any(|m| m.from <= time && m.until.is_none_or(|until| time <= until))
        })
    };
    // If there is one, it lasts from when the last of these states could begin.
    let moments = states.iter().flatten();
    let mut times = moments.map(|moment| moment.from.max(started));
    times.any(|time| time <= ended && at(time))
}
