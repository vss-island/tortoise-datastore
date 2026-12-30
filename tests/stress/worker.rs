//! Sends random requests, one at a time, and compares each answer with the model.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};

use crate::api::{short, Answer, Ask, Condition, Failure};
use crate::check::expiring_branch;
use crate::check::{branches_of, matching, prefix_of, transfer_branch, Accounts, Problem};
use crate::model::{
    changes, expiry, first_page, Bytes, Held, Merge, Model, OnConflict, Text, Values, MAIN,
};
use crate::race;
use crate::resp::Client;
use crate::vectors::{self, shown_change, shown_key, Added, Query, Shape, Target, DISTANCES};
use crate::{Config, Shared};

/// The limit of the server.
const MAX_CHANGES: usize = 1000;
/// Far more than it takes until the server drops a branch that has expired.
const EXPIRY_TAKES: Duration = Duration::from_secs(20);
/// Names of sets that are only used once start with this, after the prefix.
const NEW_SET: &str = "new";
/// Far below the limit, so that this doesn't take too long.
const MAX_UPDATE_BYTES: usize = 256 * 1024;

/// What the field `t` of some values has in its list.
const TEXTS: [&str; 4] = ["a", "b", "c", "\u{0}\n\"é"];

/// What the field `w` of some vectors is made of, and what searches look for.
const WORDS: [&str; 9] = [
    "soup", "Soup", "E1042", "a", "é", "ÜBER", "東", "京", "deploy",
];
/// How long the server waits for a change, in milliseconds. One is always made before that.
const WAIT: u64 = 20_000;
/// The server only remembers the latest changes, but always more than those of this many requests.
const REMEMBERED: u64 = 500;

/// A client that wants to hear about all changes to a branch.
struct Listener {
    branch: String,
    /// Another branch with this name has another one.
    id: u64,
    generation: u64,
    /// Only listens to keys with this.
    prefix: Option<String>,
    position: Text,
    /// How many requests all workers had sent before this.
    requests: u64,
    /// What it knows of the branch.
    seen: Values,
}

/// Whether a scan for this text finds the value.
fn has_text(value: &[u8], text: &str) -> bool {
    let json = serde_json::from_slice::<serde_json::Value>(value).unwrap_or_default();
    let texts = json["t"].as_array().map_or(&[][..], Vec::as_slice);
    texts.iter().any(|found| found == text)
}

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
/// except while there are watchers.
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
    /// When this worker found the current server.
    connected: Instant,
    /// When the branch that expires soon was made, and for how many seconds.
    expiring: Option<(Instant, u64)>,
    listener: Option<Listener>,
    /// Whether the branch of the listener may have been refreshed.
    may_be_refreshed: bool,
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
            connected: Instant::now(),
            expiring: None,
            listener: None,
            may_be_refreshed: false,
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
        match self.rng.gen_range(0..134) {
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
            98..=99 => self.transfer_in_a_branch(),
            100..=106 => self.add_vectors(),
            107..=109 => self.change_vector(),
            110..=111 => self.drop_set(),
            112 => {
                let (branch, set) = (self.branch(), self.set());
                self.create_set(branch, set)
            }
            113..=119 => self.search(),
            124 => self.change_index(),
            125 => self.expire(),
            126..=127 => self.use_expiring(),
            128..=132 => self.hear(),
            133 => self.wait_for_change(),
            _ => self.list_vectors(),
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
            0..=99 => ["", "same", "\u{0}\n\"é"][self.rng.gen_range(0..3)].into(),
            100..=299 => {
                let mut texts = TEXTS.to_vec();
                texts.shuffle(&mut self.rng);
                texts.truncate(self.rng.gen_range(0..=2));
                let written = self.rng.gen::<bool>().then_some(written);
                serde_json::json!({ "n": written, "t": texts })
                    .to_string()
                    .into()
            }
            300..=994 => fill(self.rng.gen_range(0..200)),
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
        let text = *TEXTS.choose(&mut self.rng).unwrap();
        let text = self.rng.gen::<bool>().then_some(text);
        let ask = Ask::Scan {
            branch: branch.clone(),
            prefix: prefix_of(self.number),
            start: start.clone(),
            end: end.clone(),
            text,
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
                .filter(|(key, _)| !key.starts_with('\0'))
                .filter(|(key, _)| start.as_ref().is_none_or(|start| *key >= start))
                .filter(|(key, _)| end.as_ref().is_none_or(|end| *key < end))
                .filter(|(_, held)| text.is_none_or(|text| has_text(&held.value, text)))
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
        // Sets of vectors come before all other keys.
        let start = self.rng.gen::<bool>().then_some(start);
        let limit = self.rng.gen_range(1..=1000);
        // In main this also lists what others changed, so it can't be compared.
        if branch == MAIN {
            return Ok(());
        }
        let ask = Ask::Changes {
            branch: branch.clone(),
            start: start.clone(),
            limit,
        };
        self.read(ask, |model, answer| {
            let Some(branch) = model.branches.get(&branch) else {
                return same(answer, &Answer::NoBranch);
            };
            let mut expected = changes(&branch.base, &branch.values);
            expected.retain(|change| start.as_ref().is_none_or(|start| change.key >= *start));
            let sizes = expected.iter().map(|change| {
                let values = [&change.before, &change.after].into_iter().flatten();
                let bytes: usize = values.map(|value| value.len()).sum();
                (&change.key, change.key.len() + bytes)
            });
            let (count, next) = first_page(sizes, limit);
            let next = next.cloned();
            expected.truncate(count);
            let expected = expected.into_iter().map(shown_change).collect();
            same(answer, &Answer::Changes(expected, next))
        })
    }

    /// Begins to listen to a branch, or asks what has changed there. No change may be missing, but
    /// it can hear of what has changed back again.
    fn hear(&mut self) -> Checked {
        let Some(listener) = self.listener.take() else {
            let branch = self.branch();
            return self.listen(branch);
        };
        let prefix = &listener.prefix;
        let limit = [1, 10, 1000][self.rng.gen_range(0..3)];
        let mut position = listener.position.clone();
        let mut heard = HashSet::new();
        loop {
            let ask = Ask::Hear {
                branch: listener.branch.clone(),
                since: Some(position.clone()),
                prefix: prefix.clone(),
                limit,
                wait: 0,
            };
            let generation = self.generation;
            let requests = self.shared.requests() - listener.requests;
            let may_be_old = self.may_be_refreshed || requests > REMEMBERED;
            let mut next = None;
            self.read(ask, |model, answer| {
                let branch = model.branches.get(&listener.branch);
                let must_be_old = listener.generation != generation
                    || branch.is_some_and(|branch| branch.id != listener.id);
                match answer {
                    Answer::NoBranch if branch.is_none() => Ok(()),
                    Answer::OldPosition if must_be_old || may_be_old => Ok(()),
                    Answer::Heard(position, keys) if !must_be_old && branch.is_some() => {
                        next = Some((position.clone(), keys.clone()));
                        Ok(())
                    }
                    _ => wrong(answer),
                }
            })?;
            if self.generation != generation {
                return Ok(());
            }
            let Some((after, keys)) = next else {
                let is_there = self.model.branches.contains_key(&listener.branch);
                return match is_there {
                    true => self.listen(listener.branch),
                    false => Ok(()),
                };
            };
            if keys.is_empty() {
                break;
            }
            if keys.len() > limit {
                return Err(format!("heard of {} keys, which are too many", keys.len()));
            }
            // An element can be listed twice if its set was dropped and made again.
            let mut others: Vec<_> = keys.iter().filter(|k| k.starts_with('w')).collect();
            others.sort();
            if let Some(twice) = others.windows(2).find(|pair| pair[0] == pair[1]) {
                return Err(format!("heard twice of {:?}", twice[0]));
            }
            if let Some(prefix) = prefix {
                if let Some(key) = keys.iter().find(|key| !key.starts_with(prefix)) {
                    return Err(format!("heard of {key:?}, which doesn't start with that"));
                }
            }
            position = after;
            heard.extend(keys);
        }
        let values = &self.model.branches[&listener.branch].values;
        for change in changes(&listener.seen, values) {
            let is_wanted = prefix.as_ref().is_none_or(|p| change.key.starts_with(p));
            if is_wanted && !heard.contains(&shown_key(&change.key)) {
                return Err(format!("did not hear of the change of {:?}", change.key));
            }
        }
        self.shared.heard.fetch_add(heard.len() as u64, SeqCst);
        if self.rng.gen_bool(0.2) {
            // Now and then another branch.
            return Ok(());
        }
        self.listener = Some(Listener {
            position,
            requests: self.shared.requests(),
            seen: values.clone(),
            ..listener
        });
        self.may_be_refreshed = false;
        Ok(())
    }

    fn listen(&mut self, branch: String) -> Checked {
        if !self.model.unknown.is_empty() {
            // Learning the generation of a set would look like a change.
            return Ok(());
        }
        let ask = Ask::Hear {
            branch: branch.clone(),
            since: None,
            prefix: None,
            limit: 1000,
            wait: 0,
        };
        // Main has the changes of others too.
        let of_mine = branch == MAIN || self.rng.gen();
        let prefix = of_mine.then(|| prefix_of(self.number));
        let requests = self.shared.requests();
        let mut position = None;
        self.read(ask, |model, answer| match answer {
            Answer::NoBranch if !model.branches.contains_key(&branch) => Ok(()),
            Answer::Heard(now, keys) if keys.is_empty() => {
                position = Some(now.clone());
                Ok(())
            }
            _ => wrong(answer),
        })?;
        self.listener = position.and_then(|position| {
            let held = self.model.branches.get(&branch)?;
            Some(Listener {
                id: held.id,
                seen: held.values.clone(),
                generation: self.generation,
                prefix,
                position,
                requests,
                branch,
            })
        });
        self.may_be_refreshed = false;
        Ok(())
    }

    /// Changes a key while another client waits for that.
    fn wait_for_change(&mut self) -> Checked {
        let branch = self.branch();
        self.listen(branch.clone())?;
        let Some(listener) = self.listener.take() else {
            return Ok(());
        };
        let key = self.key();
        let prefix = match self.rng.gen() {
            true => key.to_string(),
            false => prefix_of(self.number),
        };
        let ask = Ask::Hear {
            branch: branch.clone(),
            since: Some(listener.position),
            prefix: Some(prefix),
            limit: 1000,
            wait: WAIT,
        };
        let address = self.address.clone();
        let started = Instant::now();
        let waiting = thread::spawn(move || {
            let answer = Client::new(address).ask(&ask);
            (answer, started.elapsed())
        });
        // Mostly it is waiting by then.
        thread::sleep(Duration::from_millis(self.rng.gen_range(0..3)));
        let value = self.value();
        let written = self.set_key(branch, key.clone(), Some(value), None);
        let answer = waiting.join();
        written?;
        let (answer, took) = answer.map_err(|_| "the waiting client panicked".to_string())?;
        if self.generation != listener.generation {
            return Ok(());
        }
        self.shared.waits.fetch_add(1, SeqCst);
        match answer {
            // The server was killed after the change.
            Err(_) => Ok(()),
            // Or it was told to stop, which it does without waiting for this.
            Ok(Answer::Unexpected(message)) if message.starts_with("CLOSED ") => Ok(()),
            Ok(Answer::Heard(_, keys))
                if keys == [key.clone()] && took < Duration::from_millis(WAIT) =>
            {
                Ok(())
            }
            Ok(answer) => Err(format!(
                "waited {took:?} for a change of {key:?} and got {}",
                short(&answer, 300)
            )),
        }
    }

    // Sets of vectors.

    fn set(&mut self) -> String {
        let name = vectors::SETS.choose(&mut self.rng).unwrap();
        prefix_of(self.number) + name
    }

    fn element(&mut self) -> Text {
        // Some are not easy to tell from what is around them in the key.
        let special = ["", "\0", "1:2:cosine\0a", "é", "[b"];
        match self.rng.gen_range(0..150) {
            number if number < special.len() => special[number].into(),
            number => format!("{number:03}").into(),
        }
    }

    fn numbers(&mut self, dimensions: usize) -> Vec<f32> {
        match self.rng.gen_range(0..10) {
            0 => vec![0.0; dimensions],
            // The same few again, for equal scores and for merges of equal changes.
            1..=2 => vec![1.0; dimensions],
            _ => {
                let numbers = (0..dimensions).map(|_| self.rng.gen_range(-1.0..1.0));
                numbers.collect()
            }
        }
    }

    fn attributes(&mut self) -> Text {
        match self.rng.gen_bool(0.2) {
            true => "".into(),
            false => {
                let n = self.rng.gen_range(0..100);
                let words = match self.rng.gen_range(0..10) {
                    0..=2 => return format!(r#"{{"n": {n}}}"#).into(),
                    3 => serde_json::json!(n),
                    4 => serde_json::json!([self.words(3), n, self.words(3)]),
                    _ => self.words(12).into(),
                };
                serde_json::json!({ "n": n, "w": words }).to_string().into()
            }
        }
    }

    fn words(&mut self, most: usize) -> String {
        let mut text = String::new();
        for _ in 0..self.rng.gen_range(0..=most) {
            text += WORDS.choose(&mut self.rng).unwrap();
            text += [" ", ", ", "-", "\n"].choose(&mut self.rng).unwrap();
        }
        text
    }

    /// The number of dimensions that a vector must have, or now and then a wrong one.
    fn dimensions(&mut self, branch: &str, set: &str) -> usize {
        let held = self.model.branches.get(branch);
        let found = held.and_then(|branch| vectors::find(&branch.values, set));
        match found {
            Some(set) if self.rng.gen_bool(0.97) => set.shape.dimensions,
            // The server keeps those with more than 128 in another form.
            _ => [2, 16, 150][self.rng.gen_range(0..3)],
        }
    }

    fn vectors_to_add(&mut self, branch: String, most: usize) -> Ask {
        let set = self.set();
        let dimensions = self.dimensions(&branch, &set);
        let mut elements: Vec<_> = (0..self.rng.gen_range(1..=most))
            .map(|_| self.element())
            .collect();
        elements.sort();
        elements.dedup();
        let added = elements.into_iter().map(|element| Added {
            element,
            numbers: self.numbers(dimensions),
            attributes: self.rng.gen_bool(0.7).then(|| self.attributes()),
        });
        let added = added.collect();
        self.written += 1;
        Ask::AddVectors {
            branch,
            set,
            added,
            unknown: self.written + 1,
        }
    }

    fn add_vectors(&mut self) -> Checked {
        let branch = self.branch();
        let set = self.set();
        let held = self.model.branches.get(&branch);
        let is_missing = held.is_some_and(|held| vectors::find(&held.values, &set).is_none());
        if is_missing && self.rng.gen_bool(0.6) {
            // Else nearly all of them would compare by cosine.
            return self.create_set(branch, set);
        }
        let most = [1, 5, 100][self.rng.gen_range(0..3)];
        let ask = self.vectors_to_add(branch.clone(), most);
        let Ask::AddVectors { unknown, .. } = ask else {
            unreachable!()
        };
        self.change_and_learn(ask, branch, unknown)
    }

    fn set_to_create(&mut self, branch: String, set: String) -> Ask {
        let shape = Shape {
            dimensions: self.dimensions(&branch, &set),
            distance: *DISTANCES.choose(&mut self.rng).unwrap(),
        };
        self.written += 1;
        Ask::CreateSet {
            branch,
            set,
            shape,
            unknown: self.written + 1,
        }
    }

    fn create_set(&mut self, branch: String, set: String) -> Checked {
        let ask = self.set_to_create(branch.clone(), set);
        let Ask::CreateSet { unknown, .. } = ask else {
            unreachable!()
        };
        self.change_and_learn(ask, branch, unknown)
    }

    fn change_and_learn(&mut self, ask: Ask, branch: String, unknown: u64) -> Checked {
        self.change_vectors(ask, &branch)?;
        if self.model.unknown.is_empty() {
            return Ok(());
        }
        // The set was made anew. The next requests need its generation.
        let ask = Ask::Scan {
            branch: branch.clone(),
            prefix: format!("\0s{}", prefix_of(self.number)),
            start: None,
            end: None,
            text: None,
            limit: 1000,
        };
        self.read(ask, |model, answer| {
            let Answer::Keys(items, None) = answer else {
                return wrong(answer);
            };
            model.learn(&[(branch, items.clone())].into())?;
            same(model.unknown.contains(&unknown), false)
        })
    }

    fn change_vector(&mut self) -> Checked {
        let (branch, set, element) = (self.branch(), self.set(), self.element());
        let ask = match self.rng.gen() {
            true => Ask::RemoveVector {
                branch: branch.clone(),
                set,
                element,
            },
            false => Ask::SetAttributes {
                branch: branch.clone(),
                set,
                element,
                attributes: self.attributes(),
            },
        };
        self.change_vectors(ask, &branch)
    }

    fn change_vectors(&mut self, ask: Ask, branch: &str) -> Checked {
        let mut after = self.model.clone();
        let expected = race::apply(&ask, &mut after);
        let hash = |model: &Model| model.branches.get(branch).map(|b| b.values.hash());
        let is_same = hash(&after) == hash(&self.model);
        // Writing the same again gives it a new version.
        let is_written = matches!(&expected, Answer::Flags(flags)
            if flags.contains(&true) || matches!(ask, Ask::AddVectors { .. }));
        if is_same && !is_written {
            return self.expect(ask, expected);
        }
        self.change(ask, after, expected)
    }

    /// Whatever becomes of it, all other answers stay the same.
    fn change_index(&mut self) -> Checked {
        if self.number >= 16 {
            // A branch can't have that many indexes.
            return self.list_vectors();
        }
        let branch = self.branch();
        let ask = Ask::Index {
            branch: branch.clone(),
            prefix: prefix_of(self.number),
            create: self.rng.gen_bool(0.7),
        };
        self.read(ask, |model, answer| {
            match model.branches.contains_key(&branch) {
                true if matches!(answer, Answer::Flags(_)) => Ok(()),
                true => wrong(answer),
                false => same(answer, &Answer::NoBranch),
            }
        })
    }

    /// The server first makes the set disappear, and then deletes its vectors.
    fn drop_set(&mut self) -> Checked {
        let (branch, set) = (self.branch(), self.set());
        let ask = Ask::DropSet {
            branch: branch.clone(),
            set: set.clone(),
        };
        let mut between = self.model.clone();
        let Some(values) = between.branches.get_mut(&branch).map(|b| &mut b.values) else {
            return self.expect(ask, Answer::NoBranch);
        };
        let expected = vectors::drop_definition(values, &set);
        let left_over = vectors::left_over(values, &set);
        let mut after = between.clone();
        for key in &left_over {
            after.branches[&branch].values.set(key, None);
        }
        if left_over.is_empty() && expected == Answer::Flags(vec![false]) {
            return self.expect(ask, expected);
        }
        self.write_in_steps(ask, Some(between), after, |_, _, answer| {
            same(answer, &expected).map(|()| true)
        })
    }

    fn search(&mut self) -> Checked {
        let (branch, set) = (self.branch(), self.set());
        let dimensions = self.dimensions(&branch, &set);
        let target = match self.rng.gen_bool(0.3) {
            true => Target::Element(self.element()),
            false => Target::Numbers(self.numbers(dimensions)),
        };
        let words = self.rng.gen::<bool>().then(|| {
            // Without a word, it would be an error.
            let word = WORDS.choose(&mut self.rng).unwrap();
            Text::from(self.words(3) + word)
        });
        let has_words = words.is_some();
        let query = Query {
            words,
            target: (!has_words || self.rng.gen()).then_some(target),
            count: [1, 10, 1000][self.rng.gen_range(0..3)],
            below: self.rng.gen_bool(0.3).then(|| self.rng.gen_range(0..100)),
            epsilon: self
                .rng
                .gen_bool(if has_words { 0.0 } else { 0.2 })
                .then(|| [0.5, 3.0][self.rng.gen_range(0..2)]),
        };
        let ask = Ask::Search {
            branch: branch.clone(),
            set: set.clone(),
            query: query.clone(),
        };
        self.read(ask, |model, answer| match model.branches.get(&branch) {
            Some(branch) => vectors::check_search(&branch.values, &set, &query, answer),
            None => same(answer, &Answer::NoBranch),
        })
    }

    fn list_vectors(&mut self) -> Checked {
        let (name, set) = (self.branch(), self.set());
        let mine = prefix_of(self.number);
        let branch = name.clone();
        let (start, count) = (self.element(), self.rng.gen_range(1..200));
        let ask = match self.rng.gen_range(0..3) {
            0 => Ask::CountVectors { branch, set },
            1 => Ask::Elements {
                branch,
                set,
                start,
                count,
            },
            _ => Ask::Sets {
                branch,
                start: mine.clone(),
                limit: vectors::SETS.len(),
            },
        };
        let Some(branch) = self.model.branches.get(&name) else {
            return self.expect(ask, Answer::NoBranch);
        };
        let values = &branch.values;
        let expected = match &ask {
            Ask::CountVectors { set, .. } => Answer::Count(vectors::count(values, set)),
            Ask::Elements {
                set, start, count, ..
            } => Answer::Names(vectors::names(values, set, start, *count)),
            _ => Answer::Names(vectors::sets(values, &mine)),
        };
        self.read(ask, |_, answer| match answer {
            // Those of other workers can follow, or some that were only used once.
            Answer::Names(names) if matches!(expected, Answer::Names(_)) => {
                let once = format!("{mine}{NEW_SET}");
                let is_other = |name: &Text| {
                    if name.starts_with(&once) {
                        return true;
                    }
                    let of = name.split_once('/').map(|(of, _)| of);
                    of.is_some_and(|of| of.starts_with('w') && !mine.starts_with(of))
                };
                let names = names.iter().filter(|name| !is_other(name)).cloned();
                same(Answer::Names(names.collect()), expected)
            }
            _ => same(answer, &expected),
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
        self.set_key(branch, key, value, condition)
    }

    fn set_key(
        &mut self,
        branch: String,
        key: Text,
        value: Option<Bytes>,
        condition: Option<Condition>,
    ) -> Checked {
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
        let days = self.rng.gen_bool(0.3).then(|| self.rng.gen_range(1..100));
        let expires_in = days.map(|days| days * 86_400);
        let ask = Ask::Create {
            name: name.clone(),
            from: from.clone(),
            expires_in,
        };
        if !self.model.branches.contains_key(&from) {
            return self.expect(ask, Answer::NoBranch);
        }
        if self.model.branches.contains_key(&name) {
            return self.expect(ask, Answer::BranchExists);
        }
        let mut after = self.model.clone();
        after.create(&name, &from);
        after.branches[&name].expires = expires_in.map(expiry);
        // Versions in the new branch have nothing to do with those of an earlier one.
        self.old_versions.retain(|(branch, _, _)| *branch != name);
        self.change(ask, after, Answer::Created)
    }

    /// Changes when a branch expires, but not to anything that comes during the test.
    fn expire(&mut self) -> Checked {
        let name = self.branch();
        let days = self.rng.gen_bool(0.7).then(|| self.rng.gen_range(1..100));
        let seconds = days.map(|days: u64| days * 86_400);
        let ask = Ask::Expire {
            name: name.clone(),
            seconds,
        };
        if name == MAIN {
            return self.expect(ask, Answer::IsMain);
        }
        let mut after = self.model.clone();
        let Some(branch) = after.branches.get_mut(&name) else {
            return self.expect(ask, Answer::NoBranch);
        };
        branch.expires = seconds.map(expiry);
        self.change(ask, after, Answer::Expires)
    }

    /// Makes a branch that expires within seconds, or looks whether it is still there. It must be
    /// there before that time, and gone soon after it, also if the server was killed.
    fn use_expiring(&mut self) -> Checked {
        let name = expiring_branch(self.number);
        let Some((made, seconds)) = self.expiring else {
            let seconds = self.rng.gen_range(2..10);
            let ask = Ask::Create {
                name,
                from: MAIN.to_string(),
                expires_in: Some(seconds),
            };
            let made = Instant::now();
            let mut is_made = false;
            self.read(ask, |_, answer| match answer {
                Answer::Created => {
                    is_made = true;
                    Ok(())
                }
                // From an earlier request that got no answer.
                Answer::BranchExists => Ok(()),
                other => wrong(other),
            })?;
            self.expiring = is_made.then_some((made, seconds));
            return Ok(());
        };
        let (key, generation) = (self.key(), self.generation);
        let ask = Ask::Get { branch: name, key };
        let asked = Instant::now();
        let is_long_over = asked > made + Duration::from_secs(seconds) + EXPIRY_TAKES
            && asked > self.connected + EXPIRY_TAKES;
        let mut is_there = true;
        self.read(ask, |_, answer| {
            is_there = *answer != Answer::NoBranch;
            // The server counts whole seconds.
            let can_be_over =
                made.elapsed() + Duration::from_secs(1) >= Duration::from_secs(seconds);
            if is_there && is_long_over {
                return Err(format!(
                    "{seconds} s are over, but the branch is still there"
                ));
            }
            if !is_there && !can_be_over {
                return Err(format!("the branch is gone before its {seconds} s"));
            }
            Ok(())
        })?;
        if !is_there && self.generation == generation {
            self.expiring = None;
        }
        Ok(())
    }

    fn merge(&mut self) -> Checked {
        let name = self.branch();
        let (on_conflict, refresh) = (self.policy(), self.rng.gen_bool(0.4));
        let if_current = !refresh && self.model.knows_news(&name) && self.rng.gen_bool(0.3);
        let ask = Ask::Merge {
            name: name.clone(),
            on_conflict,
            refresh,
            if_current,
        };
        if name == MAIN {
            return self.expect(ask, Answer::IsMain);
        }
        if !self.model.branches.contains_key(&name) {
            return self.expect(ask, Answer::NoBranch);
        }
        let mut after = self.model.clone();
        match after.merge(&name, on_conflict, refresh, if_current) {
            Merge::NoParent => self.expect(ask, Answer::NoParent),
            Merge::Outdated => self.expect(ask, Answer::Outdated),
            Merge::Conflicts(listed, total) => self.expect(ask, Answer::Conflicts(listed, total)),
            Merge::Done(count) => {
                self.shared.merges.fetch_add(1, SeqCst);
                if refresh {
                    // It can bring back a version that the branch had before.
                    self.old_versions.retain(|(branch, _, _)| *branch != name);
                    self.may_be_refreshed = true;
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
        // A merge that brings back a set while the parent drops it.
        let revived = match self.rng.gen_bool(0.2) {
            true => self.add_new_set(&[&name, &parent])?,
            false => None,
        };
        if self.generation != generation {
            return Ok(());
        }
        let mut lanes = vec![vec![self.random_merge(&name)]];
        if let Some(set) = &revived {
            lanes[0] = vec![Ask::Merge {
                name: name.clone(),
                on_conflict: OnConflict::Branch,
                refresh: false,
                if_current: false,
            }];
            lanes.push(vec![Ask::DropSet {
                branch: parent.clone(),
                set: set.clone(),
            }]);
        }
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
        if parent != MAIN && revived.is_none() && self.rng.gen_bool(0.5) {
            // Changes what the other one starts from, or what it changes.
            lanes.push(vec![self.random_merge(&parent)]);
        }
        // Not both, because a drop of a set fails halfway if its branch is gone. And only one,
        // which keeps the possible orders few.
        let drops_branches = revived.is_none() && self.rng.gen();
        let mut may_drop_set = revived.is_none() && !drops_branches;
        for (branch, from) in [(&name, &parent), (&parent, &name)] {
            let mut steps = Vec::new();
            for _ in 0..self.rng.gen_range(0..4) {
                match self.rng.gen_range(0..26) {
                    0 if !drops_branches => {}
                    0 => {
                        steps.push(Ask::Drop {
                            name: branch.clone(),
                        });
                        // Another one with the same name, which has nothing to do with it.
                        steps.push(Ask::Create {
                            name: branch.clone(),
                            from: MAIN.to_string(),
                            expires_in: None,
                        });
                    }
                    1 => steps.push(Ask::Create {
                        name: self.any_name(),
                        from: branch.clone(),
                        expires_in: None,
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
                    20..=21 => {
                        if std::mem::take(&mut may_drop_set) {
                            steps.push(Ask::DropSet {
                                branch: branch.clone(),
                                set: self.set(),
                            });
                        }
                    }
                    22 => {
                        let set = self.set();
                        steps.push(self.set_to_create(branch.clone(), set));
                    }
                    23..=25 => steps.push(self.vectors_to_add(branch.clone(), 5)),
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

        // These can bring keys of other workers from main into a branch, or make another one with
        // the same name from it. Then nobody can tell what a merge finds in the parent.
        let brings_news = |ask: &Ask| match ask {
            Ask::Drop { .. } => true,
            Ask::Merge {
                name: other,
                refresh,
                ..
            } => *refresh && *other != name,
            _ => false,
        };
        if lanes.iter().flatten().any(brings_news) {
            for ask in lanes.iter_mut().flatten() {
                if let Ask::Merge { if_current, .. } = ask {
                    *if_current = false;
                }
            }
        }

        let brings_any = |ask: &Ask| {
            matches!(
                ask,
                Ask::Drop { .. } | Ask::Create { .. } | Ask::Merge { refresh: true, .. }
            )
        };
        let is_unsure = lanes.iter().flatten().any(brings_any);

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
        self.may_be_refreshed = true;
        if !self.shared.is_watched() {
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
        if is_unsure {
            self.model.forget_news();
        }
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

    /// Makes the same set in several branches, with other vectors. Returns its name.
    fn add_new_set(&mut self, branches: &[&str]) -> Result<Option<String>, String> {
        self.written += 1;
        let set = format!("{}{NEW_SET}{}", prefix_of(self.number), self.written);
        for branch in branches {
            let added = (0..100).map(|number| Added {
                element: format!("{number:03}").into(),
                numbers: self.numbers(2),
                attributes: None,
            });
            let ask = Ask::AddVectors {
                branch: branch.to_string(),
                set: set.clone(),
                added: added.collect(),
                unknown: 0,
            };
            self.change_vectors(ask, branch)?;
        }
        Ok(Some(set))
    }

    fn random_merge(&mut self, name: &str) -> Ask {
        let refresh = self.rng.gen_bool(0.4);
        Ask::Merge {
            name: name.to_string(),
            on_conflict: self.policy(),
            refresh,
            if_current: !refresh && self.model.knows_news(name) && self.rng.gen_bool(0.3),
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
        self.shared.saw_transfers(total, self.generation);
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
        let seen = self.shared.transfers();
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
        let seen = self.shared.transfers();
        let ask = Ask::Create {
            name: name.clone(),
            from: MAIN.to_string(),
            expires_in: None,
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
            if_current: false,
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
        self.write_in_steps(ask, None, after, check)
    }

    /// The same for a request that can stop, or be seen, in a state between.
    fn write_in_steps(
        &mut self,
        ask: Ask,
        between: Option<Model>,
        after: Model,
        check: impl FnOnce(&Model, &mut Model, &Answer) -> Result<bool, String>,
    ) -> Checked {
        {
            let mut history = self.history.lock().unwrap();
            if !self.shared.is_watched() {
                let old = history.len() - 1;
                history.drain(..old);
            }
            for model in between.iter().chain([&after]) {
                history.push(Moment {
                    is_pending: true,
                    ..moment(model.clone())
                });
            }
        }
        match self.send(&ask) {
            Ok(answer) => {
                let mut after = after;
                let made = check(&self.model, &mut after, &answer)?;
                let mut history = self.history.lock().unwrap();
                let sent = history.pop().unwrap();
                let between = between.and_then(|_| history.pop());
                if made {
                    history.last_mut().unwrap().until = Some(Instant::now());
                    history.extend(between.map(|between| Moment {
                        until: Some(Instant::now()),
                        is_pending: false,
                        ..between
                    }));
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
            Err(Failure::Unknown) => {
                let before = Some(self.model.clone());
                self.recover(before.into_iter().chain(between).chain([after]).collect())
            }
        }
    }

    /// Waits until there is a server that this worker hasn't lost yet.
    fn reconnect(&mut self) -> Checked {
        let (generation, address) = self.shared.wait_for_server(self.generation)?;
        self.generation = generation;
        self.connected = Instant::now();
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
            // If the copy took over after a kill, the last confirmed changes can be missing too.
            let went_back = self.shared.wants_report(self.number);
            let moments = self.history.lock().unwrap().clone();
            let possible = match went_back {
                true => moments.iter().map(|moment| moment.model.clone()).collect(),
                false => possible.clone(),
            };
            let numbered = possible.into_iter().enumerate().map(|(number, mut model)| {
                model.tag = number;
                model
            });
            // What is left of a transfer isn't part of the model.
            let name = transfer_branch(self.number);
            let found = match self.client.ask(&Ask::Drop { name }) {
                Ok(Answer::Dropped | Answer::NoBranch) => matching(
                    &mut self.client,
                    self.number,
                    self.config.workers,
                    numbered.collect(),
                ),
                Ok(other) => return wrong(&other),
                Err(failure) => Err(Problem::Lost(failure)),
            };
            match found {
                Ok(mut found) => {
                    let mut history = self.history.lock().unwrap();
                    let mut from = from;
                    if went_back {
                        let found = found.iter().map(|model| moments[model.tag].clone());
                        let found: Vec<_> = found.collect();
                        from = found[0].from;
                        self.shared.report(self.number, found);
                        self.old_versions.clear();
                        self.expiring = None;
                        history.clear();
                    } else if self.shared.is_watched() {
                        // The copy may still show an earlier state, but none that never was.
                        let was_made = found[0].tag > 0;
                        history.retain(|moment| was_made || !moment.is_pending);
                        for moment in history.iter_mut() {
                            moment.is_pending = false;
                            moment.until.get_or_insert_with(Instant::now);
                        }
                    } else {
                        history.clear();
                    }
                    self.model = found.swap_remove(0);
                    // Whether the last request was a refresh that still happened isn't known.
                    self.model.forget_news();
                    history.push(Moment {
                        model: self.model.clone(),
                        from,
                        until: None,
                        is_pending: false,
                    });
                    drop(history);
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
/// states. Returns the first one.
pub fn common_moment(states: &[Vec<Moment>], started: Instant, ended: Instant) -> Option<Instant> {
    let at = |time: Instant| {
        states.iter().all(|moments| {
            moments
                .iter()
                .any(|m| m.from <= time && m.until.is_none_or(|until| time <= until))
        })
    };
    // If there is one, it lasts from when the last of these states could begin.
    let moments = states.iter().flatten();
    let times = moments.map(|moment| moment.from.max(started));
    times.filter(|time| *time <= ended && at(*time)).min()
}
