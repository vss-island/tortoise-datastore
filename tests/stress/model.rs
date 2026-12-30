//! What one worker's part of the store should hold: a plain map for each branch.
//!
//! Every worker has its own branches, and its own keys in `main`. Nobody else touches them, so
//! the worker knows the exact answer to each request although all of them share one server.

use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use imbl::OrdMap;

use crate::vectors::{shown_key, shown_value};

pub const MAIN: &str = "main";

pub type Text = Arc<str>;

/// A value, which can hold any bytes.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Bytes(Arc<[u8]>);

impl<T: AsRef<[u8]>> From<T> for Bytes {
    fn from(bytes: T) -> Bytes {
        Bytes(bytes.as_ref().into())
    }
}

impl Deref for Bytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for Bytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"{}\"", self.0.escape_ascii())
    }
}

#[derive(Debug, Clone)]
pub struct Held {
    pub value: Bytes,
    /// `None` until the server has told it.
    pub version: Option<Text>,
}

/// Cloning takes constant time, so that many states can be kept to compare a backup with.
#[derive(Clone, Default)]
pub struct Values {
    map: OrdMap<Text, Held>,
    /// Of all keys and values, to compare quickly.
    hash: u64,
    /// Of all keys and versions that are known.
    versions: u64,
}

impl Values {
    pub fn get(&self, key: &str) -> Option<&Held> {
        self.map.get(key)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Text, &Held)> + Clone {
        self.map.iter()
    }

    pub fn starting_with(&self, prefix: &str) -> impl Iterator<Item = (&Text, &Held)> {
        let start: Text = prefix.into();
        let end = start.clone();
        let rest = self.map.range(start..);
        rest.take_while(move |(key, _)| key.starts_with(&*end))
    }

    pub fn hash(&self) -> u64 {
        self.hash
    }

    /// Equal for the same known versions.
    pub fn versions(&self) -> u64 {
        self.versions
    }

    /// Returns whether that changed anything, which deleting a missing key doesn't.
    pub fn set(&mut self, key: &Text, value: Option<Bytes>) -> bool {
        let old = match &value {
            Some(value) => {
                self.hash = self.hash.wrapping_add(hash_of(key, value));
                let (value, version) = (value.clone(), None);
                self.map.insert(key.clone(), Held { value, version })
            }
            None => self.map.remove(key),
        };
        if let Some(old) = &old {
            self.hash = self.hash.wrapping_sub(hash_of(key, &old.value));
            if let Some(version) = &old.version {
                self.versions = self.versions.wrapping_sub(hash_of(key, version.as_bytes()));
            }
        }
        value.is_some() || old.is_some()
    }

    /// Checks the version if it is known, and remembers it if not.
    pub fn check_version(&mut self, key: &str, version: Option<&str>) -> Result<(), String> {
        let held = self.map.get(key).ok_or("the key should not exist")?;
        match (&held.version, version) {
            (_, None) => Err(format!("{key} has no version")),
            (Some(known), Some(version)) if **known == *version => Ok(()),
            (Some(known), Some(version)) => Err(format!(
                "{key} has version {version}, but nobody changed it since {known}"
            )),
            (None, Some(version)) => {
                self.versions = self.versions.wrapping_add(hash_of(key, version.as_bytes()));
                let (value, version) = (held.value.clone(), Some(version.into()));
                self.map.insert(key.into(), Held { value, version });
                Ok(())
            }
        }
    }
}

pub fn hash_of(key: &str, value: &[u8]) -> u64 {
    let mut hasher = DefaultHasher::new();
    (key, value).hash(&mut hasher);
    hasher.finish()
}

#[derive(Clone)]
pub struct Branch {
    /// Which state of `main` it has. That also has keys of other workers, which are not in this
    /// model, so only branches with the same one differ just in what the model knows.
    pub main_state: u64,
    pub id: u64,
    pub parent: Option<u64>,
    pub values: Values,
    /// What the branch was made from, or last merged.
    pub base: Values,
    /// The shared keys as this branch sees them, once read. They never change in a branch.
    pub shared: Option<Text>,
    /// The first and the last time at which it can expire, in seconds since 1970. They are the
    /// same once the server has told it.
    pub expires: Option<(u64, u64)>,
    /// This worker's finished transfers when the branch was made.
    pub transfers: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    pub key: Text,
    pub before: Option<Bytes>,
    pub after: Option<Bytes>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnConflict {
    Fail,
    Branch,
    Parent,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    pub key: Text,
    pub base: Option<Bytes>,
    pub branch: Option<Bytes>,
    pub parent: Option<Bytes>,
}

pub enum Merge {
    Done(usize),
    /// Those that the server lists, and how many there are.
    Conflicts(Vec<Conflict>, usize),
    NoParent,
    Outdated,
}

#[derive(Clone)]
pub struct Model {
    pub branches: OrdMap<String, Branch>,
    next_id: u64,
    /// How many transfers between shared accounts this worker has made in `main`.
    pub transfers: u64,
    /// Generations of sets of vectors that the server hasn't told yet. See `vectors`.
    pub unknown: Vec<u64>,
    /// What a drop of a set of vectors has found, and deletes next.
    pub left_over: Vec<Text>,
    /// Free for use by whoever compares several models.
    pub tag: usize,
}

impl Model {
    pub fn new() -> Model {
        let main = Branch {
            main_state: 0,
            id: 0,
            parent: None,
            values: Values::default(),
            base: Values::default(),
            shared: None,
            expires: None,
            transfers: 0,
        };
        Model {
            branches: OrdMap::unit(MAIN.to_string(), main),
            next_id: 1,
            transfers: 0,
            unknown: Vec::new(),
            left_over: Vec::new(),
            tag: 0,
        }
    }

    /// Each branch and its parent, as the server should list them.
    pub fn list(&self) -> BTreeMap<String, Option<String>> {
        let names: BTreeMap<u64, &String> = self.branches.iter().map(|(n, b)| (b.id, n)).collect();
        self.branches
            .iter()
            .map(|(name, branch)| {
                let parent = branch.parent.and_then(|id| names.get(&id));
                (name.clone(), parent.map(|name| name.to_string()))
            })
            .collect()
    }

    /// The same for models that hold and know the same.
    pub fn fingerprint(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        (self.list(), self.transfers, &self.left_over).hash(&mut hasher);
        for branch in self.branches.values() {
            for values in [&branch.values, &branch.base] {
                (values.hash, values.versions).hash(&mut hasher);
            }
            (&branch.shared, branch.expires, branch.transfers).hash(&mut hasher);
        }
        hasher.finish()
    }

    pub fn create(&mut self, name: &str, from: &str) {
        let parent = &self.branches[from];
        let in_main = from == MAIN;
        let branch = Branch {
            main_state: if in_main {
                self.next_id
            } else {
                parent.main_state
            },
            id: self.next_id,
            parent: Some(parent.id),
            values: parent.values.clone(),
            base: parent.values.clone(),
            shared: parent.shared.clone().filter(|_| !in_main),
            expires: None,
            transfers: if in_main {
                self.transfers
            } else {
                parent.transfers
            },
        };
        self.next_id += 1;
        self.branches.insert(name.to_string(), branch);
    }

    /// Whether the model knows everything that the parent of the branch has and its base hasn't.
    /// Nobody can tell that about `main`, because all workers write to it.
    pub fn knows_news(&self, name: &str) -> bool {
        let Some(branch) = self.branches.get(name) else {
            return true;
        };
        let mut others = self.branches.values();
        let parent = others.find(|other| Some(other.id) == branch.parent);
        parent.is_none_or(|parent| parent.main_state == branch.main_state)
    }

    /// Has to be called if a branch may have been refreshed or made at more than one moment. What
    /// it then has of `main` can be keys of other workers, which nobody compares, so states that
    /// differ in that look the same.
    pub fn forget_news(&mut self) {
        for (_, branch) in self.branches.iter_mut().filter(|(name, _)| *name != MAIN) {
            branch.main_state = self.next_id;
            self.next_id += 1;
        }
    }

    /// Merges the branch into its parent, or takes in the changes of the parent.
    pub fn merge(
        &mut self,
        name: &str,
        on_conflict: OnConflict,
        refresh: bool,
        if_current: bool,
    ) -> Merge {
        let branch = self.branches[name].clone();
        let mut parents = self.branches.iter();
        let Some((parent, _)) = parents.find(|(_, other)| Some(other.id) == branch.parent) else {
            return Merge::NoParent;
        };
        let parent = parent.clone();
        let mut values = self.branches[&parent].values.clone();
        if if_current && !changes(&branch.base, &values).is_empty() {
            return Merge::Outdated;
        }
        let (mut conflicts, mut count) = (Vec::new(), 0);
        for change in changes(&branch.base, &branch.values) {
            let current = values.get(&change.key).map(|held| held.value.clone());
            if current == change.after {
                continue;
            }
            if current != change.before {
                match on_conflict {
                    OnConflict::Fail => {
                        let values = [&change.before, &change.after, &current];
                        let size: usize = values.into_iter().flatten().map(|v| v.len()).sum();
                        let conflict = Conflict {
                            key: shown_key(&change.key),
                            base: shown_value(&change.key, change.before),
                            branch: shown_value(&change.key, change.after),
                            parent: shown_value(&change.key, current),
                        };
                        conflicts.push((change.key.len() + size, conflict));
                        continue;
                    }
                    OnConflict::Parent => continue,
                    OnConflict::Branch => {}
                }
            }
            values.set(&change.key, change.after);
            count += 1;
        }
        if !conflicts.is_empty() {
            let total = conflicts.len();
            let sizes = conflicts.iter().map(|(size, _)| ((), *size));
            let (count, _) = first_page(sizes, 1000);
            let listed = conflicts.into_iter().take(count);
            let listed = listed.map(|(_, conflict)| conflict).collect();
            return Merge::Conflicts(listed, total);
        }
        if refresh {
            // As if it had been made just now.
            self.create(name, &parent);
            let refreshed = &mut self.branches[name];
            refreshed.id = branch.id;
            refreshed.expires = branch.expires;
            refreshed.values = values;
        } else {
            self.branches[&parent].values = values;
            self.branches[name].base = branch.values;
        }
        Merge::Done(count)
    }
}

/// The first and the last time that `seconds` from now can be, if the server gets to it within a
/// minute. It has the same clock.
pub fn expiry(seconds: u64) -> (u64, u64) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let at = now.as_secs() + seconds;
    (at, at + 60)
}

/// The keys whose value differs, in order. On purpose not how the engine does it.
pub fn changes(before: &Values, after: &Values) -> Vec<Change> {
    let mut found = BTreeMap::new();
    for (key, held) in before.iter() {
        found.insert(key, (Some(&held.value), None));
    }
    for (key, held) in after.iter() {
        found.entry(key).or_insert((None, None)).1 = Some(&held.value);
    }
    found
        .into_iter()
        .filter(|(_, (before, after))| before != after)
        .map(|(key, (before, after))| Change {
            key: key.clone(),
            before: before.cloned(),
            after: after.cloned(),
        })
        .collect()
}

/// The most bytes on a page, unless its first item alone is larger.
const PAGE_BYTES: usize = 4 * 1024 * 1024;

/// How many of the items, given with their sizes, fit on a page, and the one after them.
pub fn first_page<T>(items: impl Iterator<Item = (T, usize)>, limit: usize) -> (usize, Option<T>) {
    let (mut count, mut bytes) = (0, 0);
    for (item, len) in items {
        bytes += len;
        if count > 0 && (count >= limit || bytes > PAGE_BYTES) {
            return (count, Some(item));
        }
        count += 1;
    }
    (count, None)
}
