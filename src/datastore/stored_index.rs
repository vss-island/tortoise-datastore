//! Indexes that are stored, and brought up to date with every write.
//!
//! An index says which keys have a certain text in a field of their JSON value. For each text of
//! each value there is an ordinary record without a value:
//!
//! ```text
//! \0i7\0d43829f7note:1    index 7, the checksum of the text, and the key
//! \0i7\0*note:2           a value with more than MAX_TEXTS texts. Lookups for any text find it.
//! ```
//!
//! The same batch of the log, and even the same entry, has the change to a key and what that
//! changes in the indexes. So one is never saved without the other.
//!
//! An index belongs to a branch, and those that are made from it later start with it. It is never
//! merged. Its records only say what is in the branch, so a merge works them out anew from the
//! records that it writes, and they don't count as changes of the branch.
//!
//! What a lookup finds is compared with the value of the key. So a record too many only costs a
//! bit of time, and only a missing one would be a mistake. That is what the stages are for:
//!
//! 1. While an index is being built, every write keeps it up to date already, and the values that
//!    were there before are added in steps. Lookups don't use it yet.
//! 2. Once all of them are in it, it is ready.
//! 3. While it is dropped, nothing uses it any more, and its records are deleted in steps.
//!
//! If the first or the last is interrupted, it stays like that until somebody asks for it again.

use std::iter::Peekable;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use serde::{Deserialize, Serialize};

use super::branches::State;
use super::index::{each_text, hash, Condition};
use super::lsm::record_after;
use super::page::key_range;
use super::{Key, Record, Value};
use crate::error::DatastoreError;
use crate::Result;

const ENTRY: &str = "\0i";
const SEPARATOR: char = '\0';
/// Values with more get one record for all of them, else a single write could be a very large one.
const MAX_TEXTS: usize = 100;
/// Each one makes writes slower.
pub const MAX_INDEXES: usize = 16;

/// Which field of which keys an index is for.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct Indexed {
    field: String,
    /// What the keys start with.
    prefix: String,
}

impl Indexed {
    const MAX_LEN: usize = 1024;

    pub fn new(field: String, prefix: String) -> Result<Indexed> {
        if field.len() > Indexed::MAX_LEN || prefix.len() > Indexed::MAX_LEN {
            return Err(DatastoreError::IndexName);
        }
        if prefix.starts_with(Key::RESERVED) {
            return Err(DatastoreError::ReservedKey);
        }
        Ok(Indexed { field, prefix })
    }

    pub fn field(&self) -> &str {
        &self.field
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    fn covers(&self, key: &str) -> bool {
        key.starts_with(&self.prefix) && !key.starts_with(Key::RESERVED)
    }

    /// Whether it has all keys between the bounds.
    fn covers_range(&self, start: &Bound<String>, end: &Bound<String>) -> bool {
        let (Bound::Included(start) | Bound::Excluded(start)) = start else {
            return false;
        };
        let (_, last) = key_range(Some(self.prefix.clone()), None, None);
        let ends_before = match (end, last) {
            (_, Bound::Unbounded) => true,
            (Bound::Included(end), Bound::Excluded(last)) => *end < last,
            (Bound::Excluded(end), Bound::Excluded(last)) => *end <= last,
            _ => false,
        };
        // Without a start, the keys that belong to Tortoise would be in the range too.
        !start.is_empty() && self.covers(start) && ends_before
    }
}

/// How far an index is. The numbers are random, and tell apart those who build or drop it. Only
/// the last one who started to may go on.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    Building(u64),
    Ready,
    Dropping(u64),
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StoredIndex {
    /// Starts the keys of its records. No other index of the branch has it.
    pub id: u32,
    pub of: Indexed,
    pub stage: Stage,
}

impl StoredIndex {
    /// What the keys of all its records start with.
    pub fn records(&self) -> String {
        format!("{ENTRY}{}{SEPARATOR}", self.id)
    }

    /// The keys of the records for a value, in order.
    pub fn entries(&self, key: &str, value: Option<&Value>) -> Vec<String> {
        let Some(value) = value.filter(|_| self.of.covers(key)) else {
            return Vec::new();
        };
        let mut texts = Vec::new();
        if !each_text(value, &self.of.field, |text| texts.push(hash(text))) {
            return Vec::new();
        }
        texts.sort_unstable();
        texts.dedup();
        let records = self.records();
        match texts.len() > MAX_TEXTS {
            true => vec![format!("{records}*{key}")],
            false => texts
                .into_iter()
                .map(|text| format!("{records}{text:08x}{key}"))
                .collect(),
        }
    }
}

/// Whether the record with this key belongs to an index.
pub fn is_entry(key: &str) -> bool {
    let rest = key.strip_prefix(ENTRY);
    let id = rest.and_then(|rest| Some(rest.split_once(SEPARATOR)?.0));
    id.is_some_and(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
}

/// Adds what setting or deleting a key changes in the indexes of the branch. `old` is the record
/// that the key has in it now.
pub fn add_changes(
    state: &State,
    old: Option<&Record>,
    new: &Record,
    changes: &mut Vec<Record>,
) -> Result<()> {
    for index in state.indexes() {
        if matches!(index.stage, Stage::Dropping(_)) || !index.of.covers(&new.key) {
            continue;
        }
        let old = old.and_then(|old| old.value.as_ref());
        if old == new.value.as_ref() {
            continue;
        }
        let (before, after) = (
            index.entries(&new.key, old),
            index.entries(&new.key, new.value.as_ref()),
        );
        for entry in before.iter().filter(|entry| !after.contains(entry)) {
            changes.extend(change(state, entry, false)?);
        }
        for entry in after.iter().filter(|entry| !before.contains(entry)) {
            changes.extend(change(state, entry, true)?);
        }
    }
    Ok(())
}

/// The record that adds or removes this one of an index, unless that is so already.
pub fn change(state: &State, entry: &str, add: bool) -> Result<Option<Record>> {
    let current = state.get(entry)?;
    if add == current.as_ref().is_some_and(|record| !record.is_deleted()) {
        return Ok(None);
    }
    let value = add.then(|| Value::from(""));
    Ok(record_after(current.as_ref(), entry.to_string(), value))
}

/// The index that has all matches in this range, if there is one.
pub fn find<'a>(
    state: &'a State,
    condition: &Condition,
    start: &Bound<String>,
    end: &Bound<String>,
) -> Option<&'a StoredIndex> {
    state.indexes().iter().find(|index| {
        index.stage == Stage::Ready
            && index.of.field == *condition.field
            && index.of.covers_range(start, end)
    })
}

/// The live records between the bounds that a condition holds for, in key order.
pub struct Matches<'a> {
    state: &'a State,
    condition: &'a Condition,
    stop: &'a AtomicBool,
    /// The keys for this text, and those with too many texts.
    keys: [Peekable<Box<dyn Iterator<Item = Result<String>> + 'a>>; 2],
}

impl<'a> Matches<'a> {
    pub fn new(
        state: &'a State,
        index: &StoredIndex,
        (start, end): (Bound<String>, Bound<String>),
        condition: &'a Condition,
        stop: &'a AtomicBool,
    ) -> Matches<'a> {
        let keys = |list: String| {
            let within = |bound: &Bound<String>| bound.as_ref().map(|key| format!("{list}{key}"));
            let (_, last) = key_range(Some(list.clone()), None, None);
            let start = match within(&start) {
                Bound::Unbounded => Bound::Included(list.clone()),
                start => start,
            };
            let end = match within(&end) {
                Bound::Unbounded => last,
                end => end,
            };
            let len = list.len();
            let live = state.scan(start, end).filter_map(move |entry| match entry {
                Ok(entry) if entry.is_deleted() => None,
                entry => Some(entry.map(|entry| entry.key[len..].to_string())),
            });
            (Box::new(live) as Box<dyn Iterator<Item = _>>).peekable()
        };
        let records = index.records();
        let text = hash(&condition.text);
        Matches {
            state,
            condition,
            stop,
            keys: [
                keys(format!("{records}{text:08x}")),
                keys(format!("{records}*")),
            ],
        }
    }

    fn next_key(&mut self) -> Option<Result<String>> {
        let [text, any] = &mut self.keys;
        let takes_text = match (text.peek(), any.peek()) {
            (Some(Ok(text)), Some(Ok(any))) => text <= any,
            // Errors come first.
            (Some(Err(_)), _) | (_, None) => true,
            (None, _) | (_, Some(Err(_))) => false,
        };
        let key = match takes_text {
            true => text.next(),
            false => any.next(),
        };
        if let Some(Ok(key)) = &key {
            // Building an index can leave both for the same key.
            any.next_if(|other| matches!(other, Ok(other) if other == key));
        }
        key
    }
}

impl Iterator for Matches<'_> {
    type Item = Result<Record>;

    fn next(&mut self) -> Option<Result<Record>> {
        loop {
            if self.stop.load(Relaxed) {
                return Some(Err(DatastoreError::Stopped));
            }
            let record = self.next_key()?.and_then(|key| self.state.get(&key));
            match record {
                Ok(Some(record)) if self.condition.holds(&record) => return Some(Ok(record)),
                Ok(_) => {}
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

#[cfg(test)]
pub mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::datastore::{Branch, LsmEngine, OnConflict, PageLimit, Snapshot};

    pub fn of(field: &str, prefix: &str) -> Indexed {
        Indexed::new(field.to_string(), prefix.to_string()).unwrap()
    }

    /// Each index that is ready must have exactly the records that the values ask for. This only
    /// holds if nothing was written while it was built.
    pub fn check_indexes(snapshot: &Snapshot) -> Result<()> {
        let all = snapshot.state().scan(Bound::Unbounded, Bound::Unbounded);
        let all = all.collect::<Result<Vec<Record>>>()?;
        let live = all.iter().filter(|record| !record.is_deleted());
        let (found, values): (Vec<_>, Vec<_>) = live.partition(|record| is_entry(&record.key));
        for index in snapshot.indexes() {
            if index.stage != Stage::Ready {
                continue;
            }
            let records = index.records();
            let found = found.iter().map(|record| record.key.clone());
            let found: BTreeSet<String> = found.filter(|key| key.starts_with(&records)).collect();
            let expected = values.iter();
            let expected = expected.flat_map(|r| index.entries(&r.key, r.value.as_ref()));
            assert_eq!(found, expected.collect::<BTreeSet<_>>(), "{index:?}");
        }
        Ok(())
    }

    /// Stores hold these, so they must never change.
    #[test]
    fn the_stored_form_stays_the_same() {
        let index = StoredIndex {
            id: 7,
            of: of("tags", "a:"),
            stage: Stage::Ready,
        };
        let entries = |key: &str, json: &str| index.entries(key, Some(&json.into()));
        assert_eq!(
            entries("a:1", r#"{"tags":["food","food",3]}"#),
            ["\0i7\x006dd28e9ba:1", "\0i7\x00d43829f7a:1"]
        );
        for (key, json) in [
            ("b:1", r#"{"tags":"food"}"#),
            ("a:1", r#"{"tag":"food"}"#),
            ("a:1", r#"{"tags":"food""#),
        ] {
            assert!(entries(key, json).is_empty());
        }
        let many: Vec<usize> = (0..=MAX_TEXTS).collect();
        let many = serde_json::json!({ "tags": many }).to_string();
        assert_eq!(entries("a:1", &many), ["\0i7\0*a:1"]);
        for (stage, json) in [
            (Stage::Ready, r#""ready""#),
            (Stage::Building(5), r#"{"building":5}"#),
            (Stage::Dropping(6), r#"{"dropping":6}"#),
        ] {
            let index = StoredIndex {
                stage,
                ..index.clone()
            };
            let json =
                format!(r#"{{"id":7,"of":{{"field":"tags","prefix":"a:"}},"stage":{json}}}"#);
            assert_eq!(serde_json::to_string(&index).unwrap(), json);
            assert_eq!(serde_json::from_str::<StoredIndex>(&json).unwrap(), index);
        }
        assert!(is_entry("\0i7\0") && is_entry("\0i12\x00d43829f7a"));
        for other in ["", "i7\0", "\0i7", "\0i\0", "\0ix\0", "\0sfacts", "\0v1\0"] {
            assert!(!is_entry(other), "{other:?}");
        }
    }

    #[test]
    fn an_index_is_only_used_for_ranges_that_it_has_all_of() {
        let covers = |prefix: &str, start: Bound<&str>, end: Bound<&str>| {
            of("t", prefix).covers_range(&start.map(String::from), &end.map(String::from))
        };
        use Bound::{Excluded, Included, Unbounded};
        assert!(covers("", Included("\u{1}"), Unbounded));
        assert!(covers("a:", Included("a:"), Excluded("a;")));
        assert!(covers("a:", Excluded("a:5"), Included("a:7")));
        assert!(!covers("", Unbounded, Unbounded));
        assert!(!covers("", Included(""), Unbounded));
        assert!(!covers("", Included("\0i"), Excluded("\0j")));
        assert!(!covers("a:", Included("a:"), Unbounded));
        assert!(!covers("a:", Included("a:"), Included("a;")));
        assert!(!covers("a:", Included("a"), Excluded("a;")));
        assert!(Indexed::new("t".into(), "\0v".into()).is_err());
        assert!(Indexed::new("t".repeat(1025), String::new()).is_err());
    }

    async fn put(branch: &Branch, key: &str, json: &str) {
        branch.put(key.parse().unwrap(), json.into()).await.unwrap();
    }

    fn find(branch: &Branch, text: &str) -> Vec<String> {
        let snapshot = branch.snapshot().unwrap();
        check_indexes(&snapshot).unwrap();
        let condition = Condition {
            field: "t".into(),
            text: text.into(),
        };
        let start = Bound::Included("\u{1}".to_string());
        assert!(super::find(snapshot.state(), &condition, &start, &Bound::Unbounded).is_some());
        let never = AtomicBool::new(false);
        let page =
            snapshot.scan_matches(start, Bound::Unbounded, &condition, PageLimit::MAX, &never);
        let items = page.unwrap().items.into_iter();
        items.map(|record| record.key).collect()
    }

    /// Conflicts are where merged records of an index would go wrong.
    #[tokio::test]
    async fn merges_and_refreshes_work_out_the_index_anew() {
        for refresh in [false, true] {
            for policy in [OnConflict::UseBranch, OnConflict::UseParent] {
                let dir = tempfile::tempdir().unwrap();
                let engine = LsmEngine::open(dir.path()).unwrap();
                let main = engine.main();
                put(&main, "k", r#"{"t":"a"}"#).await;
                put(&main, "l", r#"{"t":["a","b"]}"#).await;
                assert!(main.create_index(of("t", "")).await.unwrap());
                assert!(!main.create_index(of("t", "")).await.unwrap());
                let branch = main.create_branch("b".parse().unwrap()).await.unwrap();
                put(&branch, "k", r#"{"t":"b"}"#).await;
                put(&branch, "m", r#"{"t":"c"}"#).await;
                put(&main, "k", r#"{"t":"c"}"#).await;
                assert_eq!(find(&main, "a"), ["l"]);
                // What is in indexes doesn't show up as a change.
                assert_eq!(branch.changes(Bound::Unbounded, 10).await.unwrap().len(), 2);
                let target = match refresh {
                    true => {
                        branch.refresh(policy).await.unwrap();
                        &branch
                    }
                    false => {
                        branch.merge(policy).await.unwrap();
                        &main
                    }
                };
                assert_eq!(find(target, "a"), ["l"]);
                let (b, c): (&[&str], &[&str]) = match policy {
                    OnConflict::UseBranch => (&["k", "l"], &["m"]),
                    _ => (&["l"], &["k", "m"]),
                };
                assert_eq!(find(target, "b"), b);
                assert_eq!(find(target, "c"), c);
            }
        }
    }

    /// Writes go on while an index is built. It must have all of them.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_index_misses_nothing_that_is_written_while_it_is_built() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        let main = engine.main();
        for i in 0..3000 {
            put(&main, &format!("k{i:04}"), r#"{"t":["a","b"]}"#).await;
        }
        let building = tokio::spawn({
            let main = main.clone();
            async move { main.create_index(of("t", "")).await }
        });
        let mut changed = BTreeSet::new();
        for i in (0..3000).rev().step_by(7) {
            let key = format!("k{i:04}");
            put(&main, &key, r#"{"t":["b","c"]}"#).await;
            changed.insert(key);
        }
        assert!(building.await.unwrap().unwrap());
        let snapshot = main.snapshot().unwrap();
        let count = |text: &str| {
            let condition = Condition {
                field: "t".into(),
                text: text.into(),
            };
            let (start, end) = (Bound::Included("k".to_string()), Bound::Unbounded);
            let index = super::find(snapshot.state(), &condition, &start, &end).unwrap();
            let never = AtomicBool::new(false);
            let matches = Matches::new(snapshot.state(), index, (start, end), &condition, &never);
            matches.collect::<Result<Vec<_>>>().unwrap().len()
        };
        assert_eq!(count("a"), 3000 - changed.len());
        assert_eq!((count("b"), count("c")), (3000, changed.len()));

        assert!(main.drop_index(of("t", "")).await.unwrap());
        assert!(!main.drop_index(of("t", "")).await.unwrap());
        assert!(main.indexes().unwrap().is_empty());
        let (start, end) = (Bound::Unbounded, Bound::Included("\u{1}".to_string()));
        assert_eq!(main.scan(start, end, 10).await.unwrap(), []);
    }

    /// Like a client that leaves before it has the answer.
    #[tokio::test]
    async fn an_interrupted_build_or_drop_can_be_done_again() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        let main = engine.main();
        for i in 0..2500 {
            put(&main, &format!("k{i:04}"), r#"{"t":"a"}"#).await;
        }
        let stage = || main.indexes().unwrap().first().map(|index| index.stage);
        let mut building = Box::pin(main.create_index(of("t", "")));
        while !matches!(stage(), Some(Stage::Building(_))) {
            let _ = futures_util::poll!(&mut building);
            tokio::task::yield_now().await;
        }
        drop(building);
        put(&main, "x", r#"{"t":"a"}"#).await;
        assert!(main.create_index(of("t", "")).await.unwrap());
        assert_eq!(find(&main, "a").len(), 1000);

        let mut dropping = Box::pin(main.drop_index(of("t", "")));
        while !matches!(stage(), Some(Stage::Dropping(_))) {
            let _ = futures_util::poll!(&mut dropping);
            tokio::task::yield_now().await;
        }
        drop(dropping);
        // Not kept up to date any more, so it has to start from nothing.
        put(&main, "y", r#"{"t":"a"}"#).await;
        main.delete("k0000".to_string()).await.unwrap();
        assert!(main.create_index(of("t", "")).await.unwrap());
        assert_eq!(find(&main, "a").len(), 1000);
    }
}
