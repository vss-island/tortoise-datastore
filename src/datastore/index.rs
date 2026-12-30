//! Finds the records whose JSON value has a certain text in a field, without reading all others.
//!
//! For each part of a data file, an index says which blocks have which texts. It is made when the
//! first scan needs it, and only kept in memory. Data files never change, so it never has to be
//! brought up to date, and it is right in every branch and after every merge. In return, whatever
//! it leads to must still be the newest record of its key. The few records that are in no file yet
//! are looked at one by one.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::iter::Peekable;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

use super::branches::State;
use super::ids::FileId;
use super::table::{PartPlace, Table};
use super::{Record, Value};
use crate::error::DatastoreError;
use crate::Result;

/// How much memory all indexes of a store take up together at most.
const MAX_BYTES: usize = 64 * 1024 * 1024;
/// What an index takes up besides its entries and the name of its field, roughly.
const OVERHEAD: usize = 200;

/// A field at the top of a JSON object, and what it must be, or have in its list. Whole numbers,
/// `true` and `false` are compared as the text that JSON has for them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Condition {
    pub field: Arc<str>,
    pub text: String,
}

impl Condition {
    pub fn holds(&self, record: &Record) -> bool {
        let Some(value) = &record.value else {
            return false;
        };
        let mut holds = false;
        each_text(value, &self.field, |text| holds |= text == self.text) && holds
    }
}

/// Calls `each` with every text that the field has. Returns whether the value is a JSON object.
/// If it isn't, there can have been calls already.
pub fn each_text(value: &Value, field: &str, each: impl FnMut(&str)) -> bool {
    // Most values that aren't objects are recognized by this.
    if !value.trim_ascii_start().starts_with(b"{") {
        return false;
    }
    let mut json = serde_json::Deserializer::from_slice(value);
    let visitor = Object { field, each };
    json.deserialize_map(visitor).is_ok() && json.end().is_ok()
}

struct Object<'a, F> {
    field: &'a str,
    each: F,
}

/// The name of a field, which is only copied if it has escapes.
#[derive(serde::Deserialize)]
struct Name<'a>(#[serde(borrow)] Cow<'a, str>);

impl<'de, F: FnMut(&str)> Visitor<'de> for Object<'_, F> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> std::result::Result<(), A::Error> {
        while let Some(Name(name)) = map.next_key()? {
            match name == self.field {
                true => map.next_value_seed(Texts {
                    each: &mut self.each,
                    in_list: false,
                })?,
                false => drop(map.next_value::<IgnoredAny>()?),
            }
        }
        Ok(())
    }
}

/// The value of the field, or an item of its list.
struct Texts<'a, F> {
    each: &'a mut F,
    in_list: bool,
}

impl<'de, F: FnMut(&str)> DeserializeSeed<'de> for Texts<'_, F> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, json: D) -> std::result::Result<(), D::Error> {
        json.deserialize_any(self)
    }
}

impl<'de, F: FnMut(&str)> Visitor<'de> for Texts<'_, F> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("any value")
    }

    fn visit_str<E>(self, text: &str) -> std::result::Result<(), E> {
        (self.each)(text);
        Ok(())
    }

    fn visit_bool<E>(self, value: bool) -> std::result::Result<(), E> {
        (self.each)(if value { "true" } else { "false" });
        Ok(())
    }

    fn visit_u64<E>(self, number: u64) -> std::result::Result<(), E> {
        (self.each)(&number.to_string());
        Ok(())
    }

    fn visit_i64<E>(self, number: i64) -> std::result::Result<(), E> {
        (self.each)(&number.to_string());
        Ok(())
    }

    /// The same number can be written in many ways, so these never match.
    fn visit_f64<E>(self, _: f64) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut list: A) -> std::result::Result<(), A::Error> {
        if self.in_list {
            while list.next_element::<IgnoredAny>()?.is_some() {}
            return Ok(());
        }
        loop {
            let item = Texts {
                each: &mut *self.each,
                in_list: true,
            };
            if list.next_element_seed(item)?.is_none() {
                return Ok(());
            }
        }
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(())
    }
}

/// Which blocks of a part have which texts in one field.
pub struct PartIndex {
    /// The hash of a text and the number of a block, sorted and without repeats. Texts with the
    /// same hash only cost time.
    entries: Box<[(u32, u32)]>,
}

impl PartIndex {
    fn read(table: &Table, place: &PartPlace, field: &str) -> Result<PartIndex> {
        let mut entries = Vec::new();
        for block in place.blocks() {
            let number = u32::try_from(block).expect("a file has fewer blocks");
            let first = entries.len();
            for value in table
                .read_block(block)?
                .iter()
                .filter_map(|r| r.value.as_ref())
            {
                each_text(value, field, |text| entries.push((hash(text), number)));
            }
            // Here already, because many records of a block can have the same text.
            entries[first..].sort_unstable();
            let mut kept = first;
            for index in first..entries.len() {
                if index == first || entries[index] != entries[kept - 1] {
                    entries[kept] = entries[index];
                    kept += 1;
                }
            }
            entries.truncate(kept);
        }
        entries.sort_unstable();
        Ok(PartIndex {
            entries: entries.into(),
        })
    }

    /// The blocks that can have records with this text, in order.
    fn blocks(&self, text: &str) -> impl Iterator<Item = usize> + '_ {
        let hash = hash(text);
        let first = self.entries.partition_point(|(other, _)| *other < hash);
        let same = self.entries[first..].iter();
        same.take_while(move |(other, _)| *other == hash)
            .map(|(_, block)| *block as usize)
    }
}

/// Stored indexes have this in their keys, so it must never change.
pub fn hash(text: &str) -> u32 {
    crc32fast::hash(text.as_bytes())
}

/// Sorted by file, so that all of one are easy to find.
type IndexId = (FileId, u64, Arc<str>);

/// The indexes that are in memory.
pub struct IndexCache {
    max_bytes: usize,
    state: Mutex<Cached>,
}

/// Once the recent ones take up half of the memory, the old ones make room for them. So what is
/// dropped hasn't been used for a while, and finding it takes no time.
#[derive(Default)]
struct Cached {
    recent: Generation,
    old: Generation,
}

#[derive(Default)]
struct Generation {
    indexes: BTreeMap<IndexId, Arc<PartIndex>>,
    bytes: usize,
}

fn bytes(id: &IndexId, index: &PartIndex) -> usize {
    OVERHEAD + id.2.len() + size_of_val(&*index.entries)
}

impl Generation {
    fn insert(&mut self, id: IndexId, index: Arc<PartIndex>) {
        let added = bytes(&id, &index);
        // Two scans can have made the same one.
        if self.indexes.insert(id, index).is_none() {
            self.bytes += added;
        }
    }

    fn remove(&mut self, id: &IndexId) -> Option<Arc<PartIndex>> {
        let index = self.indexes.remove(id)?;
        self.bytes -= bytes(id, &index);
        Some(index)
    }
}

impl Cached {
    fn insert(&mut self, id: IndexId, index: Arc<PartIndex>, max_bytes: usize) {
        if bytes(&id, &index) > max_bytes / 2 {
            return;
        }
        if self.recent.bytes + bytes(&id, &index) > max_bytes / 2 {
            self.old = std::mem::take(&mut self.recent);
        }
        self.recent.insert(id, index);
    }
}

impl Default for IndexCache {
    fn default() -> IndexCache {
        IndexCache::new(MAX_BYTES)
    }
}

impl IndexCache {
    fn new(max_bytes: usize) -> IndexCache {
        IndexCache {
            max_bytes,
            state: Mutex::default(),
        }
    }

    /// The index with this number, which `read` makes if it isn't in memory.
    fn get(&self, id: IndexId, read: impl FnOnce() -> Result<PartIndex>) -> Result<Arc<PartIndex>> {
        {
            let mut state = self.state.lock().unwrap();
            if let Some(index) = state.recent.indexes.get(&id) {
                return Ok(index.clone());
            }
            if let Some(index) = state.old.remove(&id) {
                state.insert(id, index.clone(), self.max_bytes);
                return Ok(index);
            }
        }
        // Not under the lock, so that other scans can go on meanwhile.
        let index = Arc::new(read()?);
        let mut state = self.state.lock().unwrap();
        state.insert(id, index.clone(), self.max_bytes);
        Ok(index)
    }

    /// Forgets a file that nothing uses any more.
    pub fn forget(&self, file: FileId) {
        let mut state = self.state.lock().unwrap();
        let Cached { recent, old } = &mut *state;
        for generation in [recent, old] {
            let first = (file, 0, Arc::from(""));
            let of_file = generation.indexes.range(first..);
            let ids: Vec<IndexId> = of_file
                .map(|(id, _)| id.clone())
                .take_while(|(id, ..)| *id == file)
                .collect();
            for id in ids {
                generation.remove(&id);
            }
        }
    }
}

/// The live records between the bounds that a condition holds for, in key order.
pub struct Matches<'a> {
    state: &'a State,
    condition: &'a Condition,
    stop: &'a AtomicBool,
    /// The records of each file for which the condition holds, even if there are newer ones for
    /// their keys, and at the end those that are in no file.
    sources: Vec<Peekable<Box<dyn Iterator<Item = Result<Record>> + 'a>>>,
}

impl<'a> Matches<'a> {
    pub fn new(
        state: &'a State,
        (start, end): (Bound<String>, Bound<String>),
        condition: &'a Condition,
        stop: &'a AtomicBool,
    ) -> Matches<'a> {
        let mut sources: Vec<Peekable<Box<dyn Iterator<Item = _>>>> = Vec::new();
        for file in state.files() {
            let matches = FileMatches {
                table: file.table(),
                places: file.table().parts(&start, &end).into_iter(),
                blocks: Vec::new().into_iter(),
                records: Vec::new().into_iter(),
                range: (start.clone(), end.clone()),
                condition,
                stop,
            };
            sources.push((Box::new(matches) as Box<dyn Iterator<Item = _>>).peekable());
        }
        let recent = state.scan_recent(start, end).filter_map(move |record| {
            if stop.load(Relaxed) {
                return Some(Err(DatastoreError::Stopped));
            }
            condition.holds(record).then(|| Ok(record.clone()))
        });
        sources.push((Box::new(recent) as Box<dyn Iterator<Item = _>>).peekable());
        Matches {
            state,
            condition,
            stop,
            sources,
        }
    }

    /// The first record that any source has next, and the newest one if several have its key.
    fn next_found(&mut self) -> Result<Option<(Record, usize)>> {
        let mut first: Option<String> = None;
        for source in &mut self.sources {
            match source.peek() {
                Some(Ok(record)) if first.as_ref().is_none_or(|first| record.key < *first) => {
                    first = Some(record.key.clone());
                }
                Some(Err(_)) => {
                    let error = source.next().and_then(Result::err);
                    return Err(error.expect("it was just seen"));
                }
                _ => {}
            }
        }
        let Some(first) = first else {
            return Ok(None);
        };
        let mut best: Option<(Record, usize)> = None;
        for (index, source) in self.sources.iter_mut().enumerate() {
            let same = source.next_if(|record| matches!(record, Ok(r) if r.key == first));
            if let Some(record) = same.transpose()? {
                // On a tie the later one wins, as everywhere.
                if best
                    .as_ref()
                    .is_none_or(|(b, _)| record.timestamp >= b.timestamp)
                {
                    best = Some((record, index));
                }
            }
        }
        Ok(best)
    }
}

impl Iterator for Matches<'_> {
    type Item = Result<Record>;

    fn next(&mut self) -> Option<Result<Record>> {
        loop {
            if self.stop.load(Relaxed) {
                return Some(Err(DatastoreError::Stopped));
            }
            let newest = self.next_found().and_then(|found| {
                let newest = found.map(|(record, source)| self.state.newest(record, source));
                newest.transpose()
            });
            match newest.transpose()? {
                // A newer record can differ from the one that was found.
                Ok(record) if !self.condition.holds(&record) => {}
                other => return Some(other),
            }
        }
    }
}

struct FileMatches<'a> {
    table: &'a Arc<Table>,
    places: std::vec::IntoIter<PartPlace>,
    /// Those of the current part that are left.
    blocks: std::vec::IntoIter<usize>,
    records: std::vec::IntoIter<Record>,
    range: (Bound<String>, Bound<String>),
    condition: &'a Condition,
    stop: &'a AtomicBool,
}

impl FileMatches<'_> {
    /// Goes on to the next block that can have matches. Returns whether there is one.
    fn next_block(&mut self) -> Result<bool> {
        loop {
            if self.stop.load(Relaxed) {
                return Err(DatastoreError::Stopped);
            }
            if let Some(block) = self.blocks.next() {
                self.records = self.table.read_block(block)?.into_iter();
                return Ok(true);
            }
            let Some(place) = self.places.next() else {
                return Ok(false);
            };
            let field = &self.condition.field;
            let id = (self.table.id, place.part, field.clone());
            let read = || PartIndex::read(self.table, &place, field);
            let index = self.table.index_cache().get(id, read)?;
            let blocks: Vec<usize> = index.blocks(&self.condition.text).collect();
            self.blocks = blocks.into_iter();
        }
    }
}

impl Iterator for FileMatches<'_> {
    type Item = Result<Record>;

    fn next(&mut self) -> Option<Result<Record>> {
        loop {
            for record in self.records.by_ref() {
                let is_in_range = std::ops::RangeBounds::contains(&self.range, &record.key);
                if is_in_range && self.condition.holds(&record) {
                    return Some(Ok(record));
                }
            }
            match self.next_block() {
                Ok(true) => {}
                Ok(false) => return None,
                Err(error) => {
                    self.places = Vec::new().into_iter();
                    self.blocks = Vec::new().into_iter();
                    return Some(Err(error));
                }
            }
        }
    }
}

#[cfg(test)]
pub mod tests {
    use rand::Rng;

    use super::*;
    use crate::datastore::{Branch, Page, PageLimit};

    /// Compares what scans with a condition find with all values of the branch. The values that
    /// they should find have a field called `t`, with some of the letters from a to c.
    pub fn check_matches(branch: &Branch, values: &BTreeMap<String, Value>) -> Result<()> {
        let mut rng = rand::thread_rng();
        let snapshot = branch.snapshot()?;
        let never = AtomicBool::new(false);
        for text in ["a", "b", "c"] {
            let condition = condition("t", text);
            let quoted = format!("\"{text}\"");
            let is_match = |value: &Value| {
                let json = std::str::from_utf8(value);
                json.is_ok_and(|json| json.starts_with('{') && json.contains(&quoted))
            };
            let limit = PageLimit {
                items: rng.gen_range(1..10),
                ..PageLimit::MAX
            };
            // Stored indexes don't have the keys before this one.
            let mut start = Bound::Included("\u{1}".to_string());
            let mut found = Vec::new();
            loop {
                let end = Bound::Unbounded;
                let Page { items, next } =
                    snapshot.scan_matches(start, end, &condition, limit, &never)?;
                assert!(items.len() == limit.items || next.is_none());
                let items = items.into_iter();
                found.extend(items.map(|record| (record.key, record.value.unwrap())));
                match next {
                    Some(next) => start = Bound::Included(next),
                    None => break,
                }
            }
            let expected = values.iter().filter(|(_, value)| is_match(value));
            let expected = expected.map(|(key, value)| (key.clone(), value.clone()));
            assert_eq!(found, expected.collect::<Vec<_>>(), "{text}");
        }
        crate::datastore::stored_index::tests::check_indexes(&snapshot)
    }

    /// What makes this worth it: a rare text is found with few reads.
    #[tokio::test]
    async fn only_reads_the_blocks_with_matches_once_there_is_an_index() {
        let _in_use = crate::datastore::table::SHORTCUTS_IN_USE.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let disk = crate::datastore::disk::Disk::watch(dir.path());
        let engine = crate::datastore::lsm::tests::open(dir.path()).unwrap();
        for i in 0..6000 {
            let rare = if i % 1000 == 7 { ",\"rare\"" } else { "" };
            let value = format!("{{\"tags\":[\"common\"{rare}],\"fill\":\"{:200}\"}}", "");
            let key = format!("k{i:04}").parse().unwrap();
            engine.put(key, value.as_str().into()).await.unwrap();
        }
        engine.settle().await;
        let snapshot = engine.main().snapshot().unwrap();
        let find = |text, start: Bound<String>, end: Bound<String>, items| {
            let limit = PageLimit {
                items,
                ..PageLimit::MAX
            };
            let before = disk.operations();
            let stop = AtomicBool::new(false);
            let condition = condition("tags", text);
            let page = snapshot.scan_matches(start, end, &condition, limit, &stop);
            let page = page.unwrap();
            let keys: Vec<String> = page.items.into_iter().map(|record| record.key).collect();
            (keys, page.next, disk.operations() - before)
        };
        let all = |text, items| find(text, Bound::Unbounded, Bound::Unbounded, items);
        let expected: Vec<String> = (0..6).map(|i| format!("k{i}007")).collect();
        let (keys, next, first_reads) = all("rare", 100);
        assert_eq!((&keys, next), (&expected, None));
        assert!(first_reads > 300, "{first_reads}");
        let (keys, _, reads) = all("rare", 100);
        assert_eq!(keys, expected);
        assert!(reads <= 40, "{reads}");
        let (keys, _, reads) = all("none", 100);
        assert!(keys.is_empty() && reads == 0, "{reads}");
        let (keys, next, reads) = all("common", 20);
        assert_eq!((keys.len(), next.as_deref()), (20, Some("k0020")));
        assert!(reads <= 40, "{reads}");

        let (start, end) = ("k1007".to_string(), "k3007".to_string());
        let (keys, ..) = find("rare", Bound::Included(start), Bound::Excluded(end), 100);
        assert_eq!(keys, expected[1..3]);
        let (start, end) = ("k3".to_string(), "k1".to_string());
        let (keys, ..) = find("rare", Bound::Included(start), Bound::Excluded(end), 100);
        assert!(keys.is_empty());

        let stop = AtomicBool::new(true);
        let (start, end) = (Bound::Unbounded, Bound::Unbounded);
        let page =
            snapshot.scan_matches(start, end, &condition("other", "x"), PageLimit::MAX, &stop);
        assert!(matches!(page, Err(DatastoreError::Stopped)));
    }

    fn condition(field: &str, text: &str) -> Condition {
        Condition {
            field: field.into(),
            text: text.into(),
        }
    }

    #[test]
    fn conditions_hold_for_texts_whole_numbers_and_their_lists() {
        let holds = |json: &str, field, text| {
            let record = Record {
                key: "k".into(),
                value: Some(json.into()),
                timestamp: 1,
            };
            condition(field, text).holds(&record)
        };
        for (json, field, text) in [
            (r#"{"a":"x"}"#, "a", "x"),
            (r#" {"b":[1,{}], "a":["y","x"]} "#, "a", "x"),
            (r#"{"\u0061":"\u0078"}"#, "a", "x"),
            (r#"{"":""}"#, "", ""),
            (r#"{"a":12}"#, "a", "12"),
            (r#"{"a":"12"}"#, "a", "12"),
            (r#"{"a":[-3]}"#, "a", "-3"),
            (r#"{"a":true}"#, "a", "true"),
            (r#"{"a":[null,1.5,[],{},"x"]}"#, "a", "x"),
            (r#"{"a":"x","a":"y"}"#, "a", "x"),
            (r#"{"a":"x","a":"y"}"#, "a", "y"),
        ] {
            assert!(holds(json, field, text), "{json} {field} {text}");
        }
        for (json, field, text) in [
            (r#"{"a":"x"}"#, "a", "X"),
            (r#"{"a":"x"}"#, "b", "x"),
            (r#"{"a":"xx"}"#, "a", "x"),
            (r#"{"a":[["x"]]}"#, "a", "x"),
            (r#"{"a":{"a":"x"}}"#, "a", "x"),
            (r#"{"a":1.0}"#, "a", "1.0"),
            (r#"{"a":null}"#, "a", "null"),
            // Not JSON, although it starts like it.
            (r#"{"a":"x""#, "a", "x"),
            (r#"{"a":"x"} y"#, "a", "x"),
            (r#"["a","x"]"#, "a", "x"),
            ("x", "a", "x"),
            ("", "", ""),
        ] {
            assert!(!holds(json, field, text), "{json} {field} {text}");
        }
        let deleted = Record {
            key: "k".into(),
            value: None,
            timestamp: 1,
        };
        assert!(!condition("a", "x").holds(&deleted));
    }

    #[test]
    fn the_cache_keeps_to_its_limit_and_drops_what_was_not_used() {
        let index = || PartIndex {
            entries: vec![(1, 1); 100].into(),
        };
        let id = |file, part| (FileId::new(file), part, Arc::from("tags"));
        let one = bytes(&id(1, 0), &index());
        let cache = IndexCache::new(one * 20);
        let is_there = |id| {
            let mut there = true;
            let read = || {
                there = false;
                Ok(index())
            };
            cache.get(id, read).unwrap();
            there
        };
        let used = || {
            let state = cache.state.lock().unwrap();
            let count = state.recent.indexes.len() + state.old.indexes.len();
            assert_eq!(state.recent.bytes + state.old.bytes, count * one);
            count
        };
        for part in 0..200 {
            assert!(!is_there(id(1, part)));
            // Always in use, so it stays.
            assert_eq!(is_there(id(2, 0)), part > 0);
            assert!(used() <= 20);
        }
        assert!(is_there(id(1, 199)) && !is_there(id(1, 0)));
        cache.forget(FileId::new(1));
        assert_eq!(used(), 1);
        assert!(is_there(id(2, 0)));

        let large = PartIndex {
            entries: vec![(1, 1); 100_000].into(),
        };
        cache.get(id(3, 0), || Ok(large)).unwrap();
        assert_eq!(used(), 1, "it would push out all others");
        let failed = cache.get(id(4, 0), || Err(DatastoreError::Stopped));
        assert!(failed.is_err() && !is_there(id(4, 0)));
    }
}
