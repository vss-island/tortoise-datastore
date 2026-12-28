//! Finds the vectors of a set that are most similar to another one.
//!
//! A search compares all of them, so it never misses one.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;

use super::cache::{Entry, Part};
use super::filter::Filter;
use super::vector::{cosine, rough_dot, Vector, ROUGH_ERROR};
use super::VectorSet;
use crate::datastore::branches::Recent;
use crate::datastore::page::key_range;
use crate::datastore::table::Table;
use crate::datastore::tables::DataFile;
use crate::datastore::Record;
use crate::error::DatastoreError;
use crate::Result;

/// What to look for.
#[derive(Debug, Clone, PartialEq)]
pub struct Nearest {
    pub vector: Vector,
    /// How many to find.
    pub count: usize,
    /// Leaves out what is less similar than this.
    pub min_score: Option<f64>,
    pub filter: Option<Filter>,
}

/// An element whose vector was found.
#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    pub element: String,
    /// The cosine of the angle between the two vectors: 1 for the same direction, 0 for
    /// unrelated ones or if one is all zeros, and -1 for opposite ones.
    pub score: f64,
    /// Empty if there are none.
    pub attributes: String,
}

/// Orders hits from best to worst, those with the same score by name.
struct Ranked(Hit);

impl Ord for Ranked {
    fn cmp(&self, other: &Self) -> Ordering {
        let by_score = other.0.score.total_cmp(&self.0.score);
        by_score.then_with(|| self.0.element.cmp(&other.0.element))
    }
}

impl PartialOrd for Ranked {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Ranked {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Ranked {}

/// The records of a branch. The recent ones are newer than its files, and later files are newer
/// than earlier ones.
pub struct Sources<'a> {
    pub files: &'a [Arc<DataFile>],
    pub recent: &'a Recent,
}

/// Best first. Gives up with an error once `stop` is set.
pub fn search(
    sources: &Sources,
    set: &VectorSet,
    query: &Nearest,
    stop: &AtomicBool,
) -> Result<Vec<Hit>> {
    let direction = query.vector.direction();
    // The worst one is on top.
    let mut best: BinaryHeap<Ranked> = BinaryHeap::new();
    let prefix = set.prefix();
    sources.each_vector(&prefix, stop, |found| {
        if found.direction.len() != direction.len() || query.count == 0 {
            return Ok(());
        }
        let worst = best.peek().filter(|_| best.len() == query.count);
        let least = [query.min_score, worst.map(|worst| worst.0.score)];
        let least = least.into_iter().flatten().fold(f64::MIN, f64::max);
        if rough_dot(found.direction, &direction) + ROUGH_ERROR < least {
            return Ok(());
        }
        let score = cosine(found.direction, &direction);
        if score < least {
            return Ok(());
        }
        let hit = Ranked(Hit {
            element: found.entry.key[prefix.len()..].to_string(),
            score,
            attributes: String::from_utf8_lossy(found.attributes).into_owned(),
        });
        if worst.is_some_and(|worst| hit >= *worst) {
            return Ok(());
        }
        // These take longer than comparing, so they come last. Checking them before a place is
        // taken means that outdated vectors never push out others, however many there are.
        let accepted = query
            .filter
            .as_ref()
            .is_none_or(|f| f.accepts(found.attributes));
        if accepted && sources.is_current(found.entry, found.source)? {
            if best.len() == query.count {
                best.pop();
            }
            best.push(hit);
        }
        Ok(())
    })?;
    let best = best.into_sorted_vec();
    Ok(best.into_iter().map(|Ranked(hit)| hit).collect())
}

/// How many vectors are in the set.
pub fn count(sources: &Sources, set: &VectorSet, stop: &AtomicBool) -> Result<u64> {
    let mut count = 0;
    sources.each_vector(&set.prefix(), stop, |found| {
        let is_member = found.direction.len() == set.shape.dimensions;
        count += u64::from(is_member && sources.is_current(found.entry, found.source)?);
        Ok(())
    })?;
    Ok(count)
}

/// A vector in one of the sources. It can be outdated.
struct Found<'a> {
    entry: &'a Entry,
    direction: &'a [f32],
    attributes: &'a [u8],
    /// The number of the file, or the number of files for a recent record.
    source: usize,
}

impl Sources<'_> {
    fn each_vector(
        &self,
        prefix: &str,
        stop: &AtomicBool,
        mut action: impl FnMut(Found) -> Result<()>,
    ) -> Result<()> {
        let mut each_in = |part: &Part, source| {
            let from = part.entries.partition_point(|entry| *entry.key < *prefix);
            let in_range = part.entries[from..].iter();
            for entry in in_range.take_while(|entry| entry.key.starts_with(prefix)) {
                // For each one, because a complex filter can take long.
                if stop.load(Relaxed) {
                    return Err(DatastoreError::Stopped);
                }
                if let Some((direction, attributes)) = part.vector(entry) {
                    action(Found {
                        entry,
                        direction,
                        attributes,
                        source,
                    })?;
                }
            }
            Ok(())
        };
        let in_range = self
            .recent
            .range::<_, str>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(prefix));
        for (_, record) in in_range {
            let part = Part::new(std::iter::once(Ok(Record::clone(record))))?;
            each_in(&part, self.files.len())?;
        }
        let (start, end) = key_range(Some(prefix.to_string()), None, None);
        // The newest first, because fewer of those are outdated.
        for (source, file) in self.files.iter().enumerate().rev() {
            for part in file.table().parts(start.clone(), end.clone()) {
                each_in(&*part?, source)?;
            }
        }
        Ok(())
    }

    /// Whether this is the record that a read of its key returns. The rule is that of `get_from`:
    /// the highest timestamp wins, and on a tie the later source.
    fn is_current(&self, entry: &Entry, source: usize) -> Result<bool> {
        let replaced_by = |timestamp: u128, other: usize| {
            (timestamp, other) > (entry.timestamp, source) && other != source
        };
        if let Some(record) = self.recent.get(&*entry.key) {
            if replaced_by(record.timestamp, self.files.len()) {
                return Ok(false);
            }
        }
        for (other, file) in self.files.iter().enumerate() {
            let table = file.table();
            if !replaced_by(table.max_timestamp(), other) {
                continue;
            }
            if let Some(timestamp) = timestamp_in(table, &entry.key)? {
                if replaced_by(timestamp, other) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

/// The timestamp of the key's record in this file, from memory if possible.
fn timestamp_in(table: &Arc<Table>, key: &str) -> Result<Option<u128>> {
    let Some(part) = table.part_with(key) else {
        return Ok(None);
    };
    match table.part_cache().find((table.id, part)) {
        Some(part) => Ok(part.timestamp(key)),
        None => Ok(table.get(key)?.map(|record| record.timestamp)),
    }
}
