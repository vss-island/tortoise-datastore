//! Finds the vectors of a set that are most similar to another one.
//!
//! A search looks at all of them. Long vectors are compared by their codes first, which is much
//! faster, and then the best ones exactly. The chance to miss one is below 1 in a million.
//!
//! In large sets, a search uses all cores that no other search uses.

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;

use super::cache::{Entry, Numbers, Part, PartId, Stored};
use super::code::{Fit, Query, Turn};
use super::filter::Filter;
use super::vector::{
    add_direction, add_numbers, cosine, distance, dot, rough_dot, split, Vector, ROUGH_ERROR,
};
use super::{Distance, VectorSet};
use crate::datastore::branches::Recent;
use crate::datastore::page::key_range;
use crate::datastore::table::Table;
use crate::datastore::tables::DataFile;
use crate::datastore::Record;
use crate::error::DatastoreError;
use crate::Result;

/// The sets in tests are small, but should be searched on several threads too.
const SMALL_STEPS: bool = cfg!(debug_assertions);
/// How many parts of data files are in memory for a search, besides those that stay there anyway.
/// Enough to keep all cores busy while they are read.
const PARTS_AT_ONCE: usize = if SMALL_STEPS { 4 } else { 64 };
/// How many recent records are decoded at once. Few enough to stay in the fastest memory.
const RECENT_AT_ONCE: usize = if SMALL_STEPS { 3 } else { 32 };
/// How many parts a thread takes at a time, so that all are done at about the same time.
const PARTS_IN_TURN: usize = if SMALL_STEPS { 1 } else { 8 };
/// Starting a thread takes about as long as going through a few parts, or a few chunks of recent
/// records.
const MIN_PARTS_PER_THREAD: usize = if SMALL_STEPS { 1 } else { 16 };
const MIN_CHUNKS_PER_THREAD: usize = if SMALL_STEPS { 1 } else { 4 };

/// What to look for.
#[derive(Debug, Clone, PartialEq)]
pub struct Nearest {
    pub vector: Vector,
    /// How many to find.
    pub count: usize,
    /// Leaves out what is less similar than this.
    pub min_score: Option<f64>,
    pub filter: Option<Filter>,
    /// Whether the hits should have the attributes, which can be large.
    pub with_attributes: bool,
}

/// An element whose vector was found.
#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    pub element: String,
    /// Higher is more similar. Depends on how the set compares vectors:
    ///
    /// - The cosine of the angle between the two: 1 for the same direction, 0 for unrelated ones
    ///   or if one is all zeros, and -1 for opposite ones.
    /// - Their dot product.
    /// - Their Euclidean distance times -1.
    pub score: f64,
    /// Empty if there are none, or if they weren't asked for.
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

/// More than how far the length of a vector can be off, as a part of it, and what else is lost to
/// rounding.
const LENGTH_ERROR: f64 = 1e-6;

/// The vector that others are compared with.
struct Goal<'a> {
    distance: Distance,
    numbers: &'a [f32],
    direction: Vec<f32>,
    length: f64,
    coded: Query,
}

impl Goal<'_> {
    fn new(distance: Distance, vector: &Vector) -> Goal<'_> {
        let direction = vector.direction();
        Goal {
            distance,
            numbers: vector.numbers(),
            length: dot(vector.numbers(), vector.numbers()).sqrt(),
            coded: Turn::new(direction.len()).query(&direction),
            direction,
        }
    }

    /// The score of a vector as it is kept in `Numbers::Exact`.
    fn score(&self, numbers: &[f32]) -> f64 {
        match self.distance {
            Distance::Cosine => cosine(numbers, &self.direction),
            Distance::Dot => dot(numbers, self.numbers),
            Distance::Euclidean => 0.0 - distance(numbers, self.numbers),
        }
    }

    /// The same for one as it is stored.
    fn score_of_stored(&self, bytes: &[u8]) -> Option<f64> {
        let mut numbers = Vec::with_capacity(self.numbers.len());
        match self.distance {
            Distance::Cosine => add_direction(bytes, &mut numbers).map(|_| ())?,
            Distance::Dot | Distance::Euclidean => add_numbers(bytes, &mut numbers)?,
        }
        Some(self.score(&numbers))
    }

    /// Whether the score is surely below `least`, if that is much quicker to find out.
    fn is_below(&self, numbers: &[f32], least: f64) -> bool {
        self.distance == Distance::Cosine
            && rough_dot(numbers, &self.direction) + ROUGH_ERROR < least
    }

    /// The least and the highest score that a vector with this code can have.
    fn bounds(&self, code: &[u8], fit: Fit, length: f32) -> (f64, f64) {
        let (cosine, margin) = self.coded.estimate(code, fit);
        let length = f64::from(length);
        if self.distance == Distance::Cosine {
            return (cosine - margin, cosine + margin);
        }
        if length.is_nan() {
            return (f64::NEG_INFINITY, f64::INFINITY);
        }
        let lengths = length * self.length;
        let (dot, margin) = (lengths * cosine, lengths * (margin + LENGTH_ERROR));
        if self.distance == Distance::Dot {
            return (dot - margin, dot + margin);
        }
        let squares = length * length + self.length * self.length;
        let square = squares - 2.0 * dot;
        let margin = 2.0 * margin + squares * LENGTH_ERROR;
        let score = |square: f64| 0.0 - square.max(0.0).sqrt();
        (score(square + margin), score(square - margin))
    }
}

/// Best first. Gives up with an error once `stop` is set.
///
/// First it goes through all vectors, most of which are only there as codes. That leaves the few
/// that can be among the best, whose numbers it then reads.
pub fn search(
    sources: &Sources,
    set: &VectorSet,
    query: &Nearest,
    stop: &AtomicBool,
) -> Result<Vec<Hit>> {
    let dimensions = set.shape.dimensions;
    if query.count == 0 || query.vector.numbers().len() != dimensions {
        return Ok(Vec::new());
    }
    let goal = Goal::new(set.shape.distance, &query.vector);
    let shared = SharedLeast::default();
    let prefix = set.prefix();
    let start = || (Best::new(query, &shared), Candidates::default());
    let results = sources.each_vector(&prefix, stop, start, |(best, candidates), found| {
        if found.vector.dimensions != dimensions {
            return Ok(());
        }
        // Only for the few that need it, because the keys are all over the memory.
        let element = || &found.entry.key[prefix.len()..];
        // What takes longer than comparing comes last. Checking that a vector is current before
        // it takes a place means that outdated ones never push out others, however many there are.
        let is_accepted = |found: &Found| {
            let filter = query.filter.as_ref();
            Ok::<_, DatastoreError>(
                filter.is_none_or(|filter| filter.accepts(found.vector.attributes))
                    && sources.is_current(found.entry, found.source)?,
            )
        };
        match found.vector.numbers {
            Numbers::Exact(numbers) => {
                if goal.is_below(numbers, best.least()) {
                    return Ok(());
                }
                let score = goal.score(numbers);
                if score >= best.least()
                    && best.has_place_for(score, element())
                    && is_accepted(&found)?
                {
                    best.add_least(score);
                    best.add(Hit {
                        element: element().to_string(),
                        score,
                        attributes: attributes_for(query, found.vector.attributes),
                    });
                }
            }
            Numbers::Code(code, fit, length) => {
                let (least, most) = goal.bounds(code, fit, length);
                if most >= best.least() && is_accepted(&found)? {
                    best.add_least(least);
                    let candidate = Candidate {
                        most,
                        element: element().to_string(),
                        source: found.source,
                    };
                    candidates.add(candidate, best.least());
                }
            }
        }
        Ok(())
    })?;
    let (mut best, mut candidates) = start();
    for (other, others) in results {
        best.add_all(other);
        candidates.all.extend(others.all);
    }
    for candidate in candidates.best_first() {
        if stop.load(Relaxed) {
            return Err(DatastoreError::Stopped);
        }
        if candidate.most < best.least() {
            break;
        }
        let key = prefix.clone() + &candidate.element;
        // It was there a moment ago, and files never change.
        let record = sources.files[candidate.source].table().get(&key)?;
        let value = record.and_then(|record| record.value);
        let Some((bytes, attributes)) = value.as_ref().and_then(|value| split(value)) else {
            continue;
        };
        let Some(score) = goal.score_of_stored(bytes) else {
            continue;
        };
        if best.has_place_for(score, &candidate.element) {
            best.add(Hit {
                element: candidate.element,
                score,
                attributes: attributes_for(query, attributes),
            });
        }
    }
    Ok(best.into_hits())
}

fn attributes_for(query: &Nearest, attributes: &[u8]) -> String {
    match query.with_attributes {
        true => String::from_utf8_lossy(attributes).into_owned(),
        false => String::new(),
    }
}

/// The highest score so far below which nothing is among the best, for all threads of a search.
struct SharedLeast(AtomicU64);

impl Default for SharedLeast {
    fn default() -> SharedLeast {
        SharedLeast(AtomicU64::new(f64::NEG_INFINITY.to_bits()))
    }
}

impl SharedLeast {
    fn get(&self) -> f64 {
        f64::from_bits(self.0.load(Relaxed))
    }

    fn raise(&self, least: f64) {
        let higher = |bits| (least > f64::from_bits(bits)).then_some(least.to_bits());
        let _ = self.0.try_update(Relaxed, Relaxed, higher);
    }
}

/// The best hits so far, of those that one thread has seen.
struct Best<'a> {
    shared: &'a SharedLeast,
    count: usize,
    min_score: f64,
    /// See `least`, only for what this thread has seen.
    least: f64,
    /// The worst one is on top.
    hits: BinaryHeap<Ranked>,
    /// Scores that different vectors have at least. Only the `count` highest, the lowest of them on
    /// top.
    leasts: BinaryHeap<Reverse<Score>>,
}

impl Best<'_> {
    fn new<'a>(query: &Nearest, shared: &'a SharedLeast) -> Best<'a> {
        let min_score = query.min_score.unwrap_or(f64::NEG_INFINITY);
        Best {
            shared,
            count: query.count,
            min_score,
            least: min_score,
            hits: BinaryHeap::new(),
            leasts: BinaryHeap::new(),
        }
    }

    /// What is below this is not among the best.
    fn least(&self) -> f64 {
        self.least.max(self.shared.get())
    }

    /// Finds out what is not among the best any more, after something was added.
    fn raise_least(&mut self) {
        let mut least = self.least;
        if self.leasts.len() == self.count {
            least = least.max(self.leasts.peek().map_or(least, |last| last.0 .0));
        }
        if self.hits.len() == self.count {
            least = least.max(self.hits.peek().map_or(least, |worst| worst.0.score));
        }
        if least > self.least {
            self.least = least;
            self.shared.raise(least);
        }
    }

    fn has_place_for(&self, score: f64, element: &str) -> bool {
        let is_better_than = |Ranked(worst): &Ranked| {
            let by_score = score.total_cmp(&worst.score);
            by_score.then_with(|| (*worst.element).cmp(element)) == Ordering::Greater
        };
        score >= self.min_score
            && (self.hits.len() < self.count || self.hits.peek().is_some_and(is_better_than))
    }

    fn add(&mut self, hit: Hit) {
        if self.hits.len() == self.count {
            self.hits.pop();
        }
        self.hits.push(Ranked(hit));
        self.raise_least();
    }

    /// Adds what another thread has found among other vectors.
    fn add_all(&mut self, other: Best) {
        for Ranked(hit) in other.hits {
            if self.has_place_for(hit.score, &hit.element) {
                self.add(hit);
            }
        }
        for Reverse(Score(least)) in other.leasts {
            self.add_least(least);
        }
    }

    /// Another vector has at least this score.
    fn add_least(&mut self, score: f64) {
        self.leasts.push(Reverse(Score(score)));
        if self.leasts.len() > self.count {
            self.leasts.pop();
        }
        self.raise_least();
    }

    fn into_hits(self) -> Vec<Hit> {
        let hits = self.hits.into_sorted_vec();
        hits.into_iter().map(|Ranked(hit)| hit).collect()
    }
}

struct Score(f64);

impl Ord for Score {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl PartialOrd for Score {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Score {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Score {}

/// A vector that can be among the best, as far as its code tells.
struct Candidate {
    /// The highest score it can have.
    most: f64,
    element: String,
    /// The number of the file it is in.
    source: usize,
}

#[derive(Default)]
struct Candidates {
    all: Vec<Candidate>,
    /// How many there were after the last time that some were removed.
    kept: usize,
}

impl Candidates {
    /// Removes those below `least` from time to time.
    fn add(&mut self, candidate: Candidate, least: f64) {
        self.all.push(candidate);
        if self.all.len() > 1000 + self.kept * 2 {
            self.all.retain(|candidate| candidate.most >= least);
            self.kept = self.all.len();
        }
    }

    fn best_first(mut self) -> impl Iterator<Item = Candidate> {
        self.all.sort_unstable_by(|a, b| b.most.total_cmp(&a.most));
        self.all.into_iter()
    }
}

/// How many vectors are in the set.
pub fn count(sources: &Sources, set: &VectorSet, stop: &AtomicBool) -> Result<u64> {
    let counts = sources.each_vector(&set.prefix(), stop, u64::default, |count, found| {
        let is_member = found.vector.dimensions == set.shape.dimensions;
        *count += u64::from(is_member && sources.is_current(found.entry, found.source)?);
        Ok(())
    })?;
    Ok(counts.into_iter().sum())
}

/// A vector in one of the sources. It can be outdated.
struct Found<'a> {
    entry: &'a Entry,
    vector: Stored<'a>,
    /// The number of the file, or the number of files for a recent record.
    source: usize,
}

impl Sources<'_> {
    /// Goes through the vectors on one or more threads. Each has a result of its own, which begins
    /// as `start` makes it. Returns them all.
    fn each_vector<T: Send>(
        &self,
        prefix: &str,
        stop: &AtomicBool,
        start: impl Fn() -> T + Sync,
        action: impl Fn(&mut T, Found) -> Result<()> + Sync,
    ) -> Result<Vec<T>> {
        self.each_part(prefix, stop, start, |result, part, source, _| {
            for entry in part.entries_with(prefix) {
                // For each one, because a complex filter can take long.
                if stop.load(Relaxed) {
                    return Err(DatastoreError::Stopped);
                }
                if let Some(vector) = part.vector(entry) {
                    let found = Found {
                        entry,
                        vector,
                        source,
                    };
                    action(result, found)?;
                }
            }
            Ok(())
        })
    }

    /// The same for the parts that have the vectors. The action gets the part, the number of its
    /// source like in `Found`, and the id of the part if it is from a file.
    pub(super) fn each_part<T: Send>(
        &self,
        prefix: &str,
        stop: &AtomicBool,
        start: impl Fn() -> T + Sync,
        action: impl Fn(&mut T, &Part, usize, Option<PartId>) -> Result<()> + Sync,
    ) -> Result<Vec<T>> {
        let recent: Vec<_> = self
            .recent
            .range::<_, str>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(_, record)| record)
            .collect();
        let recent: Vec<_> = recent.chunks(RECENT_AT_ONCE).collect();
        let (first, end) = key_range(Some(prefix.to_string()), None, None);
        // The newest first, because fewer of those are outdated.
        let places: Vec<_> = (self.files.iter().enumerate().rev())
            .flat_map(|(source, file)| {
                let places = file.table().parts(&first, &end).into_iter();
                places.map(move |place| (source, file.table(), place))
            })
            .collect();
        let ids: Vec<_> = (places.iter())
            .map(|(_, table, place)| (table.id, place.part))
            .collect();
        // Without files there is little to go through.
        let cache = self.files.first().map(|file| file.table().part_cache());
        let wanted = places.len() / MIN_PARTS_PER_THREAD + recent.len() / MIN_CHUNKS_PER_THREAD;
        let wanted = wanted.min(PARTS_AT_ONCE / PARTS_IN_TURN);
        let cores = cache.map(|cache| cache.take_cores(wanted));
        let threads = cores.as_ref().map_or(1, |cores| cores.count);
        // One thread reads as many as possible at once, because that is faster on all cores.
        let in_turn = PARTS_AT_ONCE / threads;
        let (next_recent, next_part) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let has_failed = AtomicBool::new(false);
        // Returns whether there may be more to do.
        let work_once = |result: &mut T| {
            if let Some(records) = recent.get(next_recent.fetch_add(1, Relaxed)) {
                let records = records.iter().map(|record| Ok(Record::clone(record)));
                action(result, &Part::exact(records)?, self.files.len(), None)?;
                return Ok(true);
            }
            let from = next_part.fetch_add(in_turn, Relaxed);
            let (Some(cache), Some(_)) = (cache, places.get(from)) else {
                return Ok(false);
            };
            let to = places.len().min(from + in_turn);
            let load = |index: usize, is_compact| {
                let (_, table, place) = &places[from + index];
                table.read_part(place, is_compact)
            };
            let parts = cache.get_all(&ids[from..to], load, stop)?;
            for (index, part) in (from..to).zip(&parts) {
                action(result, part, places[index].0, Some(ids[index]))?;
            }
            Ok(true)
        };
        let work = || {
            let mut result = start();
            while !has_failed.load(Relaxed) {
                match work_once(&mut result) {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(error) => {
                        has_failed.store(true, Relaxed);
                        return Err(error);
                    }
                }
            }
            Ok(result)
        };
        thread::scope(|scope| {
            // If there can't be more threads, this one does it all.
            let others: Vec<_> = (1..threads)
                .map_while(|_| thread::Builder::new().spawn_scoped(scope, work).ok())
                .collect();
            let mut results = vec![work()];
            for other in others {
                results.push(other.join().expect("a search doesn't panic"));
            }
            results.into_iter().collect()
        })
    }

    /// Whether this is the record that a read of its key returns. The rule is that of `get_from`:
    /// the highest timestamp wins, and on a tie the later source.
    pub(super) fn is_current(&self, entry: &Entry, source: usize) -> Result<bool> {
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
