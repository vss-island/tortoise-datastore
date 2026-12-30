//! Keeps the parts of data files that searches have read in memory, in a decoded form.
//!
//! Data files never change and branches share them, so a part serves all branches.

use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use super::code::{self, code_len, Fit};
use super::packed::Packed;
use super::vector::{add_direction, add_numbers, split, NUMBER_LEN};
use super::words::PartWords;
use super::Distance;
use crate::datastore::ids::FileId;
use crate::datastore::{Record, Value};
use crate::error::DatastoreError;
use crate::Result;

/// Parts that no search has used for this long make room for others. Less would let searches
/// through more vectors than there is room for push out each other's parts for nothing.
const IDLE: Duration = Duration::from_secs(60);
const SWEEP_EVERY: Duration = Duration::from_secs(1);
/// Starting threads takes longer than reading this many parts.
const MAX_ALONE: usize = 2;
/// How often a search that waits looks whether it should stop.
const STOP_INTERVAL: Duration = Duration::from_millis(20);

/// Words take up at most 1 in this many bytes. Otherwise searches in many attributes, even ones
/// that don't exist, would leave no room for vectors.
const WORDS_SHARE: usize = 4;

/// Directions with more numbers than this are kept as codes. For shorter ones that saves little,
/// and more of them would have to be compared exactly, because their estimates are worse.
const MAX_EXACT: usize = 128;

/// A decoded piece of a data file.
pub struct Part {
    /// All records of the piece in key order, because any of them can replace a vector in an
    /// older file.
    entries: Vec<Entry>,
    /// Vectors that are kept exactly, one after the other. Those that are compared by cosine are
    /// scaled to length 1.
    numbers: Vec<f32>,
    /// The directions of all others.
    codes: Vec<u8>,
    attributes: Vec<u8>,
    /// The same attributes, for filters.
    packed: Packed,
}

pub struct Entry {
    pub key: Box<str>,
    pub timestamp: u128,
    vector: Option<Place>,
}

/// Where a vector is in its part.
struct Place {
    dimensions: u32,
    /// In `codes` if there is a fit, else in `numbers`.
    start: u32,
    fit: Option<Fit>,
    /// See `Numbers::Code`.
    length: f32,
    attributes: (u32, u32),
    /// The number of its attributes in `packed`.
    index: u32,
}

/// A vector of a part.
pub struct Stored<'a> {
    pub dimensions: usize,
    pub numbers: Numbers<'a>,
    pub attributes: &'a [u8],
    /// The number of its attributes in `Part::packed`.
    pub index: usize,
}

pub enum Numbers<'a> {
    /// Scaled to length 1 if they are compared by cosine.
    Exact(&'a [f32]),
    /// The direction, and the length, which is NaN if it is too small or large for an f32.
    Code(&'a [u8], Fit, f32),
}

/// Rounded, which is off by less than a ten millionth of it. NaN if it would be more.
fn short_length(length: f64) -> f32 {
    let short = length as f32;
    match short.is_normal() || length == 0.0 {
        true => short,
        false => f32::NAN,
    }
}

impl Part {
    /// Only has codes of long vectors, which takes less memory but more time to make.
    pub fn compact(records: impl Iterator<Item = Result<Record>>) -> Result<Part> {
        Part::new(records, MAX_EXACT)
    }

    /// Has all numbers of the vectors.
    pub fn exact(records: impl Iterator<Item = Result<Record>>) -> Result<Part> {
        Part::new(records, usize::MAX)
    }

    fn new(records: impl Iterator<Item = Result<Record>>, max_exact: usize) -> Result<Part> {
        let mut part = Part {
            entries: Vec::new(),
            numbers: Vec::new(),
            codes: Vec::new(),
            attributes: Vec::new(),
            packed: Packed::default(),
        };
        let mut turn = None;
        for record in records {
            let record = record?;
            let vector = record.value.as_ref().and_then(|value| {
                let distance = Distance::of_vector(&record.key)?;
                part.place(value, distance, max_exact, &mut turn)
            });
            part.entries.push(Entry {
                key: record.key.into(),
                timestamp: record.timestamp,
                vector,
            });
        }
        part.entries.shrink_to_fit();
        part.numbers.shrink_to_fit();
        part.codes.shrink_to_fit();
        part.attributes.shrink_to_fit();
        part.packed.shrink_to_fit();
        Ok(part)
    }

    /// `turn` is that of the last vector, because mostly the next one can use it too.
    fn place(
        &mut self,
        value: &Value,
        distance: Distance,
        max_exact: usize,
        turn: &mut Option<(usize, code::Turn)>,
    ) -> Option<Place> {
        let (numbers, attributes) = split(value)?;
        let dimensions = numbers.len() / NUMBER_LEN;
        let (start, fit, length) = if dimensions <= max_exact {
            let start = self.numbers.len();
            match distance {
                Distance::Cosine => add_direction(numbers, &mut self.numbers).map(|_| ())?,
                Distance::Dot | Distance::Euclidean => add_numbers(numbers, &mut self.numbers)?,
            }
            (start, None, f32::NAN)
        } else {
            let mut direction = Vec::with_capacity(dimensions);
            let length = add_direction(numbers, &mut direction)?;
            if turn.as_ref().is_none_or(|(of, _)| *of != dimensions) {
                *turn = Some((dimensions, code::Turn::new(dimensions)));
            }
            let (_, turn) = turn.as_ref().expect("it was just set");
            let start = self.codes.len();
            let fit = turn.encode(&direction, &mut self.codes);
            (start, Some(fit), short_length(length))
        };
        let first = self.attributes.len();
        self.attributes.extend_from_slice(attributes);
        let index = self.packed.len();
        // Parts with all numbers are only used once, so packing would take longer than it saves.
        match max_exact == usize::MAX {
            true => self.packed.leave_out(),
            false => self.packed.add(attributes),
        }
        // Parts are far below 4 GB, because the largest value is.
        let short = |position: usize| u32::try_from(position).expect("parts are small");
        Some(Place {
            dimensions: short(dimensions),
            start: short(start),
            fit,
            length,
            attributes: (short(first), short(self.attributes.len())),
            index: short(index),
        })
    }

    /// Roughly what it takes up in memory.
    fn bytes(&self) -> usize {
        let keys: usize = self.entries.iter().map(|entry| entry.key.len()).sum();
        size_of::<Part>()
            + self.entries.len() * size_of::<Entry>()
            + keys
            + self.numbers.len() * NUMBER_LEN
            + self.codes.len()
            + self.attributes.len()
            + self.packed.bytes()
    }

    pub fn vector(&self, entry: &Entry) -> Option<Stored<'_>> {
        let place = entry.vector.as_ref()?;
        let (dimensions, start) = (place.dimensions as usize, place.start as usize);
        Some(Stored {
            dimensions,
            numbers: match place.fit {
                None => Numbers::Exact(&self.numbers[start..start + dimensions]),
                Some(fit) => Numbers::Code(
                    &self.codes[start..start + code_len(dimensions)],
                    fit,
                    place.length,
                ),
            },
            attributes: &self.attributes[place.attributes.0 as usize..place.attributes.1 as usize],
            index: place.index as usize,
        })
    }

    /// The attributes of all vectors, for filters.
    pub fn packed(&self) -> &Packed {
        &self.packed
    }

    /// The entries whose keys start with `prefix`.
    pub fn entries_with(&self, prefix: &str) -> &[Entry] {
        &self.entries[self.places_with(prefix)]
    }

    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    /// Where the entries are whose keys start with `prefix`.
    pub fn places_with(&self, prefix: &str) -> Range<usize> {
        // Mostly it is all of them, which is quicker to find out than where they start and end.
        let has_prefix = |entry: Option<&Entry>| entry.is_some_and(|e| e.key.starts_with(prefix));
        if has_prefix(self.entries.first()) && has_prefix(self.entries.last()) {
            return 0..self.entries.len();
        }
        let start = self.entries.partition_point(|entry| *entry.key < *prefix);
        let rest = &self.entries[start..];
        start..start + rest.partition_point(|entry| entry.key.starts_with(prefix))
    }

    pub fn timestamp(&self, key: &str) -> Option<u128> {
        let index = self.entries.binary_search_by(|entry| (*entry.key).cmp(key));
        index.ok().map(|index| self.entries[index].timestamp)
    }
}

/// The number of a data file and of a part in it.
pub type PartId = (FileId, u64);

/// A part, and the attribute whose words were counted.
type WordsId = (PartId, Arc<str>);

/// Lets searches do something one at a time, in the order in which they came. With a lock, the one
/// that just had it would mostly get it again.
#[derive(Default)]
struct Turns {
    /// The first one has its turn.
    waiting: Mutex<VecDeque<u64>>,
    next: Condvar,
    count: AtomicU64,
}

/// Ends when it is dropped, also if it hasn't started yet.
struct Turn<'a> {
    turns: &'a Turns,
    number: u64,
}

impl Turns {
    fn wait(&self, stop: &AtomicBool) -> Result<Turn<'_>> {
        let number = self.count.fetch_add(1, Relaxed);
        let mut waiting = self.waiting.lock().unwrap();
        waiting.push_back(number);
        let turn = Turn {
            turns: self,
            number,
        };
        while waiting.front() != Some(&number) {
            if stop.load(Relaxed) {
                // The end of the turn needs the lock.
                drop(waiting);
                drop(turn);
                return Err(DatastoreError::Stopped);
            }
            waiting = self.next.wait_timeout(waiting, STOP_INTERVAL).unwrap().0;
        }
        Ok(turn)
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut waiting = self.turns.waiting.lock().unwrap();
        waiting.retain(|number| *number != self.number);
        self.turns.next.notify_all();
    }
}

/// The parts of data files that are kept in memory.
pub struct PartCache {
    max_bytes: usize,
    state: Mutex<Cached>,
    /// For reading many parts on all cores.
    turns: Turns,
    loads: AtomicU64,
    /// How many threads go through the vectors of a set now, for all searches.
    searching: AtomicUsize,
}

/// Cores that a search uses until this is dropped.
pub struct Cores<'a> {
    /// At least one.
    pub count: usize,
    searching: &'a AtomicUsize,
}

impl Drop for Cores<'_> {
    fn drop(&mut self) {
        self.searching.fetch_sub(self.count, Relaxed);
    }
}

#[derive(Default)]
struct Cached {
    /// With the time of the last use.
    parts: HashMap<PartId, (Arc<Part>, Instant)>,
    words: HashMap<WordsId, (Arc<PartWords>, Instant)>,
    /// Of both.
    bytes: usize,
    word_bytes: usize,
    /// Like `is_full`, for the share of the words.
    words_are_full: bool,
    /// There was no room for a part, and none has been made since.
    is_full: bool,
    last_sweep: Option<Instant>,
}

fn words_bytes(field: &str, words: &PartWords) -> usize {
    size_of::<WordsId>() + field.len() + words.bytes()
}

impl Cached {
    fn find(&mut self, id: &PartId) -> Option<Arc<Part>> {
        let (part, used) = self.parts.get_mut(id)?;
        *used = Instant::now();
        Some(part.clone())
    }

    fn remove_if(&mut self, remove: impl Fn(&PartId, Instant) -> bool) {
        let count = self.parts.len() + self.words.len();
        let bytes = &mut self.bytes;
        self.parts.retain(|id, (part, used)| {
            let keep = !remove(id, *used);
            if !keep {
                *bytes -= part.bytes();
            }
            keep
        });
        self.remove_words_if(&remove);
        if self.parts.len() + self.words.len() < count {
            self.is_full = false;
        }
    }

    fn remove_words_if(&mut self, remove: impl Fn(&PartId, Instant) -> bool) {
        let count = self.words.len();
        let (bytes, word_bytes) = (&mut self.bytes, &mut self.word_bytes);
        self.words.retain(|(id, field), (words, used)| {
            let keep = !remove(id, *used);
            if !keep {
                *bytes -= words_bytes(field, words);
                *word_bytes -= words_bytes(field, words);
            }
            keep
        });
        if self.words.len() < count {
            self.is_full = false;
            self.words_are_full = false;
        }
    }

    /// Like `make_room`, for the words.
    fn make_room_for_words(&mut self) -> bool {
        let now = Instant::now();
        let sweep = self.words_are_full && self.last_sweep.is_none_or(|t| now - t > SWEEP_EVERY);
        if sweep {
            self.last_sweep = Some(now);
            self.remove_words_if(|_, used| now - used > IDLE);
        }
        !self.words_are_full && self.make_room()
    }

    /// Whether there may be room for more, after removing what is idle.
    fn make_room(&mut self) -> bool {
        let now = Instant::now();
        if self.is_full && self.last_sweep.is_none_or(|last| now - last > SWEEP_EVERY) {
            self.last_sweep = Some(now);
            self.remove_if(|_, used| now - used > IDLE);
        }
        !self.is_full
    }
}

impl PartCache {
    pub fn new(max_bytes: usize) -> PartCache {
        PartCache {
            max_bytes,
            state: Mutex::default(),
            turns: Turns::default(),
            loads: AtomicU64::new(0),
            searching: AtomicUsize::new(0),
        }
    }

    /// Up to `wanted` cores that no other search uses, but at least one.
    pub fn take_cores(&self, wanted: usize) -> Cores<'_> {
        let all = thread::available_parallelism().map_or(1, usize::from);
        let count = |used: usize| wanted.min(all.saturating_sub(used)).max(1);
        let take = |used| Some(used + count(used));
        let used = self.searching.try_update(Relaxed, Relaxed, take);
        Cores {
            count: count(used.unwrap_or_default()),
            searching: &self.searching,
        }
    }

    pub fn find(&self, id: PartId) -> Option<Arc<Part>> {
        self.state.lock().unwrap().find(&id)
    }

    /// The parts, like `get` for each of them. Reads them on all cores if many are missing.
    ///
    /// Only one search at a time does so, because more wouldn't be faster, and because several
    /// searches in the same set would all read the same. Others get their turn after each call,
    /// so ask for a large set in several calls.
    pub fn get_all(
        &self,
        ids: &[PartId],
        load: impl Fn(usize, bool) -> Result<Part> + Sync,
        stop: &AtomicBool,
    ) -> Result<Vec<Arc<Part>>> {
        let found: Vec<_> = {
            let mut state = self.state.lock().unwrap();
            ids.iter().filter_map(|id| state.find(id)).collect()
        };
        let missing = ids.len() - found.len();
        if missing == 0 {
            return Ok(found);
        }
        let get = |index: usize| match stop.load(Relaxed) {
            true => Err(DatastoreError::Stopped),
            false => self.get(ids[index], |keep| load(index, keep)),
        };
        let cores = thread::available_parallelism().map_or(1, usize::from);
        if missing <= MAX_ALONE || cores == 1 {
            return (0..ids.len()).map(get).collect();
        }
        let _turn = self.turns.wait(stop)?;
        let next = AtomicUsize::new(0);
        let work = || {
            let mut found = Vec::new();
            loop {
                let index = next.fetch_add(1, Relaxed);
                if index >= ids.len() {
                    return found;
                }
                found.push((index, get(index)));
            }
        };
        let mut found = thread::scope(|scope| {
            // If there can't be more threads, this one does it all.
            let others: Vec<_> = (1..cores.min(missing))
                .map_while(|_| thread::Builder::new().spawn_scoped(scope, work).ok())
                .collect();
            let mut found = work();
            for other in others {
                found.extend(other.join().expect("reading a part doesn't panic"));
            }
            found
        });
        found.sort_unstable_by_key(|(index, _)| *index);
        found.into_iter().map(|(_, part)| part).collect()
    }

    /// The part, which `load` reads if it isn't in memory. That is told whether the part may be
    /// kept, so should be small.
    fn get(&self, id: PartId, load: impl FnOnce(bool) -> Result<Part>) -> Result<Arc<Part>> {
        if let Some(part) = self.find(id) {
            return Ok(part);
        }
        let keep = self.state.lock().unwrap().make_room();
        // Not under the lock, so that other searches can go on meanwhile.
        let part = Arc::new(load(keep)?);
        self.loads.fetch_add(1, Relaxed);
        if keep {
            let mut state = self.state.lock().unwrap();
            let bytes = state.bytes + part.bytes();
            if bytes > self.max_bytes {
                state.is_full = true;
            } else if !state.parts.contains_key(&id) {
                // Else another search has read the same part meanwhile.
                state.bytes = bytes;
                state.parts.insert(id, (part.clone(), Instant::now()));
            }
        }
        Ok(part)
    }

    /// The words in one attribute of a part, which `count` finds if they aren't in memory. `None`
    /// if there is no room for them, or if they can't be kept in this way.
    pub fn words(
        &self,
        id: PartId,
        field: &Arc<str>,
        count: impl FnOnce() -> Option<PartWords>,
    ) -> Option<Arc<PartWords>> {
        let id = (id, field.clone());
        {
            let mut state = self.state.lock().unwrap();
            if let Some((words, used)) = state.words.get_mut(&id) {
                *used = Instant::now();
                return Some(words.clone());
            }
            if !state.make_room_for_words() {
                return None;
            }
        }
        // Not under the lock, so that other searches can go on meanwhile.
        let words = Arc::new(count()?);
        let mut state = self.state.lock().unwrap();
        let word_bytes = state.word_bytes + words_bytes(field, &words);
        let bytes = state.bytes + words_bytes(field, &words);
        if bytes > self.max_bytes {
            state.is_full = true;
        } else if word_bytes > self.max_bytes / WORDS_SHARE {
            // The vectors can still have the rest.
            state.words_are_full = true;
        } else if !state.words.contains_key(&id) {
            // Else another search has counted the same words meanwhile.
            state.bytes = bytes;
            state.word_bytes = word_bytes;
            state.words.insert(id, (words.clone(), Instant::now()));
        }
        Some(words)
    }

    /// Forgets a file that nothing uses any more.
    pub fn forget(&self, file: FileId) {
        let mut state = self.state.lock().unwrap();
        if !state.parts.is_empty() || !state.words.is_empty() {
            state.remove_if(|(id, _), _| *id == file);
        }
    }

    pub fn bytes(&self) -> usize {
        self.state.lock().unwrap().bytes
    }

    /// How many parts were read from disk so far.
    pub fn loads(&self) -> u64 {
        self.loads.load(Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(count: u64) -> Vec<PartId> {
        (0..count).map(|part| (FileId::new(1), part)).collect()
    }

    /// Its only record tells which part it is.
    fn part(index: usize) -> Result<Part> {
        let record = Record {
            key: index.to_string(),
            value: None,
            timestamp: index as u128,
        };
        Part::compact(std::iter::once(Ok(record)))
    }

    #[test]
    fn parts_come_in_order_and_are_read_once_by_several_searches() {
        let (cache, ids) = (PartCache::new(1_000_000), ids(100));
        let never = AtomicBool::new(false);
        thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let load = |index, _| {
                        thread::sleep(Duration::from_micros(100));
                        part(index)
                    };
                    let parts = cache.get_all(&ids, load, &never).unwrap();
                    assert_eq!(parts.len(), 100);
                    for (index, part) in parts.iter().enumerate() {
                        assert_eq!(part.timestamp(&index.to_string()), Some(index as u128));
                    }
                });
            }
        });
        if thread::available_parallelism().unwrap().get() > 1 {
            assert_eq!(cache.loads(), 100);
        }
    }

    #[test]
    fn errors_and_stops_end_the_search_and_let_others_go_on() {
        let (cache, ids) = (PartCache::new(1_000_000), ids(100));
        let (stop, never) = (AtomicBool::new(false), AtomicBool::new(false));
        let fails = |index, _| match index {
            50 => Err(DatastoreError::UnknownSet),
            _ => part(index),
        };
        assert!(cache.get_all(&ids, fails, &stop).is_err());
        let stops = |index, _| {
            stop.store(true, Relaxed);
            part(index)
        };
        cache.forget(FileId::new(1));
        assert!(cache.get_all(&ids, stops, &stop).is_err());
        assert!(cache.loads() < 150, "it goes on after it was stopped");
        // Also while it waits.
        let turn = cache.turns.wait(&never).unwrap();
        cache.forget(FileId::new(1));
        assert!(cache.get_all(&ids, |i, _| part(i), &stop).is_err());
        drop(turn);
        stop.store(false, Relaxed);
        assert_eq!(
            cache.get_all(&ids, |i, _| part(i), &stop).unwrap().len(),
            100
        );
    }

    #[test]
    fn searches_share_the_cores() {
        let cache = PartCache::new(1);
        let all = thread::available_parallelism().unwrap().get();
        let first = cache.take_cores(1);
        assert_eq!(first.count, 1);
        let second = cache.take_cores(1_000);
        assert_eq!(second.count, (all - 1).max(1));
        // There is always one, or the search could not go on.
        assert_eq!(cache.take_cores(1_000).count, 1);
        assert_eq!(cache.take_cores(0).count, 1);
        drop((first, second));
        assert_eq!(cache.take_cores(1_000).count, all);
    }

    #[test]
    fn a_small_search_need_not_wait_for_all_of_a_large_one() {
        let cache = PartCache::new(1_000_000);
        let (never, large_is_done) = (AtomicBool::new(false), AtomicBool::new(false));
        let load = |index, _| {
            thread::sleep(Duration::from_millis(1));
            part(index)
        };
        let started = AtomicBool::new(false);
        thread::scope(|scope| {
            scope.spawn(|| {
                for ids in ids(4000).chunks(20) {
                    cache.get_all(ids, load, &never).unwrap();
                    started.store(true, Relaxed);
                }
                large_is_done.store(true, Relaxed);
            });
            while !started.load(Relaxed) {
                thread::yield_now();
            }
            let small: Vec<_> = (0..10).map(|part| (FileId::new(2), part)).collect();
            cache.get_all(&small, load, &never).unwrap();
            assert!(!large_is_done.load(Relaxed));
        });
    }

    #[test]
    fn words_leave_room_for_vectors() {
        let (cache, never) = (PartCache::new(100_000), AtomicBool::new(false));
        let count = |field: usize| {
            let part = part(1).unwrap();
            let count = || PartWords::count(&part, "t");
            cache.words((FileId::new(1), 1), &field.to_string().into(), count)
        };
        assert!(count(0).is_some());
        // Each field takes up a little, also if nothing has it.
        for field in 0..10_000 {
            count(field);
        }
        assert!(cache.bytes() > 20_000 && cache.bytes() <= 25_000);
        assert!(count(0).is_some(), "it was there before");
        assert!(count(10_000).is_none(), "there is no room");
        cache.get_all(&ids(100), |i, _| part(i), &never).unwrap();
        let loads = cache.loads();
        cache.get_all(&ids(100), |i, _| part(i), &never).unwrap();
        assert_eq!(cache.loads(), loads, "the vectors stay");
        cache.forget(FileId::new(1));
        assert_eq!(cache.bytes(), 0);
        assert!(count(10_000).is_some(), "there is room again");
    }

    #[test]
    fn what_does_not_fit_is_not_kept() {
        let one = part(1).unwrap().bytes();
        let (cache, ids) = (PartCache::new(one * 10), ids(100));
        let never = AtomicBool::new(false);
        for _ in 0..3 {
            let parts = cache.get_all(&ids, |i, _| part(i), &never).unwrap();
            assert_eq!(parts.len(), 100);
            assert!(cache.bytes() <= one * 10 && cache.bytes() > one * 5);
        }
        cache.forget(FileId::new(1));
        assert_eq!(cache.bytes(), 0);
    }
}
