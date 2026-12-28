//! Keeps the parts of data files that searches have read in memory, in a decoded form.
//!
//! Data files never change and branches share them, so a part serves all branches.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::vector::{add_direction, split, NUMBER_LEN};
use crate::datastore::ids::FileId;
use crate::datastore::{Record, Value};
use crate::Result;

/// Parts that no search has used for this long make room for others. Less would let searches
/// through more vectors than there is room for push out each other's parts for nothing.
const IDLE: Duration = Duration::from_secs(60);
const SWEEP_EVERY: Duration = Duration::from_secs(1);

/// A decoded piece of a data file.
pub struct Part {
    /// All records of the piece in key order, because any of them can replace a vector in an
    /// older file.
    pub entries: Vec<Entry>,
    /// The directions of all vectors, one after the other.
    numbers: Vec<f32>,
    attributes: Vec<u8>,
}

pub struct Entry {
    pub key: Box<str>,
    pub timestamp: u128,
    vector: Option<Place>,
}

/// Where a vector is in its part.
struct Place {
    numbers: (usize, usize),
    attributes: (usize, usize),
}

impl Part {
    pub fn new(records: impl Iterator<Item = Result<Record>>) -> Result<Part> {
        let mut part = Part {
            entries: Vec::new(),
            numbers: Vec::new(),
            attributes: Vec::new(),
        };
        for record in records {
            let record = record?;
            let vector = record.value.as_ref().and_then(|value| part.place(value));
            part.entries.push(Entry {
                key: record.key.into(),
                timestamp: record.timestamp,
                vector,
            });
        }
        part.entries.shrink_to_fit();
        part.numbers.shrink_to_fit();
        part.attributes.shrink_to_fit();
        Ok(part)
    }

    fn place(&mut self, value: &Value) -> Option<Place> {
        let (numbers, attributes) = split(value)?;
        let starts = (self.numbers.len(), self.attributes.len());
        add_direction(numbers, &mut self.numbers)?;
        self.attributes.extend_from_slice(attributes);
        Some(Place {
            numbers: (starts.0, self.numbers.len()),
            attributes: (starts.1, self.attributes.len()),
        })
    }

    /// Roughly what it takes up in memory.
    fn bytes(&self) -> usize {
        let keys: usize = self.entries.iter().map(|entry| entry.key.len()).sum();
        size_of::<Part>()
            + self.entries.len() * size_of::<Entry>()
            + keys
            + self.numbers.len() * NUMBER_LEN
            + self.attributes.len()
    }

    /// The direction and the attributes of a vector.
    pub fn vector(&self, entry: &Entry) -> Option<(&[f32], &[u8])> {
        let place = entry.vector.as_ref()?;
        Some((
            &self.numbers[place.numbers.0..place.numbers.1],
            &self.attributes[place.attributes.0..place.attributes.1],
        ))
    }

    pub fn timestamp(&self, key: &str) -> Option<u128> {
        let index = self.entries.binary_search_by(|entry| (*entry.key).cmp(key));
        index.ok().map(|index| self.entries[index].timestamp)
    }
}

/// The number of a data file and of a part in it.
type PartId = (FileId, u64);

/// The parts of data files that are kept in memory.
pub struct PartCache {
    max_bytes: usize,
    state: Mutex<Cached>,
    loads: AtomicU64,
}

#[derive(Default)]
struct Cached {
    /// With the time of the last use.
    parts: HashMap<PartId, (Arc<Part>, Instant)>,
    bytes: usize,
    last_sweep: Option<Instant>,
}

impl Cached {
    fn remove_if(&mut self, remove: impl Fn(&PartId, Instant) -> bool) {
        let bytes = &mut self.bytes;
        self.parts.retain(|id, (part, used)| {
            let keep = !remove(id, *used);
            if !keep {
                *bytes -= part.bytes();
            }
            keep
        });
    }
}

impl PartCache {
    pub fn new(max_bytes: usize) -> PartCache {
        PartCache {
            max_bytes,
            state: Mutex::default(),
            loads: AtomicU64::new(0),
        }
    }

    pub fn find(&self, id: PartId) -> Option<Arc<Part>> {
        let mut state = self.state.lock().unwrap();
        let (part, used) = state.parts.get_mut(&id)?;
        *used = Instant::now();
        Some(part.clone())
    }

    /// The part, which `load` reads if it isn't in memory. It is kept if there is room.
    pub fn get(&self, id: PartId, load: impl FnOnce() -> Result<Part>) -> Result<Arc<Part>> {
        if let Some(part) = self.find(id) {
            return Ok(part);
        }
        // Not under the lock, so that other searches can go on meanwhile.
        let part = Arc::new(load()?);
        self.loads.fetch_add(1, Relaxed);
        let bytes = part.bytes();
        let now = Instant::now();
        let mut state = self.state.lock().unwrap();
        let is_full = state.bytes + bytes > self.max_bytes;
        let sweeps = state.last_sweep.is_none_or(|last| now - last > SWEEP_EVERY);
        if is_full && sweeps {
            state.last_sweep = Some(now);
            state.remove_if(|_, used| now - used > IDLE);
        }
        // Another search can have read the same part meanwhile.
        if state.bytes + bytes <= self.max_bytes && !state.parts.contains_key(&id) {
            state.bytes += bytes;
            state.parts.insert(id, (part.clone(), now));
        }
        Ok(part)
    }

    /// Forgets a file that nothing uses any more.
    pub fn forget(&self, file: FileId) {
        let mut state = self.state.lock().unwrap();
        if !state.parts.is_empty() {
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
