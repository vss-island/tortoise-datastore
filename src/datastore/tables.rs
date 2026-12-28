//! The set of data files on disk: reads across them, adds new ones, and merges
//! old ones in the background.
//!
//! Files are numbered in the order they were written. For one key the highest
//! timestamp wins, and on a tie the copy in the higher-numbered file wins.
//! Timestamps come from clients, so a newer file can hold an older record, and
//! a read can't simply stop at the first file that has the key.
//!
//! There is no manifest. Compaction merges a run of neighbouring files and
//! renames the result over the newest of them, then removes the others. After
//! a crash in between, the leftovers lose to the merged file on every key, so
//! they are only wasted space until the next merge. That holds only while
//! compaction keeps delete markers: dropping one would let an older write that
//! arrives later, or is still in the log, bring the key back.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};
use std::fs::{self, File};
use std::ops::{Bound, Range};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::JoinHandle;

use tracing::{info, warn};

use super::table::{sync_dir, Table, TableBuilder, TableIter};
use super::Record;
use crate::error::DatastoreError;
use crate::Result;

/// How many neighbouring files of similar size trigger a merge.
const MERGE_WIDTH: usize = 4;
/// Files up to this size count as the smallest tier. Each tier above it is
/// `MERGE_WIDTH` times larger.
const SMALLEST_TIER: u64 = 256 * 1024;
/// How many old JSON files are combined into one new file on startup.
const LEGACY_BATCH: usize = 64;

/// Oldest first.
type Snapshot = Arc<Vec<Arc<Table>>>;

pub struct TableSet {
    inner: Arc<Inner>,
    next_id: Mutex<u64>,
    compactor: Mutex<Option<JoinHandle<()>>>,
    /// Held so that a second process can't open the same folder.
    _lock: File,
}

struct Inner {
    dir: PathBuf,
    tables: RwLock<Snapshot>,
    stop: AtomicBool,
}

impl TableSet {
    /// Opens the data files in `dir`, creating it if needed. Clears leftovers
    /// of an interrupted flush or merge, and converts old `N.log` files.
    pub fn open(dir: impl Into<PathBuf>) -> Result<TableSet> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        let lock = File::create(dir.join("LOCK"))?;
        lock.try_lock().map_err(std::io::Error::from)?;

        for path in files_with_extension(&dir, "tmp")? {
            fs::remove_file(path)?;
        }
        let mut tables = Vec::new();
        for (id, path) in numbered_files(&dir, "sst")? {
            tables.push(Arc::new(Table::open(id, &path)?));
        }
        convert_legacy_files(&dir, &mut tables)?;

        let next_id = tables.last().map_or(1, |table| table.id + 1);
        let set = TableSet {
            inner: Arc::new(Inner {
                dir,
                tables: RwLock::new(Arc::new(tables)),
                stop: AtomicBool::new(false),
            }),
            next_id: Mutex::new(next_id),
            compactor: Mutex::new(None),
            _lock: lock,
        };
        set.compact_in_background();
        Ok(set)
    }

    /// Writes `records`, sorted by key without duplicates, to a new data file.
    ///
    /// Once this returns `Ok` the records are durable and visible to reads, so
    /// the caller may drop them from its log and from memory, in any order.
    pub fn flush(&self, records: Vec<Record>) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        // Held throughout, so files become visible in the order of their ids.
        let mut next_id = self.next_id.lock().unwrap();
        let table = write_table(&self.inner.dir, *next_id, &records)?;
        *next_id += 1;
        {
            let mut tables = self.inner.tables.write().unwrap();
            let mut updated = tables.to_vec();
            updated.push(Arc::new(table));
            *tables = Arc::new(updated);
        }
        drop(next_id);
        self.compact_in_background();
        Ok(())
    }

    /// The winning record for `key` across all files, delete markers included.
    pub fn get(&self, key: &str) -> Result<Option<Record>> {
        get_from(&self.inner.snapshot(), key)
    }

    /// Streams the winning record of each key in the range, in key order,
    /// delete markers included. Later flushes and merges don't affect a scan
    /// that has started.
    pub fn scan(&self, start: Bound<String>, end: Bound<String>) -> Scan {
        Scan::new(&self.inner.snapshot(), start, end)
    }

    /// Starts a merge if one is due and none is running. If one is running, it
    /// looks for more work itself before it ends.
    fn compact_in_background(&self) {
        let mut compactor = self.compactor.lock().unwrap();
        if compactor
            .as_ref()
            .is_some_and(|thread| !thread.is_finished())
            || pick_merge(&sizes(&self.inner.snapshot())).is_none()
        {
            return;
        }
        let inner = self.inner.clone();
        let thread = std::thread::Builder::new()
            .name("compaction".to_string())
            .spawn(move || {
                if let Err(error) = inner.compact() {
                    // The input files are untouched, so reads still work. The
                    // next flush tries again.
                    warn!("Compaction failed: {}", error);
                }
            });
        match thread {
            Ok(thread) => *compactor = Some(thread),
            Err(error) => warn!("Could not start compaction: {}", error),
        }
    }

    #[cfg(test)]
    fn wait_for_compaction(&self) {
        if let Some(thread) = self.compactor.lock().unwrap().take() {
            thread.join().unwrap();
        }
    }

    #[cfg(test)]
    fn ids(&self) -> Vec<u64> {
        self.inner.snapshot().iter().map(|table| table.id).collect()
    }
}

impl Drop for TableSet {
    /// Stops a running merge before the folder lock is released.
    fn drop(&mut self) {
        self.inner.stop.store(true, SeqCst);
        if let Some(thread) = self.compactor.lock().unwrap().take() {
            let _ = thread.join();
        }
    }
}

impl Inner {
    fn snapshot(&self) -> Snapshot {
        self.tables.read().unwrap().clone()
    }

    fn compact(&self) -> Result<()> {
        while !self.stop.load(SeqCst) {
            let tables = self.snapshot();
            let Some(range) = pick_merge(&sizes(&tables)) else {
                return Ok(());
            };
            self.merge(&tables[range])?;
        }
        Ok(())
    }

    /// Merges neighbouring files into one that takes the newest one's place.
    fn merge(&self, inputs: &[Arc<Table>]) -> Result<()> {
        let (Some(oldest), Some(newest)) = (inputs.first(), inputs.last()) else {
            return Ok(());
        };
        let temporary = self.dir.join(format!("{}.merge.tmp", newest.id));
        let expected = inputs.iter().map(|table| table.count()).sum();
        let mut builder = TableBuilder::create(temporary.clone(), expected)?;
        for record in Scan::new(inputs, Bound::Unbounded, Bound::Unbounded) {
            if self.stop.load(SeqCst) {
                drop(builder);
                fs::remove_file(temporary)?;
                return Ok(());
            }
            builder.add(&record?)?;
        }
        let merged = Arc::new(builder.finish(newest.id, newest.path())?);
        info!(
            "Merged data files {} to {}: {} records, {} bytes",
            oldest.id,
            newest.id,
            merged.count(),
            merged.size()
        );

        {
            let mut tables = self.tables.write().unwrap();
            let updated = tables
                .iter()
                .filter(|table| table.id < oldest.id || table.id >= newest.id)
                .map(|table| {
                    if table.id == newest.id {
                        merged.clone()
                    } else {
                        table.clone()
                    }
                })
                .collect();
            *tables = Arc::new(updated);
        }
        // Reads that started earlier keep these files open until they finish.
        for table in &inputs[..inputs.len() - 1] {
            fs::remove_file(table.path())?;
        }
        Ok(())
    }
}

fn sizes(tables: &[Arc<Table>]) -> Vec<u64> {
    tables.iter().map(|table| table.size()).collect()
}

fn tier(size: u64) -> u32 {
    (size / SMALLEST_TIER)
        .checked_ilog(MERGE_WIDTH as u64)
        .map_or(0, |tier| tier + 1)
}

/// Finds a run of at least `MERGE_WIDTH` neighbouring files, preferring small
/// ones. Merging similar sizes keeps both the number of files a read checks
/// and the number of times a record is rewritten logarithmic in the data size.
fn pick_merge(sizes: &[u64]) -> Option<Range<usize>> {
    let tiers: Vec<u32> = sizes.iter().map(|size| tier(*size)).collect();
    let mut limits = tiers.clone();
    limits.sort_unstable();
    limits.dedup();
    for limit in limits {
        let mut start = 0;
        for end in 0..=tiers.len() {
            if end == tiers.len() || tiers[end] > limit {
                if let Some(run) = balanced_run(sizes, start..end) {
                    return Some(run);
                }
                start = end + 1;
            }
        }
    }
    None
}

/// Narrows a run until no file is larger than the rest of it together. A larger
/// file waits until its neighbours have grown, or every few flushes would
/// rewrite the whole store. The files on either side of it can still merge.
fn balanced_run(sizes: &[u64], run: Range<usize>) -> Option<Range<usize>> {
    if run.len() < MERGE_WIDTH {
        return None;
    }
    let total: u64 = sizes[run.clone()].iter().sum();
    let largest = run.clone().max_by_key(|index| sizes[*index])?;
    if sizes[largest] <= total - sizes[largest] {
        return Some(run);
    }
    balanced_run(sizes, run.start..largest).or_else(|| balanced_run(sizes, largest + 1..run.end))
}

fn get_from(tables: &[Arc<Table>], key: &str) -> Result<Option<Record>> {
    let mut best: Option<Record> = None;
    for table in tables.iter().rev() {
        if best
            .as_ref()
            .is_some_and(|best| best.timestamp >= table.max_timestamp())
        {
            continue;
        }
        if let Some(record) = table.get(key)? {
            if best
                .as_ref()
                .is_none_or(|best| record.timestamp > best.timestamp)
            {
                best = Some(record);
            }
        }
    }
    Ok(best)
}

/// The next record of one file. The heap pops the smallest key first and, for
/// equal keys, the winning copy first.
struct Head {
    record: Record,
    source: usize,
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .record
            .key
            .cmp(&self.record.key)
            .then(self.record.timestamp.cmp(&other.record.timestamp))
            .then(self.source.cmp(&other.source))
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Head {}

pub struct Scan {
    sources: Vec<TableIter>,
    heads: BinaryHeap<Head>,
    end: Bound<String>,
    last_key: Option<String>,
    /// A failed read, reported once before the scan ends.
    error: Option<DatastoreError>,
}

impl Scan {
    fn new(tables: &[Arc<Table>], start: Bound<String>, end: Bound<String>) -> Scan {
        let mut scan = Scan {
            sources: tables
                .iter()
                .map(|table| table.iter_from(start.clone()))
                .collect(),
            heads: BinaryHeap::new(),
            end,
            last_key: None,
            error: None,
        };
        for source in 0..scan.sources.len() {
            scan.advance(source);
        }
        scan
    }

    fn advance(&mut self, source: usize) {
        match self.sources[source].next() {
            Some(Ok(record)) => self.heads.push(Head { record, source }),
            Some(Err(error)) => self.error = Some(error),
            None => {}
        }
    }
}

impl Iterator for Scan {
    type Item = Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(error) = self.error.take() {
                self.heads.clear();
                return Some(Err(error));
            }
            let Head { record, source } = self.heads.pop()?;
            let past_end = match &self.end {
                Bound::Included(end) => record.key > *end,
                Bound::Excluded(end) => record.key >= *end,
                Bound::Unbounded => false,
            };
            if past_end {
                self.heads.clear();
                return None;
            }
            self.advance(source);
            if self.last_key.as_ref() != Some(&record.key) {
                self.last_key = Some(record.key.clone());
                return Some(Ok(record));
            }
        }
    }
}

fn write_table<'a>(
    dir: &Path,
    id: u64,
    records: impl IntoIterator<Item = &'a Record, IntoIter: ExactSizeIterator>,
) -> Result<Table> {
    let records = records.into_iter();
    let temporary = dir.join(format!("{}.sst.tmp", id));
    let mut builder = TableBuilder::create(temporary, records.len() as u64)?;
    for record in records {
        builder.add(record)?;
    }
    builder.finish(id, &dir.join(format!("{}.sst", id)))
}

fn files_with_extension(dir: &Path, extension: &str) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_file() && path.extension().is_some_and(|found| found == extension) {
            paths.push(path);
        }
    }
    Ok(paths)
}

/// Files named `<number>.<extension>`, in ascending order.
fn numbered_files(dir: &Path, extension: &str) -> Result<Vec<(u64, PathBuf)>> {
    let mut files: Vec<(u64, PathBuf)> = files_with_extension(dir, extension)?
        .into_iter()
        .filter_map(|path| Some((path.file_stem()?.to_str()?.parse().ok()?, path)))
        .collect();
    files.sort();
    Ok(files)
}

/// Converts the JSON files written by earlier versions, many into one, so that
/// a folder with thousands of them doesn't need thousands of open files.
fn convert_legacy_files(dir: &Path, tables: &mut Vec<Arc<Table>>) -> Result<()> {
    let files = numbered_files(dir, "log")?;
    if files.is_empty() {
        return Ok(());
    }
    info!("Converting {} data files to the new format", files.len());
    for batch in files.chunks(LEGACY_BATCH) {
        let mut records: BTreeMap<String, Record> = BTreeMap::new();
        let mut damaged = Vec::new();
        for (_, path) in batch {
            if !read_legacy_file(path, &mut records)? {
                damaged.push(path);
            }
        }

        let last_id = batch[batch.len() - 1].0;
        let existing = tables.iter().find(|table| table.id == last_id).cloned();
        // An earlier conversion may have been interrupted just before it
        // removed the old files.
        let already_converted = match &existing {
            Some(table) => covers(table, records.values())?,
            None => records.is_empty(),
        };
        if !already_converted {
            let id = match existing {
                // An earlier version of Tortoise wrote here after the
                // conversion, so these records are the newest.
                Some(_) => tables.last().map_or(1, |table| table.id + 1),
                None => last_id,
            };
            let table = write_table(dir, id, records.values())?;
            let position = tables.partition_point(|table| table.id < id);
            tables.insert(position, Arc::new(table));
        }

        for (_, path) in batch {
            if damaged.contains(&path) {
                fs::rename(path, path.with_extension("log.damaged"))?;
            } else {
                fs::remove_file(path)?;
            }
        }
        sync_dir(dir)?;
    }
    Ok(())
}

fn covers<'a>(table: &Table, records: impl IntoIterator<Item = &'a Record>) -> Result<bool> {
    for record in records {
        match table.get(&record.key)? {
            Some(found) if found.timestamp > record.timestamp || found == *record => {}
            _ => return Ok(false),
        }
    }
    Ok(true)
}

/// Adds the file's records to `records`. Returns false if its last line is cut
/// short, which an interrupted flush in an earlier version could cause. Those
/// records are still in the write-ahead log.
fn read_legacy_file(path: &Path, records: &mut BTreeMap<String, Record>) -> Result<bool> {
    let bytes = fs::read(path)?;
    let mut lines = bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .peekable();
    while let Some(line) = lines.next() {
        let record: Record = match serde_json::from_slice(line) {
            Ok(record) => record,
            Err(_) if lines.peek().is_none() && !bytes.ends_with(b"\n") => {
                warn!("{}: last line is cut short", path.display());
                return Ok(false);
            }
            Err(error) => {
                return Err(DatastoreError::Corrupt(format!(
                    "{}: {}",
                    path.display(),
                    error
                )))
            }
        };
        let superseded = records
            .get(&record.key)
            .is_some_and(|existing| existing.timestamp > record.timestamp);
        if !superseded {
            records.insert(record.key.clone(), record);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, Rng, SeedableRng};
    use tempfile::{tempdir, TempDir};

    type Model = BTreeMap<String, Record>;

    fn record(key: &str, value: &str, timestamp: u128) -> Record {
        Record {
            key: key.to_string(),
            value: Some(value.to_string()),
            timestamp,
        }
    }

    fn apply(model: &mut Model, record: Record) {
        let superseded = model
            .get(&record.key)
            .is_some_and(|existing| existing.timestamp > record.timestamp);
        if !superseded {
            model.insert(record.key.clone(), record);
        }
    }

    fn check(set: &TableSet, model: &Model, keys: usize) {
        for i in 0..keys {
            let key = format!("k{:05}", i);
            assert_eq!(set.get(&key).unwrap().as_ref(), model.get(&key), "{}", key);
        }
        let scanned: Vec<Record> = set
            .scan(Bound::Unbounded, Bound::Unbounded)
            .map(|record| record.unwrap())
            .collect();
        assert_eq!(scanned, model.values().cloned().collect::<Vec<_>>());
    }

    /// Flushes random batches with out-of-order and tied timestamps.
    fn fill(set: &TableSet, model: &mut Model, rng: &mut StdRng, flushes: usize, keys: usize) {
        for flush in 0..flushes {
            let mut batch = Model::new();
            for _ in 0..rng.gen_range(1..300) {
                let key = format!("k{:05}", rng.gen_range(0..keys));
                let value = format!("{}-{}", flush, "x".repeat(rng.gen_range(0..200)));
                let mut record = record(&key, &value, rng.gen_range(0..50));
                if rng.gen_bool(0.2) {
                    record.value = None;
                }
                apply(&mut batch, record);
            }
            set.flush(batch.values().cloned().collect()).unwrap();
            for record in batch.into_values() {
                apply(model, record);
            }
        }
    }

    fn file_names(dir: &TempDir) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name != "LOCK")
            .collect();
        names.sort();
        names
    }

    fn write_legacy(dir: &TempDir, id: u64, records: &[Record], tail: &str) {
        let mut text = String::new();
        for record in records {
            text += &serde_json::to_string(record).unwrap();
            text += "\n";
        }
        fs::write(dir.path().join(format!("{}.log", id)), text + tail).unwrap();
    }

    #[test]
    fn matches_a_model_across_flushes_merges_and_restarts() {
        for seed in 0..5 {
            let dir = tempdir().unwrap();
            let mut rng = StdRng::seed_from_u64(seed);
            let mut model = Model::new();
            for _ in 0..4 {
                let set = TableSet::open(dir.path()).unwrap();
                check(&set, &model, 2000);
                fill(&set, &mut model, &mut rng, 15, 2000);
                check(&set, &model, 2000);
                set.compact_in_background();
                set.wait_for_compaction();
                check(&set, &model, 2000);
                assert!(set.ids().len() < 15, "nothing was merged");
                assert_eq!(file_names(&dir).len(), set.ids().len());
            }
        }
    }

    #[test]
    fn a_large_file_does_not_stop_its_neighbours_from_merging() {
        assert_eq!(pick_merge(&[250, 1, 1, 1, 1]), Some(1..5));
        assert_eq!(pick_merge(&[1, 1, 1, 1, 250, 1]), Some(0..4));
        assert_eq!(pick_merge(&[250, 1, 1, 1]), None);
        assert_eq!(pick_merge(&[3, 1, 1, 1]), Some(0..4));
    }

    /// Overwrites a store that stays 100 flushes in size, and one that grows.
    #[test]
    fn merging_does_not_keep_rewriting_the_largest_file() {
        for flush in [50 * 1024, 1024 * 1024, 5 * 1024 * 1024] {
            for limit in [100 * flush, u64::MAX] {
                let mut sizes: Vec<u64> = Vec::new();
                let (mut rewritten, mut most_files) = (0, 0);
                let flushes = 2000;
                for _ in 0..flushes {
                    sizes.push(flush);
                    while let Some(range) = pick_merge(&sizes) {
                        let merged = sizes[range.clone()].iter().sum::<u64>().min(limit);
                        rewritten += merged;
                        sizes.splice(range, [merged]);
                    }
                    most_files = most_files.max(sizes.len());
                }
                let per_record = rewritten as f64 / (flush * flushes) as f64;
                println!("{flush} {limit}: {per_record:.1} rewrites, {most_files} files");
                assert!(per_record < 8.0, "rewritten {per_record} times");
                assert!(most_files < 25, "{most_files} files");
            }
        }
    }

    #[test]
    fn reads_stay_correct_while_merging() {
        let dir = tempdir().unwrap();
        let set = TableSet::open(dir.path()).unwrap();
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    while !done.load(SeqCst) {
                        if let Some(first) = set.get("a").unwrap() {
                            let second = set.get("a").unwrap().unwrap();
                            assert!(second.timestamp >= first.timestamp);
                        }
                        for record in set.scan(Bound::Unbounded, Bound::Unbounded) {
                            record.unwrap();
                        }
                    }
                });
            }
            for i in 1..200 {
                set.flush(vec![
                    record("a", "v", i),
                    record(&format!("b{}", i), "v", i),
                ])
                .unwrap();
            }
            done.store(true, SeqCst);
        });
        assert_eq!(set.get("a").unwrap().unwrap().timestamp, 199);
    }

    #[test]
    fn an_older_timestamp_in_a_newer_file_loses_and_a_tie_goes_to_the_newer_file() {
        let dir = tempdir().unwrap();
        let set = TableSet::open(dir.path()).unwrap();
        set.flush(vec![record("late", "right", 9), record("tie", "wrong", 5)])
            .unwrap();
        set.flush(vec![record("late", "wrong", 3), record("tie", "right", 5)])
            .unwrap();
        for _ in 0..2 {
            assert_eq!(
                set.get("late").unwrap().unwrap().value.as_deref(),
                Some("right")
            );
            assert_eq!(
                set.get("tie").unwrap().unwrap().value.as_deref(),
                Some("right")
            );
            let tables = set.inner.snapshot();
            set.inner.merge(&tables).unwrap();
        }
    }

    #[test]
    fn a_delete_marker_survives_a_merge_and_hides_older_values_that_arrive_later() {
        let dir = tempdir().unwrap();
        let set = TableSet::open(dir.path()).unwrap();
        let deleted = Record {
            key: "k".to_string(),
            value: None,
            timestamp: 2,
        };
        set.flush(vec![record("k", "old", 1)]).unwrap();
        set.flush(vec![deleted.clone()]).unwrap();
        set.inner.merge(&set.inner.snapshot()).unwrap();
        assert_eq!(set.get("k").unwrap(), Some(deleted.clone()));
        drop(set);

        let set = TableSet::open(dir.path()).unwrap();
        set.flush(vec![record("k", "late", 1)]).unwrap();
        for _ in 0..2 {
            assert_eq!(set.get("k").unwrap(), Some(deleted.clone()));
            let scanned: Result<Vec<Record>> =
                set.scan(Bound::Unbounded, Bound::Unbounded).collect();
            assert_eq!(scanned.unwrap(), [deleted.clone()]);
            set.inner.merge(&set.inner.snapshot()).unwrap();
        }
    }

    #[test]
    fn scans_respect_their_bounds() {
        let dir = tempdir().unwrap();
        let set = TableSet::open(dir.path()).unwrap();
        // Enough records to span several blocks.
        let records: Vec<Record> = (0..1000)
            .map(|i| record(&format!("k{:05}", i), &"v".repeat(50), 1))
            .collect();
        set.flush(records).unwrap();
        let key = |i: usize| format!("k{:05}", i);
        for i in [0, 1, 57, 500, 998] {
            let count = |start, end| set.scan(start, end).count();
            let (a, b) = (key(i), key(i + 1));
            assert_eq!(
                count(Bound::Included(a.clone()), Bound::Included(b.clone())),
                2
            );
            assert_eq!(
                count(Bound::Excluded(a.clone()), Bound::Included(b.clone())),
                1
            );
            assert_eq!(count(Bound::Excluded(a.clone()), Bound::Excluded(b)), 0);
            assert_eq!(count(Bound::Included(a), Bound::Unbounded), 1000 - i);
        }
    }

    #[test]
    fn recovers_from_a_merge_that_stopped_before_removing_its_inputs() {
        let dir = tempdir().unwrap();
        let mut model = Model::new();
        let set = TableSet::open(dir.path()).unwrap();
        fill(&set, &mut model, &mut StdRng::seed_from_u64(1), 3, 500);
        let tables = set.inner.snapshot();
        let saved: Vec<(PathBuf, Vec<u8>)> = tables[..2]
            .iter()
            .map(|table| (table.path().to_path_buf(), fs::read(table.path()).unwrap()))
            .collect();
        set.inner.merge(&tables).unwrap();
        drop(set);
        for (path, bytes) in saved {
            fs::write(path, bytes).unwrap();
        }
        fs::write(dir.path().join("3.merge.tmp"), "half a merge").unwrap();
        fs::write(dir.path().join("4.sst.tmp"), "half a flush").unwrap();

        let set = TableSet::open(dir.path()).unwrap();
        assert_eq!(file_names(&dir), ["1.sst", "2.sst", "3.sst"]);
        check(&set, &model, 500);
    }

    #[test]
    fn reports_damage_instead_of_returning_wrong_data() {
        let dir = tempdir().unwrap();
        let set = TableSet::open(dir.path()).unwrap();
        set.flush(vec![record("k", "value", 1)]).unwrap();
        drop(set);
        let path = dir.path().join("1.sst");
        let good = fs::read(&path).unwrap();
        for position in 0..good.len() {
            let mut bad = good.clone();
            bad[position] ^= 1;
            fs::write(&path, bad).unwrap();
            let result = TableSet::open(dir.path()).and_then(|set| set.get("k"));
            assert!(result.is_err(), "flipped byte {} went unnoticed", position);
        }
        for len in 0..good.len() {
            fs::write(&path, &good[..len]).unwrap();
            assert!(TableSet::open(dir.path()).is_err());
        }
    }

    #[test]
    fn converts_files_from_earlier_versions() {
        let dir = tempdir().unwrap();
        let mut model = Model::new();
        for id in 1..=150 {
            // Earlier versions could write unsorted files with duplicates.
            let records = [
                record("shared", &id.to_string(), 7),
                record(&format!("k{:05}", id), "new", 2),
                record(&format!("k{:05}", id), "old", 1),
            ];
            write_legacy(&dir, id, &records, "");
            for record in records {
                apply(&mut model, record);
            }
        }
        write_legacy(&dir, 151, &[], "");
        write_legacy(&dir, 152, &[record("last", "v", 1)], "{\"key\":\"cut");
        apply(&mut model, record("last", "v", 1));

        for _ in 0..2 {
            let set = TableSet::open(dir.path()).unwrap();
            check(&set, &model, 200);
            assert_eq!(
                set.get("shared").unwrap().unwrap().value.as_deref(),
                Some("150")
            );
            assert_eq!(
                file_names(&dir),
                ["128.sst", "152.log.damaged", "152.sst", "64.sst"]
            );
        }
    }

    #[test]
    fn repeats_an_interrupted_conversion_without_losing_later_files() {
        let dir = tempdir().unwrap();
        write_legacy(&dir, 1, &[record("k", "first", 1)], "");
        drop(TableSet::open(dir.path()).unwrap());

        // The old file was not removed in time.
        write_legacy(&dir, 1, &[record("k", "first", 1)], "");
        drop(TableSet::open(dir.path()).unwrap());
        assert_eq!(file_names(&dir), ["1.sst"]);

        // An earlier version ran again and reused the number.
        write_legacy(&dir, 1, &[record("k", "second", 2)], "");
        let set = TableSet::open(dir.path()).unwrap();
        assert_eq!(file_names(&dir), ["1.sst", "2.sst"]);
        assert_eq!(
            set.get("k").unwrap().unwrap().value.as_deref(),
            Some("second")
        );
    }

    #[test]
    fn refuses_an_old_file_damaged_in_the_middle() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("1.log"), "nonsense\n{}\n").unwrap();
        assert!(TableSet::open(dir.path()).is_err());
        assert_eq!(file_names(&dir), ["1.log"]);
    }

    #[test]
    fn refuses_a_folder_that_is_already_open() {
        let dir = tempdir().unwrap();
        let set = TableSet::open(dir.path()).unwrap();
        assert!(TableSet::open(dir.path()).is_err());
        drop(set);
        assert!(TableSet::open(dir.path()).is_ok());
    }

    #[test]
    fn rejects_unsorted_records() {
        let dir = tempdir().unwrap();
        let set = TableSet::open(dir.path()).unwrap();
        assert!(set
            .flush(vec![record("b", "", 1), record("a", "", 1)])
            .is_err());
        assert!(set.flush(vec![record("a", "", 1)]).is_ok());
        assert_eq!(set.get("b").unwrap(), None);
    }
}
