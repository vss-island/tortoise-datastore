//! The data files on disk: reads across a list of them, merging, and converting old ones.
//!
//! A data file never changes once it is written, and its number is never used again. That
//! is what lets branches share files. Which files belong to which branch, and in what
//! order, is only recorded in the log (see `wal.rs`), never in the names of the files.
//!
//! For one key the highest timestamp wins, and on a tie the copy in the later file of the
//! list wins. Files from earlier versions can hold an older record in a later file, so a
//! read can't simply stop at the first file that has the key.
//!
//! Merging keeps delete markers, because they also hide records in older files. Only a merge
//! that includes the oldest file of every branch with these files can drop them.

use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};
use std::io::ErrorKind;
use std::ops::{Bound, Range};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};

use tracing::{error, info, warn};

use super::disk as fs;
use super::folder::Folder;
use super::ids::{self, FileId};
use super::table::{sync_dir, takes_shortcuts, Table, TableBuilder, TableIter, Walk};
use super::Record;
use crate::error::DatastoreError;
use crate::Result;

/// How many neighbouring files are merged at once, at least.
const MERGE_WIDTH: usize = 4;
/// And at most. More than that only wait if writes were faster than merging for a while.
const MAX_MERGE_WIDTH: usize = 64;
/// A large merge stops if it would leave less disk space than this for new data.
const MIN_FREE: u64 = 1024 * 1024 * 1024;
/// After how many bytes it looks at that, at most.
const CHECK_SPACE_EVERY: u64 = 4 * 1024 * 1024;
/// Above this many files in a branch, a merge may also combine files that other branches
/// share with files that they don't. That costs disk space but keeps reads fast.
const MAX_SPLIT_FILES: usize = 16;
/// Files may be out of date once the newer ones have 1 in 4 as many records, but take less than
/// 1 in 4 of their bytes. Those can be delete markers or much smaller values, and merging files
/// of similar size alone would leave the old values on disk for good.
const STALE_COUNT: u64 = 4;
const STALE_BYTES: u64 = 4;
/// Such files are only merged if that frees 1 in 4 bytes. The newer records could also have
/// little to do with the large ones, and then each merge would rewrite those for nothing.
const MIN_FREED: u64 = 4;
/// How many keys are looked up to find out.
const SAMPLES: u64 = 200;
/// How many old JSON files are combined into one new file on startup.
const LEGACY_BATCH: usize = 64;

/// Oldest first. Branches with the same files usually point to the same list.
pub type FileList = Arc<Vec<Arc<DataFile>>>;

/// A data file, which is opened only once it is known to be needed. While the log is read
/// at startup, it can mention files that a later line makes obsolete and that are gone.
pub struct DataFile {
    pub id: FileId,
    path: PathBuf,
    table: OnceLock<Arc<Table>>,
}

impl DataFile {
    pub fn unopened(folder: &Folder, id: FileId) -> DataFile {
        DataFile {
            id,
            path: folder.path_of(id),
            table: OnceLock::new(),
        }
    }

    pub fn open(&self, folder: &Folder) -> Result<()> {
        if self.table.get().is_none() {
            let table = Table::open(self.id, &self.path, &folder.open_files)
                .map_err(|e| DatastoreError::Corrupt(format!("{}: {}", self.path.display(), e)))?;
            let _ = self.table.set(Arc::new(table));
        }
        Ok(())
    }

    pub fn is_open(&self) -> bool {
        self.table.get().is_some()
    }

    pub fn table(&self) -> &Arc<Table> {
        self.table.get().expect("startup opens every file in use")
    }

    /// Deletes the file once the last read that needs it has ended.
    pub fn delete(&self) {
        self.table().delete_when_unused();
    }
}

impl From<Table> for DataFile {
    fn from(table: Table) -> DataFile {
        DataFile {
            id: table.id,
            path: table.path().to_path_buf(),
            table: OnceLock::from(Arc::new(table)),
        }
    }
}

/// The winning record for `key` across `recent` and all files, delete markers included.
/// `recent` is newer than the files, so it wins a tie.
pub fn get_from(
    files: &[Arc<DataFile>],
    key: &str,
    recent: Option<Record>,
) -> Result<Option<Record>> {
    newest(files, recent, |table| table.get(key))
}

/// Like `get_from`, or `None` if that has to read from disk. See `Table::get_in_memory`.
pub fn get_from_memory(
    files: &[Arc<DataFile>],
    key: &str,
    recent: Option<Record>,
    copies: &Cell<usize>,
) -> Option<Option<Record>> {
    newest(files, recent, |table| {
        table.get_in_memory(key, copies).ok_or(())
    })
    .ok()
}

fn newest<E>(
    files: &[Arc<DataFile>],
    recent: Option<Record>,
    get: impl Fn(&Table) -> std::result::Result<Option<Record>, E>,
) -> std::result::Result<Option<Record>, E> {
    let mut best = recent;
    for file in files.iter().rev() {
        let table = file.table();
        if takes_shortcuts()
            && best
                .as_ref()
                .is_some_and(|best| best.timestamp >= table.max_timestamp())
        {
            continue;
        }
        if let Some(record) = get(table)? {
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

/// Finds the longest run of files that starts with ones that may be out of date, and where the
/// newer ones start in it. `split` is as for `pick_merge`.
pub fn pick_stale(sizes: &[u64], counts: &[u64], split: &[bool]) -> Option<(Range<usize>, usize)> {
    (0..sizes.len()).find_map(|start| {
        let end = (start + 1..sizes.len())
            .find(|i| split[i - 1])
            .unwrap_or(sizes.len());
        let sum = |numbers: &[u64], range: Range<usize>| numbers[range].iter().sum::<u64>();
        let newer = (start + 1..end).rev().find(|newer| {
            sum(counts, *newer..end) * STALE_COUNT >= sum(counts, start..*newer)
                && sum(sizes, *newer..end) * STALE_BYTES < sum(sizes, start..*newer)
        })?;
        Some((start..end, newer - start))
    })
}

/// Estimates from a sample of the newer records whether merging these files frees enough.
pub fn is_stale(files: &[Arc<DataFile>], newer: usize) -> Result<bool> {
    let (older, newer) = files.split_at(newer);
    let count: u64 = newer.iter().map(|file| file.table().count()).sum();
    let step = count.div_ceil(SAMPLES).max(1);
    let mut freed = 0;
    let records = Scan::new(newer, Bound::Unbounded, Bound::Unbounded);
    for record in records.step_by(step as usize) {
        if let Some(old) = get_from(older, &record?.key, None)? {
            freed += (old.key.len() + old.value.map_or(0, |value| value.len())) as u64 * step;
        }
    }
    // Compression makes both about as much smaller.
    let total: u64 = (files.iter())
        .map(|file| file.table().unpacked_size())
        .sum();
    Ok(freed * MIN_FREED >= total)
}

/// Finds a run of at least `MERGE_WIDTH` neighbouring files to merge. `sizes` are the files
/// of one branch. `split[i]` says that some other branch has only one of the files `i` and
/// `i + 1`.
///
/// The largest file of a run may be no larger than the others together. So a record moves to
/// a file of at least twice the size each time it is rewritten. This bounds both how often
/// that happens and how much space is taken up by old files that some branch still needs.
///
/// Of all such runs, it is the one with the smallest files. If more files of that size wait next
/// to it, they are included, or it would take many merges to catch up with them.
pub fn pick_merge(sizes: &[u64], split: &[bool]) -> Option<Range<usize>> {
    let pick = |across_splits: bool| {
        let mut best: Option<(f64, Range<usize>)> = None;
        for start in 0..sizes.len() {
            let (mut total, mut largest) = (0, 0);
            for end in start..sizes.len().min(start + MAX_MERGE_WIDTH) {
                if end > start && split[end - 1] && !across_splits {
                    break;
                }
                total += sizes[end];
                largest = largest.max(sizes[end]);
                let count = end - start + 1;
                if count < MERGE_WIDTH || largest > total - largest {
                    continue;
                }
                let average = total as f64 / count as f64;
                if best.as_ref().is_none_or(|(least, _)| average < *least) {
                    best = Some((average, start..end + 1));
                }
            }
        }
        let (_, mut run) = best?;
        let largest = sizes[run.clone()].iter().max().copied()?;
        while run.end < sizes.len()
            && run.len() < MAX_MERGE_WIDTH
            && sizes[run.end] <= largest
            && (across_splits || !split[run.end - 1])
        {
            run.end += 1;
        }
        Some(run)
    };
    pick(false).or_else(|| (sizes.len() > MAX_SPLIT_FILES).then(|| pick(true))?)
}

/// What a data file is called until it is complete.
pub fn temporary_name(id: FileId) -> String {
    format!("{}.sst.tmp", id)
}

/// The smallest key first and, for equal keys, the winning copy first.
fn compare_next(files: &[Walk], a: usize, b: usize) -> Ordering {
    (files[a].key().cmp(files[b].key()))
        .then_with(|| files[b].timestamp().cmp(&files[a].timestamp()))
        .then_with(|| b.cmp(&a))
}

/// Goes to the next record of the file at this place in the order, and moves the file to where it
/// belongs then. All other files are in order.
fn advance(files: &mut [Walk], order: &mut Vec<usize>, place: usize) -> Result<()> {
    let file = order[place];
    files[file].advance()?;
    if files[file].is_done() {
        order.remove(place);
        return Ok(());
    }
    let after = &order[place + 1..];
    let moved = after.partition_point(|other| compare_next(files, *other, file).is_lt());
    order[place..=place + moved].rotate_left(1);
    Ok(())
}

/// Merges neighbouring files into a new one. Returns `None` if `stop` was set meanwhile.
pub fn merge_files(
    folder: &Folder,
    id: FileId,
    inputs: &[Arc<DataFile>],
    drop_deleted: bool,
    stop: &AtomicBool,
) -> Result<Option<DataFile>> {
    let temporary = folder.path.join(temporary_name(id));
    let expected = inputs.iter().map(|file| file.table().count()).sum();
    let mut builder = TableBuilder::create(temporary, expected)?;
    let mut files = Vec::with_capacity(inputs.len());
    for input in inputs {
        files.push(input.table().walk()?);
    }
    // By their next record, so the next one of all is in the first file. This does the same as
    // `Scan`, but several times faster.
    let mut order: Vec<usize> = (0..files.len())
        .filter(|file| !files[*file].is_done())
        .collect();
    order.sort_by(|a, b| compare_next(&files, *a, *b));
    let size = inputs.iter().map(|input| input.table().size()).sum::<u64>();
    let min_free = (size / 16).min(MIN_FREE);
    let check_every = (size / 64).min(CHECK_SPACE_EVERY);
    // How large the new file gets isn't known before, nor what is written meanwhile. So this ends
    // early enough that no write fails for it.
    let check_space = |rest: u64| {
        if fs::free_space(&folder.path).is_some_and(|free| free < min_free + rest) {
            let reason = "stopped, to leave some disk space for writes";
            return Err(std::io::Error::new(ErrorKind::StorageFull, reason));
        }
        Ok(())
    };
    let mut next_check = 0;
    while let Some(&first) = order.first() {
        if stop.load(SeqCst) {
            return Ok(None);
        }
        // Older copies of the same key.
        while (order.get(1)).is_some_and(|second| files[*second].key() == files[first].key()) {
            advance(&mut files, &mut order, 1)?;
        }
        let record = files[first].record()?;
        // A single value can be larger than what is written between two checks.
        let next = record.value.map_or(0, |value| value.len() as u64);
        if builder.len() + next >= next_check {
            check_space(builder.len_of_rest() + next)?;
            next_check = builder.len() + check_every;
        }
        if !(drop_deleted && record.value.is_none()) {
            builder.add_borrowed(record)?;
        }
        advance(&mut files, &mut order, 0)?;
    }
    check_space(builder.len_of_rest())?;
    let merged = builder.finish(id, &folder.path_of(id), &folder.open_files)?;
    info!(
        "Merged {} data files into {}: {} records, {} bytes",
        inputs.len(),
        id,
        merged.count(),
        merged.size()
    );
    Ok(Some(merged.into()))
}

/// The data files of a store from a version without branches, oldest first. Converts the
/// even older `N.log` files.
pub fn open_unbranched(folder: &Folder) -> Result<Vec<Arc<DataFile>>> {
    let mut tables = Vec::new();
    for (id, path) in numbered_files(&folder.path, "sst")? {
        tables.push(Arc::new(Table::open(id, &path, &folder.open_files)?));
    }
    convert_legacy_files(folder, &mut tables)?;
    Ok(tables
        .into_iter()
        .map(|table| {
            Arc::new(DataFile {
                id: table.id,
                path: table.path().to_path_buf(),
                table: OnceLock::from(table),
            })
        })
        .collect())
}

/// Marks a store with branches. Versions without them open every numbered data file before
/// they touch the log, and stop at this one, because it isn't valid. Otherwise they would take
/// the log for damaged and mix up the branches.
///
/// No data file has this name, as their numbers have no leading zeros.
const GUARD: &str = "00.sst";

pub fn has_guard(dir: &Path) -> bool {
    dir.join(GUARD).exists()
}

pub fn write_guard(dir: &Path) -> Result<()> {
    let temporary = dir.join("guard.tmp");
    fs::write(
        &temporary,
        "This store has branches. Open it with a version of Tortoise that supports them.\n",
    )?;
    fs::File::open(&temporary)?.sync_all()?;
    fs::rename(&temporary, dir.join(GUARD))?;
    sync_dir(dir)
}

pub fn remove_temporary_files(dir: &Path) -> Result<()> {
    for path in files_with_extension(dir, "tmp")? {
        fs::remove_file(path)?;
    }
    Ok(())
}

/// Whether there is any, of any version.
pub fn has_data_files(dir: &Path) -> Result<bool> {
    Ok(!numbered_files(dir, "sst")?.is_empty() || !numbered_files(dir, "log")?.is_empty())
}

/// Clears data files that no branch uses, such as the output of an interrupted merge.
/// `set_aside` renames them instead, for when the log was damaged and may have mentioned
/// them. Returns the highest file number seen.
pub fn clear_unused_files(
    dir: &Path,
    is_used: impl Fn(FileId) -> bool,
    set_aside: bool,
) -> Result<Option<FileId>> {
    let mut highest = None;
    for (id, path) in numbered_files(dir, "sst")? {
        highest = highest.max(Some(id));
        if is_used(id) || path.ends_with(GUARD) {
            continue;
        }
        if set_aside {
            let kept = path.with_extension("sst.unused");
            error!(
                "No branch uses {}, moving it to {}",
                path.display(),
                kept.display()
            );
            fs::rename(&path, kept)?;
        } else {
            match fs::remove_file(path) {
                // A read from before the store was closed can still end and delete it.
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                result => result?,
            }
        }
    }
    Ok(highest)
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
    /// Streams the winning record of each key in the range, in key order, delete markers
    /// included.
    pub fn new(files: &[Arc<DataFile>], start: Bound<String>, end: Bound<String>) -> Scan {
        let mut scan = Scan {
            sources: files
                .iter()
                .map(|file| file.table().iter_from(start.clone()))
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

/// Writes records, sorted by key without duplicates, to a new data file. Once this returns
/// `Ok` the file is durable, but it belongs to no branch until the log says so.
pub fn write_table<'a>(
    folder: &Folder,
    id: FileId,
    records: impl IntoIterator<Item = &'a Record, IntoIter: ExactSizeIterator>,
) -> Result<Table> {
    let records = records.into_iter();
    let temporary = folder.path.join(temporary_name(id));
    let mut builder = TableBuilder::create(temporary, records.len() as u64)?;
    for record in records {
        builder.add(record)?;
    }
    builder.finish(id, &folder.path_of(id), &folder.open_files)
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

/// Far below what a log can have, so that numbers after it are good in a log too.
fn file_number(name: &str) -> Option<FileId> {
    let number: u64 = name.parse().ok()?;
    (number <= ids::MAX / 4).then(|| FileId::try_from(number).ok())?
}

/// Files named `<number>.<extension>`, in ascending order.
fn numbered_files(dir: &Path, extension: &str) -> Result<Vec<(FileId, PathBuf)>> {
    let mut files: Vec<(FileId, PathBuf)> = files_with_extension(dir, extension)?
        .into_iter()
        .filter_map(|path| Some((file_number(path.file_stem()?.to_str()?)?, path)))
        .collect();
    files.sort();
    Ok(files)
}

/// Converts the JSON files written by earlier versions, many into one, so that
/// a folder with thousands of them doesn't need thousands of open files.
fn convert_legacy_files(folder: &Folder, tables: &mut Vec<Arc<Table>>) -> Result<()> {
    let files = numbered_files(&folder.path, "log")?;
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
                Some(_) => tables.last().map_or(FileId::FIRST, |table| table.id.next()),
                None => last_id,
            };
            let table = write_table(folder, id, records.values())?;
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
        sync_dir(&folder.path)?;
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
    use crate::datastore::disk::Disk;
    use crate::datastore::folder::CacheSizes;
    use rand::{rngs::StdRng, Rng, SeedableRng};
    use tempfile::{tempdir, TempDir};

    /// So few open files that nearly every read has to open one.
    fn folder(dir: &TempDir) -> Folder {
        Folder::new(dir.path(), 2, CacheSizes::default())
    }

    type Model = BTreeMap<String, Record>;

    fn record(key: &str, value: &str, timestamp: u128) -> Record {
        Record {
            key: key.to_string(),
            value: Some(value.into()),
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

    fn check(files: &[Arc<DataFile>], model: &Model, keys: usize) {
        for i in 0..keys {
            let key = format!("k{:05}", i);
            let found = get_from(files, &key, None).unwrap();
            assert_eq!(found.as_ref(), model.get(&key), "{}", key);
        }
        let scanned: Vec<Record> = Scan::new(files, Bound::Unbounded, Bound::Unbounded)
            .map(|record| record.unwrap())
            .collect();
        assert_eq!(scanned, model.values().cloned().collect::<Vec<_>>());
    }

    fn file(dir: &TempDir, id: u64, records: &[Record]) -> Arc<DataFile> {
        Arc::new(
            write_table(&folder(dir), FileId::new(id), records)
                .unwrap()
                .into(),
        )
    }

    fn merge(dir: &TempDir, id: u64, inputs: &[Arc<DataFile>]) -> Arc<DataFile> {
        let merged = merge_files(
            &folder(dir),
            FileId::new(id),
            inputs,
            false,
            &AtomicBool::new(false),
        );
        Arc::new(merged.unwrap().unwrap())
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
    fn a_merge_changes_nothing_for_reads() {
        for seed in 0..5 {
            let dir = tempdir().unwrap();
            let mut rng = StdRng::seed_from_u64(seed);
            let mut model = Model::new();
            let mut files = Vec::new();
            // Timestamps are out of order and often tied, as earlier versions allowed.
            for id in 1..=12 {
                let mut batch = Model::new();
                for _ in 0..rng.gen_range(1..300) {
                    let key = format!("k{:05}", rng.gen_range(0..2000));
                    let value = format!("{}-{}", id, "x".repeat(rng.gen_range(0..200)));
                    let mut record = record(&key, &value, rng.gen_range(0..50));
                    if rng.gen_bool(0.2) {
                        record.value = None;
                    }
                    apply(&mut batch, record);
                }
                let records: Vec<Record> = batch.into_values().collect();
                files.push(file(&dir, id, &records));
                for record in records {
                    apply(&mut model, record);
                }
            }
            check(&files, &model, 2000);
            for id in 13..16 {
                let start = rng.gen_range(0..files.len() - 3);
                let merged = merge(&dir, id, &files[start..start + 4]);
                files.splice(start..start + 4, [merged]);
                check(&files, &model, 2000);
            }
        }
    }

    #[test]
    fn a_scan_finishes_after_its_files_are_replaced() {
        let dir = tempdir().unwrap();
        // Several blocks in each file, and only two files stay open at once.
        let records: Vec<Record> = (0..1000)
            .map(|i| record(&format!("k{:05}", i), &"v".repeat(50), 1))
            .collect();
        let inputs: Vec<_> = records
            .chunks(250)
            .zip(1..)
            .map(|(chunk, id)| file(&dir, id, chunk))
            .collect();
        let mut scan = Scan::new(&inputs, Bound::Unbounded, Bound::Unbounded);
        assert!(scan.next().is_some());
        merge(&dir, 5, &inputs);
        for input in inputs {
            input.delete();
        }
        assert_eq!(scan.by_ref().filter(|r| r.is_ok()).count(), 999);
        assert!(dir.path().join("1.sst").exists());
        drop(scan);
        assert!(!dir.path().join("1.sst").exists());
        assert!(dir.path().join("5.sst").exists());
    }

    #[test]
    fn a_merge_that_is_stopped_leaves_no_file() {
        let dir = tempdir().unwrap();
        let inputs = [file(&dir, 1, &[record("a", "", 1)])];
        let stopped = merge_files(
            &folder(&dir),
            FileId::new(2),
            &inputs,
            false,
            &AtomicBool::new(true),
        )
        .unwrap();
        assert!(stopped.is_none());
        assert_eq!(file_names(&dir), ["1.sst"]);
    }

    #[test]
    fn picks_files_whose_values_may_be_replaced_or_deleted() {
        let none = [false; 3];
        assert_eq!(pick_stale(&[1000, 10], &[20, 5], &none), Some((0..2, 1)));
        assert_eq!(pick_stale(&[1000, 10], &[20, 4], &none), None);
        assert_eq!(
            pick_stale(&[1000, 5, 5], &[20, 3, 3], &none),
            Some((0..3, 1))
        );
        // As large as the old values, so these are merged by size.
        assert_eq!(pick_stale(&[1000, 500], &[20, 5], &none), None);
        assert_eq!(
            pick_stale(&[9000, 1000, 9], &[999, 20, 9], &none),
            Some((1..3, 1))
        );
        // None of the old files is out of date by itself.
        assert_eq!(
            pick_stale(&[900, 100, 50], &[9, 1, 10], &none),
            Some((0..3, 2))
        );
        // Another branch still needs the old file.
        assert_eq!(pick_stale(&[1000, 10], &[20, 5], &[true, false]), None);
        assert_eq!(pick_stale(&[1000], &[20], &none), None);
    }

    #[test]
    fn picks_runs_of_similar_files_and_respects_splits() {
        let none = [false; 20];
        assert_eq!(pick_merge(&[1, 1, 1], &none), None);
        assert_eq!(pick_merge(&[1, 1, 1, 1], &none), Some(0..4));
        // Rewriting the large file to add three small ones would not pay off.
        assert_eq!(pick_merge(&[100, 1, 1, 1], &none), None);
        assert_eq!(pick_merge(&[100, 1, 1, 1, 1], &none), Some(1..5));
        assert_eq!(pick_merge(&[4, 1, 1, 1, 1], &none), Some(1..5));
        assert_eq!(pick_merge(&[4, 4, 1, 1, 1], &none), Some(0..5));

        // Another branch has only the first two files.
        let mut split = none;
        split[1] = true;
        assert_eq!(pick_merge(&[1, 1, 1, 1], &split), None);
        assert_eq!(pick_merge(&[1, 1, 1, 1, 1, 1], &split), Some(2..6));
        // Too many files for fast reads.
        assert!(pick_merge(&[1; 17], &[true; 16]).is_some());
    }

    #[test]
    fn a_merge_stops_before_the_disk_is_full() {
        let dir = tempdir().unwrap();
        let disk = Disk::watch(dir.path());
        let value: String = (0..2000).map(|_| rand::random::<char>()).collect();
        let files = [1, 2].map(|id| {
            let records = (0..200).map(|i| record(&format!("k{i:05}-{id}"), &value, 1));
            file(&dir, id, &records.collect::<Vec<_>>())
        });
        let size: u64 = files.iter().map(|file| file.table().size()).sum();
        let merge = |id| {
            let stop = AtomicBool::new(false);
            merge_files(&folder(&dir), FileId::new(id), &files, false, &stop)
        };
        disk.leave_space(size);
        assert!(merge(3).is_err());
        assert_eq!(file_names(&dir), ["1.sst", "2.sst"]);
        disk.leave_space(size * 5 / 4);
        assert_eq!(merge(4).unwrap().unwrap().table().count(), 400);
    }

    /// Even one that is over before the first block is written.
    #[test]
    fn a_merge_into_a_single_large_value_checks_the_space_too() {
        let dir = tempdir().unwrap();
        let disk = Disk::watch(dir.path());
        let value: String = (0..100_000).map(|_| rand::random::<char>()).collect();
        let files = [1, 2].map(|id| file(&dir, id, &[record("k", &value, id.into())]));
        let merge = |id| {
            let stop = AtomicBool::new(false);
            merge_files(&folder(&dir), FileId::new(id), &files, false, &stop)
        };
        disk.leave_space(value.len() as u64 / 2);
        assert!(merge(3).is_err());
        disk.leave_space(value.len() as u64 * 2);
        assert_eq!(merge(4).unwrap().unwrap().table().count(), 1);
    }

    #[test]
    fn catches_up_with_many_waiting_files_in_few_merges() {
        let split = [false; 1000];
        assert_eq!(pick_merge(&[1; 10], &split), Some(0..10));
        assert_eq!(pick_merge(&[1; 1000], &split), Some(0..MAX_MERGE_WIDTH));
        // Not with a larger file, or one that another branch doesn't have.
        assert_eq!(pick_merge(&[1, 1, 1, 1, 1, 9, 1], &split), Some(0..5));
        let mut split = split;
        split[5] = true;
        assert_eq!(pick_merge(&[1; 10], &split), Some(0..6));

        let mut sizes = vec![1; 10_000];
        let mut merges = 0;
        while let Some(run) = pick_merge(&sizes, &vec![false; sizes.len()]) {
            let total = sizes[run.clone()].iter().sum();
            sizes.splice(run, [total]);
            merges += 1;
        }
        assert!(merges < 200, "{merges} merges");
    }

    #[test]
    fn file_counts_and_rewrites_stay_logarithmic() {
        let mut sizes: Vec<u64> = Vec::new();
        let mut rewritten = 0;
        for _ in 0..10_000 {
            sizes.push(1);
            while let Some(run) = pick_merge(&sizes, &vec![false; sizes.len()]) {
                let total = sizes[run.clone()].iter().sum();
                rewritten += total;
                sizes.splice(run, [total]);
            }
            assert!(sizes.len() <= 20, "{:?}", sizes);
        }
        assert!(rewritten < 10_000 * 14, "rewrote {}", rewritten);
    }

    #[test]
    fn scans_respect_their_bounds() {
        let dir = tempdir().unwrap();
        // Enough records to span several blocks.
        let records: Vec<Record> = (0..1000)
            .map(|i| record(&format!("k{:05}", i), &"v".repeat(50), 1))
            .collect();
        let files = [file(&dir, 1, &records)];
        let key = |i: usize| format!("k{:05}", i);
        for i in [0, 1, 57, 500, 998] {
            let count = |start, end| Scan::new(&files, start, end).count();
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
    fn reports_damage_instead_of_returning_wrong_data() {
        let dir = tempdir().unwrap();
        file(&dir, 1, &[record("k", "value", 1)]);
        let path = dir.path().join("1.sst");
        let good = fs::read(&path).unwrap();
        let read = || {
            let file = Arc::new(DataFile::unopened(&folder(&dir), FileId::FIRST));
            file.open(&folder(&dir))?;
            get_from(&[file], "k", None)
        };
        assert!(read().unwrap().is_some());
        for position in 0..good.len() {
            let mut bad = good.clone();
            bad[position] ^= 1;
            fs::write(&path, bad).unwrap();
            assert!(read().is_err(), "flipped byte {} went unnoticed", position);
        }
        for len in 0..good.len() {
            fs::write(&path, &good[..len]).unwrap();
            assert!(read().is_err());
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
            let files = open_unbranched(&folder(&dir)).unwrap();
            check(&files, &model, 200);
            assert_eq!(
                get_from(&files, "shared", None).unwrap().unwrap().value,
                Some("150".into())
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
        open_unbranched(&folder(&dir)).unwrap();

        // The old file was not removed in time.
        write_legacy(&dir, 1, &[record("k", "first", 1)], "");
        open_unbranched(&folder(&dir)).unwrap();
        assert_eq!(file_names(&dir), ["1.sst"]);

        // An earlier version ran again and reused the number.
        write_legacy(&dir, 1, &[record("k", "second", 2)], "");
        let files = open_unbranched(&folder(&dir)).unwrap();
        assert_eq!(file_names(&dir), ["1.sst", "2.sst"]);
        assert_eq!(
            get_from(&files, "k", None).unwrap().unwrap().value,
            Some("second".into())
        );
    }

    #[test]
    fn refuses_an_old_file_damaged_in_the_middle() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("1.log"), "nonsense\n{}\n").unwrap();
        assert!(open_unbranched(&folder(&dir)).is_err());
        assert_eq!(file_names(&dir), ["1.log"]);
    }

    #[test]
    fn rejects_unsorted_records() {
        let dir = tempdir().unwrap();
        let unsorted = [record("b", "", 1), record("a", "", 1)];
        assert!(write_table(&folder(&dir), FileId::FIRST, &unsorted).is_err());
    }
}
