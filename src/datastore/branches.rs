//! The state of all branches, and how each log entry changes it.
//!
//! A branch consists of a list of data files and a map of recent records that are not in a
//! file yet. Both are shared between branches rather than copied: making a branch takes a
//! pointer to each, and a write copies only the few map nodes on the way to its key. So
//! making a branch costs the same however much data it holds, and reading from it costs the
//! same however many branches there are and however deeply they nest.
//!
//! A branch also keeps the state it was made from, its base. The difference between the two
//! is what the branch changed, and a merge compares the parent with the base to find
//! conflicts.

use std::cell::Cell;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ops::{Bound, Deref};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

use imbl::ordmap::DiffItem;
use imbl::{OrdMap, OrdSet};
use serde::Serialize;
use tracing::{error, warn};

use super::folder::Folder;
use super::ids::{BranchId, FileId};
use super::name::BranchName;
use super::recent_key::RecentKey;
use super::scan::merge;
use super::stored_index::{is_entry, Stage, StoredIndex};
use super::table::takes_shortcuts;
use super::tables::{get_from, get_from_memory, pick_merge, pick_stale, DataFile, FileList, Scan};
use super::vectors::{ReservedKey, Sources};
use super::wal::{add_line, Entry, SavedState, VERSION};
use super::{Record, Value};
use crate::error::DatastoreError;
use crate::Result;

/// The saved state is split into batches of about this size.
const BATCH_BYTES: u64 = 256 * 1024;
/// How many flushes to look for at once, at least.
const MIN_FLUSHES: usize = 8;
/// About how much a record takes in the log besides its key and value.
const RECORD_OVERHEAD: u64 = 60;

pub type Recent = OrdMap<RecentKey, InMemory>;

/// About how much memory a recent record takes up besides its key and value.
const MEMORY_OVERHEAD: u64 = 250;

const VECTOR_WEIGHT: usize = 10;

/// How much memory the recent records of all branches take up. Each counts once, however many
/// branches have it, and until the last reader is done with it.
#[derive(Clone, Default)]
pub struct Memory(Arc<AtomicU64>);

impl Memory {
    pub fn used(&self) -> u64 {
        self.0.load(Relaxed)
    }

    fn hold(&self, record: Record) -> Counted {
        self.0.fetch_add(footprint(&record), Relaxed);
        Counted {
            key: record.key.as_str().into(),
            record,
            memory: self.clone(),
        }
    }
}

struct Counted {
    /// That of the record, as branches need it.
    key: RecentKey,
    record: Record,
    memory: Memory,
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.memory.0.fetch_sub(footprint(&self.record), Relaxed);
    }
}

/// A recent record, which any number of states can have.
///
/// Small records that were written together also stay in memory together, until the last of them is
/// gone. Each write copies parts of the map of recent records, and so notes one more user of
/// everything in them. This way most of those notes go to the same few places, instead of one for
/// each record that isn't in the cache of the processor.
#[derive(Clone)]
pub struct InMemory {
    group: Arc<[Counted]>,
    index: u32,
}

impl Deref for InMemory {
    type Target = Record;

    fn deref(&self) -> &Record {
        &self.group[self.index as usize].record
    }
}

impl PartialEq for InMemory {
    fn eq(&self, other: &InMemory) -> bool {
        (self.index == other.index && Arc::ptr_eq(&self.group, &other.group)) || **self == **other
    }
}

/// Records that are in no branch yet, next to each other in memory.
pub struct NewGroup(Arc<[Counted]>);

impl NewGroup {
    pub fn new(records: impl IntoIterator<Item = Record>, memory: &Memory) -> NewGroup {
        NewGroup(records.into_iter().map(|r| memory.hold(r)).collect())
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn get(&self, index: usize) -> &Record {
        &self.0[index].record
    }

    pub fn set_timestamp(&mut self, index: usize, timestamp: u128) {
        let records = Arc::get_mut(&mut self.0).expect("are in no branch yet");
        records[index].record.timestamp = timestamp;
    }

    /// The record at this place in the group, ready to be added to a branch. After the first one,
    /// no timestamp can be set any more.
    pub fn take(&self, index: usize) -> NewRecord {
        NewRecord(InMemory {
            group: self.0.clone(),
            index: index as u32,
        })
    }
}

/// How many records a group has at most.
const MAX_GROUP: usize = 64;
/// A single record that is still in use keeps no more than this many bytes of others in memory.
const MAX_GROUP_BYTES: u64 = 4096;
/// A branch looks for groups that are mostly out of use once this much more than what is in use was
/// replaced.
const MAX_REPLACED: u64 = 8192;

/// Decides where groups end.
#[derive(Default)]
pub struct Grouping {
    count: usize,
    bytes: u64,
}

impl Grouping {
    /// Whether a new group starts with this record.
    pub fn starts_with(&mut self, record: &Record) -> bool {
        let size = size(record);
        let is_full = self.count == MAX_GROUP || self.bytes + size > MAX_GROUP_BYTES;
        if self.count > 0 && is_full {
            *self = Grouping::default();
        }
        self.count += 1;
        self.bytes += size;
        self.count == 1
    }
}

/// A record that is not in a branch yet.
pub struct NewRecord(InMemory);

impl NewRecord {
    pub fn new(record: Record, memory: &Memory) -> NewRecord {
        NewGroup(Arc::new([memory.hold(record)])).take(0)
    }
}

impl Deref for NewRecord {
    type Target = Record;

    fn deref(&self) -> &Record {
        &self.0
    }
}

/// How many records this one counts as when a branch decides whether to move them to a file. A
/// search has to look at each vector that is only in memory, which takes far longer than looking at
/// the codes that it keeps of those in files.
fn weight(key: &RecentKey, record: &Record) -> usize {
    // The key next to the others in memory tells the most common case.
    if !key.as_bytes().starts_with(b"\0") {
        return 1;
    }
    match ReservedKey::parse(&record.key) {
        Some(ReservedKey::Vector { .. }) => VECTOR_WEIGHT,
        _ => 1,
    }
}

fn footprint(record: &Record) -> u64 {
    size(record) + MEMORY_OVERHEAD
}

/// Everything in a branch at one moment. Cloning it takes constant time.
#[derive(Clone, Default)]
pub struct State {
    files: FileList,
    /// Newer than the files.
    recent: Recent,
    /// How much memory these take up, also if other states have them too.
    memory: u64,
    /// How many recent records there are, where a vector counts as several, see `weight`.
    count: usize,
    /// How many of them were there when the branch was made.
    inherited: usize,
    /// Bytes written since the branch was made or last moved its records to a file.
    written: u64,
    /// The file that `recent` was last emptied into. States with the same one have most of their
    /// recent records in common.
    last_flush: Option<FileId>,
    /// No recent record has a higher timestamp.
    newest: u128,
    /// How much memory replaced records may still take up, because others of their groups are in use.
    replaced: u64,
    /// Always up to date with the records, see `stored_index`.
    indexes: Arc<Vec<StoredIndex>>,
}

impl State {
    pub fn indexes(&self) -> &[StoredIndex] {
        &self.indexes
    }

    /// The same one for as long as nobody makes, drops or finishes an index.
    pub fn shared_indexes(&self) -> &Arc<Vec<StoredIndex>> {
        &self.indexes
    }

    /// The record for `key`, delete markers included.
    pub fn get(&self, key: &str) -> Result<Option<Record>> {
        get_from(&self.files, key, self.get_recent(key))
    }

    /// The record for `key` if it isn't in a file yet.
    pub fn get_recent(&self, key: &str) -> Option<Record> {
        self.recent
            .get(key.as_bytes())
            .map(|found| Record::clone(found))
    }

    /// Whether all records in the files are older than this. Not always, because a record can be
    /// ahead of the clock.
    pub fn files_end_before(&self, timestamp: u128) -> bool {
        takes_shortcuts()
            && (self.files.iter()).all(|file| file.table().max_timestamp() < timestamp)
    }

    /// Whether all recent records are older than this.
    pub fn recent_ends_before(&self, timestamp: u128) -> bool {
        takes_shortcuts() && self.newest < timestamp
    }

    /// Like `get`, or `None` if that takes long: if it has to read from disk, or the value has more
    /// than `max_len` bytes. See `Table::get_in_memory` for `copies`.
    pub fn get_quickly(
        &self,
        key: &str,
        max_len: usize,
        copies: &Cell<usize>,
    ) -> Option<Option<Record>> {
        let fits = |record: &Record| {
            let value = record.value.as_ref();
            value.is_none_or(|value| value.len() <= max_len)
        };
        let recent = self.recent.get(key.as_bytes()).map(|found| &**found);
        if !takes_shortcuts() || !recent.is_none_or(fits) {
            return None;
        }
        let record = get_from_memory(&self.files, key, recent.cloned(), copies)?;
        record.as_ref().is_none_or(fits).then_some(record)
    }

    pub fn value(&self, key: &str) -> Result<Option<Value>> {
        Ok(self.get(key)?.and_then(|record| record.value))
    }

    pub fn sources(&self) -> Sources<'_> {
        Sources {
            files: &self.files,
            recent: &self.recent,
        }
    }

    /// The records in the range in key order, delete markers included.
    pub fn scan(
        &self,
        start: Bound<String>,
        end: Bound<String>,
    ) -> impl Iterator<Item = Result<Record>> + '_ {
        let recent = self.scan_recent(start.clone(), end.clone());
        let recent = recent.map(|record| Ok(record.clone()));
        merge(recent, Scan::new(&self.files, start, end))
    }

    /// The part of `scan` that is in no file.
    pub fn scan_recent(
        &self,
        start: Bound<String>,
        end: Bound<String>,
    ) -> impl Iterator<Item = &Record> + '_ {
        self.recent
            .range::<_, [u8]>((start.as_ref().map(String::as_bytes), Bound::Unbounded))
            .take_while(move |(key, _)| match &end {
                Bound::Included(end) => key.as_bytes() <= end.as_bytes(),
                Bound::Excluded(end) => key.as_bytes() < end.as_bytes(),
                Bound::Unbounded => true,
            })
            .map(|(_, record)| &**record)
    }

    pub fn files(&self) -> &[Arc<DataFile>] {
        &self.files
    }

    /// What `get` returns for the key of this record, which comes from the file with the number
    /// `source` in the list, or from memory if there is no such file.
    pub fn newest(&self, record: Record, source: usize) -> Result<Record> {
        let (mut best, mut best_source) = (record, source);
        if source < self.files.len() {
            if let Some(recent) = self.recent.get(best.key.as_bytes()) {
                if recent.timestamp >= best.timestamp {
                    (best, best_source) = (Record::clone(recent), self.files.len());
                }
            }
        }
        for (index, file) in self.files.iter().enumerate() {
            let table = file.table();
            let is_older = (table.max_timestamp(), index) < (best.timestamp, best_source);
            if index == source || (takes_shortcuts() && is_older) {
                continue;
            }
            if let Some(record) = table.get(&best.key)? {
                if (record.timestamp, index) > (best.timestamp, best_source) {
                    (best, best_source) = (record, index);
                }
            }
        }
        Ok(best)
    }

    /// The keys from `start` on whose value differs from the one in `base`, in key order.
    /// Reads only what the two states don't share. Leaves out the records of indexes.
    pub fn changes_since<'a>(
        &'a self,
        base: &'a State,
        start: Bound<String>,
    ) -> Result<impl Iterator<Item = Result<Change>> + 'a> {
        static NEVER: AtomicBool = AtomicBool::new(false);
        self.changes_until(base, start, &NEVER)
    }

    /// The same, but gives up with an error once `stop` is set.
    pub fn changes_until<'a>(
        &'a self,
        base: &'a State,
        start: Bound<String>,
        stop: &'a AtomicBool,
    ) -> Result<impl Iterator<Item = Result<Change>> + 'a> {
        let go_on = || match stop.load(Relaxed) {
            true => Err(DatastoreError::Stopped),
            false => Ok(()),
        };
        let mut candidates: BTreeSet<String> = BTreeSet::new();
        for (one, other) in [(self, base), (base, self)] {
            let unshared: Vec<_> = one.files_not_in(other).cloned().collect();
            for record in Scan::new(&unshared, start.clone(), Bound::Unbounded) {
                go_on()?;
                let key = record?.key;
                if !is_entry(&key) {
                    candidates.insert(key);
                }
            }
        }
        for item in base.recent.diff(&self.recent) {
            go_on()?;
            let (DiffItem::Add(_, record)
            | DiffItem::Remove(_, record)
            | DiffItem::Update {
                new: (_, record), ..
            }) = item;
            let key = &record.key;
            let before_start = match &start {
                Bound::Included(start) => key < start,
                Bound::Excluded(start) => key <= start,
                Bound::Unbounded => false,
            };
            if !before_start && !is_entry(key) {
                candidates.insert(key.clone());
            }
        }
        let change = move |key: String| {
            go_on()?;
            let (before, after) = (base.value(&key)?, self.value(&key)?);
            Ok((before != after).then_some(Change { key, before, after }))
        };
        Ok(candidates
            .into_iter()
            .filter_map(move |key| change(key).transpose()))
    }

    /// Whether more than this was written since the `earlier` state, with no flush in between.
    pub fn has_grown(&self, earlier: &State, max_records: usize, max_bytes: u64) -> bool {
        self.count.saturating_sub(earlier.count) > max_records
            || self.written.saturating_sub(earlier.written) > max_bytes
    }

    fn files_not_in<'a>(&'a self, other: &'a State) -> impl Iterator<Item = &'a Arc<DataFile>> {
        self.files
            .iter()
            .filter(|file| !other.files.iter().any(|shared| shared.id == file.id))
    }

    /// Whether there could be more changes since `base` than this, or more than 1 KiB for each.
    pub fn is_far_from(&self, base: &State, max_changes: usize) -> bool {
        let unshared: u64 = self
            .files_not_in(base)
            .chain(base.files_not_in(self))
            .map(|file| file.table().unpacked_size())
            .sum();
        unshared.saturating_add(self.written) > max_changes as u64 * 1024
            || base.recent.diff(&self.recent).nth(max_changes).is_some()
    }

    /// Whether both have the very same list of files.
    pub fn shares_files(&self, other: &State) -> bool {
        Arc::ptr_eq(&self.files, &other.files)
    }

    /// What a branch made from this one starts with.
    fn for_child(&self) -> State {
        State {
            inherited: self.count,
            written: 0,
            ..self.clone()
        }
    }

    fn add(&mut self, records: Vec<Record>, memory: &Memory) {
        let records = records.into_iter();
        self.add_held(records.map(|record| NewRecord::new(record, memory)));
    }

    fn add_held(&mut self, records: impl IntoIterator<Item = NewRecord>) {
        for record in records {
            let (timestamp, size) = (record.timestamp, size(&record));
            let replaced = self.replace(record);
            // Earlier versions could log an older record after a newer one. This is rare, so
            // looking first would be slower.
            match replaced.filter(|current| current.timestamp > timestamp) {
                Some(newer) => {
                    drop(self.replace(NewRecord(newer)));
                }
                None => self.written = self.written.saturating_add(size),
            }
        }
        if self.replaced > self.memory + MAX_REPLACED {
            self.regroup();
        }
    }

    /// Puts records whose groups are mostly out of use into new ones, so that the old ones can be
    /// freed. Before each time, at least as much was replaced as this looks at.
    fn regroup(&mut self) {
        self.replaced = 0;
        let group_of = |record: &InMemory| record.group.as_ptr();
        let mut in_use: HashMap<_, usize> = HashMap::new();
        for record in self.recent.values().filter(|r| r.group.len() > 1) {
            *in_use.entry(group_of(record)).or_default() += 1;
        }
        let is_sparse = |record: &&InMemory| {
            let used = in_use.get(&group_of(record));
            used.is_some_and(|used| used * 2 < record.group.len())
        };
        let sparse: Vec<InMemory> = (self.recent.values().filter(is_sparse).cloned()).collect();
        let Some(memory) = sparse.first().map(|r| r.group[0].memory.clone()) else {
            return;
        };
        let mut grouping = Grouping::default();
        let mut groups: Vec<Vec<Record>> = Vec::new();
        for record in &sparse {
            if grouping.starts_with(record) {
                groups.push(Vec::new());
            }
            let group = groups.last_mut().expect("the first record starts one");
            group.push(Record::clone(record));
        }
        for group in groups {
            let group = NewGroup::new(group, &memory);
            for index in 0..group.len() {
                let NewRecord(record) = group.take(index);
                let key = record.group[index].key.clone();
                self.recent.insert(key, record);
            }
        }
    }

    /// Returns the recent record that the key had before.
    fn replace(&mut self, record: NewRecord) -> Option<InMemory> {
        self.memory += footprint(&record);
        let record = record.0;
        let key = record.group[record.index as usize].key.clone();
        self.count += weight(&key, &record);
        self.newest = self.newest.max(record.timestamp);
        let replaced = self.recent.insert(key.clone(), record);
        if let Some(replaced) = &replaced {
            self.memory -= footprint(replaced);
            if replaced.group.len() > 1 {
                self.replaced += footprint(replaced);
            }
            self.count -= weight(&key, replaced);
        }
        replaced
    }

    pub fn recent_records(&self) -> Vec<&Record> {
        self.recent.values().map(|found| &**found).collect()
    }

    /// The recent records that were written since the `earlier` state of this branch.
    pub fn written_since(&self, earlier: &State) -> Recent {
        let changes = earlier.recent.diff(&self.recent);
        changes.filter_map(added).collect()
    }

    /// Whether to move the recent records to a file. A branch waits until it has as many of
    /// its own as it inherited, because the inherited ones are written again for it.
    pub fn is_full(&self, max_records: usize, max_bytes: u64) -> bool {
        let own = self.count.saturating_sub(self.inherited);
        (own > max_records && own >= self.inherited) || self.written > max_bytes
    }

    /// About how much memory the records take up that it hasn't inherited.
    fn own_memory(&self) -> u64 {
        let own = self.count.saturating_sub(self.inherited);
        self.memory.saturating_mul(own as u64) / self.count.max(1) as u64
    }

    pub fn without_files(self) -> State {
        State {
            files: FileList::default(),
            ..self
        }
    }

    /// The records that this state has on top of an `earlier` one, if reading both gives this
    /// state. Both must be from the time between the same two flushes of a branch.
    pub fn records_after(&self, earlier: &State) -> Option<Vec<&Record>> {
        if self.last_flush != earlier.last_flush {
            return None;
        }
        let added = earlier.recent.diff(&self.recent).map(|item| match item {
            DiffItem::Add(_, record) => Some(&**record),
            DiffItem::Update {
                old: (_, old),
                new: (_, new),
            } => (new.timestamp >= old.timestamp).then_some(&**new),
            DiffItem::Remove(..) => None,
        });
        added.collect()
    }

    /// Whether the state still has all that is in `base`, in the same places.
    fn is_based_on(&self, base: &State) -> bool {
        let same_files = self.shares_files(base)
            || (self.files.iter().map(|file| file.id)).eq(base.files.iter().map(|file| file.id));
        same_files
            && (base.recent.ptr_eq(&self.recent)
                || !(base.recent.diff(&self.recent))
                    .any(|item| matches!(item, DiffItem::Remove(..))))
    }

    /// The state after its recent records were written to `file`, except these, which are newer.
    fn after_flush(&self, files: FileList, file: FileId, recent: Recent) -> State {
        debug_assert_eq!(files.last().map(|file| file.id), Some(file));
        let (mut written, mut count) = (0, 0);
        for (key, record) in &recent {
            written += size(record);
            count += weight(key, record);
        }
        State {
            files,
            memory: written + recent.len() as u64 * MEMORY_OVERHEAD,
            count,
            written,
            inherited: 0,
            last_flush: Some(file),
            newest: self.newest,
            replaced: self.replaced,
            indexes: self.indexes.clone(),
            recent,
        }
    }
}

/// The record that the newer of two states has instead of what the other one has.
fn added(item: DiffItem<RecentKey, InMemory>) -> Option<(RecentKey, InMemory)> {
    match item {
        DiffItem::Add(key, record)
        | DiffItem::Update {
            new: (key, record), ..
        } => Some((key.clone(), record.clone())),
        DiffItem::Remove(..) => None,
    }
}

/// Leaves only the first ones in order.
fn keep_first<T: Ord>(items: &mut Vec<T>, count: usize) {
    if items.len() > count {
        items.select_nth_unstable(count);
        items.truncate(count);
    }
    items.sort_unstable();
}

fn with_file(files: &FileList, file: Arc<DataFile>) -> FileList {
    let mut files = files.to_vec();
    files.push(file);
    Arc::new(files)
}

/// Which recent records of a branch are written to a file.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Flushed {
    /// The current ones.
    State,
    /// Those that it started with.
    Base,
}

pub fn size(record: &Record) -> u64 {
    (record.key.len() + record.value.as_ref().map_or(0, |value| value.len())) as u64
}

/// A key whose value differs between a branch and what it was made from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Change {
    pub key: String,
    /// `None` if the key did not exist.
    pub before: Option<Value>,
    /// `None` if the branch deleted the key.
    pub after: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchInfo {
    pub name: BranchName,
    /// `None` for the main branch, and once the parent has been deleted.
    pub parent: Option<BranchName>,
    /// When the branch is to be dropped, in seconds since 1970.
    pub expires_at: Option<u64>,
}

#[derive(Clone)]
pub struct BranchData {
    pub id: BranchId,
    pub name: BranchName,
    pub parent: BranchId,
    pub state: State,
    pub base: State,
    /// In seconds since 1970. Until somebody drops it, an expired branch is like any other.
    pub expires_at: Option<u64>,
}

/// All branches at one moment. Cloning it takes constant time.
#[derive(Clone)]
pub struct Branches {
    folder: Folder,
    by_id: OrdMap<BranchId, Arc<BranchData>>,
    by_name: OrdMap<BranchName, BranchId>,
    /// The branches that expire, by when they do.
    expiring: OrdSet<(u64, BranchId)>,
    files: OrdMap<FileId, FileUse>,
    /// Files that no branch has used since the last call to `take_unused`.
    unused: Vec<Arc<DataFile>>,
    pub memory: Memory,
    pub next_branch: BranchId,
    pub next_file: FileId,
}

#[derive(Clone)]
struct FileUse {
    file: Arc<DataFile>,
    /// How many states of branches, bases included, list the file.
    count: usize,
}

impl Branches {
    /// Only an empty main branch.
    pub fn new(folder: &Folder) -> Branches {
        let main = BranchData {
            id: BranchId::MAIN,
            name: BranchName::main(),
            parent: BranchId::MAIN,
            state: State::default(),
            base: State::default(),
            expires_at: None,
        };
        Branches {
            folder: folder.clone(),
            expiring: OrdSet::new(),
            by_name: OrdMap::unit(main.name.clone(), BranchId::MAIN),
            by_id: OrdMap::unit(BranchId::MAIN, Arc::new(main)),
            files: OrdMap::new(),
            unused: Vec::new(),
            memory: Memory::default(),
            next_branch: BranchId::MAIN.next(),
            next_file: FileId::FIRST,
        }
    }

    /// Gives the main branch the files of a store from a version without branches.
    pub fn adopt(&mut self, files: Vec<Arc<DataFile>>) -> Result<()> {
        self.next_file = files.last().map_or(FileId::FIRST, |file| file.id.next());
        let files = Arc::new(files);
        self.hold(&files);
        self.branch_mut(BranchId::MAIN)?.state.files = files;
        Ok(())
    }

    pub fn memory(&self) -> &Memory {
        &self.memory
    }

    pub fn find(&self, name: &BranchName) -> Result<&Arc<BranchData>> {
        self.by_name
            .get(name)
            .and_then(|id| self.by_id.get(id))
            .ok_or_else(|| DatastoreError::NoBranch(name.to_string()))
    }

    pub fn by_id(&self, id: BranchId) -> Option<&Arc<BranchData>> {
        self.by_id.get(&id)
    }

    /// In the order of their names.
    pub fn list(&self) -> Vec<BranchInfo> {
        let parent = |branch: &BranchData| {
            let parent = self.by_id.get(&branch.parent)?;
            (branch.id != BranchId::MAIN).then(|| parent.name.clone())
        };
        self.by_name
            .values()
            .filter_map(|id| self.by_id.get(id))
            .map(|branch| BranchInfo {
                name: branch.name.clone(),
                parent: parent(branch),
                expires_at: branch.expires_at,
            })
            .collect()
    }

    /// Branches that have expired at this time, the first to expire first.
    pub fn expired(&self, now: u64) -> impl Iterator<Item = &Arc<BranchData>> {
        let expired = self.expiring.iter().take_while(move |(at, _)| *at <= now);
        expired.filter_map(|(_, id)| self.by_id.get(id))
    }

    pub fn ids(&self) -> impl Iterator<Item = BranchId> + '_ {
        self.by_id.keys().copied()
    }

    pub fn count(&self) -> usize {
        self.by_id.len()
    }

    /// The size of each data file in use, and that of its records without compression.
    pub fn file_sizes(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        let tables = self.files.values().map(|used| used.file.table());
        tables.map(|table| (table.size(), table.unpacked_size()))
    }

    pub fn uses_file(&self, id: FileId) -> bool {
        self.files.contains_key(&id)
    }

    /// Every file that some branch uses.
    pub fn files(&self) -> impl Iterator<Item = &Arc<DataFile>> {
        self.files.values().map(|used| &used.file)
    }

    pub fn has_file(&self, id: FileId) -> bool {
        self.files.contains_key(&id)
    }

    pub fn open_files(&self) -> Result<()> {
        self.files().try_for_each(|file| file.open(&self.folder))
    }

    /// Announces a new file, before the entry that puts it in a branch is applied.
    pub fn add_file(&mut self, file: Arc<DataFile>) {
        self.files.insert(file.id, FileUse { file, count: 0 });
    }

    /// Files that no branch uses any more. Delete them only once the log is synced, else a
    /// crash could bring back a branch without its files.
    pub fn take_unused(&mut self) -> Vec<Arc<DataFile>> {
        std::mem::take(&mut self.unused)
    }

    fn branch_mut(&mut self, id: BranchId) -> Result<&mut BranchData> {
        self.by_id
            .get_mut(&id)
            .map(Arc::make_mut)
            .ok_or_else(|| inconsistent(format!("branch {} is missing", id)))
    }

    /// Finds a file by number. While the log is read, the file is opened later.
    fn file(&mut self, id: FileId) -> Arc<DataFile> {
        self.next_file = self.next_file.max(id.next());
        match self.files.get(&id) {
            Some(used) => used.file.clone(),
            None => Arc::new(DataFile::unopened(&self.folder, id)),
        }
    }

    /// A file that an entry adds. One that is in use already would be in a list twice, and
    /// released while the list still has it.
    fn new_file(&mut self, id: FileId) -> Result<Arc<DataFile>> {
        if self.files.get(&id).is_some_and(|used| used.count > 0) {
            return Err(inconsistent(format!("file {} is added twice", id)));
        }
        Ok(self.file(id))
    }

    fn hold(&mut self, files: &[Arc<DataFile>]) {
        for file in files {
            match self.files.get_mut(&file.id) {
                Some(used) => used.count += 1,
                None => {
                    let file = file.clone();
                    self.files.insert(file.id, FileUse { file, count: 1 });
                }
            }
        }
    }

    fn release(&mut self, files: &[Arc<DataFile>]) {
        for file in files {
            if let Some(used) = self.files.get_mut(&file.id) {
                used.count -= 1;
                if used.count == 0 {
                    self.files.remove(&file.id);
                    self.unused.push(file.clone());
                }
            }
        }
    }

    /// Does what `apply` does with an `Entry::Write` of these records.
    pub fn write(&mut self, branch: BranchId, records: Vec<NewRecord>) -> Result<()> {
        self.branch_mut(branch)?.state.add_held(records);
        Ok(())
    }

    /// Makes the change that the entry describes. Repeating the log from its start gives
    /// every branch the same state again.
    pub fn apply(&mut self, entry: Entry) -> Result<()> {
        match entry {
            Entry::Create { id, name, parent } => {
                let state = self.branch_mut(parent)?.state.for_child();
                self.next_branch = self.next_branch.max(id.next());
                self.insert(BranchData {
                    id,
                    name,
                    parent,
                    base: state.clone(),
                    state,
                    expires_at: None,
                });
            }
            Entry::Write { branch, records } => {
                let memory = self.memory.clone();
                self.branch_mut(branch)?.state.add(records, &memory);
            }
            Entry::Merge { branch, records } => {
                let child = self.branch_mut(branch)?;
                let parent = child.parent;
                let old_base = std::mem::replace(&mut child.base, child.state.clone());
                let new_files = child.state.files.clone();
                self.hold(&new_files);
                self.release(&old_base.files);
                let memory = self.memory.clone();
                self.branch_mut(parent)?.state.add(records, &memory);
            }
            Entry::Refresh { branch, records } => {
                let parent = self.branch_mut(branch)?.parent;
                let now = self.branch_mut(parent)?.state.for_child();
                // Holds the new files first, because most are among the old ones.
                self.hold(&now.files);
                self.hold(&now.files);
                let memory = self.memory.clone();
                let child = self.branch_mut(branch)?;
                let old_base = std::mem::replace(&mut child.base, now.clone());
                let old_state = std::mem::replace(&mut child.state, now);
                child.state.add(records, &memory);
                self.release(&old_base.files);
                self.release(&old_state.files);
            }
            Entry::Drop { branch } => {
                let dropped = self
                    .by_id
                    .remove(&branch)
                    .ok_or_else(|| inconsistent(format!("branch {} is missing", branch)))?;
                self.by_name.remove(&dropped.name);
                if let Some(at) = dropped.expires_at {
                    self.expiring.remove(&(at, branch));
                }
                self.release(&dropped.state.files);
                self.release(&dropped.base.files);
            }
            Entry::Expire { branch, .. } if branch == BranchId::MAIN => {
                return Err(inconsistent("the main branch can't expire".to_string()))
            }
            Entry::Expire { branch, at } => {
                let expiring = self.branch_mut(branch)?;
                let before = std::mem::replace(&mut expiring.expires_at, at);
                if let Some(before) = before {
                    self.expiring.remove(&(before, branch));
                }
                if let Some(at) = at {
                    self.expiring.insert((at, branch));
                }
            }
            Entry::Indexes { branch, indexes } => {
                self.branch_mut(branch)?.state.indexes = Arc::new(indexes);
            }
            Entry::Flush { branch, file } => self.flush(branch, file, &[])?,
            Entry::FlushOlder {
                branch,
                file,
                newer,
            } => self.flush(branch, file, &newer)?,
            Entry::FlushBase {
                branches,
                after,
                file,
            } => {
                let after = match after {
                    Some(id) => Some(self.branch_mut(id)?.base.files.clone()),
                    None => None,
                };
                // Several branches get it here, but none can have it before.
                self.new_file(file)?;
                // Mostly the same list for all of them, so keep sharing it.
                let mut lists = None;
                for branch in branches {
                    self.flush_base(branch, after.as_ref(), file, &mut lists)?;
                }
            }
            Entry::Replace { files, with } => self.replace(&files, with)?,
            Entry::Joined { .. } => {}
            Entry::Start { .. }
            | Entry::Files { .. }
            | Entry::Recent { .. }
            | Entry::Branch { .. } => {
                return Err(inconsistent("saved state in the middle".to_string()))
            }
        }
        Ok(())
    }

    /// Replaces the recent records of the branch, except the `newer` ones, with the file.
    fn flush(&mut self, branch: BranchId, file: FileId, newer: &[String]) -> Result<()> {
        self.branch_mut(branch)?;
        let file = self.new_file(file)?;
        self.hold(std::slice::from_ref(&file));
        let state = &mut self.branch_mut(branch)?.state;
        let recent: Recent = newer
            .iter()
            .filter_map(|key| state.recent.get_key_value(key.as_bytes()))
            .map(|(key, record)| (key.clone(), record.clone()))
            .collect();
        *state = state.after_flush(with_file(&state.files, file.clone()), file.id, recent);
        Ok(())
    }

    /// Does what `apply` does with an `Entry::FlushOlder` of the keys of these records, which are
    /// those that the branch has.
    pub fn flush_older(&mut self, branch: BranchId, file: FileId, newer: Recent) -> Result<()> {
        self.branch_mut(branch)?;
        let file = self.new_file(file)?;
        self.hold(std::slice::from_ref(&file));
        let state = &mut self.branch_mut(branch)?.state;
        *state = state.after_flush(with_file(&state.files, file.clone()), file.id, newer);
        Ok(())
    }

    /// Replaces the recent records that the branch started with by the file.
    /// The file follows those in `after`, or else those that the branch had. `lists` has the
    /// last list that got the file, without and with it.
    fn flush_base(
        &mut self,
        branch: BranchId,
        after: Option<&FileList>,
        file: FileId,
        lists: &mut Option<(FileList, FileList)>,
    ) -> Result<()> {
        self.branch_mut(branch)?;
        let file = self.file(file);
        let BranchData { state, base, .. } = self.branch_mut(branch)?;
        let without = after.unwrap_or(&base.files).clone();
        if without.iter().any(|listed| listed.id == file.id) {
            return Err(inconsistent(format!("branch {} is listed twice", branch)));
        }
        let files = match lists {
            Some((other, with)) if Arc::ptr_eq(other, &without) => with.clone(),
            _ => with_file(&without, file.clone()),
        };
        *lists = Some((without, files.clone()));
        let mut released = vec![base.files.clone()];
        // Else the branch has moved these records to a file of its own.
        let in_state = state.is_based_on(base);
        if in_state {
            released.push(state.files.clone());
            let own = base.recent.diff(&state.recent);
            *state = state.after_flush(files.clone(), file.id, own.filter_map(added).collect());
        }
        *base = base.after_flush(files.clone(), file.id, Recent::new());
        for old in released {
            self.hold(&files);
            self.release(&old);
        }
        Ok(())
    }

    /// The last file with records that the branch started with.
    pub fn base_flush(&self, id: BranchId) -> Option<FileId> {
        self.by_id(id)?.base.last_flush
    }

    /// Branches that started with the very same recent records as in this state.
    pub fn based_on(&self, base: &State) -> Vec<BranchId> {
        let branches = self.by_id.values();
        branches
            .filter(|branch| branch.base.recent.ptr_eq(&base.recent))
            .map(|branch| branch.id)
            .collect()
    }

    /// What to write to files next in order to free memory, best first. Only what frees at least
    /// `min_own` bytes, unless a branch started with it.
    ///
    /// Records that a branch started with stay in memory after its parent has moved them to a
    /// file, because the parent's file can have newer ones. They are freed once all branches
    /// from that time have them in files, so this starts with the oldest ones.
    pub fn find_flushes(&self, min_own: u64) -> VecDeque<(BranchId, Flushed)> {
        let mut left_behind = Vec::new();
        let mut own = Vec::new();
        for branch in self.by_id.values() {
            let parent = self.by_id.get(&branch.parent);
            if !branch.base.recent.is_empty()
                && parent.is_none_or(|parent| parent.state.last_flush != branch.base.last_flush)
            {
                left_behind.push((branch.base.last_flush, branch.id, branch.base.memory));
            }
            let memory = branch.state.own_memory();
            if memory >= min_own {
                own.push((Reverse(memory), branch.id));
            }
        }
        // This looked at all branches, so it finds enough for a while. But the order gets worse.
        let count = MIN_FLUSHES.max(self.by_id.len() / 64);
        let oldest = left_behind.iter().min();
        let largest = own.iter().min();
        let oldest_first = match (oldest, largest) {
            (Some((_, _, oldest)), Some((Reverse(largest), _))) => oldest >= largest,
            (oldest, _) => oldest.is_some(),
        };
        if oldest_first {
            keep_first(&mut left_behind, count);
            let flushes = left_behind.into_iter();
            flushes.map(|(_, id, _)| (id, Flushed::Base)).collect()
        } else {
            keep_first(&mut own, count);
            let flushes = own.into_iter();
            flushes.map(|(_, id)| (id, Flushed::State)).collect()
        }
    }

    /// Whether what `find_flushes` found is still there.
    pub fn is_worth_flushing(&self, id: BranchId, what: Flushed, min_own: u64) -> bool {
        self.by_id(id).is_some_and(|branch| match what {
            Flushed::State => branch.state.own_memory() >= min_own,
            Flushed::Base => !branch.base.recent.is_empty(),
        })
    }

    /// Whether what the branch started with has to go to a file first. Else the file for its
    /// current records would get that too, and it would still stay in memory.
    pub fn has_base_in_memory(&self, id: BranchId) -> bool {
        self.by_id(id).is_some_and(|branch| {
            !branch.base.recent.is_empty() && branch.state.is_based_on(&branch.base)
        })
    }

    fn insert(&mut self, branch: BranchData) {
        self.hold(&branch.state.files);
        self.hold(&branch.base.files);
        self.by_name.insert(branch.name.clone(), branch.id);
        self.by_id.insert(branch.id, Arc::new(branch));
    }

    /// Puts the file `with` in the place of `old` wherever these are listed next to each
    /// other. A branch that has only some of them keeps those.
    fn replace(&mut self, old: &[FileId], with: FileId) -> Result<()> {
        let with = self.new_file(with)?;
        // Lists are shared, so replace each only once and keep sharing the result.
        let mut replaced: HashMap<*const Vec<Arc<DataFile>>, Option<FileList>> = HashMap::new();
        let mut update = |files: &FileList| {
            let updated = replaced.entry(Arc::as_ptr(files)).or_insert_with(|| {
                let start = find_run(files, old)?;
                let mut files = files.to_vec();
                files.splice(start..start + old.len(), [with.clone()]);
                Some(Arc::new(files))
            });
            updated.clone()
        };
        let updates: Vec<_> = self
            .by_id
            .iter()
            .map(|(id, branch)| (*id, update(&branch.state.files), update(&branch.base.files)))
            .filter(|(_, state, base)| state.is_some() || base.is_some())
            .collect();
        if updates.is_empty() {
            return Err(inconsistent(format!("no branch lists the files {:?}", old)));
        }
        for (id, state, base) in updates {
            let branch = self.branch_mut(id)?;
            let mut released = Vec::new();
            let mut held = Vec::new();
            for (files, updated) in [
                (&mut branch.state.files, state),
                (&mut branch.base.files, base),
            ] {
                if let Some(updated) = updated {
                    released.extend(files.iter().filter(|f| old.contains(&f.id)).cloned());
                    held.push(with.clone());
                    *files = updated;
                }
            }
            self.hold(&held);
            self.release(&released);
        }
        Ok(())
    }

    /// Whether no branch has files before this run, so that its delete markers hide nothing.
    pub fn is_oldest_run(&self, files: &[FileId]) -> bool {
        self.lists()
            .filter_map(|list| find_run(list, files))
            .all(|start| start == 0)
    }

    pub fn has_run(&self, files: &[FileId]) -> bool {
        self.lists().any(|list| find_run(list, files).is_some())
    }

    fn lists(&self) -> impl Iterator<Item = &FileList> {
        self.by_id
            .values()
            .flat_map(|branch| [&branch.state.files, &branch.base.files])
    }

    /// Files of the branch to merge into one. With the position of the newer ones if that is
    /// only worth it if these replace much of the others, see `is_stale`. Never any of the files
    /// that are `taken` by another merge, nor files from both sides of those, nor files that
    /// `accept` turns down.
    pub fn pick_merge(
        &self,
        branch: BranchId,
        taken: &HashSet<FileId>,
        mut accept: impl FnMut(&[Arc<DataFile>]) -> bool,
    ) -> Option<(Vec<Arc<DataFile>>, Option<usize>)> {
        let files = &self.by_id.get(&branch)?.state.files;
        files
            .split(|file| taken.contains(&file.id))
            .filter_map(|files| self.pick_merge_of(files))
            .find(|(inputs, _)| accept(inputs))
    }

    fn pick_merge_of(
        &self,
        files: &[Arc<DataFile>],
    ) -> Option<(Vec<Arc<DataFile>>, Option<usize>)> {
        // Without compression, because delete markers are only small compared to that.
        let sizes = files.iter().map(|file| file.table().unpacked_size());
        let sizes: Vec<u64> = sizes.collect();
        let counts: Vec<u64> = files.iter().map(|file| file.table().count()).collect();
        let pick = |split: &[bool]| {
            let stale = || pick_stale(&sizes, &counts, split).map(|(run, at)| (run, Some(at)));
            pick_merge(&sizes, split)
                .map(|run| (run, None))
                .or_else(stale)
        };
        // Most of the time there is nothing to merge, so check that first. It is cheap.
        pick(&vec![false; sizes.len().saturating_sub(1)])?;

        let positions: HashMap<FileId, usize> =
            files.iter().enumerate().map(|(i, f)| (f.id, i)).collect();
        let mut seen = HashSet::new();
        let mut split = vec![false; files.len()];
        for list in self.lists() {
            if !seen.insert(Arc::as_ptr(list)) {
                continue;
            }
            let mut listed = vec![false; files.len()];
            for file in list.iter() {
                if let Some(i) = positions.get(&file.id) {
                    listed[*i] = true;
                }
            }
            for i in 1..listed.len() {
                split[i - 1] |= listed[i - 1] != listed[i];
            }
        }
        let (run, newer) = pick(&split)?;
        Some((files[run].to_vec(), newer))
    }

    /// The whole state as the first lines of a new log. Branches share most of their files
    /// and records, and the lines keep it that way, so the size follows what differs.
    ///
    /// They are in up to `max_batches` batches, so that damage to one costs little:
    /// - The first has the lists of files. Without it, only a backup helps.
    /// - Then come the recent records. Damage there costs only records.
    /// - The last ones have the branches.
    pub fn save(&self, max_batches: u64) -> Result<SavedLog> {
        let mut saver = Saver::default();
        let mut branches = Parts::default();
        // A parent has a lower number than its children, so it is always saved first.
        for branch in self.by_id.values() {
            let base = saver.state(&branch.base, branch.parent)?;
            let state = saver.state(&branch.state, branch.id)?;
            branches.add_entry(&Entry::Branch {
                id: branch.id,
                name: branch.name.clone(),
                parent: branch.parent,
                state,
                base,
            })?;
            if branch.expires_at.is_some() {
                branches.add_entry(&Entry::Expire {
                    branch: branch.id,
                    at: branch.expires_at,
                })?;
            }
            if !branch.state.indexes.is_empty() {
                branches.add_entry(&Entry::Indexes {
                    branch: branch.id,
                    indexes: branch.state.indexes.to_vec(),
                })?;
            }
        }
        let mut rest = saver.records.batches;
        rest.append(&mut branches.batches);
        let max_rest = usize::try_from(max_batches).unwrap_or(usize::MAX).max(2) - 1;
        let in_each = rest.len().div_ceil(max_rest).max(1);
        let mut batches = vec![Vec::new()];
        for (i, lines) in rest.into_iter().enumerate() {
            if max_batches >= 2 && i % in_each == 0 {
                batches.push(Vec::new());
            }
            batches.last_mut().expect("never empty").extend(lines);
        }

        let mut first = Vec::new();
        add_line(
            &mut first,
            &Entry::Start {
                version: VERSION,
                next_branch: self.next_branch,
                next_file: self.next_file,
                batches: batches.len() as u64,
                recents: saver.recents_from,
            },
        )?;
        first.append(&mut saver.files);
        batches[0].insert(0, Line::Ready(first));
        Ok(SavedLog(batches.into_iter()))
    }

    /// Rebuilds the state from a log.
    ///
    /// `recover` goes on without what was in damaged parts of the log.
    pub fn load(
        folder: &Folder,
        mut entries: impl Iterator<Item = Result<Entry>>,
        recover: bool,
    ) -> Result<Branches> {
        let mut loader = Loader::new(folder, [], recover);
        entries.try_for_each(|entry| loader.add(entry?))?;
        loader.finish()
    }

    /// Lets no branch expire any more. The damaged parts of the log can have given one more time,
    /// and it would be dropped with its changes right after the recovery.
    fn keep_all(&mut self) {
        for (at, id) in std::mem::take(&mut self.expiring) {
            warn!("Branch {} doesn't expire at {} any more", id, at);
            if let Some(branch) = self.by_id.get_mut(&id) {
                Arc::make_mut(branch).expires_at = None;
            }
        }
    }

    /// Lets no lookup use the indexes until they are built again. The damaged parts of the log can
    /// have had some of their records.
    fn distrust_indexes(&mut self) {
        for branch in self.by_id.iter_mut().map(|(_, branch)| branch) {
            if branch.state.indexes.is_empty() {
                continue;
            }
            warn!("The indexes of branch {} must be built again", branch.name);
            let indexes = &mut Arc::make_mut(branch).state.indexes;
            for index in Arc::make_mut(indexes) {
                if index.stage == Stage::Ready {
                    index.stage = Stage::Building(0);
                }
            }
        }
    }

    /// Checks that the counts match the lists, as a test of everything that changes them.
    #[cfg(test)]
    pub fn check_file_uses(&self) {
        let mut counts: std::collections::BTreeMap<FileId, usize> = Default::default();
        for file in self.lists().flat_map(|list| list.iter()) {
            *counts.entry(file.id).or_default() += 1;
        }
        let kept: std::collections::BTreeMap<FileId, usize> =
            self.files.iter().map(|(id, f)| (*id, f.count)).collect();
        assert_eq!(kept, counts);
    }

    #[cfg(test)]
    pub fn file_ids(&self) -> Vec<FileId> {
        self.files.keys().copied().collect()
    }
}

fn find_run(list: &[Arc<DataFile>], run: &[FileId]) -> Option<usize> {
    let start = list.iter().position(|file| Some(&file.id) == run.first())?;
    let found = list.get(start..start + run.len())?;
    found
        .iter()
        .map(|file| file.id)
        .eq(run.iter().copied())
        .then_some(start)
}

fn inconsistent(reason: String) -> DatastoreError {
    DatastoreError::Corrupt(format!("wal.log: {}", reason))
}

fn in_order(id: usize, expected: usize) -> Result<()> {
    if id != expected {
        return Err(inconsistent(format!("saved state {} is missing", expected)));
    }
    Ok(())
}

fn saved<T: Clone>(saved: &[T], id: usize) -> Result<T> {
    saved
        .get(id)
        .cloned()
        .ok_or_else(|| inconsistent(format!("saved state {} is missing", id)))
}

/// Rebuilds the state from the entries of a log, one after the other.
pub struct Loader {
    branches: Branches,
    lists: Vec<FileList>,
    recents: SavedRecents,
    needs_main: bool,
}

impl Loader {
    /// The state can use these files, which are open already.
    pub fn new(
        folder: &Folder,
        files: impl IntoIterator<Item = Arc<DataFile>>,
        recover: bool,
    ) -> Loader {
        let mut branches = Branches::new(folder);
        for file in files {
            branches.add_file(file);
        }
        Loader {
            branches,
            lists: Vec::new(),
            recents: SavedRecents {
                recover,
                ..SavedRecents::default()
            },
            needs_main: false,
        }
    }

    pub fn add(&mut self, entry: Entry) -> Result<()> {
        let Loader {
            branches,
            lists,
            recents,
            needs_main,
        } = self;
        match entry {
            Entry::Start {
                next_branch,
                next_file,
                recents: from,
                ..
            } => {
                // Else its data would seem to be gone, though the files are there.
                *needs_main = true;
                recents.from = from;
                branches.next_branch = next_branch;
                branches.next_file = next_file;
            }
            Entry::Files { id, files } => {
                in_order(id, lists.len())?;
                let mut seen = HashSet::new();
                if let Some(twice) = files.iter().find(|id| !seen.insert(**id)) {
                    return Err(inconsistent(format!("file {} is listed twice", twice)));
                }
                let files: Vec<_> = files.into_iter().map(|id| branches.file(id)).collect();
                // Not counted, but lets later lists find the same file.
                for file in &files {
                    if !branches.uses_file(file.id) {
                        branches.add_file(file.clone());
                    }
                }
                lists.push(Arc::new(files));
            }
            Entry::Recent {
                id,
                from,
                records,
                removed,
            } => {
                let mut state = match from {
                    Some(from) => recents.get(from)?,
                    None => State::default(),
                };
                for key in removed {
                    if let Some(removed) = state.recent.remove(key.as_bytes()) {
                        state.memory -= footprint(&removed);
                        state.count -= weight(&key.as_str().into(), &removed);
                    }
                }
                for record in records {
                    state.replace(NewRecord::new(record, &branches.memory));
                }
                recents.add(id, state)?;
            }
            Entry::Branch {
                id,
                name,
                parent,
                state,
                base,
            } => {
                let restore = |from: SavedState| -> Result<State> {
                    Ok(State {
                        files: saved(lists, from.files)?,
                        inherited: from.inherited,
                        written: from.written,
                        last_flush: from.last_flush,
                        ..recents.get(from.recent)?
                    })
                };
                *needs_main &= id != BranchId::MAIN;
                let (state, base) = (restore(state)?, restore(base)?);
                branches.insert(BranchData {
                    id,
                    name,
                    parent,
                    state,
                    base,
                    expires_at: None,
                });
            }
            entry => match branches.apply(entry) {
                Err(e) if recents.recover => error!("Skipped a change: {}", e),
                result => result?,
            },
        }
        Ok(())
    }

    pub fn finish(self) -> Result<Branches> {
        let mut branches = self.branches;
        if self.needs_main || branches.find(&BranchName::main()).is_err() {
            return Err(inconsistent("the main branch is missing".to_string()));
        }
        if self.recents.recover {
            branches.keep_all();
            branches.distrust_indexes();
        }
        if !branches.next_file.leaves_room() || !branches.next_branch.leaves_room() {
            return Err(inconsistent("a number is too large".to_string()));
        }
        // These may be long gone already. What is left is cleared by folder listing.
        branches.unused.clear();
        // Files that were offered but not used.
        let used = branches.files.iter().filter(|(_, used)| used.count > 0);
        branches.files = used.map(|(id, used)| (*id, used.clone())).collect();
        Ok(branches)
    }
}

/// The sets of recent records in a log, by their number.
#[derive(Default)]
struct SavedRecents {
    /// States that have only these records.
    sets: BTreeMap<usize, State>,
    /// What each goes on from, also for those that are missing.
    from: Vec<Option<usize>>,
    recover: bool,
}

impl SavedRecents {
    fn add(&mut self, id: usize, recent: State) -> Result<()> {
        if !self.recover {
            in_order(id, self.sets.len())?;
        }
        self.sets.insert(id, recent);
        Ok(())
    }

    fn get(&self, mut id: usize) -> Result<State> {
        loop {
            if let Some(recent) = self.sets.get(&id) {
                return Ok(recent.clone());
            }
            if !self.recover {
                return Err(inconsistent(format!("saved state {} is missing", id)));
            }
            // Leaves out only what the damaged part added.
            match self.from.get(id).copied().flatten() {
                Some(from) if from < id => id = from,
                _ => return Ok(State::default()),
            }
        }
    }
}

/// The batches of a new log. Each is only put together when it is needed, because all of them
/// can take up more memory than the records.
pub struct SavedLog(std::vec::IntoIter<Vec<Line>>);

impl Iterator for SavedLog {
    type Item = Result<Vec<u8>>;

    fn next(&mut self) -> Option<Self::Item> {
        let lines = self.0.next()?;
        let mut batch = Vec::new();
        let added = lines
            .into_iter()
            .try_for_each(|line| line.add_to(&mut batch));
        Some(added.map(|_| batch))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for SavedLog {}

enum Line {
    Ready(Vec<u8>),
    Recent {
        id: usize,
        from: Option<usize>,
        records: Vec<InMemory>,
        removed: Vec<String>,
    },
}

impl Line {
    fn add_to(self, batch: &mut Vec<u8>) -> Result<()> {
        match self {
            Line::Ready(mut line) => {
                batch.append(&mut line);
                Ok(())
            }
            Line::Recent {
                id,
                from,
                records,
                removed,
            } => {
                let records = records.iter().map(|found| Record::clone(found)).collect();
                let entry = Entry::Recent {
                    id,
                    from,
                    records,
                    removed,
                };
                add_line(batch, &entry)
            }
        }
    }
}

/// Lines in batches of about `BATCH_BYTES`, or of one line if that is longer.
#[derive(Default)]
struct Parts {
    batches: Vec<Vec<Line>>,
    /// About how long the last one is.
    last_len: u64,
}

impl Parts {
    fn add(&mut self, line: Line, len: u64) {
        match self.batches.last_mut() {
            // A bit more, so that a small line doesn't get a batch of its own before a full one.
            Some(batch) if self.last_len + len <= BATCH_BYTES / 8 * 9 => {
                batch.push(line);
                self.last_len += len;
            }
            _ => {
                self.batches.push(vec![line]);
                self.last_len = len;
            }
        }
    }

    fn add_entry(&mut self, entry: &Entry) -> Result<()> {
        let mut line = Vec::new();
        add_line(&mut line, entry)?;
        let len = line.len() as u64;
        self.add(Line::Ready(line), len);
        Ok(())
    }
}

#[derive(Default)]
struct Saver {
    /// The lines with lists of files.
    files: Vec<u8>,
    records: Parts,
    lists: HashMap<*const Vec<Arc<DataFile>>, usize>,
    recents: Vec<Recent>,
    recents_from: Vec<Option<usize>>,
    /// The last saved records for a branch, or its children's bases, and a `last_flush`.
    near: HashMap<(BranchId, Option<FileId>), usize>,
    /// The same for any branch.
    any: HashMap<Option<FileId>, usize>,
}

impl Saver {
    /// `owner` is the branch that the state was at some moment the state of.
    fn state(&mut self, state: &State, owner: BranchId) -> Result<SavedState> {
        Ok(SavedState {
            files: self.files(&state.files)?,
            recent: self.recent(state, owner)?,
            inherited: state.inherited,
            written: state.written,
            last_flush: state.last_flush,
        })
    }

    fn files(&mut self, files: &FileList) -> Result<usize> {
        if let Some(id) = self.lists.get(&Arc::as_ptr(files)) {
            return Ok(*id);
        }
        let id = self.lists.len();
        self.lists.insert(Arc::as_ptr(files), id);
        let files = files.iter().map(|file| file.id).collect();
        add_line(&mut self.files, &Entry::Files { id, files })?;
        Ok(id)
    }

    fn recent(&mut self, state: &State, owner: BranchId) -> Result<usize> {
        let near = (owner, state.last_flush);
        let from = self
            .near
            .get(&near)
            .or_else(|| self.any.get(&state.last_flush))
            .copied();
        let id = match from {
            Some(from) if self.recents[from].ptr_eq(&state.recent) => from,
            _ => {
                let empty = Recent::new();
                let mut records = Vec::new();
                let mut removed = Vec::new();
                for item in from
                    .map_or(&empty, |id| &self.recents[id])
                    .diff(&state.recent)
                {
                    match item {
                        DiffItem::Add(_, record)
                        | DiffItem::Update {
                            new: (_, record), ..
                        } => records.push(record.clone()),
                        DiffItem::Remove(_, record) => removed.push(record.key.clone()),
                    }
                }
                self.add_recent(&state.recent, from, records, removed)
            }
        };
        self.near.insert(near, id);
        self.any.insert(state.last_flush, id);
        Ok(id)
    }

    /// Saves a set of records, in several parts if it is large. Each goes on from the one
    /// before. Returns the number of the last one, which has the whole set.
    fn add_recent(
        &mut self,
        recent: &Recent,
        mut from: Option<usize>,
        records: Vec<InMemory>,
        removed: Vec<String>,
    ) -> usize {
        let removed_len: usize = removed.iter().map(|key| key.len() + 3).sum();
        let mut parts = vec![(Vec::new(), removed_len as u64)];
        for record in records {
            if parts.last().is_some_and(|(_, len)| *len >= BATCH_BYTES) {
                parts.push((Vec::new(), 0));
            }
            let (part, len) = parts.last_mut().expect("never empty");
            *len += size(&record) + RECORD_OVERHEAD;
            part.push(record);
        }
        let first = self.recents.len();
        let last = first + parts.len() - 1;
        let mut removed = Some(removed);
        for (id, (records, len)) in (first..).zip(parts) {
            let line = Line::Recent {
                id,
                from,
                records,
                removed: removed.take().unwrap_or_default(),
            };
            self.records.add(line, len + RECORD_OVERHEAD);
            self.recents.push(recent.clone());
            self.recents_from.push(from);
            from = Some(id);
        }
        last
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datastore::folder::CacheSizes;
    use crate::datastore::table::TableBuilder;

    #[test]
    fn replaced_records_do_not_stay_in_memory_for_long() {
        let memory = Memory::default();
        let mut state = State::default();
        let mut expected = BTreeMap::new();
        let mut earlier = None;
        for i in 1..=2000 {
            // One that stays, among many that the next write replaces.
            let mut keys: Vec<String> = (0..MAX_GROUP - 1).map(|k| format!("hot{k}")).collect();
            keys.insert(i % MAX_GROUP, format!("stays{i}"));
            let records: Vec<Record> = (keys.into_iter())
                .map(|key| Record {
                    key,
                    value: Some(Value::from(i.to_string())),
                    timestamp: i as u128,
                })
                .collect();
            expected.extend(records.iter().map(|r| (r.key.clone(), r.clone())));
            let group = NewGroup::new(records, &memory);
            state.add_held((0..group.len()).map(|index| group.take(index)));
            drop(group);
            if i == 1000 {
                earlier = Some((state.clone(), expected.clone()));
            } else if i < 1000 {
                let most = 4 * state.memory + 2 * MAX_REPLACED;
                assert!(memory.used() <= most, "{} > {most}", memory.used());
            }
        }
        assert!(state.recent_records().into_iter().eq(expected.values()));
        let in_use: u64 = expected.values().map(footprint).sum();
        assert_eq!(state.memory, in_use);
        let (earlier, had) = earlier.unwrap();
        assert!(earlier.recent_records().into_iter().eq(had.values()));
        // Records that were only moved to another group are not new.
        let new = state.written_since(&earlier);
        assert_eq!(new.len(), 1000 + MAX_GROUP - 1);
        drop((state, earlier, new));
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn looks_for_files_to_merge_on_both_sides_of_a_merge() {
        let dir = tempfile::tempdir().unwrap();
        let folder = Folder::new(dir.path(), 2, CacheSizes::default());
        let mut branches = Branches::new(&folder);
        let ids: Vec<FileId> = (1..=9).map(FileId::new).collect();
        for id in &ids {
            let temporary = dir.path().join("t.tmp");
            let mut builder = TableBuilder::create(temporary, 1).unwrap();
            let record = Record {
                key: "k".to_string(),
                value: Some(b"v".to_vec().into()),
                timestamp: 1,
            };
            builder.add(&record).unwrap();
            let table = builder.finish(*id, &folder.path_of(*id), &folder.open_files);
            branches.add_file(Arc::new(table.unwrap().into()));
            let entry = Entry::Flush {
                branch: BranchId::MAIN,
                file: *id,
            };
            branches.apply(entry).unwrap();
        }
        let taken = HashSet::from([ids[4]]);
        let pick = |refused: FileId| {
            let accept = |files: &[Arc<DataFile>]| files[0].id != refused;
            let (files, _) = branches.pick_merge(BranchId::MAIN, &taken, accept)?;
            Some(files.iter().map(|file| file.id).collect::<Vec<_>>())
        };
        assert_eq!(pick(ids[4]).unwrap(), ids[..4]);
        assert_eq!(pick(ids[0]).unwrap(), ids[5..]);
    }

    #[test]
    fn refuses_entries_that_use_a_file_twice() {
        let entry = |line: &str| serde_json::from_str::<Entry>(line).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut branches = Branches::new(&Folder::new(
            dir.path(),
            2,
            CacheSizes {
                vectors: 1_000,
                blocks: 5_000,
            },
        ));
        for line in [
            r#"{"flush":{"branch":0,"file":1}}"#,
            r#"{"flush":{"branch":0,"file":2}}"#,
            r#"{"write":{"branch":0,"records":[{"key":"a","value":"1","timestamp":1}]}}"#,
            r#"{"create":{"id":1,"name":"a","parent":0}}"#,
            r#"{"create":{"id":2,"name":"b","parent":0}}"#,
            // One file for several branches is fine.
            r#"{"flush_base":{"branches":[1,2],"after":null,"file":3}}"#,
        ] {
            branches.apply(entry(line)).unwrap();
        }
        branches.check_file_uses();
        for line in [
            r#"{"flush":{"branch":0,"file":1}}"#,
            r#"{"flush":{"branch":0,"file":3}}"#,
            r#"{"flush_older":{"branch":1,"file":1,"newer":[]}}"#,
            r#"{"flush_base":{"branches":[1],"after":null,"file":2}}"#,
            r#"{"flush_base":{"branches":[1,1],"after":null,"file":4}}"#,
            r#"{"replace":{"files":[1,2],"with":3}}"#,
            r#"{"replace":{"files":[1,2],"with":2}}"#,
        ] {
            assert!(branches.clone().apply(entry(line)).is_err(), "{line}");
        }
        let replace = r#"{"replace":{"files":[1,2],"with":4}}"#;
        branches.apply(entry(replace)).unwrap();
        branches.check_file_uses();

        let lines = [
            r#"{"start":{"version":3,"next_branch":1,"next_file":3,"batches":1,"recents":[]}}"#,
            r#"{"files":{"id":0,"files":[1,2,1]}}"#,
        ];
        let folder = Folder::new(
            dir.path(),
            2,
            CacheSizes {
                vectors: 1_000,
                blocks: 5_000,
            },
        );
        let loaded = Branches::load(
            &folder,
            lines.map(|line| Ok(entry(line))).into_iter(),
            false,
        );
        let error = loaded.err().unwrap().to_string();
        assert!(error.contains("listed twice"), "{error}");
    }
}
