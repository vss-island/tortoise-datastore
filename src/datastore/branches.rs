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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::Arc;

use imbl::ordmap::DiffItem;
use imbl::OrdMap;
use serde::Serialize;
use tracing::error;

use super::folder::Folder;
use super::ids::{BranchId, FileId};
use super::name::BranchName;
use super::scan::merge;
use super::tables::{get_from, pick_merge, pick_stale, DataFile, FileList, Scan};
use super::vectors::Sources;
use super::wal::{add_line, Entry, SavedState, VERSION};
use super::{Record, Value};
use crate::error::DatastoreError;
use crate::Result;

/// The saved state is split into batches of about this size.
const BATCH_BYTES: usize = 256 * 1024;
/// About how much a record takes in the log besides its key and value.
const RECORD_OVERHEAD: u64 = 60;

pub type Recent = OrdMap<Arc<str>, Arc<Record>>;

/// Everything in a branch at one moment. Cloning it takes constant time.
#[derive(Clone, Default)]
pub struct State {
    files: FileList,
    /// Newer than the files.
    recent: Recent,
    /// How many recent records were there when the branch was made.
    inherited: usize,
    /// Bytes written since the branch was made or last moved its records to a file.
    written: u64,
    /// The file that `recent` was last emptied into. States with the same one have most of their
    /// recent records in common.
    last_flush: Option<FileId>,
}

impl State {
    /// The record for `key`, delete markers included.
    pub fn get(&self, key: &str) -> Result<Option<Record>> {
        let recent = self.recent.get(key).map(|record| (**record).clone());
        get_from(&self.files, key, recent)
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
        let after_end = end.clone();
        let recent = self
            .recent
            .range::<_, str>((start.as_ref().map(String::as_str), Bound::Unbounded))
            .take_while(move |(key, _)| match &after_end {
                Bound::Included(end) => ***key <= **end,
                Bound::Excluded(end) => ***key < **end,
                Bound::Unbounded => true,
            })
            .map(|(_, record)| Ok((**record).clone()));
        merge(recent, Scan::new(&self.files, start, end))
    }

    /// The keys from `start` on whose value differs from the one in `base`, in key order.
    /// Reads only what the two states don't share.
    pub fn changes_since<'a>(
        &'a self,
        base: &'a State,
        start: Bound<String>,
    ) -> Result<impl Iterator<Item = Result<Change>> + 'a> {
        let mut candidates: BTreeSet<String> = BTreeSet::new();
        for (one, other) in [(self, base), (base, self)] {
            let unshared: Vec<_> = one.files_not_in(other).cloned().collect();
            for record in Scan::new(&unshared, start.clone(), Bound::Unbounded) {
                candidates.insert(record?.key);
            }
        }
        for item in base.recent.diff(&self.recent) {
            let (DiffItem::Add(key, _)
            | DiffItem::Remove(key, _)
            | DiffItem::Update { new: (key, _), .. }) = item;
            let before_start = match &start {
                Bound::Included(start) => **key < **start,
                Bound::Excluded(start) => **key <= **start,
                Bound::Unbounded => false,
            };
            if !before_start {
                candidates.insert(key.to_string());
            }
        }
        let change = |key: String| {
            let (before, after) = (base.value(&key)?, self.value(&key)?);
            Ok((before != after).then_some(Change { key, before, after }))
        };
        Ok(candidates
            .into_iter()
            .filter_map(move |key| change(key).transpose()))
    }

    /// Whether more than this was written since the `earlier` state, with no flush in between.
    pub fn has_grown(&self, earlier: &State, max_records: usize, max_bytes: u64) -> bool {
        self.recent.len().saturating_sub(earlier.recent.len()) > max_records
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
            .map(|file| file.table().size())
            .sum();
        unshared + self.written > max_changes as u64 * 1024
            || base.recent.diff(&self.recent).nth(max_changes).is_some()
    }

    /// Whether both have the very same list of files.
    pub fn shares_files(&self, other: &State) -> bool {
        Arc::ptr_eq(&self.files, &other.files)
    }

    /// What a branch made from this one starts with.
    fn for_child(&self) -> State {
        State {
            inherited: self.recent.len(),
            written: 0,
            ..self.clone()
        }
    }

    fn add(&mut self, records: Vec<Record>) {
        for record in records {
            // Earlier versions could log an older record after a newer one.
            let superseded = self
                .recent
                .get(record.key.as_str())
                .is_some_and(|current| current.timestamp > record.timestamp);
            if superseded {
                continue;
            }
            self.written += size(&record);
            self.recent
                .insert(record.key.as_str().into(), Arc::new(record));
        }
    }

    pub fn recent_records(&self) -> Vec<&Record> {
        self.recent.values().map(|record| &**record).collect()
    }

    /// Keys whose recent record is not the one it was in the `earlier` state of this branch.
    pub fn written_since(&self, earlier: &State) -> Vec<String> {
        earlier
            .recent
            .diff(&self.recent)
            .filter_map(|item| match item {
                DiffItem::Add(key, _) | DiffItem::Update { new: (key, _), .. } => {
                    Some(key.to_string())
                }
                DiffItem::Remove(..) => None,
            })
            .collect()
    }

    /// Whether to move the recent records to a file. A branch waits until it has as many of
    /// its own as it inherited, because the inherited ones are written again for it.
    pub fn is_full(&self, max_records: usize, max_bytes: u64) -> bool {
        let own = self.recent.len().saturating_sub(self.inherited);
        (own > max_records && own >= self.inherited) || self.written > max_bytes
    }
}

fn size(record: &Record) -> u64 {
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
}

#[derive(Clone)]
pub struct BranchData {
    pub id: BranchId,
    pub name: BranchName,
    pub parent: BranchId,
    pub state: State,
    pub base: State,
}

/// All branches at one moment. Cloning it takes constant time.
#[derive(Clone)]
pub struct Branches {
    folder: Folder,
    by_id: OrdMap<BranchId, Arc<BranchData>>,
    by_name: OrdMap<BranchName, BranchId>,
    files: OrdMap<FileId, FileUse>,
    /// Files that no branch has used since the last call to `take_unused`.
    unused: Vec<Arc<DataFile>>,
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
        };
        Branches {
            folder: folder.clone(),
            by_name: OrdMap::unit(main.name.clone(), BranchId::MAIN),
            by_id: OrdMap::unit(BranchId::MAIN, Arc::new(main)),
            files: OrdMap::new(),
            unused: Vec::new(),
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
            })
            .collect()
    }

    pub fn ids(&self) -> impl Iterator<Item = BranchId> + '_ {
        self.by_id.keys().copied()
    }

    pub fn count(&self) -> usize {
        self.by_id.len()
    }

    /// The size of each data file in use.
    pub fn file_sizes(&self) -> impl Iterator<Item = u64> + '_ {
        self.files.values().map(|used| used.file.table().size())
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
                });
            }
            Entry::Write { branch, records } => self.branch_mut(branch)?.state.add(records),
            Entry::Merge { branch, records } => {
                let child = self.branch_mut(branch)?;
                let parent = child.parent;
                let old_base = std::mem::replace(&mut child.base, child.state.clone());
                let new_files = child.state.files.clone();
                self.hold(&new_files);
                self.release(&old_base.files);
                self.branch_mut(parent)?.state.add(records);
            }
            Entry::Refresh { branch, records } => {
                let parent = self.branch_mut(branch)?.parent;
                let now = self.branch_mut(parent)?.state.for_child();
                // Holds the new files first, because most are among the old ones.
                self.hold(&now.files);
                self.hold(&now.files);
                let child = self.branch_mut(branch)?;
                let old_base = std::mem::replace(&mut child.base, now.clone());
                let old_state = std::mem::replace(&mut child.state, now);
                child.state.add(records);
                self.release(&old_base.files);
                self.release(&old_state.files);
            }
            Entry::Drop { branch } => {
                let dropped = self
                    .by_id
                    .remove(&branch)
                    .ok_or_else(|| inconsistent(format!("branch {} is missing", branch)))?;
                self.by_name.remove(&dropped.name);
                self.release(&dropped.state.files);
                self.release(&dropped.base.files);
            }
            Entry::Flush { branch, file } => self.flush(branch, file, &[])?,
            Entry::FlushOlder {
                branch,
                file,
                newer,
            } => self.flush(branch, file, &newer)?,
            Entry::Replace { files, with } => self.replace(&files, with)?,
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
        let file = self.file(file);
        self.hold(std::slice::from_ref(&file));
        let state = &mut self.branch_mut(branch)?.state;
        let recent: Recent = newer
            .iter()
            .filter_map(|key| state.recent.get_key_value(key.as_str()))
            .map(|(key, record)| (key.clone(), record.clone()))
            .collect();
        let mut files = state.files.to_vec();
        *state = State {
            last_flush: Some(file.id),
            files: {
                files.push(file);
                Arc::new(files)
            },
            written: recent.values().map(|record| size(record)).sum(),
            inherited: 0,
            recent,
        };
        Ok(())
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
        let with = self.file(with);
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
    /// only worth it if these replace much of the others, see `is_stale`.
    pub fn pick_merge(&self, branch: BranchId) -> Option<(Vec<Arc<DataFile>>, Option<usize>)> {
        let files = &self.by_id.get(&branch)?.state.files;
        let sizes: Vec<u64> = files.iter().map(|file| file.table().size()).collect();
        let counts: Vec<u64> = files.iter().map(|file| file.table().count()).collect();
        let pick = |split: &[bool]| {
            let stale = || pick_stale(&sizes, &counts, split).map(|(run, at)| (run, Some(at)));
            pick_merge(&sizes, split)
                .map(|run| (run, None))
                .or_else(stale)
        };
        // Most of the time there is nothing to merge, so check that first. It is cheap.
        pick(&vec![false; sizes.len()])?;

        let positions: HashMap<FileId, usize> =
            files.iter().enumerate().map(|(i, f)| (f.id, i)).collect();
        let mut seen = std::collections::HashSet::new();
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
    pub fn save(&self, max_batches: u64) -> Result<Vec<Vec<u8>>> {
        let mut saver = Saver::default();
        let mut branches = Parts::default();
        // A parent has a lower number than its children, so it is always saved first.
        for branch in self.by_id.values() {
            let base = saver.state(&branch.base, branch.parent)?;
            let state = saver.state(&branch.state, branch.id)?;
            branches.add(&Entry::Branch {
                id: branch.id,
                name: branch.name.clone(),
                parent: branch.parent,
                state,
                base,
            })?;
        }
        let mut rest = saver.records.0;
        rest.append(&mut branches.0);
        let max_rest = usize::try_from(max_batches).unwrap_or(usize::MAX).max(2) - 1;
        let rest: Vec<Vec<u8>> = rest
            .chunks(rest.len().div_ceil(max_rest).max(1))
            .map(|batches| batches.concat())
            .collect();

        let together = max_batches < 2;
        let mut first = Vec::new();
        add_line(
            &mut first,
            &Entry::Start {
                version: VERSION,
                next_branch: self.next_branch,
                next_file: self.next_file,
                batches: if together { 1 } else { 1 + rest.len() as u64 },
                recents: saver.recents_from,
            },
        )?;
        first.append(&mut saver.files);
        let mut batches = vec![first];
        batches.extend(rest);
        if together {
            return Ok(vec![batches.concat()]);
        }
        Ok(batches)
    }

    /// Rebuilds the state from a log.
    ///
    /// `recover` goes on without what was in damaged parts of the log.
    pub fn load(folder: &Folder, entries: Vec<Entry>, recover: bool) -> Result<Branches> {
        let mut branches = Branches::new(folder);
        let mut lists: Vec<FileList> = Vec::new();
        let mut recents = SavedRecents {
            recover,
            ..SavedRecents::default()
        };
        // Else its data would seem to be gone, though the files are there.
        let mut needs_main = matches!(entries.first(), Some(Entry::Start { .. }));
        for entry in entries {
            match entry {
                Entry::Start {
                    next_branch,
                    next_file,
                    recents: from,
                    ..
                } => {
                    recents.from = from;
                    branches.next_branch = next_branch;
                    branches.next_file = next_file;
                }
                Entry::Files { id, files } => {
                    in_order(id, lists.len())?;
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
                    let mut recent = match from {
                        Some(from) => recents.get(from)?,
                        None => Recent::new(),
                    };
                    for key in removed {
                        recent.remove(key.as_str());
                    }
                    for record in records {
                        recent.insert(record.key.as_str().into(), Arc::new(record));
                    }
                    recents.add(id, recent)?;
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
                            files: saved(&lists, from.files)?,
                            recent: recents.get(from.recent)?,
                            inherited: from.inherited,
                            written: from.written,
                            last_flush: from.last_flush,
                        })
                    };
                    needs_main &= id != BranchId::MAIN;
                    let (state, base) = (restore(state)?, restore(base)?);
                    branches.insert(BranchData {
                        id,
                        name,
                        parent,
                        state,
                        base,
                    });
                }
                entry => match branches.apply(entry) {
                    Err(e) if recover => error!("Skipped a change: {}", e),
                    result => result?,
                },
            }
        }
        if needs_main {
            return Err(inconsistent("the main branch is missing".to_string()));
        }
        // These may be long gone already. What is left is cleared by folder listing.
        branches.unused.clear();
        Ok(branches)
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

/// The sets of recent records in a log, by their number.
#[derive(Default)]
struct SavedRecents {
    sets: BTreeMap<usize, Recent>,
    /// What each goes on from, also for those that are missing.
    from: Vec<Option<usize>>,
    recover: bool,
}

impl SavedRecents {
    fn add(&mut self, id: usize, recent: Recent) -> Result<()> {
        if !self.recover {
            in_order(id, self.sets.len())?;
        }
        self.sets.insert(id, recent);
        Ok(())
    }

    fn get(&self, mut id: usize) -> Result<Recent> {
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
                _ => return Ok(Recent::new()),
            }
        }
    }
}

/// Lines in batches of up to `BATCH_BYTES`, or of one line if that is longer.
#[derive(Default)]
struct Parts(Vec<Vec<u8>>);

impl Parts {
    fn add(&mut self, entry: &Entry) -> Result<()> {
        let mut line = Vec::new();
        add_line(&mut line, entry)?;
        match self.0.last_mut() {
            Some(batch) if batch.len() + line.len() <= BATCH_BYTES => batch.append(&mut line),
            _ => self.0.push(line),
        }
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
                        } => records.push((**record).clone()),
                        DiffItem::Remove(key, _) => removed.push(key.to_string()),
                    }
                }
                self.add_recent(&state.recent, from, records, removed)?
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
        records: Vec<Record>,
        mut removed: Vec<String>,
    ) -> Result<usize> {
        let mut parts = vec![Vec::new()];
        let mut bytes = 0;
        for record in records {
            if bytes >= BATCH_BYTES as u64 {
                parts.push(Vec::new());
                bytes = 0;
            }
            bytes += size(&record) + RECORD_OVERHEAD;
            parts.last_mut().expect("never empty").push(record);
        }
        let first = self.recents.len();
        let last = first + parts.len() - 1;
        for (id, records) in (first..).zip(parts) {
            self.records.add(&Entry::Recent {
                id,
                from,
                records,
                removed: std::mem::take(&mut removed),
            })?;
            self.recents.push(recent.clone());
            self.recents_from.push(from);
            from = Some(id);
        }
        Ok(last)
    }
}
