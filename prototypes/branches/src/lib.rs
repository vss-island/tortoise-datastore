//! A prototype of a key-value store with thousands of cheap branches.
//!
//! The state of a branch is a list of immutable files plus a persistent map of
//! newer changes. Both are shared, never copied: a new branch takes a pointer
//! to each. A write to a branch copies only the few map nodes on the way to
//! its key. So a branch costs the same however large its parent is, and a read
//! costs the same however many branches there are and however deeply they nest.

mod codec;
mod log;
mod table;

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use imbl::ordmap::DiffItem;
use imbl::OrdMap;

use log::{Entry, Log};
use table::Table;

pub type BranchId = u64;
pub type Key = Arc<[u8]>;
/// `None` means deleted.
pub type Value = Option<Arc<[u8]>>;
pub type Result<T> = std::result::Result<T, Error>;

/// The branch that every store starts with.
pub const MAIN: BranchId = 0;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("damaged data: {0}")]
    Damaged(String),
    #[error("there is no branch {0}")]
    NoBranch(BranchId),
    #[error("the main branch can't be merged or dropped")]
    MainBranch,
    #[error("the log could not be written, so the store accepts no more changes")]
    LogFailed,
}

#[derive(Clone)]
pub struct Options {
    /// Wait until a change is on disk before confirming it.
    pub sync: bool,
    /// Move a branch's changes from memory to a file at this many records.
    pub flush_at: usize,
    /// Delete files that no branch uses any more.
    pub delete_unused_files: bool,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            sync: true,
            flush_at: 100_000,
            delete_unused_files: true,
        }
    }
}

/// Everything in a branch at one moment. Cloning it takes constant time.
#[derive(Clone, Default)]
struct State {
    /// Oldest first.
    tables: Arc<Vec<Arc<Table>>>,
    /// Newer than all tables.
    recent: OrdMap<Key, Value>,
}

impl State {
    fn get(&self, key: &[u8]) -> Result<Value> {
        if let Some(value) = self.recent.get(key) {
            return Ok(value.clone());
        }
        for table in self.tables.iter().rev() {
            if let Some(value) = table.get(key)? {
                return Ok(value);
            }
        }
        Ok(None)
    }

    /// The records from `start` on in key order, deleted ones included.
    fn iter_from(&self, start: &[u8]) -> impl Iterator<Item = Result<(Key, Value)>> + '_ {
        type Source<'a> = Box<dyn Iterator<Item = Result<(Key, Value)>> + 'a>;
        // Newest first, so that the first source with a key wins.
        let range = (std::ops::Bound::Included(start), std::ops::Bound::Unbounded);
        let recent = self.recent.range::<_, [u8]>(range);
        let mut sources: Vec<std::iter::Peekable<Source>> =
            vec![(Box::new(recent.map(|(k, v)| Ok((k.clone(), v.clone())))) as Source).peekable()];
        for table in self.tables.iter().rev() {
            sources.push((Box::new(table.iter_from(start)) as Source).peekable());
        }
        std::iter::from_fn(move || {
            let mut best: Option<(usize, Key)> = None;
            for (i, source) in sources.iter_mut().enumerate() {
                match source.peek() {
                    Some(Ok((key, _))) if best.as_ref().is_none_or(|(_, b)| key < b) => {
                        best = Some((i, key.clone()));
                    }
                    Some(Err(_)) => return source.next(),
                    _ => {}
                }
            }
            let (winner, key) = best?;
            let record = sources[winner].next();
            for source in &mut sources[winner + 1..] {
                source.next_if(|record| matches!(record, Ok((k, _)) if *k == key));
            }
            record
        })
    }

    /// The keys whose value differs from `older`, with the value here. Reads
    /// only what the two states don't share.
    fn changes_since(&self, older: &State) -> Result<Vec<(Key, Value)>> {
        let mut candidates: BTreeSet<Key> = BTreeSet::new();
        for (one, other) in [(self, older), (older, self)] {
            for table in one.tables.iter() {
                if !other.tables.iter().any(|t| Arc::ptr_eq(t, table)) {
                    for record in table.iter_from(&[]) {
                        candidates.insert(record?.0);
                    }
                }
            }
        }
        for item in older.recent.diff(&self.recent) {
            candidates.insert(match item {
                DiffItem::Add(key, _) | DiffItem::Remove(key, _) => key.clone(),
                DiffItem::Update { new, .. } => new.0.clone(),
            });
        }
        let mut changes = Vec::new();
        for key in candidates {
            let value = self.get(&key)?;
            if value != older.get(&key)? {
                changes.push((key, value));
            }
        }
        Ok(changes)
    }

    fn apply(&mut self, changes: Vec<(Key, Value)>) {
        self.recent.extend(changes);
    }
}

struct Branch {
    parent: BranchId,
    state: State,
    /// The state that the next merge into the parent is compared with.
    base: State,
    dropped: bool,
}

#[derive(Debug, PartialEq)]
pub enum Merged {
    /// How many keys changed in the parent.
    Done(usize),
    /// Both sides changed these keys in different ways. Nothing was merged.
    Conflicts(Vec<Key>),
}

pub struct Store {
    dir: PathBuf,
    options: Options,
    log: Log,
    branches: RwLock<HashMap<BranchId, Arc<Mutex<Branch>>>>,
    next_branch: AtomicU64,
    next_table: AtomicU64,
    delete_files: Arc<AtomicBool>,
}

impl Drop for Store {
    fn drop(&mut self) {
        self.delete_files.store(false, SeqCst);
    }
}

impl Store {
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Store> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let (log, entries) = Log::open(&dir.join("log"), options.sync)?;
        fs::File::open(&dir)?.sync_all()?;

        // Off while the log is replayed. Unused files are found below instead.
        let delete_files = Arc::new(AtomicBool::new(false));
        let mut branches = HashMap::from([(
            MAIN,
            Branch {
                parent: MAIN,
                state: State::default(),
                base: State::default(),
                dropped: false,
            },
        )]);
        let mut next_branch = 1;
        let mut next_table = 0;
        for entry in entries {
            if let Entry::Create { id, .. } = entry {
                next_branch = next_branch.max(id + 1);
            }
            if let Entry::Flush { table, .. } | Entry::Compact { table, .. } = entry {
                next_table = next_table.max(table + 1);
            }
            replay(&dir, &delete_files, &mut branches, entry)?;
        }
        let mut used = BTreeSet::new();
        for branch in branches.values() {
            for table in branch.state.tables.iter().chain(branch.base.tables.iter()) {
                if table.is_missing() {
                    return Err(Error::Damaged(format!(
                        "file {}.table is missing",
                        table.id
                    )));
                }
                used.insert(table::path_of(&dir, table.id));
            }
        }
        for file in fs::read_dir(&dir)? {
            let path = file?.path();
            let is_table = path.extension().is_some_and(|e| e == "table");
            if is_table && options.delete_unused_files && !used.contains(&path) {
                fs::remove_file(path)?;
            }
        }
        delete_files.store(options.delete_unused_files, SeqCst);
        Ok(Store {
            dir,
            options,
            log,
            branches: RwLock::new(
                branches
                    .into_iter()
                    .map(|(id, branch)| (id, Arc::new(Mutex::new(branch))))
                    .collect(),
            ),
            next_branch: AtomicU64::new(next_branch),
            next_table: AtomicU64::new(next_table),
            delete_files,
        })
    }

    pub fn create_branch(&self, parent: BranchId) -> Result<BranchId> {
        let id = self.next_branch.fetch_add(1, SeqCst);
        let shared = self.branch(parent)?;
        let locked = lock(&shared, parent)?;
        let ticket = self.log.append(&Entry::Create { id, parent })?;
        let branch = Branch {
            parent,
            state: locked.state.clone(),
            base: locked.state.clone(),
            dropped: false,
        };
        drop(locked);
        self.log.wait(ticket)?;
        let branch = Arc::new(Mutex::new(branch));
        self.branches.write().unwrap().insert(id, branch);
        Ok(id)
    }

    /// Makes all changes or, after a crash, none of them.
    pub fn write(&self, id: BranchId, changes: Vec<(Key, Value)>) -> Result<()> {
        let shared = self.branch(id)?;
        let mut branch = lock(&shared, id)?;
        let entry = Entry::Write { id, changes };
        let ticket = self.log.append(&entry)?;
        let Entry::Write { changes, .. } = entry else {
            unreachable!()
        };
        branch.state.apply(changes);
        self.flush_if_large(id, &mut branch)?;
        drop(branch);
        self.log.wait(ticket)
    }

    pub fn put(&self, id: BranchId, key: &[u8], value: &[u8]) -> Result<()> {
        self.write(id, vec![(key.into(), Some(value.into()))])
    }

    pub fn delete(&self, id: BranchId, key: &[u8]) -> Result<()> {
        self.write(id, vec![(key.into(), None)])
    }

    pub fn get(&self, id: BranchId, key: &[u8]) -> Result<Value> {
        self.state(id)?.get(key)
    }

    /// Up to `limit` records from `start` on, in key order.
    pub fn scan(&self, id: BranchId, start: &[u8], limit: usize) -> Result<Vec<(Key, Arc<[u8]>)>> {
        let state = self.state(id)?;
        let mut found = Vec::new();
        for record in state.iter_from(start) {
            if found.len() == limit {
                break;
            }
            if let (key, Some(value)) = record? {
                found.push((key, value));
            }
        }
        Ok(found)
    }

    /// What the branch changed since it was created or last merged.
    pub fn diff(&self, id: BranchId) -> Result<Vec<(Key, Value)>> {
        let shared = self.branch(id)?;
        let branch = lock(&shared, id)?;
        let (state, base) = (branch.state.clone(), branch.base.clone());
        drop(branch);
        state.changes_since(&base)
    }

    /// Applies the branch's changes to its parent. The branch stays usable.
    pub fn merge(&self, id: BranchId) -> Result<Merged> {
        if id == MAIN {
            return Err(Error::MainBranch);
        }
        let child = self.branch(id)?;
        let parent_id = lock(&child, id)?.parent;
        let parent = self.branch(parent_id)?;
        // A parent always has the lower id, so this order can't deadlock.
        let mut parent = lock(&parent, parent_id)?;
        let mut child = lock(&child, id)?;

        let mut changes = Vec::new();
        let mut conflicts = Vec::new();
        for (key, value) in child.state.changes_since(&child.base)? {
            let current = parent.state.get(&key)?;
            if current == value {
                continue;
            }
            if current == child.base.get(&key)? {
                changes.push((key, value));
            } else {
                conflicts.push(key);
            }
        }
        if !conflicts.is_empty() {
            return Ok(Merged::Conflicts(conflicts));
        }
        let count = changes.len();
        let entry = Entry::Merge {
            child: id,
            parent: parent_id,
            changes,
        };
        let ticket = self.log.append(&entry)?;
        let Entry::Merge { changes, .. } = entry else {
            unreachable!()
        };
        parent.state.apply(changes);
        let new_base = child.state.clone();
        let unused = std::mem::replace(&mut child.base, new_base);
        self.flush_if_large(parent_id, &mut parent)?;
        drop((parent, child));
        self.log.wait(ticket)?;
        // As in `drop_branch`, files may go only once the log is synced.
        drop(unused);
        Ok(Merged::Done(count))
    }

    /// Branches made from this one keep working, but can't merge into it.
    pub fn drop_branch(&self, id: BranchId) -> Result<()> {
        if id == MAIN {
            return Err(Error::MainBranch);
        }
        let shared = self.branch(id)?;
        let mut branch = lock(&shared, id)?;
        let ticket = self.log.append(&Entry::Drop { id })?;
        branch.dropped = true;
        let unused = (
            std::mem::take(&mut branch.state),
            std::mem::take(&mut branch.base),
        );
        drop(branch);
        self.branches.write().unwrap().remove(&id);
        self.log.wait(ticket)?;
        // Deletes files that nothing else uses, so only once the log is synced.
        drop(unused);
        Ok(())
    }

    /// Rewrites everything in the branch into a single file.
    pub fn compact(&self, id: BranchId) -> Result<()> {
        let shared = self.branch(id)?;
        let mut branch = lock(&shared, id)?;
        let table = self.next_table.fetch_add(1, SeqCst);
        let live = branch
            .state
            .iter_from(&[])
            .filter(|record| !matches!(record, Ok((_, None))));
        let file = Table::write(&self.dir, table, live, self.delete_files.clone())?;
        let ticket = self.log.append(&Entry::Compact { id, table })?;
        let unused = std::mem::replace(&mut branch.state, compacted(file));
        drop(branch);
        self.log.wait(ticket)?;
        drop(unused);
        Ok(())
    }

    pub fn branch_count(&self) -> usize {
        self.branches.read().unwrap().len()
    }

    fn flush_if_large(&self, id: BranchId, branch: &mut Branch) -> Result<()> {
        if branch.state.recent.len() < self.options.flush_at {
            return Ok(());
        }
        let table = self.next_table.fetch_add(1, SeqCst);
        let records = branch.state.recent.iter();
        let file = Table::write(
            &self.dir,
            table,
            records.map(|(k, v)| Ok((k.clone(), v.clone()))),
            self.delete_files.clone(),
        )?;
        self.log.append(&Entry::Flush { id, table })?;
        branch.state = flushed(&branch.state, file);
        Ok(())
    }

    fn branch(&self, id: BranchId) -> Result<Arc<Mutex<Branch>>> {
        let branches = self.branches.read().unwrap();
        branches.get(&id).cloned().ok_or(Error::NoBranch(id))
    }

    /// Reads work on a copy of the state, so they never block writers for long.
    fn state(&self, id: BranchId) -> Result<State> {
        let shared = self.branch(id)?;
        let branch = lock(&shared, id)?;
        Ok(branch.state.clone())
    }
}

fn lock(branch: &Mutex<Branch>, id: BranchId) -> Result<MutexGuard<'_, Branch>> {
    let branch = branch.lock().unwrap();
    if branch.dropped {
        return Err(Error::NoBranch(id));
    }
    Ok(branch)
}

fn flushed(state: &State, file: Arc<Table>) -> State {
    let mut tables = state.tables.to_vec();
    tables.push(file);
    State {
        tables: Arc::new(tables),
        recent: OrdMap::new(),
    }
}

fn compacted(file: Arc<Table>) -> State {
    State {
        tables: Arc::new(vec![file]),
        recent: OrdMap::new(),
    }
}

/// Repeating the log from the start gives every branch the same state again,
/// and the same sharing between branches.
fn replay(
    dir: &Path,
    delete_files: &Arc<AtomicBool>,
    branches: &mut HashMap<BranchId, Branch>,
    entry: Entry,
) -> Result<()> {
    fn find(branches: &mut HashMap<BranchId, Branch>, id: BranchId) -> Result<&mut Branch> {
        branches
            .get_mut(&id)
            .ok_or_else(|| Error::Damaged(format!("the log uses a missing branch {id}")))
    }
    match entry {
        Entry::Create { id, parent } => {
            let state = find(branches, parent)?.state.clone();
            let branch = Branch {
                parent,
                base: state.clone(),
                state,
                dropped: false,
            };
            branches.insert(id, branch);
        }
        Entry::Write { id, changes } => find(branches, id)?.state.apply(changes),
        Entry::Merge {
            child,
            parent,
            changes,
        } => {
            find(branches, parent)?.state.apply(changes);
            let child = find(branches, child)?;
            child.base = child.state.clone();
        }
        Entry::Drop { id } => {
            branches.remove(&id);
        }
        Entry::Flush { id, table } => {
            let file = Table::open(dir, table, delete_files.clone())?;
            let branch = find(branches, id)?;
            branch.state = flushed(&branch.state, file);
        }
        Entry::Compact { id, table } => {
            let file = Table::open(dir, table, delete_files.clone())?;
            find(branches, id)?.state = compacted(file);
        }
    }
    Ok(())
}
