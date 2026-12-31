use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::ops::Bound;
use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc, oneshot};
use tracing::{error, info, warn};

use super::backup::{self, Checked};
use super::branches::{
    size, BranchData, BranchInfo, Branches, Change, Flushed, Memory, NewRecord, Recent, State,
};
use super::change_log::{changed_by, changed_keys, ChangeLog, Changed, ChangedKeys, Position};
use super::disk::{self as fs, File};
use super::folder::{CacheSizes, Folder};
use super::follow::{self, Feed, FeedSender, FeedStart, Held, SavedBatch, Saving};
use super::history::History;
use super::ids::{BranchId, FileId};
use super::index::{Condition, Matches};
use super::key::Key;
use super::merge::{preview, MergePlan};
use super::metrics::EngineMetrics;
use super::name::BranchName;
use super::page::{first_page, key_range, Page, PageLimit};
use super::prepared::{in_groups, Changes, NewRecords, Prepared, WriteLine};
use super::stored_index::{self, is_entry, Indexed, Stage, StoredIndex, MAX_INDEXES};
use super::table::Table;
use super::tables::{
    clear_unused_files, has_data_files, has_guard, is_stale, merge_files, open_unbranched,
    remove_temporary_files, temporary_name, write_guard, write_table, DataFile,
};
use super::update::{Edit, Expected, KeyVersion, Update, Updated, Version};
use super::vectors::{self, Definition, Hit, Mentions, Nearest, SetName, VectorSet};
use super::wal::{
    add_line, sync_parent_dir, BorrowedEntry, Contents, Entries, Entry, Wal, WrittenLog,
};
use crate::blocking::run_blocking;
use crate::datastore::{Record, Value};
use crate::error::DatastoreError;
use crate::Result;

/// The most commands that share one sync.
const MAX_BATCH: usize = 1024;
/// Writes wait for a data file once a branch has this many times the recent records at which
/// one is due, or once this many branches are due. Otherwise memory use could grow without end
/// when the disk can't keep up.
const MAX_OVERDUE: u64 = 3;
const MAX_DUE_BRANCHES: usize = 64;
/// How many records of an index are added or removed at once, and how much is read for that.
const INDEX_STEP: usize = 1000;
const INDEX_STEP_BYTES: usize = 4 * 1024 * 1024;
/// How many merges of data files go on at once.
const MAX_MERGES: usize = 3;
/// A merge is small if the free disk space is this many times the size of its files.
const SMALL_FOR_SPACE: u64 = 16;
/// After a failed merge, one that may not fit on the disk waits this many times as long as that took.
const MERGE_PAUSE: u32 = 10;
/// Without new files, a merge that keeps failing is tried again at least this often, or after 10
/// pauses if that is longer.
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60 * 60);
const SPACE_WARNING_EVERY: Duration = Duration::from_secs(60);
/// How many large merges of branches are prepared at once.
const MAX_PLANS: usize = 2;

#[derive(Debug, Clone)]
pub struct Options {
    /// A branch moves its recent records to a data file once it has added more than this. A vector
    /// counts as 10.
    pub max_recent_records: usize,
    /// The same for the main branch, unless another branch was made from it since. The lower it is,
    /// the more often the same records are merged, and so written to disk again.
    pub max_recent_in_main: usize,
    /// The same for the bytes written, because overwriting the same few keys adds none.
    pub max_recent_bytes: u64,
    /// Once the recent records of all branches take up more memory than this, some are moved to
    /// data files early. With twice as much, writes wait for that.
    pub max_recent_memory: u64,
    /// The log is rewritten, to hold only the current state, once it has grown by this much
    /// and by twice that state.
    pub max_log_growth: u64,
    /// Data files to keep open between reads. Others are opened again when needed. If the
    /// system allows few open files, a quarter of what it allows is used instead.
    pub max_open_files: usize,
    /// How much memory to use for vectors, so that searches need not read them again. Those that
    /// don't fit are read for each search.
    pub max_vector_bytes: usize,
    /// How much memory to use for blocks of data files, so that reads of the same keys, or of keys
    /// next to them, need not get them from disk again.
    pub max_block_bytes: usize,
    /// Merges of a branch with more changes than this, or more than 1 KiB for each of them, are
    /// prepared on another thread, so that they don't hold up other writes for long.
    pub max_quick_merge: usize,
    /// After a merge of data files has failed, large ones wait at least this long.
    pub min_merge_pause: Duration,
    /// Open a store with a damaged log anyway, without the changes in the damaged parts.
    pub recover: bool,
}

impl Options {
    fn cache_sizes(&self) -> CacheSizes {
        CacheSizes {
            vectors: self.max_vector_bytes,
            blocks: self.max_block_bytes,
        }
    }
}

impl Default for Options {
    fn default() -> Options {
        Options {
            max_recent_records: 1000,
            max_recent_in_main: 10_000,
            max_recent_bytes: 64 * 1024 * 1024,
            max_recent_memory: 256 * 1024 * 1024,
            max_log_growth: 4 * 1024 * 1024,
            max_open_files: 128,
            max_vector_bytes: 1024 * 1024 * 1024,
            max_block_bytes: 128 * 1024 * 1024,
            max_quick_merge: 1000,
            min_merge_pause: Duration::from_secs(10),
            recover: false,
        }
    }
}

/// A key-value store with branches. Its own `get`, `scan`, `put` and `delete` work on the
/// main branch, and `branch` gives access to any other.
#[derive(Clone)]
pub struct LsmEngine {
    writer: Arc<WriterHandle>,
    branches: Arc<RwLock<Branches>>,
    /// Of the recent records in all branches.
    memory: Memory,
    metrics: Arc<EngineMetrics>,
    change_log: Arc<ChangeLog>,
    folder: Folder,
    /// All changes come from another server.
    follows: bool,
    had_copies: bool,
}

/// One branch of the store, found by its name each time it is used.
#[derive(Clone)]
pub struct Branch {
    engine: LsmEngine,
    name: BranchName,
}

/// A branch as it was at one moment, to read several keys that belong together.
pub struct Snapshot {
    data: Arc<BranchData>,
}

impl Snapshot {
    /// The live record for `key`, or `None` if the branch didn't have one. This can read files,
    /// so async code should call it on a thread for blocking work.
    pub fn get(&self, key: &str) -> Result<Option<Record>> {
        let record = self.data.state.get(key)?;
        Ok(record.filter(|record| !record.is_deleted()))
    }

    pub fn indexes(&self) -> &[StoredIndex] {
        self.data.state.indexes()
    }

    #[cfg(test)]
    pub(super) fn state(&self) -> &State {
        &self.data.state
    }

    /// Like `get`, or `None` if that has to read from disk, or the value has more than `max_len`
    /// bytes. So this takes hardly any time. Blocks of data files that only the operating system has
    /// in memory take a few microseconds each, so `copies` is how many of them may be used, and is
    /// counted down.
    pub fn get_quickly(
        &self,
        key: &str,
        max_len: usize,
        copies: &Cell<usize>,
    ) -> Option<Option<Record>> {
        let record = self.data.state.get_quickly(key, max_len, copies)?;
        Some(record.filter(|record| !record.is_deleted()))
    }

    /// Live records between the bounds, in key order, and where to go on. This reads files too.
    pub fn scan_page(
        &self,
        start: Bound<String>,
        end: Bound<String>,
        limit: PageLimit,
    ) -> Result<Page<Record>> {
        if is_empty(&start, &end) {
            return Ok(Page::EMPTY);
        }
        first_page(live_records(&self.data.state, start, end), limit)
    }

    /// Like `scan_page`, but only with the records that the condition holds for. Without a stored
    /// index, the first time can take as long as reading the whole range. Setting `stop` ends it.
    pub fn scan_matches(
        &self,
        start: Bound<String>,
        end: Bound<String>,
        condition: &Condition,
        limit: PageLimit,
        stop: &AtomicBool,
    ) -> Result<Page<Record>> {
        if is_empty(&start, &end) {
            return Ok(Page::EMPTY);
        }
        let state = &self.data.state;
        if let Some(index) = stored_index::find(state, condition, &start, &end) {
            let range = (start, end);
            let matches = stored_index::Matches::new(state, index, range, condition, stop);
            return first_page(matches, limit);
        }
        first_page(Matches::new(state, (start, end), condition, stop), limit)
    }

    /// `None` if there is no such set.
    pub fn vector_set(&self, name: SetName) -> Result<Option<VectorSet>> {
        let record = self.get(name.key().as_str())?;
        let Some(value) = record.and_then(|record| record.value) else {
            return Ok(None);
        };
        Ok(VectorSet::new(name, Definition::from_value(&value)?))
    }

    /// The vectors that are most similar to the one in the query, best first. This compares all
    /// vectors of the set and reads files too, so it can take long. Setting `stop` ends it.
    pub fn nearest(&self, set: &VectorSet, query: &Nearest, stop: &AtomicBool) -> Result<Vec<Hit>> {
        vectors::search(&self.data.state.sources(), set, query, stop)
    }

    /// The elements that fit the words in the query best, best first, without their attributes.
    /// Like `nearest`, this goes through the whole set.
    pub fn mentions(
        &self,
        set: &VectorSet,
        query: &Mentions,
        stop: &AtomicBool,
    ) -> Result<Vec<Hit>> {
        vectors::search_words(&self.data.state.sources(), set, query, stop)
    }

    /// How many vectors are in the set. This also goes through all of them.
    pub fn count_vectors(&self, set: &VectorSet, stop: &AtomicBool) -> Result<u64> {
        vectors::count(&self.data.state.sources(), set, stop)
    }
}

/// What a merge does with a key that both branches changed, to different values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnConflict {
    /// Merge nothing, and report all such keys.
    Fail,
    UseBranch,
    UseParent,
}

/// How to merge or refresh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeOptions {
    pub on_conflict: OnConflict,
    /// Combines values that are JSON objects. Then only fields that both branches changed to
    /// different values are a conflict, and `on_conflict` is about those.
    pub by_field: bool,
    /// Does nothing if the parent has values that the branch didn't start from, no matter which
    /// keys they are for.
    pub if_current: bool,
    /// Which value to use for single keys, if the parent still holds what is expected there. If
    /// not, the key is a conflict. The value is used as it is, also with `by_field`. The rest of
    /// the options is for all other keys.
    pub resolved: BTreeMap<String, (Expected, Side)>,
}

impl From<OnConflict> for MergeOptions {
    fn from(on_conflict: OnConflict) -> MergeOptions {
        MergeOptions {
            on_conflict,
            by_field: false,
            if_current: false,
            resolved: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Branch,
    Parent,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Merged {
    /// How many keys changed in the parent, or how many changes the branch still has after
    /// a refresh.
    Done(usize),
    /// Nothing was merged, because of these keys.
    Conflicts(Vec<Conflict>),
    /// Nothing was merged, because of `MergeOptions::if_current`.
    Outdated,
}

/// What a merge or a refresh would do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Preview {
    /// What would change, in the parent or, by a refresh, in the branch.
    Changes(Page<Change>),
    /// Nothing, because of these keys and maybe others, `total` in all.
    Conflicts { first: Vec<Conflict>, total: usize },
    /// Nothing, because of `MergeOptions::if_current`.
    Outdated,
}

/// The values of a key that both branches changed. `None` means that the key doesn't exist.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    pub key: String,
    /// When the branch was made or last merged.
    pub base: Option<Value>,
    pub branch: Option<Value>,
    pub parent: Option<Value>,
    /// The version of the value in the parent.
    pub version: Option<Version>,
}

/// Stops the writer thread when the last engine is dropped, and waits for it. Else it
/// could still be changing files while the same directory is opened again.
struct WriterHandle {
    commands: mpsc::UnboundedSender<Command>,
    thread: Option<JoinHandle<()>>,
    stop: Arc<AtomicBool>,
    /// Held so that a second process can't open the same folder.
    _lock: Option<File>,
}

impl Drop for WriterHandle {
    fn drop(&mut self) {
        self.stop.store(true, SeqCst);
        let _ = self.commands.send(Command::Stop);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

type Answer<T> = oneshot::Sender<Result<T>>;

enum Command {
    Update {
        branch: BranchName,
        update: Prepared,
        answer: Answer<Updated>,
    },
    Create {
        name: BranchName,
        parent: BranchName,
        expires_at: Option<u64>,
        answer: Answer<()>,
    },
    Expire {
        name: BranchName,
        at: Option<u64>,
        answer: Answer<()>,
    },
    Merge(MergeRequest),
    /// A step in the life of an index.
    Index(Box<dyn FnOnce(&mut Batch) + Send>),
    /// What merging this branch changes has been worked out, or could not be.
    Planned(BranchId, Result<MergePlan>),
    Drop {
        name: BranchName,
        answer: Answer<()>,
    },
    /// Drops the branch if it has expired at this time, and answers whether it had.
    DropExpired {
        name: BranchName,
        now: u64,
        answer: Answer<bool>,
    },
    /// Sends all changes from here on, after what is answered.
    Feed {
        max_queued: u64,
        answer: Answer<FeedStart>,
    },
    /// The next batch of the store that this one follows.
    Apply {
        batch: SavedBatch,
        entries: Vec<Entry>,
        saving: Saving,
    },
    /// The state of the store that this one follows, which is not a few batches ahead but any.
    Reset(Box<Branches>, u64, Answer<()>),
    /// Lists which keys change from here on.
    ListChanges(Answer<()>),
    /// A merge of data files has ended.
    Compacted {
        branch: BranchId,
        inputs: Vec<FileId>,
        output: Result<Option<DataFile>>,
    },
    /// This data file has been written, or could not be.
    Flushed(FileId),
    /// The new log is ready to replace the old one, or could not be written.
    Rewritten,
    /// The pause of large merges may be over.
    RetryMerges,
    Stop,
    /// Answers once no data file or log is being written and no merge of data files is running or due.
    #[cfg(test)]
    Settle(oneshot::Sender<()>),
}

impl LsmEngine {
    pub fn open(path: impl Into<PathBuf>) -> Result<LsmEngine> {
        LsmEngine::open_with(path, Options::default())
    }

    /// If this was the copy of another store, it is a store of its own from here on.
    pub fn open_with(path: impl Into<PathBuf>, options: Options) -> Result<LsmEngine> {
        LsmEngine::open_as(path.into(), options, false)
    }

    /// For `Follower`, which also needs the folder.
    pub(super) fn open_follower(path: &Path, options: Options) -> Result<(LsmEngine, Folder)> {
        let engine = LsmEngine::open_as(path.to_path_buf(), options, true)?;
        let folder = engine.folder.clone();
        Ok((engine, folder))
    }

    fn open_as(path: PathBuf, options: Options, follows: bool) -> Result<LsmEngine> {
        let dir = path.join("sst");
        fs::create_dir_all(&dir)?;
        sync_parent_dir(&dir)?;
        let lock = File::create(dir.join("LOCK"))?;
        lock.try_lock().map_err(std::io::Error::from)?;
        remove_temporary_files(&dir)?;

        // Takes the lock above first, because this can repair the log, and another engine may
        // still be appending to it.
        let log = path.join("wal.log");
        let mut history = History::read(&path)?;
        if follows && !history.as_ref().is_some_and(|history| history.follows) {
            if history.is_some() || log.exists() || has_data_files(&dir)? {
                return Err(DatastoreError::OwnData);
            }
            // Before the log, so that this start can be tried again if it is interrupted.
            let new = History {
                name: None,
                follows: true,
                earlier: Vec::new(),
            };
            new.save(&path)?;
            history = Some(new);
        }
        let folder = Folder::new(&dir, options.max_open_files, options.cache_sizes());
        let load = |contents: Contents, entries: Entries| {
            if !contents.without_branches {
                let branches = Branches::load(&folder, entries, contents.damaged)?;
                branches.open_files()?;
                return Ok(branches);
            }
            if has_guard(&dir) {
                return Err(DatastoreError::Corrupt(format!(
                    "{} is lost or empty, and only it says which files belong to which branch",
                    log.display()
                )));
            }
            let mut branches = Branches::new(&folder);
            branches.adopt(open_unbranched(&folder)?)?;
            for entry in entries {
                branches.apply(entry?)?;
            }
            Ok(branches)
        };
        let replay = |contents: Contents, entries: Entries| {
            // First, because a store that can't be read is left as it is.
            let branches = load(contents, entries)?;
            if let (Some(batch), Some(known), false) = (contents.dropped, &history, follows) {
                // Before it is dropped, else nobody would know about it after a crash.
                let new = known.clone().after_loss(batch)?;
                new.save(&path)?;
                history = Some(new);
            }
            if contents.damaged {
                // Its copies may still have the changes that are missing here, so they must not
                // take over what is left.
                History::forget(&path)?;
            }
            Ok(branches)
        };
        let (mut wal, contents, mut branches) =
            Wal::open(&log, options.recover && !follows, replay)?;
        if !contents.without_branches {
            let highest = clear_unused_files(&dir, |id| branches.uses_file(id), contents.damaged)?;
            if let Some(highest) = highest {
                branches.next_file = branches.next_file.max(highest.next());
            }
        }
        if contents.must_replace {
            wal.replace(branches.save(u64::MAX)?)?;
        }
        if !has_guard(&dir) {
            write_guard(&dir)?;
        }
        info!("Opened {} branches", branches.ids().count());
        branches.take_unused();
        if contents.damaged {
            history = None;
        }
        if history.as_ref().is_some_and(|history| history.follows) && !follows {
            info!("{} is not a copy of another store any more", path.display());
            History::forget(&path)?;
            history = None;
        }
        LsmEngine::start(folder, wal, branches, options, Some(lock), history)
    }

    fn start(
        folder: Folder,
        wal: Wal,
        branches: Branches,
        options: Options,
        lock: Option<File>,
        history: Option<History>,
    ) -> Result<LsmEngine> {
        let (commands, queue) = mpsc::unbounded_channel();
        let stop = Arc::new(AtomicBool::new(false));
        let shared = Arc::new(RwLock::new(branches.clone()));
        let memory = branches.memory().clone();
        let metrics = Arc::new(EngineMetrics::default());
        metrics.log_changed(&wal);
        let follows = history.as_ref().is_some_and(|history| history.follows);
        let had_copies = history.is_some() && !follows;
        let engine_folder = folder.clone();
        let change_log = Arc::new(ChangeLog::new()?);
        let writer = Writer {
            metrics: metrics.clone(),
            change_log: change_log.clone(),
            lists_changes: false,
            folder,
            wal,
            check_for_merges: branches.ids().collect(),
            not_worth_merging: HashSet::new(),
            branches,
            shared: shared.clone(),
            options,
            saved_len: 0,
            due: BTreeSet::new(),
            flushing: None,
            has_new_child: false,
            rewriting: None,
            flush_pause: 0,
            flushed_base: None,
            not_worth_flushing: None,
            to_flush: VecDeque::new(),
            merging: Vec::new(),
            waits_for_merge: BTreeSet::new(),
            large_merges_paused_until: None,
            merge_pause: Duration::ZERO,
            failed_merges: 0,
            retry_merges_at: None,
            lacked_space: None,
            planning: Vec::new(),
            waiting: VecDeque::new(),
            commands: commands.clone(),
            stop: stop.clone(),
            follows,
            history,
            feeds: Vec::new(),
            #[cfg(test)]
            settling: Vec::new(),
        };
        let thread = thread::Builder::new()
            .name("wal-writer".to_string())
            .spawn(move || writer.run(queue))?;
        Ok(LsmEngine {
            writer: Arc::new(WriterHandle {
                commands,
                thread: Some(thread),
                stop,
                _lock: lock,
            }),
            branches: shared,
            memory,
            metrics,
            change_log,
            folder: engine_folder,
            follows,
            had_copies,
        })
    }

    /// The branch with this name. If there is none, using it returns an error.
    pub fn branch(&self, name: BranchName) -> Branch {
        Branch {
            engine: self.clone(),
            name,
        }
    }

    pub fn main(&self) -> Branch {
        self.branch(BranchName::main())
    }

    /// All branches, in the order of their names.
    pub fn branches(&self) -> Vec<BranchInfo> {
        let branches = self.branches.read().unwrap().clone();
        branches.list()
    }

    /// The names of up to `limit` branches that have expired at this time.
    pub(crate) fn expired(&self, now: u64, limit: usize) -> Vec<BranchName> {
        let branches = self.branches.read().unwrap();
        let expired = branches.expired(now).take(limit);
        expired.map(|branch| branch.name.clone()).collect()
    }

    /// Everything that a `Follower` with these files needs to become a copy of this store and to
    /// stay one. Changes that it has not taken yet are kept in memory, up to about `max_queued`
    /// bytes. If there are more, the feed ends.
    pub async fn feed(&self, held: Held, max_queued: u64) -> Result<Feed> {
        let feed = |answer| Command::Feed { max_queued, answer };
        Feed::new(self.send(feed).await?, held)
    }

    pub(super) fn state(&self) -> Branches {
        self.branches.read().unwrap().clone()
    }

    /// The number that the next batch of changes gets.
    pub(super) fn next_batch(&self) -> u64 {
        self.metrics.next_batch()
    }

    /// Makes this the state of the store, before the batch with this number. Waits for it, so not
    /// for async code.
    pub(super) fn replace_state(&self, state: Branches, next_batch: u64) -> Result<()> {
        self.send_blocking(|answer| Command::Reset(Box::new(state), next_batch, answer))
    }

    /// Saves the next batch of the store that this one follows, together with others if they come
    /// faster than they can be saved. Doesn't wait, but tells `saving` how it went.
    pub(super) fn apply_batch(&self, batch: SavedBatch, entries: Vec<Entry>, saving: Saving) {
        // If the writer has stopped, dropping the command tells it.
        let _ = self.writer.commands.send(Command::Apply {
            batch,
            entries,
            saving,
        });
    }

    fn send_blocking<T>(&self, command: impl FnOnce(Answer<T>) -> Command) -> Result<T> {
        let stopped = || DatastoreError::WriteFailed("the log writer has stopped".to_string());
        let (answer, result) = oneshot::channel();
        let sent = self.writer.commands.send(command(answer));
        sent.map_err(|_| stopped())?;
        result.blocking_recv().map_err(|_| stopped())?
    }

    /// Copies the store as it is now, with all branches, to the new folder `to`. Reads and
    /// writes go on meanwhile. The copy can be opened like any store.
    pub async fn backup(&self, to: impl Into<PathBuf>) -> Result<Checked> {
        let (engine, to) = (self.clone(), to.into());
        tokio::task::spawn_blocking(move || {
            let cancelled = AtomicBool::new(false);
            let (checked, _) = engine.backup_blocking(&to, None, &cancelled)?;
            Ok(checked)
        })
        .await?
    }

    /// Like `backup`, but on this thread. Data files that the backup `before` has too are shared
    /// with it, if the file system can do that. Also returns how many bytes are new. Once
    /// `cancelled` is set, it stops after the current file and removes what there is of the copy.
    pub fn backup_blocking(
        &self,
        to: &Path,
        before: Option<&Path>,
        cancelled: &AtomicBool,
    ) -> Result<(Checked, u64)> {
        let branches = self.branches.read().unwrap().clone();
        backup::write(&branches, to, before, cancelled)
    }

    /// Whether another store followed this one before it was opened.
    pub fn had_copies(&self) -> bool {
        self.had_copies
    }

    /// Whether this is a copy that another server makes all changes to.
    pub fn is_copy(&self) -> bool {
        self.follows
    }

    /// Whether changes can be saved. If not, only opening the store again can help.
    pub fn is_writable(&self) -> bool {
        // The writer thread closes its queue when it ends, even if it panics.
        !self.writer.commands.is_closed() && !self.metrics.log_failed()
    }

    /// Numbers about the store, for Prometheus.
    pub fn metrics(&self) -> Vec<prometheus::proto::MetricFamily> {
        let branches = self.branches.read().unwrap().clone();
        let files = &self.folder.open_files;
        (self.metrics).collect(&branches, &files.parts, &files.blocks, self.is_writable())
    }

    /// The live record for `key`, or `None` if it was never written or has been deleted.
    pub async fn get(&self, key: String) -> Result<Option<Record>> {
        self.main().get(key).await
    }

    /// Up to `limit` live records between the bounds, in key order.
    pub async fn scan(
        &self,
        start: Bound<String>,
        end: Bound<String>,
        limit: usize,
    ) -> Result<Vec<Record>> {
        self.main().scan(start, end, limit).await
    }

    /// Stores `value`, replacing whatever `key` holds. Returns `Ok` once it is synced to
    /// disk. After an error the write may or may not be there following a restart.
    pub async fn put(&self, key: Key, value: Value) -> Result<()> {
        self.main().put(key, value).await
    }

    /// Deletes `key`, and returns once that is synced to disk. Returns false, and writes
    /// nothing, if there was no live record. Errors are the same as for `put`.
    pub async fn delete(&self, key: String) -> Result<bool> {
        self.main().delete(key).await
    }

    async fn send<T>(&self, command: impl FnOnce(Answer<T>) -> Command) -> Result<T> {
        match self.follows {
            true => Err(DatastoreError::Follower),
            false => self.send_anyway(command).await,
        }
    }

    /// Also for a store that follows another one, so only for what changes no data.
    async fn send_anyway<T>(&self, command: impl FnOnce(Answer<T>) -> Command) -> Result<T> {
        let stopped = || DatastoreError::WriteFailed("the log writer has stopped".to_string());
        let (answer, result) = oneshot::channel();
        self.writer
            .commands
            .send(command(answer))
            .map_err(|_| stopped())?;
        result.await.map_err(|_| stopped())?
    }

    /// An engine whose log cannot be written, to test how failures are reported.
    #[cfg(test)]
    pub(crate) fn with_unwritable_log(path: &std::path::Path) -> LsmEngine {
        let wal_path = path.join("wal.log");
        fs::write(&wal_path, "").unwrap();
        let wal = Wal::from_file(&wal_path, File::open(&wal_path).unwrap(), 0).unwrap();
        let dir = path.join("sst");
        let options = Options::default();
        let folder = Folder::new(&dir, options.max_open_files, options.cache_sizes());
        let branches = Branches::new(&folder);
        LsmEngine::start(folder, wal, branches, options, None, None).unwrap()
    }

    #[cfg(test)]
    pub(super) async fn settle(&self) {
        let (answer, settled) = oneshot::channel();
        assert!(self.writer.commands.send(Command::Settle(answer)).is_ok());
        settled.await.unwrap();
    }
}

impl Branch {
    pub fn name(&self) -> &BranchName {
        &self.name
    }

    /// The branch at this moment. Later writes don't affect it.
    fn data(&self) -> Result<Arc<BranchData>> {
        self.engine
            .branches
            .read()
            .unwrap()
            .find(&self.name)
            .cloned()
    }

    /// The live record for `key`, or `None` if the branch doesn't have one.
    pub async fn get(&self, key: String) -> Result<Option<Record>> {
        let snapshot = self.snapshot()?;
        tokio::task::spawn_blocking(move || snapshot.get(&key)).await?
    }

    #[cfg(test)]
    pub(super) fn change_log(&self) -> &ChangeLog {
        &self.engine.change_log
    }

    /// A position to pass to `changed_since`. Whoever reads the branch after getting it, and then
    /// asks what has changed since, misses nothing.
    pub async fn position(&self) -> Result<Position> {
        let log = &self.engine.change_log;
        self.data()?;
        loop {
            if let Some(position) = log.now() {
                return Ok(position);
            }
            self.engine.send_anyway(Command::ListChanges).await?;
        }
    }

    /// Keys with this prefix that changed in the branch after the position, in the order of their
    /// changes. If there are none, it waits for one, but not for longer than `wait`. Fails with
    /// `OldPosition` if it can't tell, because the server only remembers the latest changes, or
    /// because the branch was made or refreshed since.
    pub async fn changed_since(
        &self,
        position: &Position,
        prefix: &str,
        limit: PageLimit,
        wait: Duration,
    ) -> Result<ChangedKeys> {
        let branch = self.data()?.id;
        let log = &self.engine.change_log;
        let changed = log.changed_since(branch, position, prefix, limit, wait);
        let changed = changed.await;
        // It may have been dropped in the meantime.
        self.data()?;
        changed
    }

    /// The branch as it is now. Later writes don't show up in it.
    pub fn snapshot(&self) -> Result<Snapshot> {
        Ok(Snapshot { data: self.data()? })
    }

    /// Up to `limit` live records between the bounds, in key order.
    pub async fn scan(
        &self,
        start: Bound<String>,
        end: Bound<String>,
        limit: usize,
    ) -> Result<Vec<Record>> {
        let data = self.data()?;
        tokio::task::spawn_blocking(move || {
            live_records(&data.state, start, end).take(limit).collect()
        })
        .await?
    }

    /// Like `scan`, but also limits the size, and says where to go on.
    pub async fn scan_page(
        &self,
        start: Bound<String>,
        end: Bound<String>,
        limit: PageLimit,
    ) -> Result<Page<Record>> {
        let snapshot = self.snapshot()?;
        tokio::task::spawn_blocking(move || snapshot.scan_page(start, end, limit)).await?
    }

    /// See `LsmEngine::put`.
    pub async fn put(&self, key: Key, value: Value) -> Result<()> {
        self.write(Edit::Set(key, value)).await.map(|_| ())
    }

    /// See `LsmEngine::delete`.
    pub async fn delete(&self, key: String) -> Result<bool> {
        self.write(Edit::Delete(key)).await
    }

    /// Whether anything changed: deleting does nothing if the key holds no live value.
    async fn write(&self, change: Edit) -> Result<bool> {
        let updated = self.update(Update::single(change, None)).await?;
        Ok(matches!(updated, Updated::Done { written: 1.., .. }))
    }

    /// Makes all changes of the update or, if one of its conditions doesn't hold, none. No
    /// read sees only some of them, and a crash never leaves only some. Nothing else can
    /// change the branch between checking the conditions and making the changes. Errors are
    /// the same as for `LsmEngine::put`.
    pub async fn update(&self, update: Update) -> Result<Updated> {
        let branch = self.name.clone();
        let update = Prepared::new(update, &self.engine.memory)?;
        self.engine
            .send(|answer| Command::Update {
                branch,
                update,
                answer,
            })
            .await
    }

    /// Makes a new branch that starts out equal to this one.
    pub async fn create_branch(&self, name: BranchName) -> Result<Branch> {
        self.create_branch_until(name, None).await
    }

    /// The same, but the new branch expires at this time, in seconds since 1970.
    pub async fn create_branch_until(
        &self,
        name: BranchName,
        expires_at: Option<u64>,
    ) -> Result<Branch> {
        let parent = self.name.clone();
        let created = self.engine.branch(name.clone());
        self.engine
            .send(|answer| Command::Create {
                name,
                parent,
                expires_at,
                answer,
            })
            .await?;
        Ok(created)
    }

    /// Lets the branch expire at this time, in seconds since 1970, or never. The engine doesn't
    /// drop expired branches by itself, see `AccessControl::drop_expired_branches`.
    pub async fn expire(&self, at: Option<u64>) -> Result<()> {
        let name = self.name.clone();
        self.engine
            .send(|answer| Command::Expire { name, at, answer })
            .await
    }

    /// Drops the branch if it has expired at this time, and returns whether it had. If there
    /// is no such branch, it hadn't.
    pub async fn drop_if_expired(&self, now: u64) -> Result<bool> {
        let name = self.name.clone();
        self.engine
            .send(|answer| Command::DropExpired { name, now, answer })
            .await
    }

    /// Up to `limit` keys that this branch changed since it was made or last merged.
    pub async fn changes(&self, start: Bound<String>, limit: usize) -> Result<Vec<Change>> {
        let data = self.data()?;
        tokio::task::spawn_blocking(move || {
            let changes = data.state.changes_since(&data.base, start)?;
            changes.take(limit).collect()
        })
        .await?
    }

    /// Like `changes`, but also limits the size, and says where to go on.
    pub async fn changes_page(
        &self,
        start: Bound<String>,
        limit: PageLimit,
    ) -> Result<Page<Change>> {
        let data = self.data()?;
        run_blocking(move |stop| {
            let changes = data.state.changes_until(&data.base, start, stop)?;
            first_page(changes, limit)
        })
        .await?
    }

    /// Makes this branch's changes in the branch it was made from, all at once. Changes made
    /// there in the meantime are kept, and don't show up in this branch. This branch stays
    /// usable, and the next merge only looks at what it changes from here on.
    pub async fn merge(&self, options: impl Into<MergeOptions>) -> Result<Merged> {
        self.combine(options.into(), false).await
    }

    /// Takes in everything that has changed in the branch that this one was made from, all at
    /// once, as if this branch had been made just now and then changed in the same way. Its own
    /// changes stay, and `Merged::Done` has their number. Nothing changes in the other branch.
    pub async fn refresh(&self, options: impl Into<MergeOptions>) -> Result<Merged> {
        self.combine(options.into(), true).await
    }

    /// What `merge` would change in the parent right now, from the key `start` on.
    pub async fn preview_merge(
        &self,
        options: impl Into<MergeOptions>,
        start: String,
        limit: PageLimit,
    ) -> Result<Preview> {
        self.preview(options.into(), false, start, limit).await
    }

    /// What `refresh` would change in this branch right now, from the key `start` on.
    pub async fn preview_refresh(
        &self,
        options: impl Into<MergeOptions>,
        start: String,
        limit: PageLimit,
    ) -> Result<Preview> {
        self.preview(options.into(), true, start, limit).await
    }

    async fn preview(
        &self,
        options: MergeOptions,
        refresh: bool,
        start: String,
        limit: PageLimit,
    ) -> Result<Preview> {
        let (branch, parent) = {
            let branches = self.engine.branches.read().unwrap();
            let id = branches.find(&self.name)?.id;
            to_merge(&branches, id, &self.name)?
        };
        run_blocking(move |stop| {
            let (state, base) = (&branch.state, &branch.base);
            let parent = &parent.state;
            preview(state, base, parent, &options, refresh, &start, limit, stop)
        })
        .await?
    }

    async fn combine(&self, options: MergeOptions, refresh: bool) -> Result<Merged> {
        let name = self.name.clone();
        self.engine
            .send(|answer| {
                Command::Merge(MergeRequest {
                    name,
                    options: Arc::new(options),
                    refresh,
                    answer,
                })
            })
            .await
    }

    /// The indexes of this branch.
    pub fn indexes(&self) -> Result<Vec<StoredIndex>> {
        Ok(self.data()?.state.indexes().to_vec())
    }

    /// Makes an index, which every write to the branch keeps up to date from here on, and which
    /// branches that are made from this one start with. Returns once all values are in it, or
    /// `false` if there is such an index already. If this is interrupted, the index can't be used
    /// until this is called again.
    pub async fn create_index(&self, of: Indexed) -> Result<bool> {
        let work = self.begin_create_index(of).await?;
        self.finish_index(work).await
    }

    /// Returns once the index and all its records are gone, or `false` if there was none.
    pub async fn drop_index(&self, of: Indexed) -> Result<bool> {
        let work = self.begin_drop_index(of).await?;
        self.finish_index(work).await
    }

    async fn finish_index(&self, mut work: Option<IndexWork>) -> Result<bool> {
        let has_begun = work.is_some();
        while let Some(left) = work {
            work = self.continue_index(left).await?;
        }
        Ok(has_begun)
    }

    /// The first step of `create_index`. The caller has to do what is left.
    pub async fn begin_create_index(&self, of: Indexed) -> Result<Option<IndexWork>> {
        let exists = self.indexes()?;
        let stage = exists.iter().find(|i| i.of == of).map(|i| i.stage);
        if let Some(Stage::Dropping(_)) = stage {
            if let Some(mut work) = self.begin_drop_index(of.clone()).await? {
                work.then_create = true;
                return Ok(Some(work));
            }
        }
        let run = rand::random();
        let (name, wanted) = (self.name.clone(), of.clone());
        let begun = self
            .index_step(move |batch| {
                let branch = batch.branches.find(&name)?.clone();
                let mut indexes = branch.state.indexes().to_vec();
                let is_full = indexes.len() >= MAX_INDEXES;
                match indexes.iter_mut().find(|index| index.of == wanted) {
                    Some(index) => match index.stage {
                        Stage::Ready => return Ok((None, None)),
                        Stage::Dropping(_) => return Err(DatastoreError::IndexChanged),
                        Stage::Building(_) => index.stage = Stage::Building(run),
                    },
                    None if is_full => return Err(DatastoreError::TooManyIndexes),
                    None => {
                        let free = (0..).find(|id| indexes.iter().all(|index| index.id != *id));
                        indexes.push(StoredIndex {
                            id: free.expect("there are few"),
                            of: wanted,
                            stage: Stage::Building(run),
                        });
                    }
                }
                let branch = branch.id;
                Ok((Some(branch), Some(Entry::Indexes { branch, indexes })))
            })
            .await?;
        let Some(branch) = begun else {
            return Ok(None);
        };
        // Has all values from before that step. Later ones are in the index already.
        let data = self.data()?;
        let mut found = data.state.indexes().iter();
        let index = found.find(|index| index.stage == Stage::Building(run));
        let index = index.cloned().ok_or(DatastoreError::IndexChanged)?;
        let (start, end) = key_range(Some(of.prefix().to_string()), None, None);
        Ok(Some(IndexWork {
            branch,
            data,
            index,
            start,
            end,
            then_create: false,
        }))
    }

    /// The first step of `drop_index`. The caller has to do what is left.
    pub async fn begin_drop_index(&self, of: Indexed) -> Result<Option<IndexWork>> {
        let (name, unwanted) = (self.name.clone(), of.clone());
        let stage = Stage::Dropping(rand::random());
        let begun = self
            .index_step(move |batch| {
                let branch = batch.branches.find(&name)?.clone();
                let mut indexes = branch.state.indexes().to_vec();
                let Some(index) = indexes.iter_mut().find(|index| index.of == unwanted) else {
                    return Ok((None, None));
                };
                index.stage = stage;
                let (branch, index) = (branch.id, index.clone());
                Ok((
                    Some((branch, index)),
                    Some(Entry::Indexes { branch, indexes }),
                ))
            })
            .await?;
        let Some((branch, index)) = begun else {
            return Ok(None);
        };
        // Nothing adds to it any more, so this snapshot has all that is left.
        let data = self.data()?;
        if !data.state.indexes().contains(&index) {
            return Err(DatastoreError::IndexChanged);
        }
        let (start, end) = key_range(Some(index.records()), None, None);
        Ok(Some(IndexWork {
            branch,
            data,
            index,
            start,
            end,
            then_create: false,
        }))
    }

    /// Does the next step, and returns what is left after it.
    pub async fn continue_index(&self, work: IndexWork) -> Result<Option<IndexWork>> {
        let (branch, stage) = (work.branch, work.index.stage);
        let page = move || -> Result<_> {
            let (state, start, end) = (&work.data.state, work.start.clone(), work.end.clone());
            if matches!(stage, Stage::Building(_)) {
                let (entries, next) = index_page(state, &work.index, start, end)?;
                return Ok((work, entries, next.map(Bound::Included)));
            }
            let live = live_records(state, start, end).take(INDEX_STEP);
            let entries = live.map(|record| Ok(record?.key));
            let entries = entries.collect::<Result<Vec<String>>>()?;
            let is_full = entries.len() == INDEX_STEP;
            let next = entries.last().filter(|_| is_full).cloned();
            Ok((work, entries, next.map(Bound::Excluded)))
        };
        let (work, entries, next) = tokio::task::spawn_blocking(page).await??;
        let last = next.is_none();
        self.index_step(move |batch| match stage {
            Stage::Building(_) => add_to_index(batch, branch, stage, entries, last),
            _ => remove_from_index(batch, branch, stage, entries, last),
        })
        .await?;
        match next {
            Some(start) => Ok(Some(IndexWork { start, ..work })),
            None if work.then_create => self.begin_create_index(work.index.of).await,
            None => Ok(None),
        }
    }

    /// Lets the writer do something with an index, between other changes.
    async fn index_step<T: Send + 'static>(
        &self,
        step: impl FnOnce(&mut Batch) -> Outcome<T> + Send + 'static,
    ) -> Result<T> {
        self.engine
            .send(|answer| {
                Command::Index(Box::new(move |batch| {
                    let outcome = step(batch);
                    batch.answer(answer, outcome);
                }))
            })
            .await
    }

    /// Deletes this branch and its unmerged changes. Branches made from it keep working, but
    /// can't be merged any more.
    pub async fn drop_branch(&self) -> Result<()> {
        let name = self.name.clone();
        self.engine
            .send(|answer| Command::Drop { name, answer })
            .await
    }
}

/// What is left to do to make or drop an index. If nobody does it, `create_index` and `drop_index`
/// can start again.
pub struct IndexWork {
    branch: BranchId,
    /// As the branch was when this began.
    data: Arc<BranchData>,
    index: StoredIndex,
    /// The keys to look at: those of values if it is being built, or else those of its records.
    start: Bound<String>,
    end: Bound<String>,
    /// Whether to make the same index once it is gone.
    then_create: bool,
}

/// Looking for such a range in memory would panic.
fn is_empty(start: &Bound<String>, end: &Bound<String>) -> bool {
    matches!((start, end), (Bound::Included(start), Bound::Excluded(end)) if end <= start)
}

fn live_records(
    state: &State,
    start: Bound<String>,
    end: Bound<String>,
) -> impl Iterator<Item = Result<Record>> + '_ {
    state
        .scan(start, end)
        .filter(|record| !matches!(record, Ok(record) if record.is_deleted()))
}

/// Sends an answer, given the reason if the log could not be written.
type Confirm = Box<dyn FnOnce(Option<&str>)>;

/// Changes that take effect together, once the log has them.
struct MergeRequest {
    name: BranchName,
    options: Arc<MergeOptions>,
    /// Changes the branch instead of its parent, see `Branch::refresh`.
    refresh: bool,
    answer: Answer<Merged>,
}

struct Batch {
    branches: Branches,
    lines: Vec<u8>,
    confirms: Vec<Confirm>,
    /// Branches that got new records.
    written: Vec<BranchId>,
    /// Branches of merges that are being planned.
    watched: BTreeSet<BranchId>,
    /// Keys written in those.
    touched: Vec<(BranchId, String)>,
    /// Branches that started again from their parent.
    refreshed: Vec<BranchId>,
    /// Parents of branches that let go of files. Only these branches may have kept them apart.
    released: Vec<BranchId>,
    /// Data files that the lines name for the first time.
    new_files: Vec<Arc<DataFile>>,
    /// How many batches of the store that this one follows are in it.
    joined: u64,
    /// Which keys change, if anybody wants to know.
    changed: Option<Vec<(BranchId, Changed)>>,
}

impl Batch {
    /// The branch lets go of the files in these states. If the parent has the same ones, they
    /// didn't keep any of its files apart.
    fn note_released(&mut self, branch: &BranchData, states: &[&State]) {
        let parent = self.branches.by_id(branch.parent);
        if parent.is_some_and(|parent| {
            states
                .iter()
                .any(|state| !state.shares_files(&parent.state))
        }) {
            self.released.push(branch.parent);
        }
    }

    /// Announces a new file, before the entry that puts it in a branch is added.
    fn add_file(&mut self, file: Arc<DataFile>) {
        self.branches.add_file(file.clone());
        self.new_files.push(file);
    }

    /// Adds a batch of the store that this one follows, or nothing of it.
    fn add_batch(&mut self, saved: SavedBatch, entries: Vec<Entry>) -> Result<()> {
        let mut branches = self.branches.clone();
        for file in &saved.files {
            branches.add_file(file.clone());
        }
        let mut changed = Vec::new();
        for entry in entries {
            if self.changed.is_some() {
                changed.extend(changed_by(&entry, &branches));
            }
            branches.apply(entry)?;
        }
        self.branches = branches;
        if let Some(all) = &mut self.changed {
            all.append(&mut changed);
        }
        self.lines.extend(saved.lines);
        self.joined += 1;
        Ok(())
    }

    fn add(&mut self, entry: Entry) -> Result<()> {
        self.note_touched(&entry);
        if let Some(changed) = &mut self.changed {
            changed.extend(changed_by(&entry, &self.branches));
        }
        add_line(&mut self.lines, &entry)?;
        self.branches.apply(entry)
    }

    /// Adds a write to a branch that is in the lines already.
    fn note_write(&mut self, branch: BranchId, records: Vec<NewRecord>) -> Result<()> {
        self.note_records(branch, records.iter().map(|record| &**record));
        if let Some(changed) = &mut self.changed {
            let keys = changed_keys(records.iter().map(|record| &**record));
            changed.push((branch, keys));
        }
        self.written.push(branch);
        self.branches.write(branch, records)
    }

    /// Puts a data file with the recent records of the branch into it, except for the `newer` ones.
    fn add_flush(&mut self, branch: BranchId, file: DataFile, newer: Recent) -> Result<()> {
        let entry = BorrowedEntry::FlushOlder {
            branch,
            file: file.id,
            newer: newer.values().map(|record| record.key.as_str()).collect(),
        };
        add_line(&mut self.lines, &entry)?;
        let id = file.id;
        self.add_file(Arc::new(file));
        self.branches.flush_older(branch, id, newer)
    }

    fn note_touched(&mut self, entry: &Entry) {
        let (branch, records) = match entry {
            Entry::Write { branch, records } => (Some(*branch), records),
            Entry::Merge { branch, records } => {
                let merged = self.branches.by_id(*branch);
                (merged.map(|branch| branch.parent), records)
            }
            _ => return,
        };
        if let Some(branch) = branch {
            self.note_records(branch, records.iter());
        }
    }

    fn note_records<'a>(&mut self, branch: BranchId, records: impl Iterator<Item = &'a Record>) {
        if self.watched.contains(&branch) {
            let records = records.filter(|record| !is_entry(&record.key));
            let keys = records.map(|record| (branch, record.key.clone()));
            self.touched.extend(keys);
        }
    }

    /// Adds the change, if there is one, and answers once the batch is saved. That goes for errors
    /// too, because an earlier change in the batch can be the reason.
    fn answer<T: 'static>(&mut self, answer: Answer<T>, outcome: Result<(T, Option<Entry>)>) {
        let added = outcome.and_then(|(value, entry)| {
            entry.map_or(Ok(()), |entry| self.add(entry))?;
            Ok(value)
        });
        self.confirms.push(Box::new(move |failure| {
            // The caller may have gone away, which is fine: the change is saved.
            let _ = answer.send(match failure {
                None => added,
                Some(reason) => Err(DatastoreError::WriteFailed(reason.to_string())),
            });
        }));
    }
}

/// Makes all changes, on one thread, so they need no further ordering. Commands that arrive
/// while a sync is running are picked up together and share the next one.
struct Writer {
    metrics: Arc<EngineMetrics>,
    change_log: Arc<ChangeLog>,
    lists_changes: bool,
    folder: Folder,
    wal: Wal,
    branches: Branches,
    /// What reads see. Always a state that is safe on disk.
    shared: Arc<RwLock<Branches>>,
    options: Options,
    /// How long the log was when it was last rewritten.
    saved_len: u64,
    /// Branches with enough recent records for a data file.
    due: BTreeSet<BranchId>,
    flushing: Option<Flushing>,
    /// Whether a branch was made from main since its records were last written to a file.
    has_new_child: bool,
    rewriting: Option<Rewriting>,
    /// How many more writes to wait for until a failed flush is tried again.
    flush_pause: usize,
    flushed_base: Option<FlushedBase>,
    /// With this much memory in use, there was nothing worth writing to a file.
    not_worth_flushing: Option<u64>,
    /// What to write to files next if that is needed to free memory.
    to_flush: VecDeque<(BranchId, Flushed)>,
    /// The merges of data files that are going on. No file is in two of them.
    merging: Vec<Merging>,
    /// Branches with nothing to merge as long as those go on.
    waits_for_merge: BTreeSet<BranchId>,
    /// Set after a merge failed. Until then, only those that surely fit on the disk are started.
    large_merges_paused_until: Option<Instant>,
    /// How long that pause was from its start.
    merge_pause: Duration,
    /// How many merges failed since there was a new data file.
    failed_merges: u32,
    /// When the next `RetryMerges` comes.
    retry_merges_at: Option<Instant>,
    /// When the log last said that the disk has no room for a merge.
    lacked_space: Option<Instant>,
    /// Large merges of branches, and those that wait for their turn.
    planning: Vec<Planning>,
    waiting: VecDeque<Queued>,
    /// Branches whose list of files may have become too long.
    check_for_merges: BTreeSet<BranchId>,
    /// Runs of files that were not worth merging. The answer stays the same, and samples of
    /// large files take long.
    not_worth_merging: HashSet<Vec<FileId>>,
    commands: mpsc::UnboundedSender<Command>,
    stop: Arc<AtomicBool>,
    /// All changes come from another server, data files included.
    follows: bool,
    history: Option<History>,
    /// The servers that follow this one.
    feeds: Vec<FeedSender>,
    #[cfg(test)]
    settling: Vec<oneshot::Sender<()>>,
}

/// Data files that are being merged into one, on a thread of their own.
struct Merging {
    inputs: Vec<FileId>,
    /// How large the inputs are together.
    size: u64,
    /// What is written until the new file is complete.
    output: PathBuf,
    started: Instant,
    thread: JoinHandle<()>,
}

/// A data file that is being written, on a thread of its own because it can take long.
struct Flushing {
    branch: BranchId,
    file: FileId,
    what: Flushed,
    /// The branch, or what it started with, when this started. The file gets the recent records.
    state: State,
    /// The branch has started again from its parent since, so the file isn't part of it.
    is_obsolete: bool,
    /// For what branches started with: the file has only what comes on top of this one.
    after: Option<FlushedBase>,
    thread: JoinHandle<Result<Table>>,
}

/// What a branch started with, which is in data files now. Branches made shortly after it
/// started with nearly the same, so their files need only the difference.
#[derive(Clone)]
struct FlushedBase {
    branch: BranchId,
    /// As it was before, without its files, because these can't be deleted while this lists them.
    state: State,
    file: FileId,
    /// Bytes in the files since the last one with all records.
    differences: u64,
}

struct Queued {
    branch: BranchId,
    parent: BranchId,
    request: MergeRequest,
}

impl Queued {
    /// Whether one of the two has to wait for the other, because that changes what it starts
    /// from in other ways than by writing to single keys.
    fn clashes(&self, branch: BranchId, parent: BranchId, refresh: bool) -> bool {
        self.branch == branch
            || (self.request.refresh && self.branch == parent)
            || (refresh && self.parent == branch)
    }
}

/// A merge of a branch with many changes. They are compared with the parent on a thread of
/// their own, while both branches can still be written to.
struct Planning {
    merge: Queued,
    /// Keys written in either branch since this started.
    touched: Vec<(BranchId, String)>,
    thread: JoinHandle<()>,
}

/// A shorter log that is being written.
struct Rewriting {
    started: Instant,
    /// Returns how long the saved state is, too.
    thread: JoinHandle<Result<WrittenLog>>,
}

/// How long after a failure to try merges again if there are no new files. The same merge most
/// likely fails again then, after it has written a lot, so this doubles with each failure.
fn retry_delay(pause: Duration, failed: u32) -> Duration {
    let doubled = pause.saturating_mul(1 << failed.saturating_sub(1).min(20));
    doubled.min(MAX_RETRY_DELAY.max(pause * 10))
}

impl Writer {
    fn run(mut self, mut queue: mpsc::UnboundedReceiver<Command>) {
        self.start_merge();
        self.start_flush();
        // Else the log of a server that is stopped before its first write would only ever grow.
        self.start_rewrite();
        while !self.stop.load(SeqCst) {
            let Some(first) = queue.blocking_recv() else {
                break;
            };
            let mut batch = vec![first];
            while batch.len() < MAX_BATCH {
                match queue.try_recv() {
                    Ok(command) => batch.push(command),
                    Err(_) => break,
                }
            }
            self.run_batch(batch);
        }
        for merging in self.merging.drain(..) {
            let _ = merging.thread.join();
        }
        if let Some(flushing) = self.flushing.take() {
            // The records are in the log too, so the next start just clears the file.
            let _ = flushing.thread.join();
        }
        if let Some(rewriting) = self.rewriting.take() {
            let _ = rewriting.thread.join();
        }
        for planning in self.planning.drain(..) {
            let _ = planning.thread.join();
        }
    }

    fn run_batch(&mut self, commands: Vec<Command>) {
        let mut batch = self.new_batch();
        let mut flushed = None;
        let mut rewritten = false;
        let mut feeds = Vec::new();
        let mut reset = None;
        let mut listed = Vec::new();
        for command in commands {
            match command {
                Command::Flushed(file) => flushed = Some(file),
                Command::Rewritten => rewritten = true,
                Command::Feed { max_queued, answer } => feeds.push((max_queued, answer)),
                Command::Reset(state, next, answer) => reset = Some((state, next, answer)),
                Command::ListChanges(answer) => listed.push(answer),
                command => self.run_command(command, &mut batch),
            }
        }
        for planning in &mut self.planning {
            let branches = [planning.merge.branch, planning.merge.parent];
            let touched = batch.touched.iter();
            let touched = touched.filter(|(branch, _)| branches.contains(branch));
            planning.touched.extend(touched.cloned());
        }
        let written = std::mem::take(&mut batch.written);
        let refreshed = std::mem::take(&mut batch.refreshed);
        let released = std::mem::take(&mut batch.released);
        let committed = self.commit(batch).is_ok();
        if committed {
            self.note_due(written);
            self.check_for_merges.extend(released);
            if let Some(flushing) = &mut self.flushing {
                flushing.is_obsolete |= refreshed.contains(&flushing.branch);
            }
        }
        if let Some((state, next_batch, answer)) = reset {
            let _ = answer.send(self.reset(*state, next_batch));
        }
        // After the changes of this batch, which are not listed.
        for answer in listed {
            self.lists_changes = true;
            self.change_log.turn_on();
            let _ = answer.send(Ok(()));
        }
        for (max_queued, answer) in feeds {
            let _ = answer.send(self.start_feed(max_queued));
        }
        // It may be done already, if writes had to wait for it.
        if self.flushing.as_ref().map(|flushing| flushing.file) == flushed {
            self.finish_flush();
        }
        self.start_flush();
        while self.must_wait() {
            self.finish_flush();
            self.start_flush();
        }
        // Only once, else a write could wait for the files of many branches.
        if self.branches.memory.used() > self.options.max_recent_memory * 2 {
            self.finish_flush();
            self.start_flush();
        }
        if committed {
            self.start_merge();
        }
        if rewritten {
            self.finish_rewrite();
        }
        self.start_rewrite();
        self.start_plans();
        self.metrics.log_changed(&self.wal);
        #[cfg(test)]
        if self.merging.is_empty()
            && self.flushing.is_none()
            && self.rewriting.is_none()
            && self.planning.is_empty()
        {
            for settled in self.settling.drain(..) {
                let _ = settled.send(());
            }
        }
    }

    /// What is committed from here on goes to the feed, too.
    fn start_feed(&mut self, max_queued: u64) -> Result<FeedStart> {
        let history = match &self.history {
            Some(history) => history.clone(),
            None => {
                let new = History::random()?;
                new.save(self.folder.path.parent().unwrap_or(Path::new(".")))?;
                self.history.insert(new).clone()
            }
        };
        let (sender, receiver) = FeedSender::new(max_queued);
        self.feeds.push(sender);
        Ok(FeedStart {
            history,
            state: self.branches.clone(),
            next_batch: self.wal.next_batch(),
            receiver,
        })
    }

    /// Takes over another state of the store that this one follows.
    fn reset(&mut self, state: Branches, next_batch: u64) -> Result<()> {
        // Else its log, with the state from before, would replace the one written here.
        self.finish_rewrite();
        self.wal
            .replace_before(next_batch, state.save(next_batch.max(1))?)?;
        self.saved_len = self.wal.len();
        self.metrics.log_changed(&self.wal);
        let old = std::mem::replace(&mut self.branches, state);
        *self.shared.write().unwrap() = self.branches.clone();
        self.change_log.forget_all();
        follow::delete_unused(&old, &self.branches);
        Ok(())
    }

    fn new_batch(&self) -> Batch {
        Batch {
            branches: self.branches.clone(),
            lines: Vec::new(),
            confirms: Vec::new(),
            written: Vec::new(),
            watched: self
                .planning
                .iter()
                .flat_map(|planning| [planning.merge.branch, planning.merge.parent])
                .collect(),
            touched: Vec::new(),
            refreshed: Vec::new(),
            released: Vec::new(),
            new_files: Vec::new(),
            joined: 0,
            changed: self.lists_changes.then(Vec::new),
        }
    }

    /// Later commands in a batch see the changes of the earlier ones.
    fn run_command(&mut self, command: Command, batch: &mut Batch) {
        match command {
            Command::Update {
                branch,
                update,
                answer,
            } => {
                let outcome = apply_update(batch, &branch, update);
                batch.answer(answer, outcome.map(|updated| (updated, None)));
            }
            Command::Create {
                name,
                parent,
                expires_at,
                answer,
            } => {
                let outcome = create(batch, name, &parent, expires_at);
                if outcome.is_ok() && parent == BranchName::main() {
                    self.has_new_child = true;
                    // Checks whether it is due.
                    batch.written.push(BranchId::MAIN);
                }
                batch.answer(answer, outcome);
            }
            Command::Expire { name, at, answer } => {
                let outcome = match batch.branches.find(&name) {
                    Ok(branch) if branch.id == BranchId::MAIN => Err(DatastoreError::MainBranch),
                    Ok(branch) => {
                        let branch = branch.id;
                        Ok(((), Some(Entry::Expire { branch, at })))
                    }
                    Err(e) => Err(e),
                };
                batch.answer(answer, outcome);
            }
            Command::Index(step) => step(batch),
            Command::Merge(request) => {
                // From here on by number, because the branch could be deleted and another one
                // made with its name while this waits.
                let found = batch.branches.find(&request.name).cloned();
                match found {
                    Ok(branch) if self.must_plan(batch, &branch, &request) => {
                        self.waiting.push_back(Queued {
                            branch: branch.id,
                            parent: branch.parent,
                            request,
                        });
                    }
                    Ok(branch) => {
                        let outcome = merge(batch, branch.id, &request);
                        batch.answer(request.answer, outcome);
                    }
                    Err(e) => batch.answer(request.answer, Err(e)),
                }
            }
            Command::Planned(branch, plan) => {
                let planned = self.planning.iter().position(|p| p.merge.branch == branch);
                if let Some(i) = planned {
                    let planning = self.planning.remove(i);
                    let request = planning.merge.request;
                    let _ = planning.thread.join();
                    let outcome = plan.and_then(|plan| {
                        finish_plan(batch, plan, &request, branch, planning.touched)
                    });
                    batch.answer(request.answer, outcome);
                }
            }
            Command::Drop { name, answer } => {
                let outcome = match batch.branches.find(&name).cloned() {
                    Ok(branch) if branch.id == BranchId::MAIN => Err(DatastoreError::MainBranch),
                    Ok(branch) => Ok(((), Some(drop_branch(batch, &branch)))),
                    Err(e) => Err(e),
                };
                batch.answer(answer, outcome);
            }
            Command::DropExpired { name, now, answer } => {
                let found = batch.branches.find(&name).ok().cloned();
                let expired = found.filter(|branch| branch.expires_at.is_some_and(|at| at <= now));
                let outcome = match expired {
                    Some(branch) => (true, Some(drop_branch(batch, &branch))),
                    None => (false, None),
                };
                batch.answer(answer, Ok(outcome));
            }
            Command::Compacted {
                branch,
                inputs,
                output,
            } => {
                let at = self.merging.iter().position(|m| m.inputs == inputs);
                let merging = at.map(|at| self.merging.remove(at));
                // Not after a failure, or the same merge would start again right away.
                if output.is_ok() {
                    self.check_for_merges.append(&mut self.waits_for_merge);
                }
                match output {
                    // The branches may have been deleted in the meantime.
                    Ok(Some(file)) if !batch.branches.has_run(&inputs) => file.delete(),
                    Ok(Some(file)) => {
                        let with = file.id;
                        batch.add_file(Arc::new(file));
                        let entry = Entry::Replace {
                            files: inputs,
                            with,
                        };
                        if let Err(e) = batch.add(entry) {
                            error!("Could not use a merged data file: {}", e);
                        }
                        self.metrics.merges.inc();
                        self.failed_merges = 0;
                        self.check_for_merges.insert(branch);
                    }
                    Ok(None) => {
                        let branches = &batch.branches;
                        self.not_worth_merging
                            .retain(|files| files.iter().all(|file| branches.has_file(*file)));
                        self.not_worth_merging.insert(inputs);
                    }
                    // The inputs are untouched, so reads still work. The next flush tries again.
                    // If it was only for lack of space, also without one, as there may be more.
                    Err(e) => {
                        self.metrics.data_file_failures.inc();
                        warn!("Could not merge data files: {}", e);
                        let took = merging.map_or(Duration::ZERO, |m| m.started.elapsed());
                        self.pause_large_merges(took);
                        if matches!(&e, DatastoreError::IO(e) if e.kind() == std::io::ErrorKind::StorageFull)
                        {
                            self.waits_for_merge.insert(branch);
                            self.plan_retry();
                        }
                    }
                }
            }
            Command::RetryMerges => {
                // Not if it was planned before an earlier one.
                if self.retry_merges_at.is_some_and(|at| at <= Instant::now()) {
                    self.retry_merges_at = None;
                    self.check_for_merges.append(&mut self.waits_for_merge);
                }
            }
            Command::Apply {
                batch: saved,
                entries,
                saving,
            } => {
                // Also after one that could not be added, because then this one can't either.
                let expected = self.wal.next_batch() + batch.joined;
                let added = if saved.number == expected {
                    batch.add_batch(saved, entries)
                } else {
                    let reason = format!("changes are missing before batch {}", saved.number);
                    Err(DatastoreError::Corrupt(reason))
                };
                batch.confirms.push(Box::new(move |failure| {
                    saving.ended(match failure {
                        None => added,
                        Some(reason) => Err(DatastoreError::WriteFailed(reason.to_string())),
                    });
                }));
            }
            Command::Flushed(_)
            | Command::Rewritten
            | Command::Feed { .. }
            | Command::Reset(..)
            | Command::ListChanges(_)
            | Command::Stop => {}
            #[cfg(test)]
            Command::Settle(answer) => self.settling.push(answer),
        }
    }

    /// Logs the batch, then shows it to reads and confirms it.
    fn commit(&mut self, mut batch: Batch) -> Result<()> {
        // Also if there is nothing to log, once the log has failed. What failed can be there
        // after a restart, so even "there was nothing to delete" could turn out wrong.
        if !batch.lines.is_empty() || self.wal.failed() {
            let started = Instant::now();
            let appended = self.wal.append_joined(batch.joined.max(1), &batch.lines);
            // Before the answers, so that a client that sees a failure can see it here too.
            self.metrics.log_changed(&self.wal);
            if let Err(e) = appended {
                self.metrics.log_write_failures.inc();
                error!("Could not log {} changes: {}", batch.confirms.len(), e);
                // New data files stay where they are. The log may mention them after all, and
                // if not, the next start clears them.
                let reason = e.to_string();
                for confirm in batch.confirms {
                    confirm(Some(&reason));
                }
                return Err(e);
            }
            self.metrics.log_write_seconds.observe(elapsed(started));
            let unused = batch.branches.take_unused();
            self.branches = batch.branches;
            let old = std::mem::replace(&mut *self.shared.write().unwrap(), self.branches.clone());
            drop(old);
            // After reads can see them, so that nobody who hears of a change misses it.
            if let Some(changed) = batch.changed.filter(|changed| !changed.is_empty()) {
                self.change_log.add(changed);
            }
            if !self.feeds.is_empty() {
                let saved = Arc::new(SavedBatch {
                    number: self.wal.next_batch() - 1,
                    lines: batch.lines,
                    files: batch.new_files,
                    at: Instant::now(),
                });
                self.feeds.retain(|feed| feed.send(&saved));
            }
            // The log no longer mentions these, and it is synced.
            for file in unused {
                file.delete();
            }
        }
        for confirm in batch.confirms {
            confirm(None);
        }
        Ok(())
    }

    /// Whether a merge would hold up writes for long, or has to wait for one that is on its way,
    /// because that changes what the branch is compared with.
    fn must_plan(&self, batch: &Batch, branch: &BranchData, request: &MergeRequest) -> bool {
        let max = self.options.max_quick_merge;
        let parent = || batch.branches.by_id(branch.parent);
        let planned = self.planning.iter().map(|planning| &planning.merge);
        planned
            .chain(&self.waiting)
            .any(|other| other.clashes(branch.id, branch.parent, request.refresh))
            || branch.state.is_far_from(&branch.base, max)
            || (request.options.if_current
                && parent().is_some_and(|parent| parent.state.is_far_from(&branch.base, max)))
    }

    /// The first merge that doesn't have to wait for another one.
    fn next_waiting(&self) -> Option<usize> {
        self.waiting.iter().enumerate().position(|(i, next)| {
            let planned = self.planning.iter().map(|planning| &planning.merge);
            !planned
                .chain(self.waiting.iter().take(i))
                .any(|other| other.clashes(next.branch, next.parent, next.request.refresh))
        })
    }

    /// Starts to work out what large merges change. Changes go on meanwhile.
    fn start_plans(&mut self) {
        while self.planning.len() < MAX_PLANS {
            let Some(merge) = self.next_waiting().and_then(|i| self.waiting.remove(i)) else {
                return;
            };
            let (id, request) = (merge.branch, &merge.request);
            let (branch, parent) = match to_merge(&self.branches, id, &request.name) {
                Ok(found) => found,
                Err(e) => {
                    drop(merge.request.answer.send(Err(e)));
                    continue;
                }
            };
            let (options, stop) = (request.options.clone(), self.stop.clone());
            let commands = self.commands.clone();
            let thread = thread::Builder::new()
                .name("plan-merge".to_string())
                .spawn(move || {
                    // An answer is needed in any case, or later merges would wait forever.
                    let plan = panic::catch_unwind(AssertUnwindSafe(|| {
                        let (state, base) = (&branch.state, &branch.base);
                        MergePlan::new(state, base, &parent.state, options, &stop)
                    }));
                    // The writer waits for this thread, so nothing slow may come after the answer.
                    drop((branch, parent));
                    let _ = commands.send(Command::Planned(id, joined(plan)));
                });
            match thread {
                Ok(thread) => self.planning.push(Planning {
                    merge,
                    touched: Vec::new(),
                    thread,
                }),
                Err(e) => drop(merge.request.answer.send(Err(e.into()))),
            }
        }
    }

    fn note_due(&mut self, written: Vec<BranchId>) {
        self.flush_pause = self.flush_pause.saturating_sub(written.len());
        for id in written {
            if self.is_due(id, 1) {
                self.due.insert(id);
            }
        }
    }

    /// The main branch is mostly the one that grows for long, so its records are worth more memory
    /// until they are written to a file. There can be thousands of others.
    fn max_records(&self, id: BranchId) -> usize {
        match id {
            BranchId::MAIN => self.options.max_recent_in_main,
            _ => self.options.max_recent_records,
        }
    }

    /// Whether the branch has `times` as many recent records as it takes for a data file.
    fn is_due(&self, id: BranchId, times: u64) -> bool {
        let mut max_records = self.max_records(id) * times as usize;
        // Its children start with its recent records, and would keep them in memory and write them
        // again. So those are better in a file soon, but no write has to wait for that.
        if id == BranchId::MAIN && self.has_new_child && times == 1 {
            max_records = self.options.max_recent_records;
        }
        let max_bytes = self.options.max_recent_bytes * times;
        self.branches
            .by_id(id)
            .is_some_and(|branch| branch.state.is_full(max_records, max_bytes))
    }

    /// Whether a branch got too many records since its data file was started. How many the file
    /// takes doesn't matter, else all writes would wait after each large merge.
    fn has_outgrown(&self, flushing: &Flushing) -> bool {
        let max_records = self.max_records(flushing.branch) * MAX_OVERDUE as usize;
        let max_bytes = self.options.max_recent_bytes * MAX_OVERDUE;
        self.branches.by_id(flushing.branch).is_some_and(|branch| {
            let started = &flushing.state;
            branch.state.has_grown(started, max_records, max_bytes)
        })
    }

    fn must_wait(&self) -> bool {
        let Some(flushing) = &self.flushing else {
            return false;
        };
        let is_state = flushing.what == Flushed::State;
        self.due.len() > MAX_DUE_BRANCHES
            || (is_state && self.has_outgrown(flushing))
            || self
                .due
                .iter()
                .any(|id| !(is_state && *id == flushing.branch) && self.is_due(*id, MAX_OVERDUE))
    }

    /// The next branch with enough recent records for a data file, or else what frees memory if
    /// there is too little left.
    fn next_flush(&mut self) -> Option<(BranchId, Flushed)> {
        while let Some(id) = self.due.pop_first() {
            if self.is_due(id, 1) {
                return Some((id, Flushed::State));
            }
        }
        let max = self.options.max_recent_memory;
        let used = self.branches.memory.used();
        if used <= max {
            self.not_worth_flushing = None;
            return None;
        }
        // Readers may hold the memory. Writing ever smaller files wouldn't free it.
        let min_own = (max / 65536).max(1);
        while let Some((id, what)) = self.to_flush.pop_front() {
            if !self.branches.is_worth_flushing(id, what, min_own) {
                continue;
            }
            if what == Flushed::State && self.branches.has_base_in_memory(id) {
                self.to_flush.push_front((id, what));
                return Some((id, Flushed::Base));
            }
            return Some((id, what));
        }
        // Looking for more goes through all branches, so not on every write.
        if let Some(before) = &mut self.not_worth_flushing {
            *before = used.min(*before);
            if used - *before < max / 64 {
                return None;
            }
        }
        self.to_flush = self.branches.find_flushes(min_own);
        if self.to_flush.is_empty() {
            self.not_worth_flushing = Some(used);
            self.flushed_base = None;
            return None;
        }
        self.not_worth_flushing = None;
        self.next_flush()
    }

    /// What the file for `state` can build on, so that it doesn't need all records again.
    fn flush_after(&self, state: &State) -> Option<FlushedBase> {
        let mut after = self.flushed_base.clone()?;
        // Else it was deleted, merged or refreshed.
        if self.branches.base_flush(after.branch) != Some(after.file) {
            return None;
        }
        let bytes = |records: Vec<&Record>| records.into_iter().map(size).sum::<u64>();
        after.differences += bytes(state.records_after(&after.state)?);
        (after.differences <= bytes(state.recent_records())).then_some(after)
    }

    /// Starts writing recent records of a branch to a data file, if that is due and no other
    /// file is being written. Changes go on meanwhile.
    fn start_flush(&mut self) {
        while !self.follows && self.flushing.is_none() && self.flush_pause == 0 {
            let Some((id, what)) = self.next_flush() else {
                return;
            };
            let Some(state) = self.branches.by_id(id).map(|branch| match what {
                Flushed::State => branch.state.clone(),
                Flushed::Base => branch.base.clone(),
            }) else {
                continue;
            };
            let file = self.new_file_id();
            let after = match what {
                Flushed::State => None,
                Flushed::Base => self.flush_after(&state),
            };
            let (folder, commands) = (self.folder.clone(), self.commands.clone());
            let (records, earlier) = (state.clone(), after.clone());
            let thread = thread::Builder::new()
                .name("flush".to_string())
                .spawn(move || {
                    let on_top = earlier.and_then(|after| records.records_after(&after.state));
                    let on_top = on_top.unwrap_or_else(|| records.recent_records());
                    let table = write_table(&folder, file, on_top);
                    let _ = commands.send(Command::Flushed(file));
                    table
                });
            match thread {
                Ok(thread) => {
                    self.flushing = Some(Flushing {
                        branch: id,
                        file,
                        what,
                        state,
                        is_obsolete: false,
                        after,
                        thread,
                    })
                }
                Err(e) => self.flush_failed(id, e.into()),
            }
        }
    }

    /// Waits for the data file that is being written, and puts it into its branch.
    fn finish_flush(&mut self) {
        let Some(flushing) = self.flushing.take() else {
            return;
        };
        let id = flushing.branch;
        let table = joined(flushing.thread.join());
        let file = match table {
            Ok(table) => DataFile::from(table),
            Err(e) => return self.flush_failed(id, e),
        };
        if flushing.what == Flushed::Base {
            return self.finish_base(file, id, flushing.state, flushing.after);
        }
        if flushing.is_obsolete {
            file.delete();
            if self.is_due(id, 1) {
                self.due.insert(id);
            }
            return;
        }
        let mut batch = self.new_batch();
        let Some(branch) = batch.branches.by_id(id) else {
            // Deleted in the meantime.
            return file.delete();
        };
        let newer = branch.state.written_since(&flushing.state);
        let added = batch.add_flush(id, file, newer);
        if let Err(e) = added.and_then(|_| self.commit(batch)) {
            return self.flush_failed(id, e);
        }
        self.check_for_merges.insert(id);
        self.failed_merges = 0;
        self.has_new_child &= id != BranchId::MAIN;
        if self.is_due(id, 1) {
            self.due.insert(id);
        }
    }

    fn finish_base(
        &mut self,
        file: DataFile,
        id: BranchId,
        state: State,
        after: Option<FlushedBase>,
    ) {
        let branches = self.branches.based_on(&state);
        let after_is_gone = after
            .as_ref()
            .is_some_and(|after| self.branches.base_flush(after.branch) != Some(after.file));
        if branches.is_empty() || after_is_gone {
            // Merged, refreshed or deleted in the meantime.
            return file.delete();
        }
        let mut batch = self.new_batch();
        let entry = Entry::FlushBase {
            branches: branches.clone(),
            after: after.as_ref().map(|after| after.branch),
            file: file.id,
        };
        let flushed = FlushedBase {
            branch: branches[0],
            state: state.without_files(),
            file: file.id,
            differences: after.map_or(0, |after| after.differences),
        };
        batch.add_file(Arc::new(file));
        if let Err(e) = batch.add(entry).and_then(|_| self.commit(batch)) {
            return self.flush_failed(id, e);
        }
        self.flushed_base = Some(flushed);
        self.check_for_merges.extend(branches);
        self.failed_merges = 0;
    }

    /// Nothing is lost, the records are still in the log. Waits for more writes before trying
    /// again, rather than failing on each one.
    fn flush_failed(&mut self, branch: BranchId, e: DatastoreError) {
        self.metrics.data_file_failures.inc();
        error!("Could not write a data file, will retry: {}", e);
        self.flush_pause = self.options.max_recent_records;
        self.due.insert(branch);
    }

    /// Numbers are never used again, not even after a failure.
    fn new_file_id(&mut self) -> FileId {
        let id = self.branches.next_file;
        self.branches.next_file = id.next();
        id
    }

    /// Whether the disk surely has room for one more merge besides those that are going on.
    fn has_space_for(&self, inputs: &[Arc<DataFile>]) -> bool {
        let Some(free) = fs::free_space(&self.folder.path) else {
            return true;
        };
        let size = inputs.iter().map(|file| file.table().size()).sum::<u64>();
        // Small merges also go on while a large one takes the last space. They end soon, and
        // without them the small files would pile up.
        if size <= free / SMALL_FOR_SPACE {
            return true;
        }
        let others = self.merging.iter().map(|merging| {
            let written = fs::metadata(&merging.output).map_or(0, |file| file.len());
            merging.size.saturating_sub(written)
        });
        // New data keeps arriving until the merge is done, the more the longer it takes.
        free >= size + size / 4 + others.sum::<u64>()
    }

    /// Starts merging data files if that is due, but only a few merges at once. A large one can take
    /// many minutes, and small files would pile up if they had to wait for it.
    fn start_merge(&mut self) {
        while !self.follows && self.merging.len() < MAX_MERGES && !self.stop.load(SeqCst) {
            let Some(branch) = self.check_for_merges.pop_first() else {
                return;
            };
            let taken: HashSet<FileId> = (self.merging.iter())
                .flat_map(|merging| merging.inputs.iter().copied())
                .collect();
            // It can work without enough space for all, because old values and deleted keys don't
            // take up space any more afterwards. That is the only way to free the space of those,
            // so it is worth a try, and stops in time. But not all the time.
            let is_paused = (self.large_merges_paused_until).is_some_and(|at| Instant::now() < at);
            let numbers = |inputs: &[Arc<DataFile>]| -> Vec<FileId> {
                inputs.iter().map(|file| file.id).collect()
            };
            let mut lacks_space_for = None;
            let picked = self.branches.pick_merge(branch, &taken, |inputs| {
                if self.not_worth_merging.contains(&numbers(inputs)) {
                    return false;
                }
                let has_space = !is_paused || self.has_space_for(inputs);
                if !has_space {
                    lacks_space_for = Some(inputs.len());
                }
                has_space
            });
            if let Some(files) = lacks_space_for {
                let last = self.lacked_space;
                if last.is_none_or(|last| last.elapsed() > SPACE_WARNING_EVERY) {
                    warn!(
                        "Not enough free disk space to merge {} data files. Reads and writes get \
                         slower until there is",
                        files
                    );
                    self.lacked_space = Some(Instant::now());
                }
                self.plan_retry();
            }
            let Some((inputs, newer)) = picked else {
                // The next new file of the branch leads here again, too.
                if !taken.is_empty() || lacks_space_for.is_some() {
                    self.waits_for_merge.insert(branch);
                }
                continue;
            };
            let numbers = numbers(&inputs);
            // Stays true, because branches only ever get files after those that they have.
            let drop_deleted = self.branches.is_oldest_run(&numbers);
            let id = self.new_file_id();
            let (folder, stop, commands) = (
                self.folder.clone(),
                self.stop.clone(),
                self.commands.clone(),
            );
            let output = self.folder.path.join(temporary_name(id));
            let size = inputs.iter().map(|file| file.table().size()).sum();
            let merged = numbers.clone();
            let thread = thread::Builder::new()
                .name("compaction".to_string())
                .spawn(move || {
                    let output = match newer.map(|at| is_stale(&inputs, at)).transpose() {
                        Ok(Some(false)) => Ok(None),
                        Ok(_) => merge_files(&folder, id, &inputs, drop_deleted, &stop),
                        Err(e) => Err(e),
                    };
                    let _ = commands.send(Command::Compacted {
                        branch,
                        inputs: merged,
                        output,
                    });
                });
            match thread {
                Ok(thread) => {
                    self.merging.push(Merging {
                        inputs: numbers,
                        size,
                        output,
                        started: Instant::now(),
                        thread,
                    });
                    // It may have more to merge.
                    self.check_for_merges.insert(branch);
                }
                Err(e) => warn!("Could not start merging data files: {}", e),
            }
        }
    }

    /// What failed after long shouldn't start again soon. Another one that fails quickly doesn't
    /// make that shorter.
    fn pause_large_merges(&mut self, took: Duration) {
        let pause = (took * MERGE_PAUSE).max(self.options.min_merge_pause);
        let until = Instant::now() + pause;
        if self.large_merges_paused_until.is_none_or(|at| at < until) {
            self.large_merges_paused_until = Some(until);
            self.merge_pause = pause;
        }
        self.failed_merges += 1;
    }

    /// Without this, a store that nobody writes to any more would never get to the merges that
    /// failed or were put off for lack of space.
    fn plan_retry(&mut self) {
        let Some(paused_until) = self.large_merges_paused_until else {
            return;
        };
        let delay = retry_delay(self.merge_pause, self.failed_merges);
        let at = paused_until + (delay - self.merge_pause);
        if self.retry_merges_at.is_some_and(|planned| planned <= at) {
            return;
        }
        // Weak, so that it doesn't matter if the store is closed before.
        let commands = self.commands.downgrade();
        let thread = thread::Builder::new()
            .name("merge-retry".to_string())
            .spawn(move || {
                thread::sleep(at.saturating_duration_since(Instant::now()));
                if let Some(commands) = commands.upgrade() {
                    let _ = commands.send(Command::RetryMerges);
                }
            });
        match thread {
            Ok(_) => self.retry_merges_at = Some(at),
            Err(e) => warn!("Could not plan to merge data files later: {}", e),
        }
    }

    /// Starts replacing a long log with one that holds only the current state. Changes go on
    /// meanwhile and are logged in both.
    fn start_rewrite(&mut self) {
        let len = self.wal.len();
        let max = self.saved_len.saturating_mul(3) + self.options.max_log_growth;
        if self.rewriting.is_some() || len <= max {
            return;
        }
        let started = Instant::now();
        let (branches, commands) = (self.branches.clone(), self.commands.clone());
        let thread = self.wal.start_rewrite().and_then(|rewrite| {
            let thread = thread::Builder::new()
                .name("log-rewrite".to_string())
                .spawn(move || {
                    let state = branches.save(rewrite.max_batches());
                    // It would keep records in memory that the branches don't have any more.
                    drop(branches);
                    let written = state.and_then(|state| rewrite.run(state));
                    let _ = commands.send(Command::Rewritten);
                    written
                })?;
            Ok(thread)
        });
        match thread {
            Ok(thread) => self.rewriting = Some(Rewriting { started, thread }),
            Err(e) => self.rewrite_failed(e),
        }
    }

    fn finish_rewrite(&mut self) {
        let Some(Rewriting { started, thread }) = self.rewriting.take() else {
            return;
        };
        let replaced = joined(thread.join()).and_then(|log| {
            let state_len = log.state_len();
            self.wal.finish_rewrite(log)?;
            Ok(state_len)
        });
        match replaced {
            Ok(state_len) => {
                self.metrics.log_rewrite_seconds.observe(elapsed(started));
                self.saved_len = state_len;
            }
            Err(e) => self.rewrite_failed(e),
        }
    }

    /// The old log is still complete, so this only waits until it is longer.
    fn rewrite_failed(&mut self, e: DatastoreError) {
        error!("Could not shorten the log, will retry: {}", e);
        self.metrics.log_write_failures.inc();
        self.saved_len = self.wal.len();
    }
}

/// The result of a thread, with a panic as an error.
fn joined<T>(result: thread::Result<Result<T>>) -> Result<T> {
    result.unwrap_or_else(|_| {
        Err(DatastoreError::WriteFailed(
            "a background thread panicked".to_string(),
        ))
    })
}

fn elapsed(since: Instant) -> f64 {
    since.elapsed().as_secs_f64()
}

type Outcome<T> = Result<(T, Option<Entry>)>;

fn apply_update(batch: &mut Batch, branch: &BranchName, mut update: Prepared) -> Result<Updated> {
    let branch = batch.branches.find(branch)?.clone();
    let mut refused = Vec::new();
    for (key, expected) in std::mem::take(&mut update.conditions) {
        let version = branch.state.get(&key)?.and_then(|r| r.version());
        if !expected.holds(version) {
            refused.push(KeyVersion { key, version });
        }
    }
    if !refused.is_empty() {
        // Not an error, because those are sent at once. This may depend on an earlier change
        // in the batch, so it has to wait until that is saved.
        return Ok(Updated::Refused(refused));
    }

    let mut records = Vec::new();
    let mut replaced = Vec::new();
    let mut line = WriteLine::new(branch.id, &mut batch.lines)?;
    let now = now();
    let has_indexes = !branch.state.indexes().is_empty();
    let is_after_files = !has_indexes && branch.state.files_end_before(now);
    let is_after_all = is_after_files && branch.state.recent_ends_before(now);
    // When a new record is from, or `None` if it changes nothing.
    let mut date = |key: &str, deletes: bool| -> Result<Option<u128>> {
        // A new value has to be newer than what is there, whatever that is. If all files are
        // older, there is no need to look for the key in them, which can take long in a large
        // store. The same goes for the recent records.
        let current = match deletes {
            false if is_after_all => None,
            false if is_after_files => branch.state.get_recent(key),
            _ => branch.state.get(key)?,
        };
        let timestamp = timestamp_after(now, current.as_ref(), deletes);
        if has_indexes && timestamp.is_some() {
            replaced.push(current);
        }
        Ok(timestamp)
    };
    let versions = match update.changes {
        Changes::Few(edits) => {
            let mut versions = Vec::with_capacity(edits.len());
            let mut written = Vec::with_capacity(edits.len());
            for edit in edits {
                let (key, value) = edit.into_parts();
                let Some(timestamp) = date(&key, value.is_none())? else {
                    versions.push(KeyVersion { key, version: None });
                    continue;
                };
                let record = Record {
                    key,
                    value,
                    timestamp,
                };
                versions.push(KeyVersion {
                    key: record.key.clone(),
                    version: record.version(),
                });
                line.add_record(&record)?;
                written.push(record);
            }
            for group in in_groups(written, batch.branches.memory()) {
                records.extend((0..group.len()).map(|i| group.take(i)));
            }
            versions
        }
        Changes::Many(NewRecords {
            groups,
            json,
            mut versions,
        }) => {
            records.reserve_exact(versions.len());
            let mut index = 0;
            for mut group in groups {
                for i in 0..group.len() {
                    let record = group.get(i);
                    if let Some(timestamp) = date(&record.key, record.is_deleted())? {
                        line.add(&json, index, timestamp)?;
                        group.set_timestamp(i, timestamp);
                        let version = &mut versions[index].version;
                        *version = version.map(|version| version.at(timestamp));
                    }
                    index += 1;
                }
                // Each that was written has a timestamp now, and no clock is at 0.
                let written = (0..group.len()).filter(|i| group.get(*i).timestamp > 0);
                records.extend(written.map(|i| group.take(i)));
            }
            versions
        }
    };
    let written = records.len();
    if written == 0 {
        return Ok(Updated::Done { versions, written });
    }
    let writes: Vec<_> = (replaced.into_iter())
        .zip(records.iter().map(|record| &**record))
        .collect();
    let in_indexes = stored_index::changes(&branch.state, &writes);
    let in_indexes = in_indexes.collect::<Result<Vec<_>>>()?;
    for record in in_indexes.into_iter().flatten() {
        // In the same line, so that a crash can't split the update.
        line.add_record(&record)?;
        records.push(NewRecord::new(record, batch.branches.memory()));
    }
    line.finish();
    batch.note_write(branch.id, records)?;
    Ok(Updated::Done { versions, written })
}

fn create(
    batch: &mut Batch,
    name: BranchName,
    parent: &BranchName,
    expires_at: Option<u64>,
) -> Outcome<()> {
    let parent = batch.branches.find(parent)?.id;
    if batch.branches.find(&name).is_ok() {
        return Err(DatastoreError::BranchExists(name.to_string()));
    }
    let id = batch.branches.next_branch;
    let create = Entry::Create { id, name, parent };
    if expires_at.is_none() {
        return Ok(((), Some(create)));
    }
    // Both are saved or neither, because they are in the same batch.
    batch.add(create)?;
    let expire = Entry::Expire {
        branch: id,
        at: expires_at,
    };
    Ok(((), Some(expire)))
}

fn drop_branch(batch: &mut Batch, branch: &BranchData) -> Entry {
    batch.note_released(branch, &[&branch.state, &branch.base]);
    Entry::Drop { branch: branch.id }
}

fn merge(batch: &mut Batch, id: BranchId, request: &MergeRequest) -> Outcome<Merged> {
    let (branch, parent) = to_merge(&batch.branches, id, &request.name)?;
    let plan = MergePlan::new(
        &branch.state,
        &branch.base,
        &parent.state,
        request.options.clone(),
        &AtomicBool::new(false),
    )?;
    to_entry(batch, plan, &branch, request.refresh)
}

/// The branch with this number and its parent. The name is for errors.
fn to_merge(
    branches: &Branches,
    id: BranchId,
    name: &BranchName,
) -> Result<(Arc<BranchData>, Arc<BranchData>)> {
    let branch = branches
        .by_id(id)
        .ok_or_else(|| DatastoreError::NoBranch(name.to_string()))?;
    if branch.id == BranchId::MAIN {
        return Err(DatastoreError::MainBranch);
    }
    let parent = branches
        .by_id(branch.parent)
        .ok_or_else(|| DatastoreError::NoParent(name.to_string()))?;
    Ok((branch.clone(), parent.clone()))
}

/// Merges according to a plan that was made earlier, except for the keys touched since.
fn finish_plan(
    batch: &mut Batch,
    mut plan: MergePlan,
    request: &MergeRequest,
    id: BranchId,
    mut touched: Vec<(BranchId, String)>,
) -> Outcome<Merged> {
    let (branch, parent) = to_merge(&batch.branches, id, &request.name)?;
    touched.extend(batch.touched.iter().cloned());
    touched
        .retain(|(written, key)| *written == id || (*written == parent.id && plan.depends_on(key)));
    let keys: BTreeSet<String> = touched.into_iter().map(|(_, key)| key).collect();
    for key in keys {
        plan.recheck(key, &branch.state, &branch.base, &parent.state)?;
    }
    plan.update_indexes(&parent.state)?;
    to_entry(batch, plan, &branch, request.refresh)
}

fn to_entry(
    batch: &mut Batch,
    plan: MergePlan,
    branch: &BranchData,
    refresh: bool,
) -> Outcome<Merged> {
    let (mut records, mut in_indexes) = match plan.finish() {
        Ok(records) => records,
        Err(refused) => return Ok((refused, None)),
    };
    let merged = Merged::Done(records.len());
    // Also right for a refresh, because the branch then starts with what its parent has.
    records.append(&mut in_indexes);
    let id = branch.id;
    let entry = if refresh {
        batch.written.push(id);
        batch.refreshed.push(id);
        batch.note_released(branch, &[&branch.state, &branch.base]);
        Entry::Refresh {
            branch: id,
            records,
        }
    } else {
        batch.written.push(branch.parent);
        batch.note_released(branch, &[&branch.base]);
        Entry::Merge {
            branch: id,
            records,
        }
    };
    Ok((merged, Some(entry)))
}

/// The records of an index for the first values of the range, and the key to go on from.
fn index_page(
    state: &State,
    index: &StoredIndex,
    start: Bound<String>,
    end: Bound<String>,
) -> Result<(Vec<String>, Option<String>)> {
    let mut entries = Vec::new();
    let mut bytes = 0;
    for record in live_records(state, start, end) {
        let record = record?;
        if entries.len() >= INDEX_STEP || bytes >= INDEX_STEP_BYTES {
            return Ok((entries, Some(record.key)));
        }
        let found = index.entries(&record.key, record.value.as_ref());
        // What is only read counts too, so that leaving the client doesn't go unnoticed for long.
        bytes += record.key.len() + record.value.as_ref().map_or(0, |value| value.len());
        entries.extend(found);
    }
    Ok((entries, None))
}

/// Writes these records of an index that is being built. It is ready after the last ones.
fn add_to_index(
    batch: &mut Batch,
    branch: BranchId,
    stage: Stage,
    entries: Vec<String>,
    last: bool,
) -> Outcome<()> {
    change_index(batch, branch, stage, &entries, true)?;
    let branch_now = batch.branches.by_id(branch);
    let mut indexes = branch_now.map_or(Vec::new(), |branch| branch.state.indexes().to_vec());
    for index in &mut indexes {
        if index.stage == stage {
            index.stage = Stage::Ready;
        }
    }
    Ok(((), last.then_some(Entry::Indexes { branch, indexes })))
}

/// Deletes these records of an index that is being dropped. It is gone after the last ones.
fn remove_from_index(
    batch: &mut Batch,
    branch: BranchId,
    stage: Stage,
    entries: Vec<String>,
    last: bool,
) -> Outcome<()> {
    change_index(batch, branch, stage, &entries, false)?;
    let branch_now = batch.branches.by_id(branch);
    let mut indexes = branch_now.map_or(Vec::new(), |branch| branch.state.indexes().to_vec());
    indexes.retain(|index| index.stage != stage);
    Ok(((), last.then_some(Entry::Indexes { branch, indexes })))
}

/// Adds or removes records of an index, if it still is in the same stage.
fn change_index(
    batch: &mut Batch,
    id: BranchId,
    stage: Stage,
    entries: &[String],
    add: bool,
) -> Result<()> {
    let branch = batch.branches.by_id(id).cloned();
    let branch = branch.ok_or(DatastoreError::IndexChanged)?;
    if !(branch.state.indexes().iter()).any(|index| index.stage == stage) {
        return Err(DatastoreError::IndexChanged);
    }
    let mut records = Vec::with_capacity(entries.len());
    for entry in entries {
        records.extend(stored_index::change(&branch.state, entry, add)?);
    }
    if records.is_empty() {
        return Ok(());
    }
    batch.written.push(id);
    batch.add(Entry::Write {
        branch: id,
        records,
    })
}

/// The record that sets or deletes the key, or `None` if there is nothing to delete. `current` is
/// the record that the key has now, also if that is a delete marker, because the new one must be
/// newer than that too.
pub(super) fn record_after(
    current: Option<&Record>,
    key: String,
    value: Option<Value>,
) -> Option<Record> {
    let timestamp = timestamp_after(now(), current, value.is_none())?;
    Some(Record {
        key,
        value,
        timestamp,
    })
}

/// When the record that comes after the current one is from, or `None` if it would delete nothing.
fn timestamp_after(now: u128, current: Option<&Record>, deletes: bool) -> Option<u128> {
    let is_live = current.is_some_and(|record| !record.is_deleted());
    (is_live || !deletes).then(|| next_timestamp(now, current))
}

/// In milliseconds since 1970.
fn now() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_millis()
}

fn next_timestamp(now: u128, current: Option<&Record>) -> u128 {
    match current {
        // The current one can be ahead of our clock if the clock was set back, or if an
        // older version stored it with a timestamp from the client.
        Some(record) => now.max(record.timestamp.saturating_add(1)),
        None => now,
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::datastore::disk::Disk;
    use crate::datastore::index::tests::check_matches;
    use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};
    use std::fs;

    const RECOVER: Options = Options {
        min_merge_pause: Duration::from_secs(10),
        max_recent_records: 1000,
        max_recent_in_main: 1000,
        max_recent_bytes: 1024 * 1024,
        max_recent_memory: 1024 * 1024,
        max_log_growth: 1024 * 1024,
        max_open_files: 128,
        max_vector_bytes: 1024 * 1024,
        max_block_bytes: 1024 * 1024,
        max_quick_merge: 1000,
        recover: true,
    };

    fn named(name: &str) -> BranchName {
        name.parse().unwrap()
    }

    /// Text that can't be compressed.
    fn noise(len: usize) -> String {
        let letters = rand::distributions::Alphanumeric;
        let mut rng = rand::thread_rng();
        (0..len).map(|_| char::from(rng.sample(letters))).collect()
    }

    /// Like `LsmEngine::open`, but writes a data file after fewer records.
    pub fn open(path: impl Into<PathBuf>) -> Result<LsmEngine> {
        let options = Options {
            max_recent_in_main: 1000,
            ..Options::default()
        };
        LsmEngine::open_with(path, options)
    }

    async fn read(engine: &LsmEngine, key: &str) -> Option<String> {
        let value = engine.get(key.to_string()).await.unwrap()?.value?;
        Some(value.as_text().unwrap().to_string())
    }

    /// Adds a record as an earlier version could have left it, with any timestamp.
    fn append_to_log(dir: &std::path::Path, record: &Record) {
        let (mut wal, ..) = Wal::open(&dir.join("wal.log"), false, |_, _| Ok(())).unwrap();
        let mut lines = Vec::new();
        let entry = Entry::Write {
            branch: BranchId::MAIN,
            records: vec![record.clone()],
        };
        add_line(&mut lines, &entry).unwrap();
        wal.append(&lines).unwrap();
    }

    fn bare_lines(keys: std::ops::Range<usize>) -> String {
        keys.map(|i| {
            format!(
                "{{\"key\":\"k{}\",\"value\":\"{}\",\"timestamp\":1}}\n",
                i, i
            )
        })
        .collect()
    }

    fn to_key(text: impl Into<String>) -> Key {
        text.into().try_into().unwrap()
    }

    async fn write_keys(engine: &LsmEngine, count: usize) {
        for i in 0..count {
            engine
                .put(to_key(format!("k{}", i)), i.to_string().into())
                .await
                .unwrap();
        }
    }

    async fn assert_keys(engine: &LsmEngine, count: usize) {
        for i in 0..count {
            let key = format!("k{}", i);
            assert_eq!(read(engine, &key).await, Some(i.to_string()), "{}", key);
        }
    }

    #[tokio::test]
    async fn starts_in_an_empty_directory_and_survives_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        write_keys(&engine, 2500).await;
        assert_keys(&engine, 2500).await;
        drop(engine);

        assert!(dir.path().join("sst/2.sst").exists());
        let engine = open(dir.path()).unwrap();
        assert_keys(&engine, 2500).await;
    }

    #[tokio::test]
    async fn main_writes_large_files_unless_they_would_cost_its_branches_or_searches() {
        let dir = tempfile::tempdir().unwrap();
        let options = Options {
            max_recent_records: 100,
            max_recent_in_main: 1000,
            ..Options::default()
        };
        let engine = LsmEngine::open_with(dir.path(), options).unwrap();
        let main = engine.main();
        let files = async || {
            engine.settle().await;
            data_files(dir.path()).len()
        };
        write_keys(&engine, 500).await;
        assert_eq!(files().await, 0);
        // There is such a branch, so none is made.
        assert!(main.create_branch(named("main")).await.is_err());
        assert_eq!(files().await, 0);
        // Else each branch would keep all of these in memory, and write them to a file of its own.
        main.create_branch(named("b")).await.unwrap();
        assert_eq!(files().await, 1);
        write_keys(&engine, 500).await;
        assert_eq!(files().await, 1);
        main.create_branch(named("c")).await.unwrap();
        assert_eq!(files().await, 2);
        let branch = main.create_branch(named("d")).await.unwrap();
        for i in 0..101 {
            let key = to_key(format!("own{i}"));
            branch.put(key, "v".into()).await.unwrap();
        }
        assert_eq!(files().await, 3);
    }

    /// Searches go through all vectors that are in no file.
    #[tokio::test]
    async fn vectors_fill_a_file_sooner_than_other_records() {
        let dir = tempfile::tempdir().unwrap();
        let options = Options {
            max_recent_in_main: 1000,
            ..Options::default()
        };
        let mut engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
        let shape = vectors::Shape {
            dimensions: 1,
            distance: vectors::Distance::Cosine,
        };
        let set = VectorSet::new("s".parse().unwrap(), Definition::next(None, shape)).unwrap();
        for i in 0..101 {
            engine.settle().await;
            assert_eq!(data_files(dir.path()).len(), 0, "{i}");
            if i == 50 {
                // What the log brings back counts the same.
                drop(engine);
                engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
            }
            let key = set.key(&format!("e{i}")).unwrap();
            engine.main().put(key, "v".into()).await.unwrap();
        }
        engine.settle().await;
        assert_eq!(data_files(dir.path()).len(), 1);
    }

    #[tokio::test]
    async fn restores_an_unsorted_log_with_repeated_keys() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        for (key, value) in [("c", "1"), ("a", "1"), ("b", "1"), ("c", "2"), ("a", "2")] {
            engine.put(to_key(key), value.into()).await.unwrap();
        }
        drop(engine);

        let engine = open(dir.path()).unwrap();
        for (key, value) in [("a", "2"), ("b", "1"), ("c", "2")] {
            assert_eq!(read(&engine, key).await, Some(value.to_string()));
        }
    }

    #[tokio::test]
    async fn the_log_wins_over_data_files_on_equal_timestamps() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        write_keys(&engine, 1001).await;
        let stored = engine.get("k1".into()).await.unwrap().unwrap();
        drop(engine);
        append_to_log(
            dir.path(),
            &Record {
                value: Some("newer".into()),
                ..stored
            },
        );

        assert!(dir.path().join("sst/1.sst").exists());
        let engine = open(dir.path()).unwrap();
        assert_eq!(read(&engine, "k1").await, Some("newer".to_string()));
    }

    /// Only then may a read do without another thread.
    #[tokio::test]
    async fn knows_which_values_need_no_file() {
        let _in_use = crate::datastore::table::SHORTCUTS_IN_USE.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        let len = |engine: &LsmEngine, key: &str| {
            let snapshot = engine.main().snapshot().unwrap();
            let record = snapshot.get_quickly(key, 6, &Cell::new(0))?;
            let value = record.and_then(|record| record.value);
            Some(value.map_or(0, |value| value.len()))
        };
        engine.put(to_key("a"), "four".into()).await.unwrap();
        assert_eq!(len(&engine, "a"), Some(4));
        assert_eq!(len(&engine, "none"), Some(0), "there are no files yet");
        engine.delete("a".into()).await.unwrap();
        assert_eq!(len(&engine, "a"), Some(0));

        write_keys(&engine, 2500).await;
        engine.settle().await;
        // Writes look for the record before, which can bring blocks into memory.
        drop(engine);
        let engine = open(dir.path()).unwrap();
        assert_eq!(len(&engine, "k1"), None);
        assert_eq!(len(&engine, "none"), Some(0), "the filters rule it out");
        let stored = engine.get("k1".into()).await.unwrap().unwrap();
        let value_len = stored.value.as_ref().unwrap().len();
        assert_eq!(
            len(&engine, "k1"),
            Some(value_len),
            "its block was just read"
        );
        drop(engine);
        // It is in memory, but the one in the file wins.
        append_to_log(
            dir.path(),
            &Record {
                value: Some("older".into()),
                timestamp: 1,
                ..stored.clone()
            },
        );
        let engine = open(dir.path()).unwrap();
        assert_eq!(len(&engine, "k1"), None);
        assert_eq!(engine.get("k1".into()).await.unwrap(), Some(stored));
        engine.put(to_key("k1"), "newest".into()).await.unwrap();
        assert_eq!(len(&engine, "k1"), Some(6));
        engine.put(to_key("k1"), "larger!".into()).await.unwrap();
        assert_eq!(len(&engine, "k1"), None);
    }

    #[tokio::test]
    async fn opens_a_store_from_a_version_without_branches() {
        let dir = tempfile::tempdir().unwrap();
        let sst = dir.path().join("sst");
        fs::create_dir(&sst).unwrap();
        // Two formats of data files, records that are also in the log because of a crash
        // before it was emptied, and an abandoned temporary file.
        fs::write(sst.join("1.log"), bare_lines(0..300)).unwrap();
        let record = |i: usize| Record {
            key: format!("k{}", i),
            value: Some(i.to_string().into()),
            timestamp: 1,
        };
        write_table(
            &Folder::new(&sst, 1, CacheSizes::default()),
            FileId::new(2),
            &[record(300), record(301)],
        )
        .unwrap();
        fs::write(sst.join("3.sst.tmp"), "half a file").unwrap();
        fs::write(dir.path().join("wal.log"), bare_lines(250..500)).unwrap();

        for _ in 0..2 {
            let engine = open(dir.path()).unwrap();
            assert_keys(&engine, 500).await;
        }
        let engine = open(dir.path()).unwrap();
        engine.main().create_branch(named("b")).await.unwrap();
        write_keys(&engine, 1500).await;
        assert!(engine
            .branch(named("b"))
            .get("k600".into())
            .await
            .unwrap()
            .is_none());
        drop(engine);
        assert_keys(&open(dir.path()).unwrap(), 1500).await;
    }

    #[tokio::test]
    async fn an_older_record_later_in_an_old_log_loses() {
        let dir = tempfile::tempdir().unwrap();
        let line = |value: &str, timestamp: u32| {
            format!("{{\"key\":\"k\",\"value\":\"{value}\",\"timestamp\":{timestamp}}}\n")
        };
        let log = [line("newer", 5), line("newest", 5), line("old", 3)].concat();
        fs::write(dir.path().join("wal.log"), log).unwrap();
        for _ in 0..2 {
            let engine = open(dir.path()).unwrap();
            assert_eq!(read(&engine, "k").await.as_deref(), Some("newest"));
        }
    }

    /// Versions without branches start by opening every numbered file, as `open_unbranched`
    /// does, so one that can't be opened keeps them out.
    #[tokio::test]
    async fn versions_without_branches_can_not_open_the_store() {
        let dir = tempfile::tempdir().unwrap();
        for count in [0, 1500] {
            let engine = open(dir.path()).unwrap();
            write_keys(&engine, count).await;
            drop(engine);
            assert!(open_unbranched(&Folder::new(
                &dir.path().join("sst"),
                8,
                CacheSizes::default()
            ))
            .is_err());
        }
        assert_keys(&open(dir.path()).unwrap(), 1500).await;
    }

    #[tokio::test]
    async fn refuses_data_files_without_a_log_and_a_folder_that_is_open() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        write_keys(&engine, 1500).await;
        assert!(open(dir.path()).is_err());
        drop(engine);
        fs::rename(dir.path().join("wal.log"), dir.path().join("moved")).unwrap();
        for _ in 0..2 {
            assert!(open(dir.path()).is_err());
        }
        fs::rename(dir.path().join("moved"), dir.path().join("wal.log")).unwrap();
        assert_keys(&open(dir.path()).unwrap(), 1500).await;
    }

    #[tokio::test]
    async fn a_damaged_log_never_gets_data_files_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        write_keys(&engine, 1500).await;
        engine.settle().await;
        drop(engine);
        let log = dir.path().join("wal.log");
        let text = fs::read_to_string(&log).unwrap();
        // Without this line, the log says nothing about the data file.
        let damaged = text.replace("{\"flush_older\"", "x\"flush_older\"");
        fs::write(&log, &damaged).unwrap();
        for _ in 0..2 {
            assert!(open(dir.path()).is_err());
        }
        assert_eq!(fs::read_to_string(&log).unwrap(), damaged);
        assert!(dir.path().join("sst/1.sst").exists());

        let engine = LsmEngine::open_with(dir.path(), RECOVER).unwrap();
        assert_keys(&engine, 1500).await;
        assert!(dir.path().join("sst/1.sst.unused").exists());
        drop(engine);
        // The log is in order again, so recovering is only needed once.
        assert_keys(&open(dir.path()).unwrap(), 1500).await;
    }

    #[tokio::test]
    async fn damage_to_the_saved_state_costs_only_the_records_in_that_part() {
        let options = |recover| Options {
            max_recent_records: 1_000_000,
            max_recent_in_main: 1_000_000,
            recover,
            ..Options::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), options(false)).unwrap();
        let main = engine.main();
        let write = |branch: Branch, value: &'static str, range: std::ops::Range<usize>| async move {
            for chunk in range.collect::<Vec<_>>().chunks(1000) {
                let changes = chunk
                    .iter()
                    .map(|i| Edit::Set(to_key(format!("key{:05}", i)), value.repeat(100).into()))
                    .collect();
                let update = Update::new(Vec::new(), changes).unwrap();
                branch.update(update).await.unwrap();
            }
        };
        write(main.clone(), "m", 0..10_000).await;
        let child = main.create_branch(named("child")).await.unwrap();
        write(child.clone(), "c", 5_000..10_000).await;
        let backups = tempfile::tempdir().unwrap();
        let saved = backups.path().join("b");
        engine.backup(&saved).await.unwrap();
        let log = saved.join("wal.log");
        let bytes = fs::read(&log).unwrap();
        let starts: Vec<usize> = (0..bytes.len()).filter(|i| bytes[*i] == b'\t').collect();
        // Fewer batches hold the same, for a log whose numbers don't go back far enough.
        for max in 1..5 {
            let batches = engine.branches.read().unwrap().save(max).unwrap();
            assert_eq!(batches.len() as u64, max);
            fs::remove_file(&log).unwrap();
            Wal::create(&log, batches).unwrap();
            assert_eq!(crate::check_store(&saved).unwrap().branches, 2);
        }
        assert!(starts.len() > 6, "only {} batches", starts.len());

        for (batch, start) in starts.iter().enumerate() {
            let mut damaged = bytes.clone();
            damaged[start + 150] ^= 1;
            fs::write(&log, &damaged).unwrap();
            assert!(LsmEngine::open_with(&saved, options(false)).is_err());
            let engine = LsmEngine::open_with(&saved, options(true));
            if batch == 0 || batch == starts.len() - 1 {
                // Without the list of branches or files, only a backup helps.
                assert!(engine.is_err());
                continue;
            }
            let engine = engine.unwrap();
            let mut missing = 0;
            for (name, changed) in [("main", "m"), ("child", "c")] {
                let branch = engine.branch(named(name));
                let found: BTreeMap<_, _> = branch
                    .scan(Bound::Unbounded, Bound::Unbounded, 20_000)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|record| (record.key, record.value.unwrap()))
                    .collect();
                for i in 0..10_000 {
                    let right = if i < 5_000 { "m" } else { changed };
                    match found.get(&format!("key{:05}", i)) {
                        Some(value) if value.starts_with(right.as_bytes()) => {}
                        _ => missing += 1,
                    }
                }
            }
            // A part has about 1,600 records, and the child has those of main too.
            assert!((1..4_000).contains(&missing), "{} missing", missing);
        }
    }

    /// Counting on from these would lead to numbers that the next start refuses.
    #[tokio::test]
    async fn numbers_near_the_limit_never_break_a_store() {
        let limit = u64::MAX / 2;
        let highest = [
            u64::MAX,
            limit + 1,
            limit,
            limit / 2 + 1,
            limit / 2,
            1 << 40,
        ];
        for number in highest {
            let dir = tempfile::tempdir().unwrap();
            drop(LsmEngine::open_with(dir.path(), SMALL).unwrap());
            fs::write(dir.path().join(format!("sst/{number}.sst")), "").unwrap();
            for _ in 0..3 {
                let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
                write_keys(&engine, 100).await;
                engine.settle().await;
                assert_keys(&engine, 100).await;
            }

            let log = dir.path().join("wal.log");
            let text = fs::read_to_string(&log).unwrap();
            let at = text.find("\"next_file\":").unwrap() + 12;
            let end = at + text[at..].find(|c: char| !c.is_ascii_digit()).unwrap();
            let changed = format!("{}{number}{}", &text[..at], &text[end..]);
            let changed = crate::datastore::wal::with_new_checksums(changed.as_bytes());
            fs::write(&log, changed).unwrap();
            if number > limit / 2 {
                assert!(LsmEngine::open_with(dir.path(), SMALL).is_err(), "{number}");
                continue;
            }
            for _ in 0..if number == limit / 2 { 1 } else { 3 } {
                let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
                write_keys(&engine, 100).await;
            }
        }
    }

    #[tokio::test]
    async fn refuses_a_log_in_which_a_saved_state_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        write_keys(&engine, 30).await;
        for name in ["a", "b", "c"] {
            engine.put(to_key(name), "main".into()).await.unwrap();
            let branch = engine.main().create_branch(named(name)).await.unwrap();
            branch.put(to_key(name), "own".into()).await.unwrap();
        }
        engine.settle().await;
        let backups = tempfile::tempdir().unwrap();
        let saved = backups.path().join("b");
        engine.backup(&saved).await.unwrap();
        let log = saved.join("wal.log");
        let bytes = fs::read(&log).unwrap();
        let lines: Vec<&[u8]> = bytes.split_inclusive(|byte| *byte == b'\n').collect();
        let mut removed = 0;
        for (i, line) in lines.iter().enumerate() {
            if line.starts_with(b"{\"files\"") || line.starts_with(b"{\"recent\"") {
                let rest = [&lines[..i], &lines[i + 1..]].concat().concat();
                fs::write(&log, crate::datastore::wal::with_new_checksums(&rest)).unwrap();
                let line = String::from_utf8_lossy(line);
                assert!(crate::check_store(&saved).is_err(), "without {line}");
                removed += 1;
            }
        }
        assert!(removed > 4, "only {removed} lines");
    }

    #[tokio::test]
    async fn recovers_the_rest_when_the_line_that_made_a_branch_is_damaged() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        write_keys(&engine, 10).await;
        let lost = engine.main().create_branch(named("lost")).await.unwrap();
        lost.put(to_key("x"), "y".into()).await.unwrap();
        lost.merge(OnConflict::Fail).await.unwrap();
        let main = engine.main();
        let kept = main.create_branch_until(named("kept"), Some(5));
        // What the log says after the damage could be out of date, so nothing expires after this.
        kept.await.unwrap();
        drop((engine, main, lost));
        let log = dir.path().join("wal.log");
        let text = fs::read_to_string(&log).unwrap();
        fs::write(&log, text.replacen("{\"create\"", "x\"create\"", 1)).unwrap();
        assert!(open(dir.path()).is_err());

        let engine = LsmEngine::open_with(dir.path(), RECOVER).unwrap();
        assert_keys(&engine, 10).await;
        let names: Vec<_> = engine.branches().into_iter().map(|b| b.name).collect();
        assert_eq!(names, [named("kept"), BranchName::main()]);
        assert_eq!(engine.expired(u64::MAX, 1), []);
        drop(engine);
        let engine = open(dir.path()).unwrap();
        assert!(engine.branches().iter().all(|b| b.expires_at.is_none()));
    }

    /// A store as the version before batches left it.
    #[tokio::test]
    async fn opens_a_log_with_branches_but_without_batches() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        write_keys(&engine, 1500).await;
        let branch = engine.main().create_branch(named("b")).await.unwrap();
        branch.put(to_key("only"), "here".into()).await.unwrap();
        drop((engine, branch));
        let log = dir.path().join("wal.log");
        let text = fs::read_to_string(&log).unwrap();
        let old: String = text
            .split_inclusive('\n')
            .filter(|line| !line.starts_with('\t'))
            .collect();
        fs::write(&log, old.replacen("\"version\":3", "\"version\":1", 1)).unwrap();

        for _ in 0..2 {
            let engine = open(dir.path()).unwrap();
            assert_keys(&engine, 1500).await;
            let only = engine.branch(named("b")).get("only".into()).await.unwrap();
            assert_eq!(only.unwrap().value, Some("here".into()));
            assert!(fs::read(&log).unwrap().starts_with(b"\t"));
        }
    }

    #[tokio::test]
    async fn keeps_confirmed_writes_when_data_files_cannot_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let sst_dir = dir.path().join("sst");
        let engine = open(dir.path()).unwrap();
        fs::remove_dir_all(&sst_dir).unwrap();
        write_keys(&engine, 2500).await;
        assert_keys(&engine, 2500).await;
        drop(engine);

        let engine = open(dir.path()).unwrap();
        assert_keys(&engine, 2500).await;
        // Flushing works again once the folder is back.
        engine.put(to_key("one more"), "v".into()).await.unwrap();
        assert_keys(&engine, 2500).await;
        drop(engine);
        assert_keys(&open(dir.path()).unwrap(), 2500).await;
        assert!(fs::read_dir(&sst_dir).unwrap().count() > 1);
    }

    /// The log can end in half a record while another engine is appending to it.
    /// Repairing it then would replace the file that engine is still writing to.
    #[tokio::test]
    async fn a_refused_open_leaves_the_log_of_the_running_engine_alone() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        let engine = open(dir.path()).unwrap();
        write_keys(&engine, 10).await;
        let complete = fs::read(&wal_path).unwrap();
        fs::write(&wal_path, [&complete[..], b"{\"key\":\"ha"].concat()).unwrap();

        assert!(open(dir.path()).is_err());

        fs::write(&wal_path, &complete).unwrap();
        engine.put(to_key("k10"), "10".into()).await.unwrap();
        drop(engine);
        assert_keys(&open(dir.path()).unwrap(), 11).await;
    }

    #[tokio::test]
    async fn reports_writes_that_could_not_be_logged() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::with_unwritable_log(dir.path());
        assert!(engine.put(to_key("k"), "v".into()).await.is_err());
        assert_eq!(read(&engine, "k").await, None);
    }

    /// Whoever gets one relies on the branch, but it is gone after a crash.
    #[tokio::test]
    async fn no_error_comes_from_a_change_that_was_not_saved() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::with_unwritable_log(dir.path());
        let main = engine.main();
        let created = (0..200).map(|_| main.create_branch(named("b")));
        for created in futures_util::future::join_all(created).await {
            let e = created.err().unwrap();
            assert!(matches!(e, DatastoreError::WriteFailed(_)), "{}", e);
        }
    }

    #[tokio::test]
    async fn shortens_a_long_log_without_waiting_for_a_write() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        for i in 0..2000 {
            engine.put(to_key("k"), i.to_string().into()).await.unwrap();
        }
        drop(engine);
        let len = || fs::metadata(dir.path().join("wal.log")).unwrap().len();
        assert!(len() > 100_000);
        let options = Options {
            max_log_growth: 10_000,
            ..Options::default()
        };
        let _engine = LsmEngine::open_with(dir.path(), options).unwrap();
        let start = Instant::now();
        while len() > 10_000 {
            assert!(start.elapsed().as_secs() < 20, "still {} bytes", len());
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn writes_and_deletes_win_over_a_timestamp_ahead_of_the_clock() {
        let dir = tempfile::tempdir().unwrap();
        drop(open(dir.path()).unwrap());
        for key in ["deleted", "replaced"] {
            append_to_log(
                dir.path(),
                &Record {
                    key: key.into(),
                    value: Some("old".into()),
                    timestamp: 99_999_999_999_999,
                },
            );
        }
        let engine = open(dir.path()).unwrap();
        assert!(engine.delete("deleted".into()).await.unwrap());
        engine.put(to_key("replaced"), "new".into()).await.unwrap();
        // Move the old records and what replaced them to disk, and read them from there.
        write_keys(&engine, 1001).await;
        drop(engine);

        let engine = open(dir.path()).unwrap();
        assert_eq!(read(&engine, "deleted").await, None);
        assert!(!engine.delete("deleted".into()).await.unwrap());
        assert_eq!(read(&engine, "replaced").await.as_deref(), Some("new"));
        // A new write must also land after a delete marker that is only on disk.
        engine.put(to_key("deleted"), "back".into()).await.unwrap();
        assert_eq!(read(&engine, "deleted").await.as_deref(), Some("back"));
    }

    pub const SMALL: Options = Options {
        min_merge_pause: Duration::from_secs(10),
        max_recent_records: 20,
        max_recent_in_main: 40,
        max_recent_bytes: 2_000,
        max_recent_memory: 20_000,
        max_log_growth: 3_000,
        max_open_files: 3,
        // Room for some of the vectors.
        max_vector_bytes: 20_000,
        max_block_bytes: 10_000,
        max_quick_merge: 10,
        recover: false,
    };

    pub type Values = BTreeMap<String, Value>;

    #[derive(Clone, Debug, PartialEq)]
    pub struct ModelBranch {
        parent: Option<u64>,
        values: Values,
        base: Values,
        /// Tells apart branches that had the same name one after the other.
        id: u64,
        expires_at: Option<u64>,
    }

    /// What the store should hold, by the name of the branch.
    pub type Model = BTreeMap<BranchName, ModelBranch>;

    fn changed(from: &Values, to: &Values) -> Vec<Change> {
        let keys: std::collections::BTreeSet<&String> = from.keys().chain(to.keys()).collect();
        keys.into_iter()
            .filter(|key| from.get(*key) != to.get(*key))
            .map(|key| Change {
                key: key.clone(),
                before: from.get(key).cloned(),
                after: to.get(key).cloned(),
            })
            .collect()
    }

    pub async fn check(engine: &LsmEngine, model: &Model) {
        let infos = engine.branches();
        assert_eq!(infos.len(), model.len());
        for (info, (name, expected)) in infos.iter().zip(model) {
            assert_eq!(&info.name, name);
            assert_eq!(info.expires_at, expected.expires_at);
            let parent = model.iter().find(|(_, b)| Some(b.id) == expected.parent);
            assert_eq!(info.parent.as_ref(), parent.map(|(name, _)| name));

            let branch = engine.branch(name.clone());
            let found: Values = branch
                .scan(Bound::Unbounded, Bound::Unbounded, usize::MAX)
                .await
                .unwrap()
                .into_iter()
                .filter(|record| !is_entry(&record.key))
                .map(|record| (record.key, record.value.unwrap()))
                .collect();
            assert_eq!(found, expected.values, "{}", name);
            check_matches(&branch, &found).unwrap();
            for i in 0..60 {
                let key = format!("k{:02}", i);
                let record = branch.get(key.clone()).await.unwrap();
                let snapshot = branch.snapshot().unwrap();
                if let Some(quickly) = snapshot.get_quickly(&key, 1000, &Cell::new(100)) {
                    assert_eq!(quickly, record, "{name} {key}");
                }
                let found = record.and_then(|record| record.value);
                assert_eq!(found.as_ref(), expected.values.get(&key));
            }
            if *name != BranchName::main() {
                let changes = branch.changes(Bound::Unbounded, usize::MAX).await.unwrap();
                assert_eq!(changes, changed(&expected.base, &expected.values));
            }
        }
        engine.branches.read().unwrap().check_file_uses();
    }

    /// Does the same random thing to the store and to the model.
    /// Few different values, so that branches sometimes agree.
    fn random_value(rng: &mut StdRng) -> Value {
        let values = [
            &b""[..],
            b"v",
            b"\xff\0\t\n",
            br#"{"t":"a"}"#,
            br#"{"t":["b"]}"#,
            br#"{"t":["c","a"]}"#,
        ];
        values[rng.gen_range(0..values.len())].into()
    }

    pub async fn random_step(engine: &LsmEngine, model: &mut Model, rng: &mut StdRng, step: u64) {
        let names: Vec<BranchName> = model.keys().cloned().collect();
        let name = names[rng.gen_range(0..names.len())].clone();
        let branch = engine.branch(name.clone());
        let values = &mut model.get_mut(&name).unwrap().values;
        match rng.gen_range(0..100) {
            0..=49 => {
                let key = format!("k{:02}", rng.gen_range(0..60));
                if rng.gen_bool(0.25) {
                    let existed = values.remove(&key).is_some();
                    assert_eq!(branch.delete(key).await.unwrap(), existed);
                } else {
                    let value = random_value(rng);
                    values.insert(key.clone(), value.clone());
                    branch.put(to_key(key), value).await.unwrap();
                }
            }
            50..=69 => {
                let (mut conditions, mut changes) = (Vec::new(), Vec::new());
                let mut result = values.clone();
                let mut holds = true;
                let mut keys: Vec<String> = (0..60).map(|i| format!("k{:02}", i)).collect();
                keys.shuffle(rng);
                for key in keys.drain(..rng.gen_range(0..3)) {
                    let version = branch.get(key.clone()).await.unwrap();
                    let version = version.and_then(|record| record.version());
                    let expected = match (rng.gen_range(0..8), version) {
                        (0, _) => Expected::Missing,
                        (1, _) => Expected::Exists,
                        (_, Some(version)) => Expected::Version(version),
                        (_, None) => Expected::Missing,
                    };
                    holds &= match expected {
                        Expected::Missing => version.is_none(),
                        _ => version.is_some(),
                    };
                    conditions.push((key, expected));
                }
                let mut written = 0;
                for key in keys.drain(..rng.gen_range(0..12)) {
                    let value = rng.gen_bool(0.7).then(|| random_value(rng));
                    let old = match &value {
                        Some(value) => result.insert(key.clone(), value.clone()),
                        None => result.remove(&key),
                    };
                    written += usize::from(value.is_some() || old.is_some());
                    changes.push(match value {
                        Some(value) => Edit::Set(to_key(key), value),
                        None => Edit::Delete(key),
                    });
                }
                let update = Update::new(conditions, changes).unwrap();
                match branch.update(update).await.unwrap() {
                    Updated::Done { written: count, .. } => {
                        assert!(holds);
                        assert_eq!(count, written);
                        *values = result;
                    }
                    Updated::Refused(_) => assert!(!holds),
                }
            }
            70..=73 => {
                let prefix = ["", "k", "k1"][rng.gen_range(0..3)];
                let of = crate::datastore::stored_index::tests::of("t", prefix);
                let exists = branch.indexes().unwrap().iter().any(|index| index.of == of);
                if rng.gen_bool(0.6) {
                    assert_eq!(branch.create_index(of).await.unwrap(), !exists);
                } else {
                    assert_eq!(branch.drop_index(of).await.unwrap(), exists);
                }
            }
            74..=81 => {
                let new = named(&format!("b{}", rng.gen_range(0..12)));
                let expires_at = rng.gen_bool(0.3).then(|| rng.gen_range(0..100));
                let created = branch.create_branch_until(new.clone(), expires_at).await;
                if model.contains_key(&new) {
                    assert!(matches!(created, Err(DatastoreError::BranchExists(_))));
                    return;
                }
                created.unwrap();
                let parent = &model[&name];
                let created = ModelBranch {
                    parent: Some(parent.id),
                    values: parent.values.clone(),
                    base: parent.values.clone(),
                    id: step,
                    expires_at,
                };
                model.insert(new, created);
            }
            82..=84 => {
                let at = rng.gen_bool(0.7).then(|| rng.gen_range(0..100));
                let result = branch.expire(at).await;
                if name == BranchName::main() {
                    assert!(matches!(result, Err(DatastoreError::MainBranch)));
                } else {
                    result.unwrap();
                    model.get_mut(&name).unwrap().expires_at = at;
                }
            }
            85 => {
                let now = rng.gen_range(0..60);
                let expired = |branch: &ModelBranch| branch.expires_at.is_some_and(|at| at <= now);
                let mut found = engine.expired(now, usize::MAX);
                found.sort();
                let expected = model.iter().filter(|(_, branch)| expired(branch));
                assert!(found.iter().eq(expected.map(|(name, _)| name)));
                let has_expired = expired(&model[&name]);
                assert_eq!(branch.drop_if_expired(now).await.unwrap(), has_expired);
                if has_expired {
                    model.remove(&name);
                }
            }
            86..=94 => {
                let policy = [
                    OnConflict::Fail,
                    OnConflict::UseBranch,
                    OnConflict::UseParent,
                ][rng.gen_range(0..3)];
                let refresh = rng.gen_bool(0.4);
                let if_current = !refresh && rng.gen_bool(0.3);
                let merged = if refresh {
                    branch.refresh(policy).await
                } else {
                    let options = MergeOptions {
                        if_current,
                        ..policy.into()
                    };
                    branch.merge(options).await
                };
                let child = model[&name].clone();
                if name == BranchName::main() {
                    assert!(matches!(merged, Err(DatastoreError::MainBranch)));
                    return;
                }
                let parent = model.values_mut().find(|b| Some(b.id) == child.parent);
                let Some(parent) = parent else {
                    assert!(matches!(merged, Err(DatastoreError::NoParent(_))));
                    return;
                };
                if if_current && parent.values != child.base {
                    assert_eq!(merged.unwrap(), Merged::Outdated);
                    return;
                }
                let mut result = parent.values.clone();
                let mut conflicts = Vec::new();
                for change in changed(&child.base, &child.values) {
                    let current = parent.values.get(&change.key).cloned();
                    let conflict = current != change.before && current != change.after;
                    if conflict && policy != OnConflict::UseBranch {
                        conflicts.push(Conflict {
                            key: change.key,
                            base: change.before,
                            branch: change.after,
                            parent: current,
                            version: None,
                        });
                        continue;
                    }
                    match change.after {
                        Some(value) => result.insert(change.key, value),
                        None => result.remove(&change.key),
                    };
                }
                if policy == OnConflict::Fail && !conflicts.is_empty() {
                    assert_eq!(unversioned(merged.unwrap()), Merged::Conflicts(conflicts));
                    return;
                }
                let count = changed(&parent.values, &result).len();
                assert_eq!(merged.unwrap(), Merged::Done(count));
                if refresh {
                    let base = parent.values.clone();
                    let child = model.get_mut(&name).unwrap();
                    (child.base, child.values) = (base, result);
                    return;
                }
                parent.values = result;
                let child = model.get_mut(&name).unwrap();
                child.base = child.values.clone();
            }
            _ => {
                let dropped = branch.drop_branch().await;
                if name == BranchName::main() {
                    assert!(matches!(dropped, Err(DatastoreError::MainBranch)));
                } else {
                    dropped.unwrap();
                    model.remove(&name);
                    assert!(matches!(
                        branch.get("k00".into()).await,
                        Err(DatastoreError::NoBranch(_))
                    ));
                }
            }
        }
    }

    /// Without the versions in conflicts, which depend on the time.
    fn unversioned(mut merged: Merged) -> Merged {
        if let Merged::Conflicts(conflicts) = &mut merged {
            for conflict in conflicts {
                assert_eq!(conflict.version.is_some(), conflict.parent.is_some());
                conflict.version = None;
            }
        }
        merged
    }

    pub fn empty_model() -> Model {
        let main = ModelBranch {
            parent: None,
            values: Values::new(),
            base: Values::new(),
            id: u64::MAX,
            expires_at: None,
        };
        Model::from([(BranchName::main(), main)])
    }

    pub fn data_files(dir: &std::path::Path) -> BTreeMap<String, Vec<u8>> {
        files_ending_in(dir, "sst")
    }

    /// The contents of these files, by the name of the data file.
    fn files_ending_in(dir: &std::path::Path, ending: &str) -> BTreeMap<String, Vec<u8>> {
        fs::read_dir(dir.join("sst"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|e| e == ending))
            .filter(|path| !path.ends_with("00.sst"))
            .filter_map(|path| {
                let name = path.with_extension("sst");
                let name = name.file_name().unwrap().to_str().unwrap().to_string();
                match fs::read(path) {
                    Ok(bytes) => Some((name, bytes)),
                    // Not needed any more, and deleted once the last thread was done with it.
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                    Err(e) => panic!("{name}: {e}"),
                }
            })
            .collect()
    }

    /// Only files that a branch needs are left once merging is done.
    pub async fn check_files(engine: &LsmEngine, dir: &std::path::Path) {
        engine.settle().await;
        let mut ids = engine.branches.read().unwrap().file_ids();
        ids.sort_by_key(|id| format!("{}.sst", id));
        let expected: Vec<String> = ids.iter().map(|id| format!("{}.sst", id)).collect();
        assert_eq!(data_files(dir).into_keys().collect::<Vec<_>>(), expected);
    }

    /// Main goes on after each branch, so each keeps records that no other one has.
    #[tokio::test]
    async fn many_branches_together_stay_within_the_memory_limit() {
        let dir = tempfile::tempdir().unwrap();
        const FEW: Options = Options {
            min_merge_pause: Duration::from_secs(10),
            max_recent_records: 100,
            max_recent_in_main: 100,
            max_recent_bytes: 1024 * 1024,
            max_recent_memory: 100_000,
            max_log_growth: 50_000,
            max_open_files: 100,
            max_vector_bytes: 0,
            max_block_bytes: 0,
            max_quick_merge: 10,
            recover: false,
        };
        let engine = LsmEngine::open_with(dir.path(), FEW).unwrap();
        let mut model = empty_model();
        let main = engine.branch(BranchName::main());
        for i in 0..200 {
            for j in 0..7 {
                let key = format!("k{:02}", (i * 7 + j) % 60);
                let value = Value::from(format!("{} {}", i, j).as_str());
                main.put(to_key(key.clone()), value.clone()).await.unwrap();
                let main = model.get_mut(&BranchName::main()).unwrap();
                main.values.insert(key, value);
            }
            let name = named(&format!("b{:03}", i));
            main.create_branch(name.clone()).await.unwrap();
            let values = model[&BranchName::main()].values.clone();
            let created = ModelBranch {
                parent: Some(u64::MAX),
                values: values.clone(),
                base: values,
                id: i,
                expires_at: None,
            };
            model.insert(name.clone(), created);
            if i % 3 == 0 {
                let key = format!("k{:02}", i % 60);
                let value = Value::from("own");
                let branch = engine.branch(name.clone());
                branch
                    .put(to_key(key.clone()), value.clone())
                    .await
                    .unwrap();
                model.get_mut(&name).unwrap().values.insert(key, value);
            }
            let used = engine.branches.read().unwrap().memory.used();
            assert!(used < 250_000, "{} after {} branches", used, i);
        }
        engine.settle().await;
        let used = engine.branches.read().unwrap().memory.used();
        assert!(used <= 100_000, "{}", used);
        check(&engine, &model).await;
        check_files(&engine, dir.path()).await;
        let written: u64 = data_files(dir.path())
            .values()
            .map(|f| f.len() as u64)
            .sum();
        println!(
            "{} files, {} bytes, {} in memory",
            data_files(dir.path()).len(),
            written,
            used
        );

        drop(main);
        drop(engine);
        let engine = LsmEngine::open_with(dir.path(), FEW).unwrap();
        check(&engine, &model).await;
        for name in model.keys().filter(|name| **name != BranchName::main()) {
            engine
                .branch(name.clone())
                .refresh(OnConflict::UseBranch)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn branches_match_a_model_across_restarts() {
        for seed in 0..12 {
            let dir = tempfile::tempdir().unwrap();
            let mut rng = StdRng::seed_from_u64(seed);
            let mut model = empty_model();
            for round in 0..6 {
                let options = Options {
                    max_quick_merge: if seed % 2 == 0 { 0 } else { usize::MAX / 1024 },
                    ..SMALL
                };
                let engine = LsmEngine::open_with(dir.path(), options).unwrap();
                check(&engine, &model).await;
                for step in 0..400 {
                    random_step(&engine, &mut model, &mut rng, round * 400 + step).await;
                    if step % 40 == 0 {
                        check(&engine, &model).await;
                    }
                }
                check(&engine, &model).await;
                check_files(&engine, dir.path()).await;
                check(&engine, &model).await;
            }
        }
    }

    /// Prepares a merge from an earlier moment of both branches, brings it up to date, and
    /// compares it with one that is prepared now.
    #[tokio::test]
    async fn a_merge_takes_in_what_is_written_while_it_is_prepared() {
        let mut different = 0;
        for seed in 0..60 {
            let dir = tempfile::tempdir().unwrap();
            let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
            let mut rng = StdRng::seed_from_u64(seed);
            let (main, child) = (engine.main(), engine.branch(named("child")));
            // Writes something, and returns where.
            async fn write(main: &Branch, child: &Branch, rng: &mut StdRng) -> (bool, String) {
                let on_main = rng.gen_bool(0.5);
                let branch = if on_main { main } else { child };
                let key = format!("k{:02}", rng.gen_range(0..40));
                if rng.gen_bool(0.7) {
                    let value = "v".repeat(rng.gen_range(0..3));
                    branch.put(to_key(key.clone()), value.into()).await.unwrap();
                } else {
                    branch.delete(key.clone()).await.unwrap();
                }
                (on_main, key)
            }
            for i in 0..40 {
                if i % 2 == 0 {
                    main.put(to_key(format!("k{:02}", i)), "v".into())
                        .await
                        .unwrap();
                }
            }
            main.create_branch(named("child")).await.unwrap();
            for _ in 0..30 {
                write(&main, &child, &mut rng).await;
            }
            let earlier = (child.data().unwrap(), main.data().unwrap());
            let mut touched = Vec::new();
            for _ in 0..30 {
                touched.push(write(&main, &child, &mut rng).await);
            }
            let now = (child.data().unwrap(), main.data().unwrap());

            let current = MergeOptions {
                if_current: true,
                ..OnConflict::Fail.into()
            };
            for options in [
                OnConflict::Fail.into(),
                OnConflict::UseBranch.into(),
                OnConflict::UseParent.into(),
                current,
            ]
            .map(Arc::<MergeOptions>::new)
            {
                let plan = |(child, main): &(Arc<BranchData>, Arc<BranchData>)| {
                    let stop = AtomicBool::new(false);
                    let options = options.clone();
                    MergePlan::new(&child.state, &child.base, &main.state, options, &stop).unwrap()
                };
                let result = |plan: MergePlan| {
                    plan.finish().map(|(records, _)| {
                        let values = records.into_iter().map(|r| (r.key, r.value));
                        values.collect::<Vec<_>>()
                    })
                };
                let mut updated = plan(&earlier);
                for (on_main, key) in &touched {
                    if !on_main || updated.depends_on(key) {
                        let (child, main) = &now;
                        updated
                            .recheck(key.clone(), &child.state, &child.base, &main.state)
                            .unwrap();
                    }
                }
                let expected = result(plan(&now));
                different += usize::from(result(plan(&earlier)) != expected);
                assert_eq!(result(updated), expected, "seed {}", seed);
            }
        }
        assert!(different > 100, "only {} merges were affected", different);
    }

    /// Both branches are written to without a pause while large merges run.
    #[tokio::test(flavor = "multi_thread")]
    async fn large_merges_lose_nothing_while_both_branches_change() {
        let options = Options {
            max_recent_records: 200,
            max_recent_in_main: 200,
            max_quick_merge: 0,
            ..Options::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
        let child = engine.main().create_branch(named("child")).await.unwrap();
        let mut writers = Vec::new();
        for writer in 0..8 {
            let on_main = writer % 2 == 0;
            let branch = if on_main {
                engine.main()
            } else {
                child.clone()
            };
            writers.push(tokio::spawn(async move {
                for i in 0..2000 {
                    let key = format!("{}-{}", writer, i % 700);
                    branch.put(to_key(key), i.to_string().into()).await.unwrap();
                }
            }));
        }
        let mut merges = 0;
        while writers.iter().any(|writer| !writer.is_finished()) || merges < 3 {
            // The second one waits for the first.
            let (one, two) =
                tokio::join!(child.merge(OnConflict::Fail), child.merge(OnConflict::Fail));
            assert!(matches!(one.unwrap(), Merged::Done(_)));
            assert!(matches!(two.unwrap(), Merged::Done(_)));
            merges += 1;
        }
        for writer in writers {
            writer.await.unwrap();
        }
        child.merge(OnConflict::Fail).await.unwrap();
        assert_eq!(
            child.merge(OnConflict::Fail).await.unwrap(),
            Merged::Done(0)
        );

        // One that is deleted before its merge is done isn't merged, or it was in time.
        let (merged, dropped) = tokio::join!(child.merge(OnConflict::Fail), child.drop_branch());
        dropped.unwrap();
        assert!(matches!(
            merged,
            Ok(Merged::Done(0)) | Err(DatastoreError::NoBranch(_))
        ));
        drop((engine, child));
        let engine = LsmEngine::open_with(dir.path(), options).unwrap();
        for writer in 0..8 {
            for key in 0..700 {
                let last = (0..2000).rev().find(|i| i % 700 == key).unwrap();
                let found = read(&engine, &format!("{}-{}", writer, key)).await;
                assert_eq!(found, Some(last.to_string()));
            }
        }
    }

    async fn put_many(branch: &Branch, prefix: &str, count: usize) {
        for start in (0..count).step_by(1000) {
            let keys = (start..count.min(start + 1000)).map(|i| format!("{}{}", prefix, i));
            let changes = keys.map(|key| Edit::Set(to_key(key), "v".into())).collect();
            let update = Update::new(Vec::new(), changes).unwrap();
            branch.update(update).await.unwrap();
        }
    }

    /// The file would bring back a value that the refresh has replaced by an older one.
    #[tokio::test]
    async fn a_data_file_that_was_started_before_a_refresh_is_not_used() {
        let options = Options {
            max_recent_records: 20_000,
            max_recent_in_main: 20_000,
            max_quick_merge: 1_000_000,
            ..Options::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), options).unwrap();
        let main = engine.main();
        let child = main.create_branch(named("child")).await.unwrap();
        main.put(to_key("k"), "parent".into()).await.unwrap();
        put_many(&main, "y", 20_000).await;
        let count_files = || engine.branches.read().unwrap().files().count();
        while count_files() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        child.put(to_key("k"), "child".into()).await.unwrap();
        put_many(&child, "x", 20_000).await;
        assert_eq!(count_files(), 1, "the file is done too early for this test");
        let left = child.refresh(OnConflict::UseParent).await.unwrap();
        assert_eq!(left, Merged::Done(20_000));
        check_files(&engine, dir.path()).await;
        let found = child.get("k".into()).await.unwrap().unwrap();
        assert_eq!(found.value, Some("parent".into()));
        let all = child.scan(Bound::Unbounded, Bound::Unbounded, usize::MAX);
        assert_eq!(all.await.unwrap().len(), 40_001);
    }

    /// Else the merge would overwrite what the refresh brought in, without a conflict.
    #[tokio::test]
    async fn a_refresh_waits_for_a_merge_into_the_same_branch() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        let main = engine.main();
        main.put(to_key("k"), "old".into()).await.unwrap();
        let child = main.create_branch(named("child")).await.unwrap();
        let grandchild = child.create_branch(named("grandchild")).await.unwrap();
        main.put(to_key("k"), "main".into()).await.unwrap();
        grandchild.put(to_key("k"), "new".into()).await.unwrap();
        put_many(&grandchild, "x", 20_000).await;
        let (merged, refreshed) = tokio::join!(
            grandchild.merge(OnConflict::Fail),
            child.refresh(OnConflict::Fail),
        );
        assert_eq!(merged.unwrap(), Merged::Done(20_001));
        let conflict = Conflict {
            key: "k".into(),
            base: Some("old".into()),
            branch: Some("new".into()),
            parent: Some("main".into()),
            version: None,
        };
        assert_eq!(
            unversioned(refreshed.unwrap()),
            Merged::Conflicts(vec![conflict])
        );
    }

    #[tokio::test]
    async fn a_merge_waits_for_a_refresh_of_the_branch_it_goes_into() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        let main = engine.main();
        main.put(to_key("k"), "old".into()).await.unwrap();
        let child = main.create_branch(named("child")).await.unwrap();
        let grandchild = child.create_branch(named("grandchild")).await.unwrap();
        main.put(to_key("k"), "main".into()).await.unwrap();
        put_many(&child, "y", 3_000).await;
        grandchild.put(to_key("k"), "new".into()).await.unwrap();
        // Takes longer to prepare than the refresh.
        put_many(&grandchild, "x", 40_000).await;
        let (refreshed, merged) = tokio::join!(
            child.refresh(OnConflict::Fail),
            grandchild.merge(OnConflict::Fail),
        );
        assert_eq!(refreshed.unwrap(), Merged::Done(3_000));
        let conflict = Conflict {
            key: "k".into(),
            base: Some("old".into()),
            branch: Some("new".into()),
            parent: Some("main".into()),
            version: None,
        };
        assert_eq!(
            unversioned(merged.unwrap()),
            Merged::Conflicts(vec![conflict])
        );
    }

    #[tokio::test]
    async fn a_write_to_the_parent_during_a_merge_can_be_a_conflict() {
        // On a busy machine, the merge can be done before the write.
        for _ in 0..20 {
            let dir = tempfile::tempdir().unwrap();
            let engine = open(dir.path()).unwrap();
            let main = engine.main();
            main.put(to_key("k"), "old".into()).await.unwrap();
            let child = main.create_branch(named("child")).await.unwrap();
            child.put(to_key("k"), "new".into()).await.unwrap();
            put_many(&child, "x", 40_000).await;
            let write = async {
                // Once this is done, the merge is being prepared.
                main.put(to_key("other"), "v".into()).await.unwrap();
                main.put(to_key("k"), "main".into()).await.unwrap();
            };
            let (merged, _) = tokio::join!(child.merge(OnConflict::Fail), write);
            assert_eq!(read(&engine, "k").await, Some("main".to_string()));
            let conflict = Conflict {
                key: "k".into(),
                base: Some("old".into()),
                branch: Some("new".into()),
                parent: Some("main".into()),
                version: None,
            };
            match merged.unwrap() {
                Merged::Done(_) => continue,
                merged => {
                    return assert_eq!(unversioned(merged), Merged::Conflicts(vec![conflict]))
                }
            }
        }
        panic!("the merge never noticed the write");
    }

    /// All pages of a preview.
    async fn whole_preview(
        branch: &Branch,
        options: &MergeOptions,
        refresh: bool,
        items: usize,
    ) -> std::result::Result<Vec<Change>, Merged> {
        let limit = PageLimit {
            items,
            ..PageLimit::MAX
        };
        let (mut start, mut changes) = (String::new(), Vec::new());
        loop {
            let options = options.clone();
            let preview = match refresh {
                true => branch.preview_refresh(options, start, limit).await,
                false => branch.preview_merge(options, start, limit).await,
            };
            match preview.unwrap() {
                Preview::Changes(page) => {
                    assert!(page.items.len() <= items);
                    changes.extend(page.items);
                    match page.next {
                        Some(next) => start = next,
                        None => return Ok(changes),
                    }
                }
                Preview::Conflicts { first, total } => {
                    assert_eq!(first.len(), total);
                    return Err(Merged::Conflicts(first));
                }
                Preview::Outdated => return Err(Merged::Outdated),
            }
        }
    }

    /// A preview changes nothing, and the merge or refresh after it does exactly what it showed.
    #[tokio::test(flavor = "multi_thread")]
    async fn previews_show_what_merges_and_refreshes_do() {
        let (mut done, mut refused) = (0, 0);
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let options = Options {
                max_recent_records: 10,
                max_recent_in_main: 10,
                max_quick_merge: [0, 100_000][seed as usize % 2],
                ..Options::default()
            };
            let dir = tempfile::tempdir().unwrap();
            let engine = LsmEngine::open_with(dir.path(), options).unwrap();
            let main = engine.main();
            if seed % 3 == 0 {
                main.create_index(Indexed::new("a".to_string(), String::new()).unwrap())
                    .await
                    .unwrap();
            }
            let count = rng.gen_range(1..15);
            for i in 0..30 {
                let value = r#"{"a":0,"b":0}"#;
                main.put(to_key(format!("k{i:02}")), value.into())
                    .await
                    .unwrap();
            }
            let child = main.create_branch(named("child")).await.unwrap();
            for round in 0..3 {
                for _ in 0..count {
                    let branch = [&main, &child][rng.gen_range(0..2)];
                    let key = format!("k{:02}", rng.gen_range(0..40));
                    let (a, b) = (rng.gen_range(0..2), rng.gen_range(0..2));
                    match rng.gen_range(0..5) {
                        0 => drop(branch.delete(key).await.unwrap()),
                        1 => branch.put(to_key(key), "text".into()).await.unwrap(),
                        _ => {
                            let value = format!(r#"{{"a":{a},"b":{b}}}"#);
                            branch.put(to_key(key), value.into()).await.unwrap()
                        }
                    }
                }
                let refresh = rng.gen_bool(0.5);
                let on_conflict = [
                    OnConflict::Fail,
                    OnConflict::UseBranch,
                    OnConflict::UseParent,
                ];
                let mut options = MergeOptions::from(on_conflict[rng.gen_range(0..3)]);
                options.by_field = rng.gen_bool(0.5);
                options.if_current = !refresh && rng.gen_bool(0.2);
                for _ in 0..rng.gen_range(0..4) {
                    let key = format!("k{:02}", rng.gen_range(0..40));
                    let record = main.data().unwrap().state.get(&key).unwrap();
                    let version = record.as_ref().and_then(Record::version);
                    let expected = match version {
                        Some(_) if rng.gen_bool(0.1) => Expected::Missing,
                        Some(version) => Expected::Version(version),
                        None => Expected::Missing,
                    };
                    let side = [Side::Branch, Side::Parent][rng.gen_range(0..2)];
                    options.resolved.insert(key, (expected, side));
                }

                let earlier = [child.data().unwrap(), main.data().unwrap()];
                let items = rng.gen_range(1..12);
                let preview = whole_preview(&child, &options, refresh, items).await;
                let merged = match refresh {
                    true => child.refresh(options).await.unwrap(),
                    false => child.merge(options).await.unwrap(),
                };
                let changed = |branch: &Branch, earlier: &BranchData| {
                    let now = branch.data().unwrap();
                    let changes = now.state.changes_since(&earlier.state, Bound::Unbounded);
                    changes.unwrap().collect::<Result<Vec<_>>>().unwrap()
                };
                let changes = [changed(&child, &earlier[0]), changed(&main, &earlier[1])];
                let context = format!("seed {seed}, round {round}, refresh {refresh}");
                match (preview, merged) {
                    (Ok(shown), Merged::Done(count)) => {
                        let expected = match refresh {
                            true => [shown, Vec::new()],
                            false => {
                                assert_eq!(shown.len(), count, "{context}");
                                [Vec::new(), shown]
                            }
                        };
                        assert_eq!(changes, expected, "{context}");
                        done += 1;
                    }
                    (Err(shown), merged) => {
                        assert_eq!(shown, merged, "{context}");
                        assert_eq!(changes, [Vec::new(), Vec::new()], "{context}");
                        refused += 1;
                    }
                    (Ok(_), refused) => panic!("{context}: {refused:?}"),
                }
            }
        }
        assert!(
            done > 200 && refused > 100,
            "{done} done, {refused} refused"
        );
    }

    #[tokio::test]
    async fn comparing_branches_ends_once_it_is_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        let child = engine.main().create_branch(named("child")).await.unwrap();
        child.put(to_key("a"), "1".into()).await.unwrap();
        let (child, main) = (child.data().unwrap(), engine.main().data().unwrap());
        let (state, base) = (&child.state, &child.base);
        let count = |stop: &AtomicBool| {
            let changes = state.changes_until(base, Bound::Unbounded, stop)?;
            changes.collect::<Result<Vec<_>>>()
        };
        let preview = |stop: &AtomicBool| {
            let options = OnConflict::Fail.into();
            let limit = PageLimit::MAX;
            preview(state, base, &main.state, &options, false, "", limit, stop)
        };
        let stop = AtomicBool::new(false);
        assert_eq!(count(&stop).unwrap().len(), 1);
        assert!(preview(&stop).is_ok());
        let halfway = state.changes_until(base, Bound::Unbounded, &stop);
        let mut halfway = halfway.unwrap();
        stop.store(true, SeqCst);
        let is_stopped = |e| matches!(e, DatastoreError::Stopped);
        assert!(is_stopped(halfway.next().unwrap().unwrap_err()));
        assert!(is_stopped(count(&stop).unwrap_err()));
        assert!(is_stopped(preview(&stop).unwrap_err()));
    }

    /// Each agent takes in what is new, counts up in its branch, and merges only if that is still
    /// up to date. Then no count gets lost, though all write the same numbers.
    #[tokio::test(flavor = "multi_thread")]
    async fn agents_that_merge_if_current_lose_no_count() {
        for max_quick_merge in [0, 100_000] {
            let options = Options {
                max_recent_records: 20,
                max_recent_in_main: 20,
                max_quick_merge,
                ..Options::default()
            };
            let dir = tempfile::tempdir().unwrap();
            let engine = LsmEngine::open_with(dir.path(), options).unwrap();
            let main = engine.main();
            main.put(to_key("count"), "0".into()).await.unwrap();
            let mut agents = Vec::new();
            for agent in 0..4 {
                let branch = main.create_branch(named(&format!("a{agent}"))).await;
                let branch = branch.unwrap();
                agents.push(tokio::spawn(async move {
                    let mut refused = 0;
                    for round in 0..25 {
                        let own = to_key(format!("a{agent}-{round}"));
                        branch.put(own, "v".into()).await.unwrap();
                        loop {
                            branch.refresh(OnConflict::UseParent).await.unwrap();
                            let count = branch.get("count".into()).await.unwrap().unwrap();
                            let count = count.value.unwrap();
                            let count: u32 = count.as_text().unwrap().parse().unwrap();
                            let next = (count + 1).to_string();
                            branch.put(to_key("count"), next.into()).await.unwrap();
                            let options = MergeOptions {
                                if_current: true,
                                ..OnConflict::Fail.into()
                            };
                            match branch.merge(options).await.unwrap() {
                                Merged::Done(2) => break,
                                Merged::Outdated => refused += 1,
                                other => panic!("{other:?}"),
                            }
                        }
                    }
                    refused
                }));
            }
            let mut refused = 0;
            for agent in agents {
                refused += agent.await.unwrap();
            }
            assert!(refused > 0);
            assert_eq!(read(&engine, "count").await.as_deref(), Some("100"));
        }
    }

    /// Three generations are written to, merged and refreshed at once. Each writer has keys of
    /// its own and counts up, so nothing may ever go back or get lost.
    #[tokio::test(flavor = "multi_thread")]
    async fn refreshes_lose_nothing_while_all_branches_change() {
        for max_quick_merge in [0, 100_000] {
            let options = Options {
                max_recent_records: 100,
                max_recent_in_main: 100,
                max_quick_merge,
                max_log_growth: 200_000,
                ..Options::default()
            };
            let dir = tempfile::tempdir().unwrap();
            let engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
            let main = engine.main();
            let child = main.create_branch(named("child")).await.unwrap();
            let grandchild = child.create_branch(named("grandchild")).await.unwrap();
            let branches = [main, child.clone(), grandchild.clone()];
            let mut writers = Vec::new();
            for (writer, branch) in branches.iter().cycle().take(6).cloned().enumerate() {
                writers.push(tokio::spawn(async move {
                    for i in 0..3000 {
                        let key = format!("{}-{}", writer, i % 300);
                        branch
                            .put(to_key(key.clone()), format!("{:04}", i).into())
                            .await
                            .unwrap();
                        let found = branch.get(key).await.unwrap().unwrap();
                        assert_eq!(found.value, Some(format!("{:04}", i).into()));
                    }
                }));
            }
            let mut rounds = 0;
            while writers.iter().any(|writer| !writer.is_finished()) || rounds < 3 {
                let done = tokio::join!(
                    child.refresh(OnConflict::Fail),
                    grandchild.merge(OnConflict::Fail),
                    grandchild.refresh(OnConflict::Fail),
                    child.merge(OnConflict::Fail),
                    child.refresh(OnConflict::Fail),
                );
                for done in [done.0, done.1, done.2, done.3, done.4] {
                    assert!(matches!(done.unwrap(), Merged::Done(_)));
                }
                rounds += 1;
            }
            for writer in writers {
                writer.await.unwrap();
            }
            grandchild.merge(OnConflict::Fail).await.unwrap();
            child.merge(OnConflict::Fail).await.unwrap();
            for branch in [&child, &grandchild] {
                let left = branch.refresh(OnConflict::Fail).await.unwrap();
                assert_eq!(left, Merged::Done(0));
            }
            check_files(&engine, dir.path()).await;
            drop((engine, child, grandchild, branches));
            let engine = LsmEngine::open_with(dir.path(), options).unwrap();
            for name in ["main", "child", "grandchild"] {
                for writer in 0..6 {
                    for i in 0..300 {
                        let key = format!("{}-{}", writer, i);
                        let found = engine.branch(named(name)).get(key).await.unwrap().unwrap();
                        assert_eq!(found.value, Some(format!("{:04}", 2700 + i).into()));
                    }
                }
            }
        }
    }

    /// Merges wait here because others take both places.
    #[tokio::test]
    async fn a_waiting_merge_never_merges_a_later_branch_of_the_same_name() {
        let options = Options {
            max_recent_records: 100_000,
            max_recent_in_main: 100_000,
            max_quick_merge: 10,
            ..Options::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), options).unwrap();
        let main = engine.main();
        let fill = |branch: Branch, count: usize| async move {
            for i in 0..count.div_ceil(1000) {
                let keys = (0..count.min(1000))
                    .map(|j| Edit::Set(to_key(format!("{}-{}", i, j)), "v".into()));
                let update = Update::new(Vec::new(), keys.collect()).unwrap();
                branch.update(update).await.unwrap();
            }
        };
        for name in ["one", "two"] {
            fill(main.create_branch(named(name)).await.unwrap(), 20_000).await;
        }
        for same in [false, true] {
            // Waits for the two others, or for an earlier merge of the same branch.
            let first = if same { "x" } else { "one" };
            let x = main.create_branch(named("x")).await.unwrap();
            fill(x.clone(), if same { 20_000 } else { 100 }).await;
            let (one, two) = (engine.branch(named(first)), engine.branch(named("two")));
            let (_, _, merged, dropped, created, written) = tokio::join!(
                one.merge(OnConflict::Fail),
                two.merge(OnConflict::Fail),
                x.merge(OnConflict::Fail),
                x.drop_branch(),
                main.create_branch(named("x")),
                x.put(to_key("unasked"), "v".into()),
            );
            dropped.unwrap();
            created.unwrap();
            written.unwrap();
            assert!(matches!(merged, Err(DatastoreError::NoBranch(_))));
            engine.settle().await;
            assert_eq!(read(&engine, "unasked").await, None);
            x.drop_branch().await.unwrap();
        }
    }

    /// Rebuilds what a crash at any point of a step can leave on disk: the log up to some
    /// byte, with the data files from before and after the step.
    #[tokio::test]
    async fn a_crash_at_any_point_leaves_the_state_before_or_after() {
        let tiny = Options {
            max_recent_records: 5,
            max_recent_in_main: 5,
            ..SMALL
        };
        let mut replaced_logs = 0;
        let mut changed_files = 0;
        for seed in 0..2 {
            let dir = tempfile::tempdir().unwrap();
            let log = dir.path().join("wal.log");
            let mut rng = StdRng::seed_from_u64(seed);
            let mut model = empty_model();
            let engine = LsmEngine::open_with(dir.path(), tiny.clone()).unwrap();
            for step in 0..600 {
                let before = model.clone();
                let old_log = fs::read(&log).unwrap();
                let mut files = data_files(dir.path());
                random_step(&engine, &mut model, &mut rng, step).await;
                engine.settle().await;
                let new_log = fs::read(&log).unwrap();
                let new_files = data_files(dir.path());
                let interesting = files != new_files || !new_log.starts_with(&old_log);
                changed_files += usize::from(files != new_files);
                if !interesting && rng.gen_bool(0.97) {
                    continue;
                }
                files.extend(new_files);
                files.extend(files_ending_in(dir.path(), "deleted"));

                let mut logs = vec![old_log.clone(), new_log.clone()];
                if new_log.starts_with(&old_log) {
                    let added = old_log.len()..new_log.len();
                    let batches = added.clone().filter(|i| new_log[*i] == b'\t');
                    logs.extend(batches.map(|i| new_log[..i].to_vec()));
                    if !added.is_empty() {
                        logs.push(new_log[..rng.gen_range(added)].to_vec());
                    }
                } else {
                    replaced_logs += 1;
                }
                for log in logs {
                    let crashed = tempfile::tempdir().unwrap();
                    fs::create_dir(crashed.path().join("sst")).unwrap();
                    fs::write(crashed.path().join("wal.log"), &log).unwrap();
                    for (name, bytes) in &files {
                        fs::write(crashed.path().join("sst").join(name), bytes).unwrap();
                    }
                    let engine = LsmEngine::open_with(crashed.path(), SMALL).unwrap();
                    let is_old = log.len() <= old_log.len() && old_log.starts_with(&log);
                    // The change itself is the first batch that a step adds.
                    let is_new = !is_old
                        && (!log.starts_with(&old_log)
                            || log[old_log.len() + 1..].contains(&b'\t')
                            || log.len() == new_log.len()
                            || new_log[log.len()] == b'\t');
                    check(&engine, if is_new { &model } else { &before }).await;
                    check_files(&engine, crashed.path()).await;
                }
            }
        }
        println!(
            "{} rewritten logs, {} changes of files",
            replaced_logs, changed_files
        );
        assert!(replaced_logs > 5 && changed_files > 40, "too few cases");
    }

    /// Backs up at moments when the content is known, and again while others write.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_backup_is_the_store_at_one_moment() {
        let dir = tempfile::tempdir().unwrap();
        let backups = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        let mut rng = StdRng::seed_from_u64(1);
        let mut model = empty_model();
        for round in 0..8 {
            for step in 0..200 {
                random_step(&engine, &mut model, &mut rng, round * 200 + step).await;
            }
            let to = backups.path().join(round.to_string());
            // The one before has been changed as a store of its own, so some of its files have
            // the same number and another content.
            let before = (round > 0).then(|| backups.path().join((round - 1).to_string()));
            let cancelled = AtomicBool::new(false);
            let made = engine.backup_blocking(&to, before.as_deref(), &cancelled);
            let (written, _) = made.unwrap();
            assert_eq!(written.branches, model.len());
            assert_eq!(crate::check_store(&to).unwrap(), written);
            let copy = LsmEngine::open_with(&to, SMALL).unwrap();
            check(&copy, &model).await;
            // A store of its own, which can go on without the other.
            random_step(&copy, &mut model.clone(), &mut rng, 0).await;
            check(&engine, &model).await;
        }

        // Each writer counts up, so a backup must hold all numbers below its highest.
        let done = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let writers: Vec<_> = (0..8)
            .map(|writer| {
                let (engine, done) = (engine.clone(), done.clone());
                tokio::spawn(async move {
                    for i in 0..1500 {
                        let key = format!("w{}-{:05}", writer, i);
                        engine.put(to_key(key), i.to_string().into()).await.unwrap();
                    }
                    done.fetch_add(1, SeqCst);
                })
            })
            .collect();
        let mut during = 0;
        for round in 0.. {
            let running = done.load(SeqCst) < 8;
            let to = backups.path().join(format!("during{}", round));
            engine.backup(&to).await.unwrap();
            let copy = open(&to).unwrap();
            for writer in 0..8 {
                let prefix = format!("w{}-", writer);
                let (from, end) = (prefix.clone(), format!("w{}.", writer));
                let found = copy
                    .scan(Bound::Included(from), Bound::Excluded(end), usize::MAX)
                    .await
                    .unwrap();
                for (i, record) in found.iter().enumerate() {
                    assert_eq!(record.key, format!("{}{:05}", prefix, i));
                }
                if !running {
                    assert_eq!(found.len(), 1500);
                }
            }
            if !running {
                break;
            }
            during += 1;
        }
        assert!(during > 1, "only {} backups during writes", during);
        for writer in writers {
            writer.await.unwrap();
        }
        check_files(&engine, dir.path()).await;
    }

    #[tokio::test]
    async fn backups_share_only_files_with_the_same_content() {
        let dir = tempfile::tempdir().unwrap();
        let backups = tempfile::tempdir().unwrap();
        // So that there are several files.
        let options = Options {
            max_recent_in_main: 20,
            ..SMALL
        };
        let engine = LsmEngine::open_with(dir.path(), options).unwrap();
        write_keys(&engine, 200).await;
        engine.settle().await;
        let at = |name: &str| backups.path().join(name);
        let make = |name: &str, before: &str| {
            let before = at(before);
            let made = engine.backup_blocking(&at(name), Some(&before), &AtomicBool::new(false));
            let (checked, new) = made.unwrap();
            let log = fs::metadata(at(name).join("wal.log")).unwrap().len();
            assert_eq!(crate::check_store(&at(name)).unwrap(), checked);
            (checked.bytes - log, new - log)
        };
        let (all, new) = make("a", "none");
        assert!(all > 0 && new == all);
        assert_eq!(make("b", "a"), (all, 0));

        // Each is complete without the others.
        fs::remove_dir_all(at("a")).unwrap();
        crate::check_store(&at("b")).unwrap();

        // A damaged file isn't used again. This also damages the backups that share it.
        let name = data_files(&at("b")).into_keys().next_back().unwrap();
        let path = at("b").join("sst").join(name);
        let mut bytes = fs::read(&path).unwrap();
        bytes[30] ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert_eq!(make("c", "b"), (all, bytes.len() as u64));
        bytes.pop();
        fs::write(&path, &bytes).unwrap();
        assert_eq!(make("d", "b"), (all, bytes.len() as u64 + 1));
        assert!(crate::check_store(&at("b")).is_err());

        // Nor is a file that is really somewhere else.
        #[cfg(unix)]
        {
            let elsewhere = at("elsewhere.sst");
            let name = data_files(&at("d")).into_keys().next().unwrap();
            let path = at("d").join("sst").join(name);
            fs::rename(&path, &elsewhere).unwrap();
            std::os::unix::fs::symlink("../../elsewhere.sst", &path).unwrap();
            let (all, new) = make("e", "d");
            assert_eq!(new, fs::metadata(&elsewhere).unwrap().len());
            assert!(new < all);
        }
    }

    #[tokio::test]
    async fn a_failed_backup_leaves_nothing_and_never_replaces_a_folder() {
        let dir = tempfile::tempdir().unwrap();
        let backups = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        write_keys(&engine, 200).await;
        engine.settle().await;
        let to = backups.path().join("b");
        fs::create_dir(&to).unwrap();
        assert!(engine.backup(&to).await.is_err());
        fs::remove_dir(&to).unwrap();

        // Nor does one that is given up.
        let cancelled = AtomicBool::new(true);
        assert!(engine.backup_blocking(&to, None, &cancelled).is_err());
        assert_eq!(fs::read_dir(backups.path()).unwrap().count(), 0);

        // A damaged data file must not end up in a backup.
        let name = data_files(dir.path()).into_keys().next().unwrap();
        let path = dir.path().join("sst").join(name);
        let mut bytes = fs::read(&path).unwrap();
        bytes[30] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert!(engine.backup(&to).await.is_err());
        assert_eq!(fs::read_dir(backups.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn checking_finds_damage_anywhere_and_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        write_keys(&engine, 200).await;
        engine.settle().await;
        let in_use = crate::check_store(dir.path()).unwrap_err().to_string();
        assert!(in_use.contains("a running server uses this folder"));
        let copies = tempfile::tempdir().unwrap();
        let to = copies.path().join("b");
        engine.backup(&to).await.unwrap();

        let log = to.join("wal.log");
        let mut paths = vec![log.clone()];
        paths.extend(
            data_files(&to)
                .into_keys()
                .map(|name| to.join("sst").join(name)),
        );
        for path in paths {
            if path.ends_with("00.sst") {
                continue;
            }
            let good = fs::read(&path).unwrap();
            for position in (0..good.len()).step_by(good.len() / 50 + 1) {
                let mut bad = good.clone();
                bad[position] ^= 1;
                fs::write(&path, &bad).unwrap();
                assert!(
                    crate::check_store(&to).is_err(),
                    "{:?} at {}",
                    path,
                    position
                );
                assert_eq!(fs::read(&path).unwrap(), bad);
            }
            fs::remove_file(&path).unwrap();
            assert!(crate::check_store(&to).is_err());
            fs::write(&path, good).unwrap();
        }
        crate::check_store(&to).unwrap();
    }

    /// Overwrites the same keys without a pause, so that many are written again while a data
    /// file with their previous records is on its way.
    #[tokio::test(flavor = "multi_thread")]
    async fn keeps_what_is_written_while_a_data_file_is_made() {
        let options = Options {
            max_recent_records: 200,
            max_recent_in_main: 200,
            max_log_growth: u64::MAX,
            ..Options::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
        let writers: Vec<_> = (0..16)
            .map(|writer| {
                let engine = engine.clone();
                tokio::spawn(async move {
                    for i in 0..1000 {
                        // Some stay the same for a while, and some are only written once.
                        let key = format!("{}-{}", writer, if i % 3 == 0 { i } else { i % 20 });
                        engine
                            .put(to_key(key.clone()), i.to_string().into())
                            .await
                            .unwrap();
                        assert_eq!(read(&engine, &key).await, Some(i.to_string()));
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.await.unwrap();
        }
        drop(engine);

        let log = fs::read_to_string(dir.path().join("wal.log")).unwrap();
        let with_newer = log
            .lines()
            .filter(|line| line.contains("flush_older") && !line.contains("\"newer\":[]"))
            .count();
        assert!(
            with_newer > 3,
            "only {} files with newer records",
            with_newer
        );
        let engine = LsmEngine::open_with(dir.path(), options).unwrap();
        for writer in 0..16 {
            let mut expected = BTreeMap::new();
            for i in 0..1000 {
                expected.insert(if i % 3 == 0 { i } else { i % 20 }, i);
            }
            for (key, value) in expected {
                let found = read(&engine, &format!("{}-{}", writer, key)).await;
                assert_eq!(found, Some(value.to_string()));
            }
        }
    }

    /// The branch was made between the first file and the others, so these can't be merged
    /// until it no longer needs the first one by itself.
    #[tokio::test]
    async fn files_are_merged_once_no_branch_keeps_them_apart() {
        for refresh in [false, true] {
            let options = Options {
                max_recent_records: 100,
                max_recent_in_main: 100,
                ..Options::default()
            };
            let dir = tempfile::tempdir().unwrap();
            let engine = LsmEngine::open_with(dir.path(), options).unwrap();
            let main = engine.main();
            let count_files = || engine.branches.read().unwrap().files().count();
            put_many(&main, "0-", 101).await;
            engine.settle().await;
            let child = main.create_branch(named("child")).await.unwrap();
            for i in 1..4 {
                put_many(&main, &format!("{}-", i), 101).await;
                engine.settle().await;
            }
            assert_eq!(count_files(), 4);
            if refresh {
                child.refresh(OnConflict::Fail).await.unwrap();
            } else {
                child.drop_branch().await.unwrap();
            }
            engine.settle().await;
            assert_eq!(count_files(), 1, "refresh: {}", refresh);
        }
    }

    #[tokio::test]
    async fn deleting_data_frees_its_space() {
        for compressible in [false, true] {
            let options = Options {
                max_recent_records: 100,
                max_recent_in_main: 100,
                ..Options::default()
            };
            let dir = tempfile::tempdir().unwrap();
            let engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
            let used = || data_files(dir.path()).values().map(Vec::len).sum::<usize>();
            for i in 0..4000 {
                let value = if compressible {
                    "v".repeat(1000)
                } else {
                    noise(1000)
                };
                engine
                    .put(to_key(format!("k{:04}", i)), value.into())
                    .await
                    .unwrap();
            }
            let old = engine.main().create_branch(named("old")).await.unwrap();
            for i in 0..4000 {
                engine.delete(format!("k{:04}", i)).await.unwrap();
            }
            engine.settle().await;
            if !compressible {
                assert!(used() > 3_900_000, "the branch still has the data");
            }
            for i in (0..4000).step_by(100) {
                assert!(old.get(format!("k{:04}", i)).await.unwrap().is_some());
            }

            old.drop_branch().await.unwrap();
            engine.settle().await;
            assert!(used() < 100_000, "{} bytes are still used", used());
            assert_eq!(read(&engine, "k0000").await, None);
            engine.put(to_key("k0000"), "new".into()).await.unwrap();
            drop((engine, old));
            let engine = LsmEngine::open_with(dir.path(), options).unwrap();
            assert_eq!(read(&engine, "k0000").await.as_deref(), Some("new"));
            let main = engine.main();
            let all = main.scan(Bound::Unbounded, Bound::Unbounded, 9999).await;
            assert_eq!(all.unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn deleting_data_frees_its_space_on_a_disk_that_is_nearly_full() {
        let options = Options {
            max_recent_records: 100,
            max_recent_in_main: 100,
            // Else the log could get shorter during the test, and leave more space.
            max_log_growth: u64::MAX / 2,
            ..Options::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let disk = Disk::watch(dir.path());
        let engine = LsmEngine::open_with(dir.path(), options).unwrap();
        let main = engine.main();
        // Files are written after 101 records, so none are left in memory.
        for i in 0..303 {
            main.put(to_key(format!("large{i}")), noise(10_000).into())
                .await
                .unwrap();
        }
        engine.settle().await;
        let used = || -> usize { data_files(dir.path()).values().map(Vec::len).sum() };
        let before = used();
        // Less is free than a single file takes up, but what is left after the deletes fits.
        disk.leave_space(before as u64 / 3);
        let deletes = (10..303).map(|i| Edit::Delete(format!("large{i}")));
        let update = Update::new(Vec::new(), deletes.collect()).unwrap();
        main.update(update).await.unwrap();
        put_many(&main, "small", 300).await;
        engine.settle().await;
        assert!(used() < before / 4, "{} of {before} bytes", used());
        for i in 0..10 {
            assert!(read(&engine, &format!("large{i}")).await.is_some());
        }
    }

    /// Also if nobody writes any more, so that no new file leads to it.
    #[tokio::test]
    async fn merges_that_lacked_space_start_once_the_pause_is_over() {
        // The fourth file leads to a merge that fails, and a fifth to one that has to wait.
        // In the last case the second try fails, too.
        tokio::join!(
            retries_merges_of(4, 1),
            retries_merges_of(5, 1),
            retries_merges_of(4, 2),
        );
    }

    async fn retries_merges_of(count: usize, failures: u64) {
        let options = Options {
            max_recent_records: 100,
            max_recent_in_main: 100,
            max_log_growth: u64::MAX / 2,
            min_merge_pause: Duration::from_secs(3),
            ..Options::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let disk = Disk::watch(dir.path());
        let engine = LsmEngine::open_with(dir.path(), options).unwrap();
        disk.leave_space(0);
        let main = engine.main();
        for file in 0..count {
            for i in 0..101 {
                let key = to_key(format!("{file}-{i}"));
                main.put(key, noise(1000).into()).await.unwrap();
            }
            engine.settle().await;
        }
        let files = || data_files(dir.path()).len();
        assert_eq!(files(), count);
        let started = Instant::now();
        while engine.metrics.data_file_failures.get() < failures {
            assert!(started.elapsed() < Duration::from_secs(20), "no second try");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(files(), count);
        disk.leave_space(1 << 30);
        let started = Instant::now();
        while files() > 1 {
            assert!(started.elapsed() < Duration::from_secs(20), "no merge");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[test]
    fn merges_that_keep_failing_are_tried_less_and_less_often() {
        let delay = |pause, failed| retry_delay(Duration::from_secs(pause), failed).as_secs();
        assert_eq!(
            [0, 1, 2, 3].map(|failed| delay(10, failed)),
            [10, 10, 20, 40]
        );
        assert_eq!(delay(10, u32::MAX), 3600);
        // Large ones take up at most a hundredth of the time.
        assert_eq!(delay(3000, 2), 6000);
        assert_eq!(delay(3000, 100), 30_000);
    }

    /// Each check of the same files would read samples of them again.
    #[tokio::test]
    async fn files_that_are_not_worth_merging_are_checked_once() {
        let options = Options {
            max_recent_records: 100,
            max_recent_in_main: 100,
            ..Options::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), options).unwrap();
        let main = engine.main();
        for i in 0..101 {
            let value = "v".repeat(10_000);
            main.put(to_key(format!("large{}", i)), value.into())
                .await
                .unwrap();
        }
        engine.settle().await;
        put_many(&main, "small", 101).await;
        engine.settle().await;
        let mut old = Vec::new();
        for i in 0..10 {
            old.push(
                main.create_branch(named(&format!("old{}", i)))
                    .await
                    .unwrap(),
            );
        }
        put_many(&main, "small", 101).await;
        engine.settle().await;

        // Each check takes a number for the file that it may write. The write shows the number.
        let next_file = || async {
            main.put(to_key("small0"), "v".into()).await.unwrap();
            engine.branches.read().unwrap().next_file
        };
        let before = next_file().await;
        for branch in &old[1..] {
            branch.drop_branch().await.unwrap();
            engine.settle().await;
        }
        for i in 0..50 {
            let branch = main
                .create_branch(named(&format!("short{}", i)))
                .await
                .unwrap();
            branch
                .put(to_key("small0"), i.to_string().into())
                .await
                .unwrap();
            branch.merge(OnConflict::Fail).await.unwrap();
            branch.drop_branch().await.unwrap();
            engine.settle().await;
        }
        assert_eq!(next_file().await, before);
        // Now there is a longer run of files, so that is a new question.
        old[0].drop_branch().await.unwrap();
        engine.settle().await;
        assert_eq!(next_file().await, before.next());
    }

    #[tokio::test]
    async fn small_changes_do_not_rewrite_large_values_that_stay() {
        let options = Options {
            max_recent_records: 100,
            max_recent_in_main: 100,
            ..Options::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), options).unwrap();
        let write = |round: usize, prefix: &'static str, size: usize| {
            let engine = engine.clone();
            async move {
                for i in 0..110 {
                    let value = format!("{}{}", round, noise(size));
                    engine
                        .put(to_key(format!("{}{}", prefix, i)), value.into())
                        .await
                        .unwrap();
                }
            }
        };
        write(0, "document", 50_000).await;
        for round in 0..4 {
            write(round, "counter", 1).await;
        }
        engine.settle().await;
        let large = || {
            let mut files = data_files(dir.path());
            files.retain(|_, bytes| bytes.len() > 1_000_000);
            files.into_keys().collect::<Vec<_>>()
        };
        let before = large();
        assert_eq!(before.len(), 1);
        for round in 0..40 {
            write(round, "counter", 1).await;
            engine.settle().await;
            assert_eq!(large(), before, "round {}", round);
        }
        // But not if a large part of them has been replaced.
        write(1, "document", 1).await;
        write(2, "counter", 1).await;
        engine.settle().await;
        assert!(large().is_empty());
    }

    #[tokio::test]
    async fn old_branches_do_not_keep_a_copy_of_the_data_each() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(
            dir.path(),
            Options {
                max_recent_records: 200,
                max_recent_in_main: 200,
                ..Options::default()
            },
        )
        .unwrap();
        let mut rng = StdRng::seed_from_u64(1);
        let mut needed: std::collections::HashSet<(String, u128)> = Default::default();
        for round in 0..30 {
            for _ in 0..1000 {
                let key = format!("k{:04}", rng.gen_range(0..5000));
                engine.put(to_key(key), noise(100).into()).await.unwrap();
            }
            let name = format!("b{}", round);
            let branch = engine.main().create_branch(named(&name)).await.unwrap();
            let records = branch
                .scan(Bound::Unbounded, Bound::Unbounded, usize::MAX)
                .await
                .unwrap();
            needed.extend(records.into_iter().map(|r| (r.key, r.timestamp)));
        }
        engine.settle().await;
        let used: usize = data_files(dir.path()).values().map(Vec::len).sum();
        let needed = needed.len() * 140;
        assert!(used < 3 * needed, "{} bytes used, {} needed", used, needed);
    }

    #[tokio::test]
    async fn keys_that_could_not_be_set_today_can_be_read_and_deleted() {
        let dir = tempfile::tempdir().unwrap();
        drop(open(dir.path()).unwrap());
        let old = [String::new(), "\0k".to_string(), "k".repeat(20_000)];
        for key in &old {
            assert!(key.parse::<Key>().is_err());
            append_to_log(
                dir.path(),
                &Record {
                    key: key.clone(),
                    value: Some("old".into()),
                    timestamp: 1,
                },
            );
        }
        // Enough to get them into a data file.
        let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        write_keys(&engine, 200).await;
        engine.settle().await;
        for key in &old {
            assert_eq!(read(&engine, key).await.as_deref(), Some("old"));
            assert!(engine.delete(key.clone()).await.unwrap());
        }
        drop(engine);
        let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        for key in &old {
            assert_eq!(read(&engine, key).await, None);
        }
        assert_keys(&engine, 200).await;
    }

    /// Hands over commands directly, so that they are sure to share one batch.
    #[tokio::test]
    async fn commands_in_one_batch_see_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        let write = |branch: &str, value: Option<&str>| {
            let branch = engine.branch(named(branch));
            let change = value.map_or(Edit::Delete("k".into()), |value| set("k", value));
            async move { branch.write(change).await }
        };
        let main = engine.main();
        let results = tokio::join!(
            write("main", None),
            write("main", Some("a")),
            main.create_branch(named("b")),
            write("b", None),
            write("b", None),
            write("main", None),
            write("main", Some("a")),
            async { engine.branch(named("b")).merge(OnConflict::Fail).await },
            write("main", None),
        );
        assert!(!results.0.unwrap());
        assert!(results.1.unwrap());
        results.2.unwrap();
        assert!(results.3.unwrap());
        assert!(!results.4.unwrap());
        assert!(results.5.unwrap());
        assert!(results.6.unwrap());
        assert_eq!(results.7.unwrap(), Merged::Done(1));
        assert!(!results.8.unwrap());
        assert_eq!(read(&engine, "k").await, None);
    }

    fn set(key: &str, value: &str) -> Edit {
        Edit::Set(to_key(key), value.into())
    }

    async fn version(branch: &Branch, key: &str) -> Option<Version> {
        branch.get(key.to_string()).await.unwrap()?.version()
    }

    #[tokio::test]
    async fn updates_change_all_keys_or_none() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path()).unwrap();
        let branch = engine.main().create_branch(named("b")).await.unwrap();
        for branch in [engine.main(), branch] {
            branch.put(to_key("a"), "1".into()).await.unwrap();
            let read = version(&branch, "a").await.unwrap();
            let conditions = vec![
                ("a".into(), Expected::Version(read)),
                ("b".into(), Expected::Missing),
            ];
            let changes = vec![set("a", "1"), set("b", "2"), Edit::Delete("none".into())];
            let update = Update::new(conditions, changes).unwrap();
            let updated = branch.update(update.clone()).await.unwrap();
            let Updated::Done { versions, written } = updated else {
                panic!("{updated:?}");
            };
            assert_eq!(written, 2);
            for found in &versions {
                assert_eq!(found.version, version(&branch, &found.key).await);
            }
            // The value of `a` is the same, but it was written since.
            assert_ne!(versions[0].version, Some(read));
            assert_eq!(versions[2].version, None);
            let refused = branch.update(update).await.unwrap();
            assert_eq!(refused, Updated::Refused(versions[..2].to_vec()));

            // Deleting and writing the same value again doesn't bring the version back.
            branch.delete("a".into()).await.unwrap();
            branch.put(to_key("a"), "1".into()).await.unwrap();
            let now = version(&branch, "a").await;
            assert!(now.is_some() && now != versions[0].version);
        }
        let repeated = Update::new(Vec::new(), vec![set("a", "x"), set("a", "y")]);
        assert!(matches!(repeated, Err(DatastoreError::RepeatedKey(_))));
    }

    #[tokio::test]
    async fn versions_stay_the_same_across_flushes_restarts_and_new_branches() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        engine.put(to_key("a"), "1".into()).await.unwrap();
        let first = version(&engine.main(), "a").await;
        write_keys(&engine, 200).await;
        engine.settle().await;
        assert_eq!(version(&engine.main(), "a").await, first);
        drop(engine);
        let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        assert_eq!(version(&engine.main(), "a").await, first);

        // A merge that doesn't change a key leaves its version alone too.
        let branch = engine.main().create_branch(named("b")).await.unwrap();
        assert_eq!(version(&branch, "a").await, first);
        branch.put(to_key("other"), "1".into()).await.unwrap();
        branch.merge(OnConflict::Fail).await.unwrap();
        assert_eq!(version(&engine.main(), "a").await, first);
        branch.put(to_key("a"), "2".into()).await.unwrap();
        branch.merge(OnConflict::Fail).await.unwrap();
        assert_ne!(version(&engine.main(), "a").await, first);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn conditional_updates_lose_no_increments() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        let counters = ["x", "y"];
        let tasks: Vec<_> = (0..16)
            .map(|_| {
                let main = engine.main();
                tokio::spawn(async move {
                    let mut done = 0;
                    while done < 25 {
                        let (mut conditions, mut changes) = (Vec::new(), Vec::new());
                        for key in counters {
                            let found = main.get(key.into()).await.unwrap();
                            let expected = found
                                .as_ref()
                                .and_then(Record::version)
                                .map_or(Expected::Missing, Expected::Version);
                            let count = found.map_or(0, |r| {
                                r.value.unwrap().as_text().unwrap().parse().unwrap()
                            });
                            conditions.push((key.into(), expected));
                            changes.push(set(key, &(count + 1u32).to_string()));
                        }
                        let update = Update::new(conditions, changes).unwrap();
                        let updated = main.update(update).await.unwrap();
                        done += usize::from(matches!(updated, Updated::Done { .. }));
                        // Reads never see half of an update.
                        let all = main
                            .scan(Bound::Included("x".into()), Bound::Unbounded, 2)
                            .await
                            .unwrap();
                        assert_eq!(all[0].value, all[1].value);
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        for key in counters {
            assert_eq!(read(&engine, key).await.as_deref(), Some("400"));
        }
    }

    /// Refusing because of a change that then can't be saved would be wrong.
    #[tokio::test]
    async fn an_update_is_not_refused_because_of_an_unsaved_change() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::with_unwritable_log(dir.path());
        let main = engine.main();
        let update = Update::single(set("k", "second"), Some(Expected::Missing));
        // Hands both over before the writer can answer either, so that they mostly share a
        // batch. In one of their own, each fails too.
        let (first, second) =
            tokio::join!(main.put(to_key("k"), "first".into()), main.update(update));
        assert!(first.is_err() && second.is_err());
    }

    #[tokio::test]
    async fn rejects_a_name_that_is_taken() {
        let dir = tempfile::tempdir().unwrap();
        let main = open(dir.path()).unwrap().main();
        assert!(matches!(
            main.create_branch(named("main")).await,
            Err(DatastoreError::BranchExists(_))
        ));
    }
}
