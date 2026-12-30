//! Copying a running store to another server, and keeping the copy up to date.
//!
//! The copy, or follower, gets the same log entries as the store that it follows, the leader, in
//! the same batches. Data files never change and keep their numbers, so it gets each file before
//! the entry that names it, and an entry means the same in both stores. For that, a follower
//! never writes or merges data files by itself. It only shortens its own log.
//!
//! Each time it connects, it gets the whole saved state, as in a backup, but only the data files
//! that it doesn't have. From then on it gets each batch once the leader has saved it. The leader
//! doesn't wait for that, so a follower can miss the last moments before the leader fails.
//!
//! What is sent keeps the data files that it needs, even if no branch of the leader uses them
//! any more.

use std::collections::{HashMap, HashSet};
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use super::branches::{Branches, Loader, SavedLog};
use super::disk::File;
use super::folder::{Folder, Temporary};
use super::history::History;
use super::ids::FileId;
use super::lsm::{LsmEngine, Options};
use super::table::{sync_dir, Table};
use super::tables::DataFile;
use super::wal::{is_known_start, parse_lines, SYNC_EVERY};
use crate::error::DatastoreError;
use crate::Result;

/// Tells data files with the same number apart, in case two stores have one history and still
/// went different ways. That happens if somebody copies a data folder, or puts back an old one.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileStamp {
    number: FileId,
    pub size: u64,
    /// The checksum of its index, which has the keys and sizes of its blocks.
    index: u32,
}

impl FileStamp {
    fn of(table: &Table) -> FileStamp {
        FileStamp {
            number: table.id,
            size: table.size(),
            index: table.index_crc(),
        }
    }
}

/// What a follower has already.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Held {
    /// The history that it follows, if it has got anything yet.
    pub history: Option<String>,
    /// The number of the batch that comes next. It has all before that.
    next_batch: u64,
    pub files: Vec<FileStamp>,
}

/// A batch that the leader has saved.
pub struct SavedBatch {
    pub number: u64,
    pub lines: Vec<u8>,
    /// The data files that it names for the first time.
    pub files: Vec<Arc<DataFile>>,
    /// When it was saved.
    pub at: Instant,
}

/// Where the writer thread puts the batches for one follower.
pub struct FeedSender {
    batches: mpsc::UnboundedSender<Arc<SavedBatch>>,
    queued: Arc<AtomicU64>,
    max_queued: u64,
}

impl FeedSender {
    pub fn new(max_queued: u64) -> (FeedSender, FeedReceiver) {
        let (sender, batches) = mpsc::unbounded_channel();
        let queued = Arc::new(AtomicU64::new(0));
        let sender = FeedSender {
            batches: sender,
            queued: queued.clone(),
            max_queued,
        };
        (sender, FeedReceiver { batches, queued })
    }

    /// Returns false if the follower is gone, or too far behind. Then it has to start over.
    pub fn send(&self, batch: &Arc<SavedBatch>) -> bool {
        let len = batch.lines.len() as u64;
        // One batch can be larger than the limit, and starting over wouldn't change that.
        let queued = self.queued.fetch_add(len, SeqCst);
        (queued == 0 || queued + len <= self.max_queued) && self.batches.send(batch.clone()).is_ok()
    }
}

pub struct FeedReceiver {
    batches: mpsc::UnboundedReceiver<Arc<SavedBatch>>,
    queued: Arc<AtomicU64>,
}

/// What the writer thread has for a new feed, all from the same moment.
pub struct FeedStart {
    pub history: History,
    pub state: Branches,
    pub next_batch: u64,
    pub receiver: FeedReceiver,
}

/// All that a follower needs, in the order in which it needs it.
pub struct Feed {
    history: String,
    /// The number of the batch after the state.
    next_batch: u64,
    /// The files of the state that the follower doesn't have.
    files: std::vec::IntoIter<Arc<DataFile>>,
    state: Option<Branches>,
    saved: Option<SavedLog>,
    receiver: FeedReceiver,
    /// The batch that is being sent, and how many of its files have been.
    current: Option<(Arc<SavedBatch>, usize)>,
}

pub enum Part {
    /// A data file for the state, or for the next batch.
    File(FileToSend),
    /// A part of the saved state.
    State(Vec<u8>),
    /// That was all of the state. The next batch has this number.
    Complete(u64),
    /// Changes since then.
    Batch(Arc<SavedBatch>),
}

/// The file stays there until this is dropped.
pub struct FileToSend(Arc<DataFile>);

impl FileToSend {
    pub fn stamp(&self) -> FileStamp {
        FileStamp::of(self.0.table())
    }

    pub fn open(&self) -> io::Result<impl Read + Send + use<>> {
        File::open(self.0.table().path())
    }
}

impl Feed {
    pub(super) fn new(start: FeedStart, held: Held) -> Result<Feed> {
        let FeedStart {
            history,
            state,
            next_batch,
            receiver,
        } = start;
        if let Some(name) = &held.history {
            if !history.includes(name, held.next_batch) {
                return Err(DatastoreError::OtherHistory);
            }
            if held.next_batch > next_batch {
                return Err(DatastoreError::CopyIsAhead);
            }
        }
        let held: HashMap<FileId, FileStamp> =
            held.files.into_iter().map(|f| (f.number, f)).collect();
        let mut missing = Vec::new();
        for file in state.files() {
            match held.get(&file.id) {
                None => missing.push(file.clone()),
                Some(held) if *held == FileStamp::of(file.table()) => {}
                Some(_) => return Err(DatastoreError::OtherHistory),
            }
        }
        Ok(Feed {
            history: history.name.ok_or(DatastoreError::OtherHistory)?,
            next_batch,
            files: missing.into_iter(),
            state: Some(state),
            saved: None,
            receiver,
            current: None,
        })
    }

    pub fn history(&self) -> &str {
        &self.history
    }

    /// When the batch was saved that the last file belongs to, if it isn't one for the state.
    pub fn current(&self) -> Option<Instant> {
        self.current.as_ref().map(|(batch, _)| batch.at)
    }

    /// Waits for the next part. `None` means that the leader has stopped, or that the follower was
    /// too slow and has to start over. A call that is cancelled loses nothing.
    pub async fn next(&mut self) -> Result<Option<Part>> {
        if let Some(file) = self.files.next() {
            return Ok(Some(Part::File(FileToSend(file))));
        }
        if let Some(state) = self.state.clone() {
            self.saved = Some(tokio::task::spawn_blocking(move || state.save(u64::MAX)).await??);
            self.state = None;
        }
        if let Some(saved) = &mut self.saved {
            if let Some(lines) = saved.next() {
                return Ok(Some(Part::State(lines?)));
            }
            self.saved = None;
            return Ok(Some(Part::Complete(self.next_batch)));
        }
        if self.current.is_none() {
            let Some(batch) = self.receiver.batches.recv().await else {
                return Ok(None);
            };
            self.receiver
                .queued
                .fetch_sub(batch.lines.len() as u64, SeqCst);
            self.current = Some((batch, 0));
        }
        let Some((batch, sent)) = &mut self.current else {
            return Ok(None);
        };
        if let Some(file) = batch.files.get(*sent) {
            *sent += 1;
            return Ok(Some(Part::File(FileToSend(file.clone()))));
        }
        let batch = batch.clone();
        self.current = None;
        Ok(Some(Part::Batch(batch)))
    }
}

/// How much a copy reads ahead while it saves what came before.
const MAX_UNSAVED: usize = 16 * 1024 * 1024;

/// The batches that a copy is saving.
#[derive(Default)]
struct Unsaved {
    state: Mutex<UnsavedState>,
    changed: Condvar,
}

#[derive(Default)]
struct UnsavedState {
    bytes: usize,
    batches: usize,
    /// Why one could not be saved. Those after it can't be either.
    error: Option<DatastoreError>,
}

impl Unsaved {
    /// Waits until there are fewer than `batches` and at most this many bytes, or an error.
    fn wait(&self, batches: usize, bytes: usize) -> Result<()> {
        let state = self.state.lock().unwrap();
        let too_many = |state: &mut UnsavedState| {
            state.error.is_none() && (state.batches >= batches || state.bytes > bytes)
        };
        let mut state = self.changed.wait_while(state, too_many).unwrap();
        state.error.take().map_or(Ok(()), Err)
    }

    /// Waits until none is left, and forgets errors.
    fn wait_for_all(&self) {
        let state = self.state.lock().unwrap();
        let left = |state: &mut UnsavedState| state.batches > 0;
        self.changed.wait_while(state, left).unwrap().error = None;
    }
}

/// Takes note of how saving one batch ends, also if nobody tells.
pub(super) struct Saving {
    unsaved: Arc<Unsaved>,
    bytes: usize,
    on_saved: Option<Box<dyn FnOnce() + Send>>,
    outcome: Result<()>,
}

impl Saving {
    pub fn ended(mut self, outcome: Result<()>) {
        self.outcome = outcome;
    }
}

impl Drop for Saving {
    fn drop(&mut self) {
        let outcome = std::mem::replace(&mut self.outcome, Ok(()));
        if let (Ok(()), Some(on_saved)) = (&outcome, self.on_saved.take()) {
            on_saved();
        }
        let mut state = self.unsaved.state.lock().unwrap();
        state.bytes -= self.bytes;
        state.batches -= 1;
        if let Err(e) = outcome {
            state.error.get_or_insert(e);
        }
        self.unsaved.changed.notify_all();
    }
}

/// A store that is a copy of another one. Its methods read and write files and wait for that, so
/// async code should call them on a thread for blocking work.
///
/// After an error, the follower has to start over with `reconnect`. It still has a state that the
/// leader had, and reads go on.
pub struct Follower {
    engine: LsmEngine,
    dir: PathBuf,
    folder: Folder,
    history: Option<String>,
    /// Files that no entry has named yet.
    received: HashMap<FileId, Arc<DataFile>>,
    /// The state that is being received.
    loading: Option<Loader>,
    unsaved: Arc<Unsaved>,
}

impl Follower {
    /// Opens the copy, or starts one in an empty folder. A folder with data of its own is refused,
    /// because that would be lost. To make the copy a store of its own, open it as such.
    pub fn open(path: impl Into<PathBuf>, options: Options) -> Result<Follower> {
        let dir = path.into();
        let (engine, folder) = LsmEngine::open_follower(&dir, options)?;
        let history = History::read(&dir)?.and_then(|history| history.name);
        Ok(Follower {
            engine,
            dir,
            folder,
            history,
            received: HashMap::new(),
            loading: None,
            unsaved: Arc::default(),
        })
    }

    /// The store, to read from it.
    pub fn engine(&self) -> &LsmEngine {
        &self.engine
    }

    /// Prepares for a new `Feed`, and returns what the leader needs to know for that.
    pub fn reconnect(&mut self) -> Held {
        self.unsaved.wait_for_all();
        self.loading = None;
        let state = self.engine.state();
        let files = state.files().chain(self.received.values());
        Held {
            history: self.history.clone(),
            next_batch: self.engine.next_batch(),
            files: files.map(|file| FileStamp::of(file.table())).collect(),
        }
    }

    /// Takes in the name of the leader's history, which comes first. `Feed::new` has checked that
    /// it goes on from the one that this copy has.
    pub fn begin(&mut self, history: &str) -> Result<()> {
        if self.history.as_deref() != Some(history) {
            let name = Some(history.to_string());
            History {
                name: name.clone(),
                follows: true,
                earlier: Vec::new(),
            }
            .save(&self.dir)?;
            self.history = name;
        }
        Ok(())
    }

    /// Saves a data file, and checks all of it.
    pub fn receive_file(&mut self, stamp: FileStamp, from: impl Read) -> Result<()> {
        let id = stamp.number;
        // One from an earlier attempt.
        self.received.remove(&id);
        if self.engine.state().uses_file(id) {
            return Err(DatastoreError::OtherHistory);
        }
        let path = self.folder.path_of(id);
        let temporary = self.folder.path.join(format!("{}.sst.tmp", id));
        let mut file = File::create(&temporary)?;
        // Removes it if anything fails.
        let renamed = Temporary::new(temporary.clone());
        let mut from = from.take(stamp.size);
        let mut piece = Vec::with_capacity(stamp.size.min(SYNC_EVERY as u64) as usize);
        while (&mut from)
            .take(SYNC_EVERY as u64)
            .read_to_end(&mut piece)?
            > 0
        {
            file.write_all(&piece)?;
            file.sync_data()?;
            piece.clear();
        }
        if from.limit() > 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }
        file.flush()?;
        file.sync_all()?;
        drop(file);
        let received = Table::open(id, &temporary, &self.folder.open_files)
            .and_then(|table| table.check().map(|_| FileStamp::of(&table)));
        // It would still be found by its number, also after an error.
        self.folder.open_files.close(id);
        if received? != stamp {
            return Err(DatastoreError::Corrupt(format!(
                "data file {} has changed on its way here",
                id
            )));
        }
        renamed.rename(&path)?;
        sync_dir(&self.folder.path)?;
        let table = Table::open(id, &path, &self.folder.open_files)?;
        self.received.insert(id, Arc::new(DataFile::from(table)));
        Ok(())
    }

    /// Takes in a part of the leader's saved state. Reads see it once it is complete.
    pub fn receive_state(&mut self, lines: &[u8]) -> Result<()> {
        let entries = parse_lines(lines)?;
        let loader = match &mut self.loading {
            Some(loader) => loader,
            none => {
                if !entries.first().is_some_and(is_known_start) {
                    return Err(DatastoreError::Corrupt(
                        "the other server has another version of Tortoise".to_string(),
                    ));
                }
                let state = self.engine.state();
                let files = state.files().chain(self.received.values()).cloned();
                none.insert(Loader::new(&self.folder, files, false))
            }
        };
        entries.into_iter().try_for_each(|entry| loader.add(entry))
    }

    /// The state is complete, so it takes the place of what was there. The next batch has this
    /// number.
    pub fn complete(&mut self, next_batch: u64) -> Result<()> {
        let loader = self.loading.take();
        let missing = || DatastoreError::Corrupt("the saved state is missing".to_string());
        let state = loader.ok_or_else(missing)?.finish()?;
        if let Some(file) = state.files().find(|file| !file.is_open()) {
            return Err(not_received(file.id));
        }
        self.engine.replace_state(state, next_batch)?;
        let state = self.engine.state();
        for (id, file) in self.received.drain() {
            if !state.uses_file(id) {
                file.delete();
            }
        }
        Ok(())
    }

    /// Takes in a batch of changes. Once it is saved, reads see it and `on_saved` is called. This
    /// only waits for that if too much is on its way, so an error can come from an earlier batch.
    pub fn apply(
        &mut self,
        number: u64,
        lines: Vec<u8>,
        on_saved: impl FnOnce() + Send + 'static,
    ) -> Result<()> {
        self.unsaved.wait(usize::MAX, MAX_UNSAVED)?;
        let entries = parse_lines(&lines)?;
        let mut files = Vec::new();
        for id in entries.iter().filter_map(|entry| entry.new_file()) {
            files.push(self.received.remove(&id).ok_or_else(|| not_received(id))?);
        }
        // Batches don't come with files that they don't name.
        debug_assert!(self.received.is_empty());
        let bytes = lines.len();
        {
            let mut state = self.unsaved.state.lock().unwrap();
            state.bytes += bytes;
            state.batches += 1;
        }
        let saving = Saving {
            unsaved: self.unsaved.clone(),
            bytes,
            on_saved: Some(Box::new(on_saved)),
            outcome: Err(DatastoreError::WriteFailed(
                "the log writer has stopped".to_string(),
            )),
        };
        self.engine.apply_batch(
            SavedBatch {
                number,
                lines,
                files,
                at: Instant::now(),
            },
            entries,
            saving,
        );
        Ok(())
    }

    /// Whether any batch could not be saved so far. Doesn't wait.
    pub fn check(&self) -> Result<()> {
        self.unsaved.wait(usize::MAX, usize::MAX)
    }

    /// Waits until all batches are saved.
    pub fn finish(&self) -> Result<()> {
        self.unsaved.wait(1, usize::MAX)
    }
}

fn not_received(id: FileId) -> DatastoreError {
    DatastoreError::Corrupt(format!("data file {} was not sent", id))
}

/// Deletes the files that only the state before had, once nothing reads them any more.
pub(super) fn delete_unused(before: &Branches, now: &Branches) {
    let kept: HashSet<FileId> = now.files().map(|file| file.id).collect();
    for file in before.files().filter(|file| !kept.contains(&file.id)) {
        file.delete();
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::path::Path;
    use std::time::{Duration, Instant};

    use futures_util::FutureExt;
    use rand::{rngs::StdRng, Rng, SeedableRng};
    use tempfile::tempdir;
    use tokio::task::block_in_place;

    use super::super::change_log::tests::Mirror;
    use super::super::lsm::tests::{
        check, check_files, data_files, empty_model, random_step, SMALL,
    };
    use super::*;

    pub const MANY: u64 = u64::MAX / 2;

    /// Does what a connection between two servers does. The batches may not be saved yet.
    pub fn take(follower: &mut Follower, part: Part) -> Result<()> {
        block_in_place(|| match part {
            Part::File(file) => follower.receive_file(file.stamp(), file.open()?),
            Part::State(lines) => follower.receive_state(&lines),
            Part::Complete(next_batch) => follower.complete(next_batch),
            Part::Batch(batch) => follower.apply(batch.number, batch.lines.clone(), || {}),
        })
    }

    pub async fn connect(leader: &LsmEngine, follower: &mut Follower, max: u64) -> Result<Feed> {
        let feed = leader.feed(follower.reconnect(), max).await?;
        follower.begin(feed.history())?;
        Ok(feed)
    }

    /// Takes in the state of the leader. Returns how many files that took.
    pub async fn take_state(feed: &mut Feed, follower: &mut Follower) -> Result<usize> {
        let mut files = 0;
        loop {
            let part = feed.next().await?.expect("the leader is there");
            let is_last = matches!(part, Part::Complete(_));
            files += usize::from(matches!(part, Part::File(_)));
            take(follower, part)?;
            if is_last {
                return Ok(files);
            }
        }
    }

    /// Takes in what the leader has sent so far. Returns false if the feed has ended.
    async fn catch_up(feed: &mut Feed, follower: &mut Follower) -> bool {
        while let Some(part) = feed.next().now_or_never() {
            let Some(part) = part.unwrap() else {
                return false;
            };
            take(follower, part).unwrap();
        }
        block_in_place(|| follower.finish()).unwrap();
        true
    }

    /// The files are deleted by whichever thread was the last to read them.
    async fn check_same_files(leader: &Path, follower: &Path) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while data_files(leader) != data_files(follower) {
            assert!(Instant::now() < deadline, "the files differ");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_follower_matches_the_model_however_often_it_reconnects() {
        let (mut skipped, mut ended, mut cut) = (0, 0, 0);
        for seed in 0..10 {
            let mut rng = StdRng::seed_from_u64(seed);
            let (dir, copy) = (tempdir().unwrap(), tempdir().unwrap());
            let mut model = empty_model();
            let mut leader = LsmEngine::open_with(dir.path(), SMALL).unwrap();
            let mut follower = Follower::open(copy.path(), SMALL).unwrap();
            let mut mirror = Mirror::default();
            for round in 0..12 {
                if rng.gen_bool(0.3) {
                    drop(leader);
                    leader = LsmEngine::open_with(dir.path(), SMALL).unwrap();
                }
                if rng.gen_bool(0.3) {
                    drop(follower);
                    follower = Follower::open(copy.path(), SMALL).unwrap();
                }
                let max = [2_000, MANY][rng.gen_range(0..2)];
                let mut feed = connect(&leader, &mut follower, max).await.unwrap();
                if rng.gen_bool(0.3) {
                    // The connection breaks somewhere on the way.
                    for step in 900..900 + rng.gen_range(0..8) {
                        // Until there are changes, there is always a next part.
                        random_step(&leader, &mut model, &mut rng, round * 1000 + step).await;
                        let Some(Ok(Some(part))) = feed.next().now_or_never() else {
                            continue;
                        };
                        take(&mut follower, part).unwrap();
                    }
                    cut += 1;
                    continue;
                }
                for step in 0..rng.gen_range(0..20) {
                    random_step(&leader, &mut model, &mut rng, round * 1000 + step).await;
                }
                let files = take_state(&mut feed, &mut follower).await.unwrap();
                let all = leader.state().files().count();
                skipped += all.saturating_sub(files);
                let mut is_up_to_date = true;
                for step in 100..400 {
                    random_step(&leader, &mut model, &mut rng, round * 1000 + step).await;
                    if rng.gen_bool(0.2) && !catch_up(&mut feed, &mut follower).await {
                        is_up_to_date = false;
                        break;
                    }
                    if step % 50 == 0 {
                        mirror.check(follower.engine(), &mut rng).await;
                    }
                }
                leader.settle().await;
                if !is_up_to_date || !catch_up(&mut feed, &mut follower).await {
                    ended += 1;
                    continue;
                }
                check(follower.engine(), &model).await;
                mirror.check(follower.engine(), &mut rng).await;
                check_files(follower.engine(), copy.path()).await;
                check_same_files(dir.path(), copy.path()).await;
            }

            // The follower takes over.
            let mut feed = connect(&leader, &mut follower, MANY).await.unwrap();
            take_state(&mut feed, &mut follower).await.unwrap();
            drop(follower);
            let engine = LsmEngine::open_with(copy.path(), SMALL).unwrap();
            check(&engine, &model).await;
            for step in 0..300 {
                random_step(&engine, &mut model, &mut rng, 100_000 + step).await;
            }
            check(&engine, &model).await;
            check_files(&engine, copy.path()).await;
        }
        println!("{skipped} files not sent again, {ended} feeds ended early, {cut} cut");
        assert!(skipped > 20 && ended > 5 && cut > 5);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refuses_changes_and_stores_with_another_history() {
        let (dir, copy) = (tempdir().unwrap(), tempdir().unwrap());
        let leader = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        for i in 0..100 {
            let key = format!("k{:02}", i % 60).parse().unwrap();
            leader.put(key, "v".into()).await.unwrap();
        }
        // It has data of its own.
        drop(LsmEngine::open_with(copy.path(), SMALL).unwrap());
        let refused = Follower::open(copy.path(), SMALL);
        assert!(matches!(refused, Err(DatastoreError::OwnData)));
        // Also once others have followed it.
        let nothing = Held {
            history: None,
            next_batch: 0,
            files: Vec::new(),
        };
        drop(leader.feed(nothing, MANY).await.unwrap());
        drop(leader);
        let refused = Follower::open(dir.path(), SMALL);
        assert!(matches!(refused, Err(DatastoreError::OwnData)));

        let copy = tempdir().unwrap();
        let leader = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        let mut follower = Follower::open(copy.path(), SMALL).unwrap();
        let mut feed = connect(&leader, &mut follower, MANY).await.unwrap();
        assert!(take_state(&mut feed, &mut follower).await.unwrap() > 0);
        let main = follower.engine().main();
        let results = [
            main.put("k".parse().unwrap(), "v".into()).await,
            main.create_branch("new".parse().unwrap()).await.map(|_| ()),
            main.delete("k00".into()).await.map(|_| ()),
        ];
        for result in results {
            assert!(matches!(result, Err(DatastoreError::Follower)));
        }
        let held = follower.reconnect();
        let feed_of_copy = follower.engine().feed(held, MANY).await;
        assert!(matches!(feed_of_copy, Err(DatastoreError::Follower)));

        // Another store can't take over the copy.
        let other = tempdir().unwrap();
        let other = LsmEngine::open_with(other.path(), SMALL).unwrap();
        let refused = connect(&other, &mut follower, MANY).await;
        assert!(matches!(refused, Err(DatastoreError::OtherHistory)));

        // Once it has been a store of its own, it can't go back.
        drop((main, follower));
        drop(LsmEngine::open_with(copy.path(), SMALL).unwrap());
        let refused = Follower::open(copy.path(), SMALL);
        assert!(matches!(refused, Err(DatastoreError::OwnData)));
    }

    /// The copy may have the only good version of what the leader has lost.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_leader_that_lost_changes_leaves_its_copy_alone() {
        let (dir, copy) = (tempdir().unwrap(), tempdir().unwrap());
        let options = Options::default();
        let leader = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
        leader.put("a".parse().unwrap(), "v".into()).await.unwrap();
        leader.put("b".parse().unwrap(), "v".into()).await.unwrap();
        let mut follower = Follower::open(copy.path(), options.clone()).unwrap();
        let mut feed = connect(&leader, &mut follower, MANY).await.unwrap();
        take_state(&mut feed, &mut follower).await.unwrap();
        drop((feed, leader));

        // The same history after an ordinary restart.
        let leader = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
        drop(connect(&leader, &mut follower, MANY).await.unwrap());
        drop(leader);

        let log = dir.path().join("wal.log");
        let mut bytes = std::fs::read(&log).unwrap();
        let at = bytes.windows(9).position(|part| part == b"\"key\":\"a\"");
        bytes[at.unwrap() + 7] = b'c';
        std::fs::write(&log, bytes).unwrap();
        let recover = Options {
            recover: true,
            ..options
        };
        let leader = LsmEngine::open_with(dir.path(), recover).unwrap();
        assert!(leader.get("a".into()).await.unwrap().is_none());
        let refused = connect(&leader, &mut follower, MANY).await;
        assert!(matches!(refused, Err(DatastoreError::OtherHistory)));
        let kept = follower.engine().get("a".into()).await.unwrap();
        assert!(kept.is_some());
    }

    /// The leader takes that for an interrupted write and starts without a word from anybody.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_leader_without_its_last_batch_leaves_its_copy_alone() {
        for (is_confirmed, writes_before) in
            [(true, 0), (true, 1), (true, 5), (false, 0), (false, 3)]
        {
            let (dir, copy) = (tempdir().unwrap(), tempdir().unwrap());
            let options = Options::default();
            let mut leader = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
            let mut follower = Follower::open(copy.path(), options.clone()).unwrap();
            let mut feed = connect(&leader, &mut follower, MANY).await.unwrap();
            take_state(&mut feed, &mut follower).await.unwrap();
            leader.put("a".parse().unwrap(), "v".into()).await.unwrap();
            if !is_confirmed {
                assert!(catch_up(&mut feed, &mut follower).await);
                drop(feed);
                // Nobody got this one, as if the power went while it was written.
                leader.put("b".parse().unwrap(), "v".into()).await.unwrap();
            } else {
                leader.put("b".parse().unwrap(), "v".into()).await.unwrap();
                assert!(catch_up(&mut feed, &mut follower).await);
                drop(feed);
            }
            drop(leader);
            let log = dir.path().join("wal.log");
            let mut bytes = std::fs::read(&log).unwrap();
            bytes.truncate(bytes.len() - 5);
            std::fs::write(&log, bytes).unwrap();

            leader = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
            for i in 0..writes_before {
                let key = format!("later{i}").parse().unwrap();
                leader.put(key, "v".into()).await.unwrap();
            }
            // A second loss, with nothing between.
            drop(leader);
            std::fs::OpenOptions::new()
                .append(true)
                .open(&log)
                .and_then(|mut log| std::io::Write::write_all(&mut log, b"\t{\"key\""))
                .unwrap();
            leader = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
            let connected = connect(&leader, &mut follower, MANY).await;
            if is_confirmed {
                assert!(matches!(connected, Err(DatastoreError::OtherHistory)));
                assert!(follower.engine().get("b".into()).await.unwrap().is_some());
                continue;
            }
            take_state(&mut connected.unwrap(), &mut follower)
                .await
                .unwrap();
            assert!(follower.engine().get("a".into()).await.unwrap().is_some());
            assert!(follower.engine().get("b".into()).await.unwrap().is_none());
            // Also from here on.
            drop(connect(&leader, &mut follower, MANY).await.unwrap());
        }
    }

    /// Such as when the whole folder is put back as it was earlier.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_leader_that_is_behind_leaves_its_copy_alone() {
        let (dir, copy) = (tempdir().unwrap(), tempdir().unwrap());
        let options = Options::default();
        let leader = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
        let mut follower = Follower::open(copy.path(), options.clone()).unwrap();
        let mut feed = connect(&leader, &mut follower, MANY).await.unwrap();
        take_state(&mut feed, &mut follower).await.unwrap();
        let log = dir.path().join("wal.log");
        let earlier = std::fs::read(&log).unwrap();
        leader.put("a".parse().unwrap(), "v".into()).await.unwrap();
        assert!(catch_up(&mut feed, &mut follower).await);
        drop((feed, leader));
        std::fs::write(&log, earlier).unwrap();
        let leader = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
        let refused = connect(&leader, &mut follower, MANY).await;
        assert!(matches!(refused, Err(DatastoreError::CopyIsAhead)));
        drop(follower);
        let mut follower = Follower::open(copy.path(), options).unwrap();
        let refused = connect(&leader, &mut follower, MANY).await;
        assert!(matches!(refused, Err(DatastoreError::CopyIsAhead)));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_that_can_not_be_opened_keeps_its_history() {
        let dir = tempdir().unwrap();
        let leader = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        for i in 0..100 {
            let key = format!("k{i:02}").parse().unwrap();
            leader.put(key, "v".into()).await.unwrap();
        }
        let mut follower = Follower::open(tempdir().unwrap().path(), SMALL).unwrap();
        drop(leader.feed(follower.reconnect(), MANY).await.unwrap());
        leader.settle().await;
        let state = leader.state();
        let file = state.files().next().unwrap().table().path().to_path_buf();
        drop(state);
        drop(leader);
        let before = History::read(dir.path()).unwrap().unwrap();
        // The start of a batch, which gets dropped.
        let log = std::fs::OpenOptions::new()
            .append(true)
            .open(dir.path().join("wal.log"));
        log.unwrap().write_all(b"\t{").unwrap();
        let elsewhere = dir.path().join("elsewhere");
        std::fs::rename(&file, &elsewhere).unwrap();
        assert!(LsmEngine::open_with(dir.path(), SMALL).is_err());
        assert_eq!(History::read(dir.path()).unwrap().unwrap(), before);

        std::fs::rename(&elsewhere, &file).unwrap();
        drop(LsmEngine::open_with(dir.path(), SMALL).unwrap());
        assert_ne!(History::read(dir.path()).unwrap().unwrap(), before);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn notices_files_that_differ_or_are_damaged() {
        let (dir, copy) = (tempdir().unwrap(), tempdir().unwrap());
        let leader = LsmEngine::open_with(dir.path(), SMALL).unwrap();
        for i in 0..60 {
            let key = format!("k{i}").parse().unwrap();
            leader.put(key, "v".into()).await.unwrap();
        }
        leader.settle().await;
        let mut follower = Follower::open(copy.path(), SMALL).unwrap();
        let mut feed = connect(&leader, &mut follower, MANY).await.unwrap();
        let Some(Part::File(file)) = feed.next().await.unwrap() else {
            panic!("a file is first");
        };
        let mut bytes = Vec::new();
        file.open().unwrap().read_to_end(&mut bytes).unwrap();
        for at in [0, 20, bytes.len() / 2, bytes.len() - 1] {
            let mut damaged = bytes.clone();
            damaged[at] ^= 1;
            let received = block_in_place(|| follower.receive_file(file.stamp(), &damaged[..]));
            assert!(received.is_err(), "byte {at}");
        }
        let short = &bytes[..bytes.len() - 1];
        assert!(block_in_place(|| follower.receive_file(file.stamp(), short)).is_err());
        assert!(data_files(copy.path()).is_empty());
        block_in_place(|| follower.receive_file(file.stamp(), &bytes[..])).unwrap();

        let mut held = follower.reconnect();
        assert_eq!(held.files, [file.stamp()]);
        held.files[0].index ^= 1;
        let refused = leader.feed(held, MANY).await;
        assert!(matches!(refused, Err(DatastoreError::OtherHistory)));
    }
}
