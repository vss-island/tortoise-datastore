use std::ffi::OsStr;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;

use crossbeam_skiplist::map::Entry;
use crossbeam_skiplist::SkipMap;
use tokio::sync::{mpsc, oneshot, Mutex};
use tracing::{error, info, warn};

use super::memtable::MemTable;
use super::wal::{sync_parent_dir, to_lines, write_file_atomically, Wal};
use crate::datastore::{Index, Record};
use crate::error::DatastoreError;
use crate::Result;

/// The memtable is flushed once it holds more records than this.
const BLOCK_SIZE: usize = 1000;
/// Overwriting the same few keys grows the log but not the memtable, so the log
/// size triggers a flush as well.
const MAX_WAL_BYTES: u64 = 64 * 1024 * 1024;
/// The most records that share one sync.
const MAX_BATCH: usize = 1024;

#[derive(Clone)]
pub struct LsmEngine {
    writer: Arc<WriterHandle>,
    memtable: Arc<Mutex<MemTable>>,
    index: Arc<Index>,
}

/// Stops the writer thread when the last engine is dropped, and waits for it. Else it
/// could still be changing files while the same directory is opened again.
struct WriterHandle {
    writes: Option<mpsc::UnboundedSender<PendingWrite>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Drop for WriterHandle {
    fn drop(&mut self) {
        drop(self.writes.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

struct PendingWrite {
    record: Record,
    done: oneshot::Sender<Result<()>>,
}

impl LsmEngine {
    pub fn open(path: impl Into<PathBuf>) -> Result<LsmEngine> {
        let path = path.into();
        let sst_dir = path.join("sst");
        fs::create_dir_all(&sst_dir)?;
        sync_parent_dir(&sst_dir)?;

        let (wal, records) = Wal::open(&path.join("wal.log"))?;
        let mut memtable = MemTable::new(Vec::new(), 0);
        for record in records {
            memtable.set(record);
        }
        let sst_count = get_sst_count(&sst_dir)?;
        let index = restore_index(&sst_dir, sst_count, memtable.clone())?;
        info!(
            "Restored {} records, {} of them from the log",
            index.len(),
            memtable.len()
        );
        LsmEngine::start(sst_dir, wal, sst_count + 1, memtable, index)
    }

    fn start(
        sst_dir: PathBuf,
        wal: Wal,
        next_sst: u64,
        memtable: MemTable,
        index: Index,
    ) -> Result<LsmEngine> {
        let (writes, queue) = mpsc::unbounded_channel();
        let memtable = Arc::new(Mutex::new(memtable));
        let index = Arc::new(index);
        let writer = Writer {
            sst_dir,
            wal,
            next_sst,
            memtable: memtable.clone(),
            index: index.clone(),
            flush_above: BLOCK_SIZE,
            flush_above_bytes: MAX_WAL_BYTES,
        };
        let thread = thread::Builder::new()
            .name("wal-writer".to_string())
            .spawn(move || writer.run(queue))?;
        Ok(LsmEngine {
            writer: Arc::new(WriterHandle {
                writes: Some(writes),
                thread: Some(thread),
            }),
            memtable,
            index,
        })
    }

    pub fn get(&self, key: String) -> Option<Entry<'_, String, Record>> {
        self.index.get(key)
    }

    pub async fn get_memtable_record(&self, key: String) -> Option<Record> {
        self.memtable.lock().await.get(key)
    }

    /// Returns `Ok` once the record is synced to disk. After an error the record
    /// may or may not be there following a restart.
    pub async fn set(&self, key: String, value: String, timestamp: u128) -> Result<()> {
        self.write(Record {
            key,
            value,
            timestamp,
        })
        .await
    }

    async fn write(&self, record: Record) -> Result<()> {
        let stopped = || DatastoreError::WriteFailed("the log writer has stopped".to_string());
        let (done, result) = oneshot::channel();
        self.writer
            .writes
            .as_ref()
            .ok_or_else(stopped)?
            .send(PendingWrite { record, done })
            .map_err(|_| stopped())?;
        result.await.map_err(|_| stopped())?
    }

    /// An engine whose log cannot be written, to test how failures are reported.
    #[cfg(test)]
    pub(crate) fn with_unwritable_log(path: &Path) -> LsmEngine {
        let wal_path = path.join("wal.log");
        fs::write(&wal_path, "").unwrap();
        let wal = Wal::from_file(fs::File::open(&wal_path).unwrap()).unwrap();
        LsmEngine::start(
            path.join("sst"),
            wal,
            1,
            MemTable::new(Vec::new(), 0),
            Index::new(SkipMap::new()),
        )
        .unwrap()
    }
}

/// Does all writing, on one thread, so writes need no further ordering. Writes that
/// arrive while a sync is running are picked up together and share the next one.
struct Writer {
    sst_dir: PathBuf,
    wal: Wal,
    next_sst: u64,
    memtable: Arc<Mutex<MemTable>>,
    index: Arc<Index>,
    flush_above: usize,
    flush_above_bytes: u64,
}

impl Writer {
    fn run(mut self, mut queue: mpsc::UnboundedReceiver<PendingWrite>) {
        while let Some(first) = queue.blocking_recv() {
            let mut batch = vec![first];
            while batch.len() < MAX_BATCH {
                match queue.try_recv() {
                    Ok(write) => batch.push(write),
                    Err(_) => break,
                }
            }
            self.write_batch(batch);
            self.flush_if_full();
        }
    }

    fn write_batch(&mut self, batch: Vec<PendingWrite>) {
        let logged =
            to_lines(batch.iter().map(|w| &w.record)).and_then(|lines| self.wal.append(&lines));
        if let Err(e) = logged {
            error!("Could not log {} writes: {}", batch.len(), e);
            let reason = e.to_string();
            for write in batch {
                let _ = write
                    .done
                    .send(Err(DatastoreError::WriteFailed(reason.clone())));
            }
            return;
        }

        let mut confirmations = Vec::with_capacity(batch.len());
        let mut memtable = self.memtable.blocking_lock();
        for write in batch {
            memtable.set(write.record);
            confirmations.push(write.done);
        }
        drop(memtable);
        for done in confirmations {
            // The caller may have gone away, which is fine: the write is saved.
            let _ = done.send(Ok(()));
        }
    }

    fn flush_if_full(&mut self) {
        let len = self.memtable.blocking_lock().len();
        if len <= self.flush_above && self.wal.len() <= self.flush_above_bytes {
            return;
        }
        match self.flush_memtable() {
            Ok(()) => {
                self.flush_above = BLOCK_SIZE;
                self.flush_above_bytes = MAX_WAL_BYTES;
            }
            Err(e) => {
                // Nothing is lost, the records are still in the log. Wait for more
                // writes before trying again, rather than failing on each one.
                error!("Could not flush the memtable, will retry: {}", e);
                self.flush_above = len + BLOCK_SIZE;
                self.flush_above_bytes = self.wal.len() + MAX_WAL_BYTES;
            }
        }
    }

    /// Moves the memtable to a data file. The log is emptied last, so a crash at any
    /// point leaves each record in at least one of the two.
    fn flush_memtable(&mut self) -> Result<()> {
        let records = self.memtable.blocking_lock().entries();
        let sst_path = self.sst_dir.join(format!("{}.log", self.next_sst));
        write_file_atomically(&sst_path, &to_lines(&records)?)?;
        self.next_sst += 1;
        for record in records {
            self.index.set(record);
        }
        self.memtable.blocking_lock().clear();
        self.wal.clear()
    }
}

/// Loads the data files oldest first and the log last, because on equal timestamps
/// the later write wins.
fn restore_index(sst_dir: &Path, sst_count: u64, memtable: MemTable) -> Result<Index> {
    let index = Index::new(SkipMap::new());
    for count in 1..=sst_count {
        let sst_path = sst_dir.join(format!("{}.log", count));
        match fs::read(&sst_path) {
            Ok(contents) => read_sst(&index, &sst_path, &contents)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        }
    }
    index.read_memtable(memtable);
    Ok(index)
}

fn read_sst(index: &Index, path: &Path, contents: &[u8]) -> Result<()> {
    for line in contents.split_inclusive(|b| *b == b'\n') {
        match serde_json::from_slice(line) {
            Ok(record) => index.set(record),
            // Older versions wrote data files in place, so a crash could cut one
            // short. The log was only removed afterwards and still has the record.
            Err(_) if !line.ends_with(b"\n") => {
                warn!("{} ends in an interrupted write", path.display())
            }
            Err(e) => {
                error!("{} is damaged", path.display());
                return Err(e.into());
            }
        }
    }
    Ok(())
}

fn get_sst_count(sst_dir: &Path) -> Result<u64> {
    let sst_count = fs::read_dir(sst_dir)?
        .flat_map(|res| -> Result<_> { Ok(res?.path()) })
        .filter(|path| path.is_file() && path.extension() == Some("log".as_ref()))
        .flat_map(|path| {
            path.file_name()
                .and_then(OsStr::to_str)
                .map(|s| s.trim_end_matches(".log"))
                .map(str::parse::<u64>)
        })
        .flatten()
        .max()
        .unwrap_or(0);
    Ok(sst_count)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn read(engine: &LsmEngine, key: &str) -> Option<String> {
        if let Some(record) = engine.get_memtable_record(key.to_string()).await {
            return Some(record.value);
        }
        engine.get(key.to_string()).map(|e| e.value().value.clone())
    }

    async fn write_keys(engine: &LsmEngine, count: usize) {
        for i in 0..count {
            engine
                .set(format!("k{}", i), i.to_string(), 1)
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
        let engine = LsmEngine::open(dir.path()).unwrap();
        write_keys(&engine, 2500).await;
        assert_keys(&engine, 2500).await;
        drop(engine);

        assert!(dir.path().join("sst/2.log").exists());
        let engine = LsmEngine::open(dir.path()).unwrap();
        assert_keys(&engine, 2500).await;
    }

    #[tokio::test]
    async fn restores_an_unsorted_log_with_repeated_keys() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        for (key, value) in [("c", "1"), ("a", "1"), ("b", "1"), ("c", "2"), ("a", "2")] {
            engine.set(key.into(), value.into(), 1).await.unwrap();
        }
        drop(engine);

        let engine = LsmEngine::open(dir.path()).unwrap();
        for (key, value) in [("a", "2"), ("b", "1"), ("c", "2")] {
            let record = engine.get_memtable_record(key.into()).await.unwrap();
            assert_eq!(record.value, value);
        }
    }

    #[tokio::test]
    async fn the_log_wins_over_data_files_on_equal_timestamps() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        write_keys(&engine, BLOCK_SIZE + 1).await;
        engine.set("k1".into(), "newer".into(), 1).await.unwrap();
        drop(engine);

        assert!(dir.path().join("sst/1.log").exists());
        let engine = LsmEngine::open(dir.path()).unwrap();
        assert_eq!(engine.get("k1".into()).unwrap().value().value, "newer");
    }

    #[tokio::test]
    async fn survives_a_crash_between_flushing_and_emptying_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        write_keys(&engine, 500).await;
        drop(engine);
        // The same records in both places, and an abandoned temporary file.
        fs::copy(dir.path().join("wal.log"), dir.path().join("sst/1.log")).unwrap();
        fs::write(dir.path().join("sst/2.tmp"), "{\"key\":").unwrap();

        let engine = LsmEngine::open(dir.path()).unwrap();
        assert_keys(&engine, 500).await;
        write_keys(&engine, 1500).await;
        drop(engine);
        assert_keys(&LsmEngine::open(dir.path()).unwrap(), 1500).await;
    }

    #[tokio::test]
    async fn keeps_confirmed_writes_when_data_files_cannot_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let sst_dir = dir.path().join("sst");
        let engine = LsmEngine::open(dir.path()).unwrap();
        fs::remove_dir(&sst_dir).unwrap();
        write_keys(&engine, 2500).await;
        assert_keys(&engine, 2500).await;
        drop(engine);

        let engine = LsmEngine::open(dir.path()).unwrap();
        assert_keys(&engine, 2500).await;
        // Flushing works again once the folder is back.
        engine.set("one more".into(), "v".into(), 1).await.unwrap();
        assert_keys(&engine, 2500).await;
        drop(engine);
        assert_keys(&LsmEngine::open(dir.path()).unwrap(), 2500).await;
        assert!(sst_dir.join("1.log").exists());
    }

    #[tokio::test]
    async fn reports_writes_that_could_not_be_logged() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::with_unwritable_log(dir.path());
        assert!(engine.set("k".into(), "v".into(), 1).await.is_err());
        assert_eq!(read(&engine, "k").await, None);
    }
}
