use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs;
use std::io;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use crossbeam_skiplist::SkipMap;
use tokio::sync::{mpsc, oneshot, Mutex};
use tracing::{error, info, warn};

use super::memtable::MemTable;
use super::scan::merge;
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
    operation: Operation,
    /// Receives whether anything was written.
    done: oneshot::Sender<Result<bool>>,
}

enum Operation {
    /// Writes a record with the timestamp the client gave it.
    Set(Record),
    /// Replaces whatever the key holds.
    Put { key: String, value: String },
    /// Deletes the key, or does nothing if it holds no live value.
    Delete { key: String },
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

    /// The live record for `key`, or `None` if it was never written or has been deleted.
    pub async fn get(&self, key: String) -> Result<Option<Record>> {
        // The memtable must be read first: a flush in between then moves the record into the
        // index, where it is still found.
        let recent = self.memtable.lock().await.get(key.clone());
        let older = self.index.get(key).map(|entry| entry.value().clone());
        Ok(newest(recent, older).filter(|record| !record.is_deleted()))
    }

    /// Up to `limit` live records between the bounds, in key order.
    pub async fn scan(
        &self,
        start: Bound<String>,
        end: Bound<String>,
        limit: usize,
    ) -> Result<Vec<Record>> {
        // Memtable first, for the same reason as in `get`.
        let recent = self.memtable.lock().await.range(&start, &end);
        let older = self.index.range(start, end);
        merge(recent.into_iter().map(Ok), older.map(Ok))
            .filter(|record| !matches!(record, Ok(record) if record.is_deleted()))
            .take(limit)
            .collect()
    }

    /// Stores `value` with a timestamp that is always newer than the current record for `key`.
    /// Returns `Ok` once it is synced to disk, like `set`.
    pub async fn put(&self, key: String, value: String) -> Result<()> {
        self.write(Operation::Put { key, value }).await.map(|_| ())
    }

    /// Deletes `key`, and returns once that is synced to disk. Returns false, and writes
    /// nothing, if there was no live record.
    pub async fn delete(&self, key: String) -> Result<bool> {
        self.write(Operation::Delete { key }).await
    }

    /// Returns `Ok` once the record is synced to disk. After an error the record
    /// may or may not be there following a restart.
    pub async fn set(&self, key: String, value: String, timestamp: u128) -> Result<()> {
        self.write(Operation::Set(Record {
            key,
            value: Some(value),
            timestamp,
        }))
        .await
        .map(|_| ())
    }

    async fn write(&self, operation: Operation) -> Result<bool> {
        let stopped = || DatastoreError::WriteFailed("the log writer has stopped".to_string());
        let (done, result) = oneshot::channel();
        self.writer
            .writes
            .as_ref()
            .ok_or_else(stopped)?
            .send(PendingWrite { operation, done })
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
        // Later operations in the batch must see the earlier ones, which are not in the
        // memtable yet.
        let mut in_batch: HashMap<String, Record> = HashMap::new();
        let mut records = Vec::with_capacity(batch.len());
        let mut confirmations = Vec::with_capacity(batch.len());
        for write in batch {
            match self.resolve(write.operation, &in_batch) {
                Ok(record) => {
                    confirmations.push((write.done, record.is_some()));
                    if let Some(record) = record {
                        let earlier = in_batch.remove(&record.key);
                        if let Some(winner) = newest(Some(record.clone()), earlier) {
                            in_batch.insert(winner.key.clone(), winner);
                        }
                        records.push(record);
                    }
                }
                Err(e) => {
                    let _ = write.done.send(Err(e));
                }
            }
        }

        if !records.is_empty() {
            let logged = to_lines(&records).and_then(|lines| self.wal.append(&lines));
            if let Err(e) = logged {
                error!("Could not log {} writes: {}", records.len(), e);
                let reason = e.to_string();
                for (done, _) in confirmations {
                    let _ = done.send(Err(DatastoreError::WriteFailed(reason.clone())));
                }
                return;
            }
            let mut memtable = self.memtable.blocking_lock();
            for record in records {
                memtable.set(record);
            }
        }
        for (done, written) in confirmations {
            // The caller may have gone away, which is fine: the write is saved.
            let _ = done.send(Ok(written));
        }
    }

    /// Turns an operation into the record to write, or `None` if there is nothing to do. This
    /// runs on the writer thread, so nothing can change the key before the record is written.
    fn resolve(
        &self,
        operation: Operation,
        in_batch: &HashMap<String, Record>,
    ) -> Result<Option<Record>> {
        let (key, value) = match operation {
            Operation::Set(record) => return Ok(Some(record)),
            Operation::Put { key, value } => (key, Some(value)),
            Operation::Delete { key } => (key, None),
        };
        // Includes delete markers, because a new record must be newer than those too.
        let current = newest(
            in_batch.get(&key).cloned(),
            newest(
                self.memtable.blocking_lock().get(key.clone()),
                self.index.get(key.clone()).map(|e| e.value().clone()),
            ),
        );
        let is_live = current.as_ref().is_some_and(|record| !record.is_deleted());
        if value.is_none() && !is_live {
            return Ok(None);
        }
        let timestamp = next_timestamp(current.as_ref());
        Ok(Some(Record {
            key,
            value,
            timestamp,
        }))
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

/// The record with the higher timestamp. `recent` was written later, so it wins a tie.
fn newest(recent: Option<Record>, older: Option<Record>) -> Option<Record> {
    match (recent, older) {
        (Some(recent), Some(older)) if older.timestamp > recent.timestamp => Some(older),
        (recent, older) => recent.or(older),
    }
}

fn next_timestamp(current: Option<&Record>) -> u128 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_millis();
    match current {
        // The current one can be ahead of our clock if the clock was set back, or if an
        // older version stored it with a timestamp from the client.
        Some(record) => now.max(record.timestamp.saturating_add(1)),
        None => now,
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
        engine.get(key.to_string()).await.unwrap()?.value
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
            assert_eq!(read(&engine, key).await.as_deref(), Some(value));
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
        assert_eq!(read(&engine, "k1").await.as_deref(), Some("newer"));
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

    /// Queues operations before the writer starts, so that they share one batch.
    #[test]
    fn operations_in_one_batch_see_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = Wal::open(&dir.path().join("wal.log")).unwrap();
        let mut writer = Writer {
            sst_dir: dir.path().join("sst"),
            wal,
            next_sst: 1,
            memtable: Arc::new(Mutex::new(MemTable::new(Vec::new(), 0))),
            index: Arc::new(Index::new(SkipMap::new())),
            flush_above: BLOCK_SIZE,
            flush_above_bytes: MAX_WAL_BYTES,
        };
        let far_future = 99_999_999_999_999;
        let put = |value: &str| Operation::Put {
            key: "k".into(),
            value: value.into(),
        };
        let delete = || Operation::Delete { key: "k".into() };
        let set = Operation::Set(Record {
            key: "k".into(),
            value: Some("set".into()),
            timestamp: far_future,
        });
        let (batch, results): (Vec<_>, Vec<_>) =
            [delete(), put("a"), set, delete(), delete(), put("b")]
                .into_iter()
                .map(|operation| {
                    let (done, result) = oneshot::channel();
                    (PendingWrite { operation, done }, result)
                })
                .unzip();
        writer.write_batch(batch);

        let written: Vec<bool> = results
            .into_iter()
            .map(|result| result.blocking_recv().unwrap().unwrap())
            .collect();
        assert_eq!(written, [false, true, true, true, false, true]);
        let record = writer.memtable.blocking_lock().get("k".into()).unwrap();
        assert_eq!(record.value.as_deref(), Some("b"));
        assert_eq!(record.timestamp, far_future + 2);
    }
}
