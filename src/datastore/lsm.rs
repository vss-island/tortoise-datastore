use std::collections::HashMap;
use std::fs;
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc, oneshot, Mutex};
use tracing::{error, info};

use super::memtable::MemTable;
use super::scan::merge;
use super::wal::{sync_parent_dir, to_lines, Wal};
use crate::datastore::{Record, TableSet};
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
    tables: Arc<TableSet>,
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

        // Takes the lock on the folder, so it must come before anything that reads or
        // repairs the log. Another engine may still be appending to it.
        let tables = TableSet::open(sst_dir)?;
        let (wal, records) = Wal::open(&path.join("wal.log"))?;
        let mut memtable = MemTable::new(Vec::new(), 0);
        for record in records {
            memtable.set(record);
        }
        info!("Restored {} records from the log", memtable.len());
        LsmEngine::start(wal, memtable, tables)
    }

    fn start(wal: Wal, memtable: MemTable, tables: TableSet) -> Result<LsmEngine> {
        let (writes, queue) = mpsc::unbounded_channel();
        let memtable = Arc::new(Mutex::new(memtable));
        let tables = Arc::new(tables);
        let writer = Writer {
            wal,
            memtable: memtable.clone(),
            tables: tables.clone(),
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
            tables,
        })
    }

    /// The live record for `key`, or `None` if it was never written or has been deleted.
    pub async fn get(&self, key: String) -> Result<Option<Record>> {
        // Memory first: a flush makes records visible on disk before it clears them
        // from memory, so this order can't miss one that is moving.
        let recent = self.memtable.lock().await.get(key.clone());
        let tables = self.tables.clone();
        let older = tokio::task::spawn_blocking(move || tables.get(&key)).await??;
        Ok(newest(recent, older).filter(|record| !record.is_deleted()))
    }

    /// Up to `limit` live records between the bounds, in key order.
    pub async fn scan(
        &self,
        start: Bound<String>,
        end: Bound<String>,
        limit: usize,
    ) -> Result<Vec<Record>> {
        // Memory first, for the same reason as in `get`.
        let recent = self.memtable.lock().await.range(&start, &end);
        let tables = self.tables.clone();
        tokio::task::spawn_blocking(move || {
            merge(recent.into_iter().map(Ok), tables.scan(start, end))
                .filter(|record| !matches!(record, Ok(record) if record.is_deleted()))
                .take(limit)
                .collect()
        })
        .await?
    }

    /// Stores `value`, replacing whatever `key` holds. Returns `Ok` once it is synced to
    /// disk. After an error the write may or may not be there following a restart.
    pub async fn put(&self, key: String, value: String) -> Result<()> {
        self.write(Operation::Put { key, value }).await.map(|_| ())
    }

    /// Deletes `key`, and returns once that is synced to disk. Returns false, and writes
    /// nothing, if there was no live record. Errors are the same as for `put`.
    pub async fn delete(&self, key: String) -> Result<bool> {
        self.write(Operation::Delete { key }).await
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
    pub(crate) fn with_unwritable_log(path: &std::path::Path) -> LsmEngine {
        let wal_path = path.join("wal.log");
        fs::write(&wal_path, "").unwrap();
        let wal = Wal::from_file(fs::File::open(&wal_path).unwrap()).unwrap();
        let tables = TableSet::open(path.join("sst")).unwrap();
        LsmEngine::start(wal, MemTable::new(Vec::new(), 0), tables).unwrap()
    }
}

/// Does all writing, on one thread, so writes need no further ordering. Writes that
/// arrive while a sync is running are picked up together and share the next one.
struct Writer {
    wal: Wal,
    memtable: Arc<Mutex<MemTable>>,
    tables: Arc<TableSet>,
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
                        in_batch.insert(record.key.clone(), record.clone());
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
            Operation::Put { key, value } => (key, Some(value)),
            Operation::Delete { key } => (key, None),
        };
        // Includes delete markers, because a new record must be newer than those too.
        let current = match in_batch.get(&key) {
            Some(record) => Some(record.clone()),
            None => {
                let recent = self.memtable.blocking_lock().get(key.clone());
                newest(recent, self.tables.get(&key)?)
            }
        };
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
        self.tables.flush(records)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    async fn read(engine: &LsmEngine, key: &str) -> Option<String> {
        engine.get(key.to_string()).await.unwrap()?.value
    }

    /// Adds a record as an earlier version could have left it, with any timestamp.
    fn append_to_log(dir: &std::path::Path, record: &Record) {
        let (mut wal, _) = Wal::open(&dir.join("wal.log")).unwrap();
        wal.append(&to_lines([record]).unwrap()).unwrap();
    }

    async fn write_keys(engine: &LsmEngine, count: usize) {
        for i in 0..count {
            engine.put(format!("k{}", i), i.to_string()).await.unwrap();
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

        assert!(dir.path().join("sst/2.sst").exists());
        let engine = LsmEngine::open(dir.path()).unwrap();
        assert_keys(&engine, 2500).await;
    }

    #[tokio::test]
    async fn restores_an_unsorted_log_with_repeated_keys() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        for (key, value) in [("c", "1"), ("a", "1"), ("b", "1"), ("c", "2"), ("a", "2")] {
            engine.put(key.into(), value.into()).await.unwrap();
        }
        drop(engine);

        let engine = LsmEngine::open(dir.path()).unwrap();
        for (key, value) in [("a", "2"), ("b", "1"), ("c", "2")] {
            assert_eq!(read(&engine, key).await, Some(value.to_string()));
        }
    }

    #[tokio::test]
    async fn the_log_wins_over_data_files_on_equal_timestamps() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        write_keys(&engine, BLOCK_SIZE + 1).await;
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
        let engine = LsmEngine::open(dir.path()).unwrap();
        assert_eq!(read(&engine, "k1").await, Some("newer".to_string()));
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
        fs::remove_dir_all(&sst_dir).unwrap();
        write_keys(&engine, 2500).await;
        assert_keys(&engine, 2500).await;
        drop(engine);

        let engine = LsmEngine::open(dir.path()).unwrap();
        assert_keys(&engine, 2500).await;
        // Flushing works again once the folder is back.
        engine.put("one more".into(), "v".into()).await.unwrap();
        assert_keys(&engine, 2500).await;
        drop(engine);
        assert_keys(&LsmEngine::open(dir.path()).unwrap(), 2500).await;
        assert!(fs::read_dir(&sst_dir).unwrap().count() > 1);
    }

    /// The log can end in half a record while another engine is appending to it.
    /// Repairing it then would replace the file that engine is still writing to.
    #[tokio::test]
    async fn a_refused_open_leaves_the_log_of_the_running_engine_alone() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        let engine = LsmEngine::open(dir.path()).unwrap();
        write_keys(&engine, 10).await;
        let complete = fs::read(&wal_path).unwrap();
        fs::write(&wal_path, [&complete[..], b"{\"key\":\"ha"].concat()).unwrap();

        assert!(LsmEngine::open(dir.path()).is_err());

        fs::write(&wal_path, &complete).unwrap();
        engine.put("k10".into(), "10".into()).await.unwrap();
        drop(engine);
        assert_keys(&LsmEngine::open(dir.path()).unwrap(), 11).await;
    }

    #[tokio::test]
    async fn reports_writes_that_could_not_be_logged() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::with_unwritable_log(dir.path());
        assert!(engine.put("k".into(), "v".into()).await.is_err());
        assert_eq!(read(&engine, "k").await, None);
    }

    #[tokio::test]
    async fn writes_and_deletes_win_over_a_timestamp_ahead_of_the_clock() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("wal.log"), "").unwrap();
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
        let engine = LsmEngine::open(dir.path()).unwrap();
        assert!(engine.delete("deleted".into()).await.unwrap());
        engine.put("replaced".into(), "new".into()).await.unwrap();
        // Move the old records and what replaced them to disk, and read them from there.
        write_keys(&engine, BLOCK_SIZE + 1).await;
        drop(engine);

        let engine = LsmEngine::open(dir.path()).unwrap();
        assert_eq!(read(&engine, "deleted").await, None);
        assert!(!engine.delete("deleted".into()).await.unwrap());
        assert_eq!(read(&engine, "replaced").await.as_deref(), Some("new"));
        // A new write must also land after a delete marker that is only on disk.
        engine.put("deleted".into(), "back".into()).await.unwrap();
        assert_eq!(read(&engine, "deleted").await.as_deref(), Some("back"));
    }

    /// Hands over operations directly, so that they are sure to share one batch.
    #[test]
    fn operations_in_one_batch_see_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = Wal::open(&dir.path().join("wal.log")).unwrap();
        let mut writer = Writer {
            wal,
            memtable: Arc::new(Mutex::new(MemTable::new(Vec::new(), 0))),
            tables: Arc::new(TableSet::open(dir.path().join("sst")).unwrap()),
            flush_above: BLOCK_SIZE,
            flush_above_bytes: MAX_WAL_BYTES,
        };
        let put = |value: &str| Operation::Put {
            key: "k".into(),
            value: value.into(),
        };
        let delete = || Operation::Delete { key: "k".into() };
        let (batch, results): (Vec<_>, Vec<_>) = [delete(), put("a"), delete(), delete(), put("b")]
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
        assert_eq!(written, [false, true, true, false, true]);
        let record = writer.memtable.blocking_lock().get("k".into()).unwrap();
        assert_eq!(record.value.as_deref(), Some("b"));
    }
}
