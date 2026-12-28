use super::memtable::MemTable;
use crate::datastore::{Record, TableSet};
use crate::Result;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter},
    path::PathBuf,
};
use tokio::sync::Mutex;

const BLOCK_SIZE: usize = 1000;

#[derive(Clone)]
pub struct LsmEngine {
    path: Arc<PathBuf>,
    wal_writer: Arc<Mutex<BufWriter<File>>>,
    memtable: Arc<Mutex<MemTable>>,
    tables: Arc<TableSet>,
}

impl LsmEngine {
    pub fn open(path: impl Into<PathBuf>) -> Result<LsmEngine> {
        let path = path.into();
        fs::create_dir_all(&*path)?;
        let wal_path = format!("{}/{}", path.to_string_lossy(), "wal.log");
        println!("Reached 1");
        let wal_file = File::open(wal_path.clone())?;
        let memtable = restore_memtable(wal_file)?;
        let wal_file = OpenOptions::new().append(true).open(wal_path.clone())?;

        let wal_writer = Arc::new(Mutex::new(BufWriter::new(wal_file)));
        let tables = TableSet::open(path.join("sst"))?;

        Ok(LsmEngine {
            path: Arc::new(path),
            wal_writer,
            memtable: Arc::new(Mutex::new(memtable)),
            tables: Arc::new(tables),
        })
    }

    /// The latest record for `key`, whether it is still in memory or on disk.
    pub async fn get(&self, key: String) -> Result<Option<Record>> {
        // Memory first: a flush makes records visible on disk before it clears
        // them from memory, so this order can't miss one in between.
        let in_memory = self.memtable.lock().await.get(key.clone());
        let tables = self.tables.clone();
        let on_disk = tokio::task::spawn_blocking(move || tables.get(&key)).await??;
        Ok(match (in_memory, on_disk) {
            (Some(memory), Some(disk)) if disk.timestamp > memory.timestamp => Some(disk),
            (Some(memory), _) => Some(memory),
            (None, disk) => disk,
        })
    }

    pub async fn set(&self, key: String, value: String, timestamp: u128) -> Result<()> {
        let entry = Record {
            key,
            value,
            timestamp,
        };
        let serialized_entry = serde_json::to_string(&entry)?;
        let path = self.path.clone();
        let memtable_guard = self.memtable.clone();
        let wal_writer_guard = self.wal_writer.clone();
        let tables = self.tables.clone();
        if memtable_guard.lock().await.len() > BLOCK_SIZE {
            tokio::spawn(async move {
                let mut memtable = memtable_guard.lock().await;

                let records = memtable.entries();
                tokio::task::spawn_blocking(move || tables.flush(records))
                    .await
                    .unwrap()
                    .expect("Flush failed");
                memtable.clear();
                memtable.set(entry);
                let wal_file = File::create(path.join("wal.log")).unwrap();
                *wal_writer_guard.lock().await = BufWriter::new(wal_file);
                let mut wal_writer = wal_writer_guard.lock().await;
                wal_writer
                    .write_all(serialized_entry.as_bytes())
                    .expect("Error while writing to WAL");
                wal_writer
                    .write_all(b"\n")
                    .expect("Error while writing to WAL");
                wal_writer.flush().expect("Error while flushing");
            });
        } else {
            let mut memtable = self.memtable.lock().await;
            memtable.set(entry);
            drop(memtable);
            let mut wal_writer = wal_writer_guard.lock().await;
            wal_writer
                .write_all(serialized_entry.as_bytes())
                .expect("Error while writing to WAL");
            wal_writer
                .write_all(b"\n")
                .expect("Error while writing to WAL");
            wal_writer.flush().expect("Error while flushing");
        }
        Ok(())
    }
}

fn restore_memtable(wal_file: File) -> Result<MemTable> {
    let wal_reader = BufReader::new(wal_file);
    let mut memtable = MemTable::new(Vec::new(), 0);
    for line in wal_reader.lines() {
        memtable.set(serde_json::from_str(&line?)?);
    }
    println!("Wal Size: {}", memtable.len());
    Ok(memtable)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reads_from_memory_and_disk_before_and_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        File::create(dir.path().join("wal.log")).unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        for i in 0..3500 {
            engine.set(format!("k{}", i), i.to_string(), 1).await.unwrap();
            if i % 1000 == 1 {
                // A flush runs in its own task. Let it finish.
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
        engine.set("k0".to_string(), "late".to_string(), 0).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(engine.memtable.lock().await.len() < 3000);

        for i in 0..3500 {
            let record = engine.get(format!("k{}", i)).await.unwrap().unwrap();
            assert_eq!(record.value, i.to_string());
        }
        drop(engine);
        let engine = LsmEngine::open(dir.path()).unwrap();
        for i in 0..3500 {
            let record = engine.get(format!("k{}", i)).await.unwrap().unwrap();
            assert_eq!(record.value, i.to_string());
        }
        assert!(engine.get("missing".to_string()).await.unwrap().is_none());
    }
}
