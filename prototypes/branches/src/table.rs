//! An immutable file of sorted records. Any number of branches can share one.
//! The file is deleted when the last state that uses it goes away.

use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;

use crate::codec::{put_bytes, put_value, Reader};
use crate::{Error, Key, Result, Value};

const BLOCK_SIZE: usize = 4096;

struct Block {
    first_key: Key,
    offset: u64,
    len: usize,
    crc: u32,
}

pub struct Table {
    pub id: u64,
    path: PathBuf,
    /// Missing if the file was already gone when the log was replayed. That is
    /// fine as long as every branch that used it is dropped later in the log.
    file: Option<File>,
    blocks: Vec<Block>,
    /// Shared by all files of a store, and only on while the store is open.
    /// Otherwise closing the store would delete everything in it.
    delete_when_unused: Arc<AtomicBool>,
}

pub fn path_of(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id}.table"))
}

impl Table {
    /// Writes and syncs a file. `records` must be sorted by key.
    pub fn write(
        dir: &Path,
        id: u64,
        records: impl IntoIterator<Item = Result<(Key, Value)>>,
        delete_when_unused: Arc<AtomicBool>,
    ) -> Result<Arc<Table>> {
        let path = path_of(dir, id);
        let mut file = BufWriter::new(File::create(&path)?);
        let mut blocks: Vec<Block> = Vec::new();
        let mut offset = 0;
        let mut buffer = Vec::new();
        let mut first_key: Option<Key> = None;
        let mut finish_block = |buffer: &mut Vec<u8>, first_key: Key| -> Result<()> {
            blocks.push(Block {
                first_key,
                offset,
                len: buffer.len(),
                crc: crc32fast::hash(buffer),
            });
            offset += buffer.len() as u64;
            file.write_all(buffer)?;
            buffer.clear();
            Ok(())
        };
        for record in records {
            let (key, value) = record?;
            first_key.get_or_insert_with(|| key.clone());
            put_bytes(&mut buffer, &key);
            put_value(&mut buffer, &value);
            if buffer.len() >= BLOCK_SIZE {
                finish_block(&mut buffer, first_key.take().unwrap())?;
            }
        }
        if let Some(first_key) = first_key {
            finish_block(&mut buffer, first_key)?;
        }

        let mut index = Vec::new();
        for block in &blocks {
            put_bytes(&mut index, &block.first_key);
            index.extend(block.offset.to_le_bytes());
            index.extend((block.len as u32).to_le_bytes());
            index.extend(block.crc.to_le_bytes());
        }
        file.write_all(&index)?;
        file.write_all(&(index.len() as u64).to_le_bytes())?;
        file.write_all(&crc32fast::hash(&index).to_le_bytes())?;
        file.into_inner().map_err(|e| e.into_error())?.sync_all()?;
        File::open(dir)?.sync_all()?;
        Ok(Arc::new(Table {
            id,
            file: Some(File::open(&path)?),
            path,
            blocks,
            delete_when_unused,
        }))
    }

    pub fn open(dir: &Path, id: u64, delete_when_unused: Arc<AtomicBool>) -> Result<Arc<Table>> {
        let path = path_of(dir, id);
        let file = match File::open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Arc::new(Table {
                    id,
                    path,
                    file: None,
                    blocks: Vec::new(),
                    delete_when_unused,
                }))
            }
            Err(e) => return Err(e.into()),
        };
        let damaged = || Error::Damaged(path.display().to_string());
        let size = file.metadata()?.len();
        let mut footer = [0; 12];
        file.read_exact_at(&mut footer, size.checked_sub(12).ok_or_else(damaged)?)?;
        let index_len = u64::from_le_bytes(footer[..8].try_into().unwrap());
        let start = (size - 12).checked_sub(index_len).ok_or_else(damaged)?;
        let mut index = vec![0; index_len as usize];
        file.read_exact_at(&mut index, start)?;
        if crc32fast::hash(&index).to_le_bytes() != footer[8..] {
            return Err(damaged());
        }
        let mut reader = Reader(&index);
        let mut blocks = Vec::new();
        while !reader.is_empty() {
            blocks.push(Block {
                first_key: reader.bytes()?.into(),
                offset: reader.u64()?,
                len: reader.u32()? as usize,
                crc: reader.u32()?,
            });
        }
        Ok(Arc::new(Table {
            id,
            path,
            file: Some(file),
            blocks,
            delete_when_unused,
        }))
    }

    pub fn is_missing(&self) -> bool {
        self.file.is_none()
    }

    /// `None` if this file says nothing about the key, `Some(None)` if it says
    /// that the key was deleted.
    pub fn get(&self, key: &[u8]) -> Result<Option<Value>> {
        let after = self.blocks.partition_point(|b| *b.first_key <= *key);
        if after == 0 {
            return Ok(None);
        }
        let block = self.read_block(after - 1)?;
        let mut reader = Reader(&block);
        while !reader.is_empty() {
            let found = reader.bytes()?;
            let value = reader.value()?;
            if found == key {
                return Ok(Some(value.map(Arc::from)));
            }
            if found > key {
                break;
            }
        }
        Ok(None)
    }

    pub fn iter_from(self: &Arc<Self>, start: &[u8]) -> TableIter {
        TableIter {
            next_block: self
                .blocks
                .partition_point(|b| *b.first_key <= *start)
                .saturating_sub(1),
            table: self.clone(),
            start: start.into(),
            records: Vec::new().into_iter(),
        }
    }

    fn read_block(&self, index: usize) -> Result<Vec<u8>> {
        let block = &self.blocks[index];
        let file = self
            .file
            .as_ref()
            .ok_or_else(|| Error::Damaged(format!("{} is missing", self.path.display())))?;
        let mut bytes = vec![0; block.len];
        file.read_exact_at(&mut bytes, block.offset)?;
        if crc32fast::hash(&bytes) != block.crc {
            return Err(Error::Damaged(self.path.display().to_string()));
        }
        Ok(bytes)
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        if self.delete_when_unused.load(SeqCst) {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub struct TableIter {
    table: Arc<Table>,
    next_block: usize,
    start: Key,
    records: std::vec::IntoIter<(Key, Value)>,
}

impl TableIter {
    fn load_block(&mut self) -> Result<()> {
        let block = self.table.read_block(self.next_block)?;
        self.next_block += 1;
        let mut reader = Reader(&block);
        let mut records = Vec::new();
        while !reader.is_empty() {
            let key = reader.bytes()?;
            let value = reader.value()?;
            if *key >= *self.start {
                records.push((key.into(), value.map(Arc::from)));
            }
        }
        self.records = records.into_iter();
        Ok(())
    }
}

impl Iterator for TableIter {
    type Item = Result<(Key, Value)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(record) = self.records.next() {
                return Some(Ok(record));
            }
            if self.next_block >= self.table.blocks.len() {
                return None;
            }
            if let Err(error) = self.load_block() {
                self.next_block = usize::MAX;
                return Some(Err(error));
            }
        }
    }
}
