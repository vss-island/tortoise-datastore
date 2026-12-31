//! One immutable, sorted data file (`N.sst`).
//!
//! Layout, all integers little-endian:
//!
//! ```text
//! block*  : entry* crc32
//! entry   : key_len u32, value_len u32, timestamp u128, kind u8, key, value
//! meta    : version u32, count u64, max_timestamp u128, last_key,
//!           bloom_hashes u32, bloom bytes, block_count u32,
//!           (offset u64, len u32, unpacked_len u32, first_key)*, crc32
//! footer  : meta_offset u64, meta_len u64, magic [u8; 8]
//! ```
//!
//! The entries of a block are compressed in the block format of LZ4 if that makes them much
//! smaller. Then `unpacked_len` is how long they are without that, and otherwise it is 0. Files of
//! version 1 have no compressed blocks and no `unpacked_len`. A file in which no block got smaller
//! is still written like that, so that earlier versions can read it.
//!
//! Keys and the bloom filter inside `meta` are prefixed with a u32 length.
//! Only `meta` is always held in memory. Records are read from disk on demand, and blocks that were
//! read for a single key stay in memory for a while, see `blocks`.

use std::cell::Cell;
use std::io::{BufWriter, Write};
use std::ops::{Bound, Range};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;
use std::thread;

use lz4_flex::block::{compress_into_with_table, get_maximum_output_size, CompressTable};
use tracing::warn;

use super::blocks::{Block, BlockCache};
use super::disk::{self as fs, read_exact_at, read_if_in_memory, File};
use super::folder::{OpenFiles, Temporary};
use super::ids::FileId;
use super::index::IndexCache;
use super::vectors::{Part, PartCache};
use super::wal::SYNC_EVERY;
use super::{Record, Value};
use crate::error::DatastoreError;
use crate::Result;

const MAGIC: &[u8; 8] = b"TORTSST\0";
const VERSION: u32 = 2;
const VERSION_WITHOUT_COMPRESSION: u32 = 1;
/// Without compression.
const BLOCK_SIZE: usize = 4096;
/// Compressing a block has to save 1 in 8 bytes, or reading it would take longer for little.
const MIN_SAVED: usize = 8;
/// LZ4 can't make anything smaller than this.
const MAX_RATIO: u64 = 255;
/// The blocks that start in the same stretch of this many bytes, without compression, are kept in
/// memory together for searches, and have an index together. Each is a part, numbered by its
/// stretch.
const PART_SIZE: u64 = 256 * 1024;
/// Files with more records than this are deleted on another thread. For hundreds of millions that
/// takes seconds, and all writes would wait if the thread that saves them was the last to use one.
const MAX_QUICK_DROP: u64 = 1_000_000;
/// Unpacking a larger block takes longer than handing the read to another thread.
const MAX_QUICK_BLOCK: usize = 32 * 1024;
/// A scan of a whole file adds no more blocks than this to the cache.
const MAX_OFFERS: usize = 64;
const FOOTER_SIZE: usize = 24;
const CRC_SIZE: usize = 4;

const KIND_VALUE: u8 = 0;
/// A delete marker. Its value is empty.
const KIND_DELETE: u8 = 1;

const BLOOM_BITS_PER_KEY: u64 = 10;
const BLOOM_HASHES: u32 = 7;

fn corrupt(path: &Path, reason: &str) -> DatastoreError {
    DatastoreError::Corrupt(format!("{}: {}", path.display(), reason))
}

/// Flushes a directory entry, so that a rename or removal survives a power cut.
pub fn sync_dir(dir: &Path) -> Result<()> {
    if cfg!(unix) {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// The filter is stored on disk, so this hash must never change between
/// versions. That rules out the standard library's hasher.
fn bloom_hash(key: &[u8]) -> u64 {
    // FNV-1a, then the splitmix64 finalizer to spread the bits.
    let mut hash = key.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}

/// Whether reads take the shortcuts that must never change what they find. Always, except in tests
/// that compare the two.
#[cfg(not(test))]
pub const fn takes_shortcuts() -> bool {
    true
}

#[cfg(test)]
pub static NO_SHORTCUTS: AtomicBool = AtomicBool::new(false);
/// Held by tests that depend on `NO_SHORTCUTS`.
#[cfg(test)]
pub static SHORTCUTS_IN_USE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
pub fn takes_shortcuts() -> bool {
    !NO_SHORTCUTS.load(SeqCst)
}

/// Answers "could this file hold the key?" without touching the disk.
struct Bloom {
    hashes: u32,
    bits: Vec<u8>,
}

impl Bloom {
    fn new(expected_keys: u64) -> Self {
        let bits = (expected_keys * BLOOM_BITS_PER_KEY).max(64);
        Bloom {
            hashes: BLOOM_HASHES,
            // From about 3.4 billion keys on there are fewer bits for each, because the length is
            // stored in 32 bits.
            bits: vec![0; bits.div_ceil(8).min(u32::MAX.into()) as usize],
        }
    }

    fn positions(&self, key: &str) -> impl Iterator<Item = (usize, u8)> {
        let hash = bloom_hash(key.as_bytes());
        let step = hash.rotate_left(32) | 1;
        let bit_count = self.bits.len() as u64 * 8;
        (0..u64::from(self.hashes)).map(move |i| {
            let bit = hash.wrapping_add(i.wrapping_mul(step)) % bit_count;
            ((bit / 8) as usize, 1u8 << (bit % 8))
        })
    }

    fn insert(&mut self, key: &str) {
        for (byte, mask) in self.positions(key) {
            self.bits[byte] |= mask;
        }
    }

    fn may_contain(&self, key: &str) -> bool {
        self.positions(key)
            .all(|(byte, mask)| self.bits[byte] & mask != 0)
    }
}

/// A part of a file, and which blocks it has.
#[derive(Clone)]
pub struct PartPlace {
    pub part: u64,
    blocks: Range<usize>,
}

impl PartPlace {
    pub fn blocks(&self) -> Range<usize> {
        self.blocks.clone()
    }
}

struct BlockHandle {
    offset: u64,
    len: u32,
    /// How long the entries are if they are compressed, or else 0.
    unpacked_len: u32,
    /// Where the block would be if none were compressed. Parts go by this, so that they have about
    /// the same size in memory.
    unpacked_offset: u64,
    first_key: String,
}

impl BlockHandle {
    /// How long the block is without compression, with its checksum.
    fn unpacked_size(&self) -> u64 {
        match self.unpacked_len {
            0 => self.len.into(),
            len => u64::from(len) + CRC_SIZE as u64,
        }
    }
}

fn length(bytes: &[u8]) -> Result<u32> {
    u32::try_from(bytes.len()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "a record or block is larger than 4 GiB",
        )
        .into()
    })
}

/// Writes the part of a file after its records piece by piece. With a billion records it has
/// gigabytes, too much to put together in memory first.
struct MetaWriter<'a> {
    file: &'a mut BufWriter<File>,
    crc: crc32fast::Hasher,
    len: u64,
    unsynced: usize,
}

impl MetaWriter<'_> {
    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        for bytes in bytes.chunks(SYNC_EVERY) {
            self.crc.update(bytes);
            self.file.write_all(bytes)?;
            self.len += bytes.len() as u64;
            self.unsynced += bytes.len();
            if self.unsynced >= SYNC_EVERY {
                self.file.flush()?;
                self.file.get_ref().sync_data()?;
                self.unsynced = 0;
            }
        }
        Ok(())
    }

    fn put_prefixed(&mut self, bytes: &[u8]) -> Result<()> {
        self.put(&length(bytes)?.to_le_bytes())?;
        self.put(bytes)
    }
}

/// Reads that part again, also piece by piece.
struct MetaReader<'a> {
    file: &'a File,
    /// What has been read from the file but not taken yet is `buffer[taken..]`.
    buffer: Vec<u8>,
    taken: usize,
    offset: u64,
    /// Without the checksum.
    end: u64,
    crc: crc32fast::Hasher,
}

/// Why `MetaReader` can't go on.
enum Unreadable {
    Disk(std::io::Error),
    /// The fields don't fit together. The checksum tells whether the file has been changed.
    Damaged,
}

impl From<std::io::Error> for Unreadable {
    fn from(error: std::io::Error) -> Unreadable {
        Unreadable::Disk(error)
    }
}

impl MetaReader<'_> {
    const BUFFER: u64 = 256 * 1024;

    /// How many bytes are left to take.
    fn left(&self) -> u64 {
        self.end - self.offset + (self.buffer.len() - self.taken) as u64
    }

    /// Appends the next bytes of the file to the buffer.
    fn fill(&mut self) -> std::result::Result<(), Unreadable> {
        let len = (self.end - self.offset).min(Self::BUFFER) as usize;
        self.buffer.drain(..self.taken);
        self.taken = 0;
        let old = self.buffer.len();
        self.buffer.resize(old + len, 0);
        read_exact_at(self.file, &mut self.buffer[old..], self.offset)?;
        self.crc.update(&self.buffer[old..]);
        self.offset += len as u64;
        Ok(())
    }

    fn take(&mut self, len: usize) -> std::result::Result<&[u8], Unreadable> {
        if len as u64 > self.left() {
            return Err(Unreadable::Damaged);
        }
        while self.buffer.len() - self.taken < len {
            self.fill()?;
        }
        let start = self.taken;
        self.taken += len;
        Ok(&self.buffer[start..self.taken])
    }

    /// Like `take`, but for many bytes, which don't go through the buffer.
    fn take_many(&mut self, len: usize) -> std::result::Result<Vec<u8>, Unreadable> {
        if len as u64 > self.left() {
            return Err(Unreadable::Damaged);
        }
        let mut bytes = vec![0; len];
        let buffered = len.min(self.buffer.len() - self.taken);
        bytes[..buffered].copy_from_slice(&self.buffer[self.taken..][..buffered]);
        self.taken += buffered;
        for part in bytes[buffered..].chunks_mut(SYNC_EVERY) {
            read_exact_at(self.file, part, self.offset)?;
            self.crc.update(part);
            self.offset += part.len() as u64;
        }
        Ok(bytes)
    }

    fn array<const N: usize>(&mut self) -> std::result::Result<[u8; N], Unreadable> {
        let bytes = self.take(N)?;
        Ok(bytes.try_into().expect("as many as asked for"))
    }

    fn u32(&mut self) -> std::result::Result<u32, Unreadable> {
        self.array().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> std::result::Result<u64, Unreadable> {
        self.array().map(u64::from_le_bytes)
    }

    fn u128(&mut self) -> std::result::Result<u128, Unreadable> {
        self.array().map(u128::from_le_bytes)
    }

    fn prefixed_string(&mut self) -> std::result::Result<String, Unreadable> {
        let len = self.u32()? as usize;
        let bytes = self.take(len)?.to_vec();
        String::from_utf8(bytes).map_err(|_| Unreadable::Damaged)
    }

    /// The checksum of everything, also of what hasn't been taken.
    fn checksum(mut self) -> std::io::Result<u32> {
        while self.offset < self.end {
            self.taken = self.buffer.len();
            match self.fill() {
                Err(Unreadable::Disk(error)) => return Err(error),
                Err(Unreadable::Damaged) | Ok(()) => {}
            }
        }
        Ok(self.crc.finalize())
    }
}

/// Reads fields off the front of a buffer. `None` means it ended too early.
struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        if len > self.0.len() {
            return None;
        }
        let (head, tail) = self.0.split_at(len);
        self.0 = tail;
        Some(head)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Option<u64> {
        self.array().map(u64::from_le_bytes)
    }

    fn u128(&mut self) -> Option<u128> {
        self.array().map(u128::from_le_bytes)
    }

    fn string(&mut self, len: usize) -> Option<String> {
        String::from_utf8(self.take(len)?.to_vec()).ok()
    }

    #[cfg(any(test, fuzzing))]
    fn prefixed_string(&mut self) -> Option<String> {
        let len = self.u32()? as usize;
        self.string(len)
    }

    /// Skips to the record with this key, without decoding the others. Leaves nothing if there is
    /// none. `None` if a record ends too late.
    fn find(&mut self, key: &str) -> Option<()> {
        while !self.0.is_empty() {
            let mut next = Cursor(self.0);
            let key_len = next.u32()? as usize;
            let value_len = next.u32()? as usize;
            next.take(size_of::<u128>() + 1)?;
            let found = next.take(key_len)?;
            next.take(value_len)?;
            if found == key.as_bytes() {
                break;
            }
            self.0 = next.0;
        }
        Some(())
    }

    /// The value of the next record. The inner `None` means that the key was deleted.
    fn value(&mut self) -> Option<Option<&'a [u8]>> {
        let key_len = self.u32()? as usize;
        let value_len = self.u32()? as usize;
        self.take(size_of::<u128>())?;
        let [kind] = self.array()?;
        self.take(key_len)?;
        let value = self.take(value_len)?;
        match kind {
            KIND_VALUE => Some(Some(value)),
            KIND_DELETE if value.is_empty() => Some(None),
            _ => None,
        }
    }

    fn record(&mut self) -> Option<Record> {
        let key_len = self.u32()? as usize;
        let value_len = self.u32()? as usize;
        let timestamp = self.u128()?;
        let [kind] = self.array()?;
        let key = self.string(key_len)?;
        let value = Value::from(self.take(value_len)?);
        let value = match kind {
            KIND_VALUE => Some(value),
            KIND_DELETE if value.is_empty() => None,
            _ => return None,
        };
        Some(Record {
            key,
            value,
            timestamp,
        })
    }
}

/// A record whose key and value are still where they were read.
#[derive(Clone, Copy)]
pub struct BorrowedRecord<'a> {
    pub key: &'a str,
    /// `None` if the key was deleted.
    pub value: Option<&'a [u8]>,
    pub timestamp: u128,
}

impl From<BorrowedRecord<'_>> for Record {
    fn from(record: BorrowedRecord) -> Record {
        Record {
            key: record.key.to_string(),
            value: record.value.map(Value::from),
            timestamp: record.timestamp,
        }
    }
}

/// Splits the trailing checksum off `bytes` and verifies it.
fn checked(bytes: &[u8]) -> Option<&[u8]> {
    let (body, crc) = bytes.split_at(bytes.len().checked_sub(CRC_SIZE)?);
    (crc32fast::hash(body).to_le_bytes() == crc).then_some(body)
}

/// The same file with checksums that fit, as far as its parts can be found.
#[cfg(any(test, fuzzing))]
pub fn with_new_checksums(file: &[u8]) -> Vec<u8> {
    let mut file = file.to_vec();
    let _ = renew_checksums(&mut file);
    file
}

#[cfg(any(test, fuzzing))]
fn renew_checksums(file: &mut [u8]) -> Option<()> {
    let footer = file.len().checked_sub(FOOTER_SIZE)?;
    file[footer + 16..].copy_from_slice(MAGIC);
    let start = Cursor(&file[footer..]).u64()? as usize;
    file[footer + 8..footer + 16]
        .copy_from_slice(&(footer.checked_sub(start)? as u64).to_le_bytes());
    let renew = |part: &mut [u8]| {
        let body = part.len().checked_sub(CRC_SIZE)?;
        let crc = crc32fast::hash(&part[..body]);
        part[body..].copy_from_slice(&crc.to_le_bytes());
        Some(())
    };
    let meta = file[start..footer].to_vec();
    renew(&mut file[start..footer])?;
    let mut meta = Cursor(&meta);
    let version = meta.u32()?;
    meta.take(8 + 16)?;
    let last_key = meta.u32()? as usize;
    meta.take(last_key + 4)?;
    let bloom = meta.u32()? as usize;
    meta.take(bloom)?;
    for _ in 0..meta.u32()? {
        let (offset, len) = (meta.u64()? as usize, meta.u32()? as usize);
        if version != VERSION_WITHOUT_COMPRESSION {
            meta.u32()?;
        }
        meta.prefixed_string()?;
        renew(file.get_mut(offset..offset.checked_add(len)?)?)?;
    }
    Some(())
}

/// Writes a data file under a temporary name. Nothing is visible under the
/// final name until `finish` has made the whole file durable.
pub struct TableBuilder {
    writer: BufWriter<File>,
    temporary: Temporary,
    offset: u64,
    unpacked_offset: u64,
    unsynced: usize,
    block: Vec<u8>,
    /// Where `block` is compressed to, and what that needs. Both are used again for each block,
    /// because making new ones takes longer than compressing some of them.
    packed: Vec<u8>,
    compress_table: CompressTable,
    block_first_key: String,
    blocks: Vec<BlockHandle>,
    /// About how much space the list of blocks takes up in the file.
    blocks_len: usize,
    bloom: Bloom,
    count: u64,
    max_timestamp: u128,
    /// Empty before the first record.
    last_key: String,
}

impl TableBuilder {
    /// `expected_keys` sizes the bloom filter and should be an upper bound.
    pub fn create(temporary: PathBuf, expected_keys: u64) -> Result<Self> {
        Ok(TableBuilder {
            writer: BufWriter::new(File::create(&temporary)?),
            temporary: Temporary::new(temporary),
            offset: 0,
            unpacked_offset: 0,
            unsynced: 0,
            block: Vec::new(),
            packed: Vec::new(),
            compress_table: CompressTable::small(),
            block_first_key: String::new(),
            blocks: Vec::new(),
            blocks_len: 0,
            bloom: Bloom::new(expected_keys),
            count: 0,
            max_timestamp: 0,
            last_key: String::new(),
        })
    }

    /// Records must arrive in strictly ascending key order.
    pub fn add(&mut self, record: &Record) -> Result<()> {
        self.add_borrowed(BorrowedRecord {
            key: &record.key,
            value: record.value.as_ref().map(|value| &value[..]),
            timestamp: record.timestamp,
        })
    }

    pub fn add_borrowed(&mut self, record: BorrowedRecord) -> Result<()> {
        let is_first = self.count == 0;
        if !is_first && *self.last_key >= *record.key {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "records for a data file must be sorted by key, without duplicates",
            )
            .into());
        }
        let key = record.key.as_bytes();
        let (kind, value) = match record.value {
            Some(value) => (KIND_VALUE, value),
            None => (KIND_DELETE, &[][..]),
        };
        let (key_len, value_len) = (length(key)?, length(value)?);

        if self.block.is_empty() {
            self.block_first_key = record.key.to_string();
        }
        self.block.extend_from_slice(&key_len.to_le_bytes());
        self.block.extend_from_slice(&value_len.to_le_bytes());
        self.block
            .extend_from_slice(&record.timestamp.to_le_bytes());
        self.block.push(kind);
        self.block.extend_from_slice(key);
        self.block.extend_from_slice(value);

        self.bloom.insert(record.key);
        self.count += 1;
        self.max_timestamp = self.max_timestamp.max(record.timestamp);
        self.last_key.clear();
        self.last_key.push_str(record.key);
        if self.block.len() >= BLOCK_SIZE {
            self.finish_block()?;
        }
        Ok(())
    }

    /// How long the file is so far.
    pub fn len(&self) -> u64 {
        self.offset
    }

    /// About how much `finish` adds to that.
    pub fn len_of_rest(&self) -> u64 {
        let keys = self.blocks_len + self.last_key.len();
        (self.bloom.bits.len() + self.block.len() + keys) as u64
    }

    fn finish_block(&mut self) -> Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }
        let mut unpacked_len = 0;
        let most = get_maximum_output_size(self.block.len());
        if self.packed.len() < most {
            self.packed.resize(most, 0);
        }
        let table = &mut self.compress_table;
        let packed = compress_into_with_table(&self.block, &mut self.packed, table)
            .expect("there is enough space");
        if packed <= self.block.len() - self.block.len() / MIN_SAVED {
            unpacked_len = length(&self.block)?;
            self.block.clear();
            self.block.extend_from_slice(&self.packed[..packed]);
        }
        let crc = crc32fast::hash(&self.block);
        self.block.extend_from_slice(&crc.to_le_bytes());
        self.writer.write_all(&self.block)?;
        let block = BlockHandle {
            offset: self.offset,
            len: length(&self.block)?,
            unpacked_len,
            unpacked_offset: self.unpacked_offset,
            first_key: std::mem::take(&mut self.block_first_key),
        };
        self.offset += u64::from(block.len);
        self.unpacked_offset += block.unpacked_size();
        self.blocks_len += size_of::<BlockHandle>() + block.first_key.len();
        self.blocks.push(block);
        self.unsynced += self.block.len();
        self.block.clear();
        if self.unsynced >= SYNC_EVERY {
            self.writer.flush()?;
            self.writer.get_ref().sync_data()?;
            self.unsynced = 0;
        }
        Ok(())
    }

    /// Makes the file durable, then moves it to `path`, replacing any file
    /// already there in one step.
    pub fn finish(mut self, id: FileId, path: &Path, open_files: &Arc<OpenFiles>) -> Result<Table> {
        self.finish_block()?;

        let mut meta = MetaWriter {
            file: &mut self.writer,
            crc: crc32fast::Hasher::new(),
            len: 0,
            unsynced: self.unsynced,
        };
        let is_compressed = self.blocks.iter().any(|block| block.unpacked_len > 0);
        let version = match is_compressed {
            true => VERSION,
            false => VERSION_WITHOUT_COMPRESSION,
        };
        meta.put(&version.to_le_bytes())?;
        meta.put(&self.count.to_le_bytes())?;
        meta.put(&self.max_timestamp.to_le_bytes())?;
        meta.put_prefixed(self.last_key.as_bytes())?;
        meta.put(&self.bloom.hashes.to_le_bytes())?;
        meta.put_prefixed(&self.bloom.bits)?;
        // The file is read again below, and these can take up gigabytes.
        drop(self.bloom);
        let block_count = u32::try_from(self.blocks.len())
            .map_err(|_| corrupt(path, "too many blocks for one data file"))?;
        meta.put(&block_count.to_le_bytes())?;
        for block in self.blocks {
            meta.put(&block.offset.to_le_bytes())?;
            meta.put(&block.len.to_le_bytes())?;
            if is_compressed {
                meta.put(&block.unpacked_len.to_le_bytes())?;
            }
            meta.put_prefixed(block.first_key.as_bytes())?;
        }
        let meta_len = meta.len + CRC_SIZE as u64;
        let crc = meta.crc.finalize();

        self.writer.write_all(&crc.to_le_bytes())?;
        self.writer.write_all(&self.offset.to_le_bytes())?;
        self.writer.write_all(&meta_len.to_le_bytes())?;
        self.writer.write_all(MAGIC)?;
        self.writer.flush()?;
        self.writer.get_ref().sync_all()?;
        drop(self.writer);

        self.temporary.rename(path)?;
        if let Some(dir) = path.parent() {
            sync_dir(dir)?;
        }
        Table::open(id, path, open_files)
    }
}

/// A data file, with its block index and bloom filter in memory.
pub struct Table {
    pub id: FileId,
    path: PathBuf,
    open_files: Arc<OpenFiles>,
    unused: AtomicBool,
    size: u64,
    count: u64,
    max_timestamp: u128,
    last_key: String,
    bloom: Bloom,
    blocks: Vec<BlockHandle>,
    index_crc: u32,
    /// The number of this table in the cache of blocks.
    in_cache: u64,
}

impl Table {
    pub fn open(id: FileId, path: &Path, open_files: &Arc<OpenFiles>) -> Result<Table> {
        let file = open_files.get(id, path)?;
        let size = file.metadata()?.len();
        let footer_offset = size
            .checked_sub(FOOTER_SIZE as u64)
            .ok_or_else(|| corrupt(path, "file is too short"))?;
        let mut footer = [0; FOOTER_SIZE];
        read_exact_at(&file, &mut footer, footer_offset)?;
        if &footer[16..] != MAGIC {
            return Err(corrupt(path, "not a Tortoise data file, or cut short"));
        }
        let mut footer = Cursor(&footer);
        let meta_offset = footer.u64().unwrap_or_default();
        let meta_len = footer.u64().unwrap_or_default();
        if meta_offset.checked_add(meta_len) != Some(footer_offset) {
            return Err(corrupt(path, "footer is damaged"));
        }

        let end = (meta_offset + meta_len)
            .checked_sub(CRC_SIZE as u64)
            .filter(|end| *end >= meta_offset)
            .ok_or_else(|| corrupt(path, "footer is damaged"))?;
        let mut crc = [0; CRC_SIZE];
        read_exact_at(&file, &mut crc, end)?;
        let mut meta = MetaReader {
            file: &file,
            buffer: Vec::new(),
            taken: 0,
            offset: meta_offset,
            end,
            crc: crc32fast::Hasher::new(),
        };
        let mut is_known = true;
        let mut parse = || -> std::result::Result<Table, Unreadable> {
            let has_unpacked_len = match meta.u32()? {
                VERSION => true,
                VERSION_WITHOUT_COMPRESSION => false,
                _ => {
                    is_known = false;
                    return Err(Unreadable::Damaged);
                }
            };
            let count = meta.u64()?;
            let max_timestamp = meta.u128()?;
            let last_key = meta.prefixed_string()?;
            let hashes = meta.u32()?;
            let bloom_len = meta.u32()? as usize;
            let bits = meta.take_many(bloom_len)?;
            if bits.is_empty() {
                return Err(Unreadable::Damaged);
            }
            let block_count = meta.u32()?;
            // Each takes at least 16 bytes, so a wrong number can't ask for much more memory than
            // the file is long.
            let most = (meta.left() / 16).min(block_count.into());
            let mut blocks: Vec<BlockHandle> = Vec::with_capacity(most as usize);
            let mut unpacked_offset = 0u64;
            for _ in 0..block_count {
                let offset = meta.u64()?;
                let len = meta.u32()?;
                let block_end = offset.checked_add(u64::from(len));
                if block_end.is_none_or(|end| end > meta_offset) {
                    return Err(Unreadable::Damaged);
                }
                let unpacked_len = if has_unpacked_len { meta.u32()? } else { 0 };
                if u64::from(unpacked_len) > u64::from(len) * MAX_RATIO {
                    return Err(Unreadable::Damaged);
                }
                let block = BlockHandle {
                    offset,
                    len,
                    unpacked_len,
                    unpacked_offset,
                    first_key: meta.prefixed_string()?,
                };
                unpacked_offset = unpacked_offset
                    .checked_add(block.unpacked_size())
                    .ok_or(Unreadable::Damaged)?;
                blocks.push(block);
            }
            Ok(Table {
                id,
                path: path.to_path_buf(),
                open_files: open_files.clone(),
                unused: AtomicBool::new(false),
                size,
                count,
                max_timestamp,
                last_key,
                bloom: Bloom { hashes, bits },
                blocks,
                index_crc: 0,
                in_cache: open_files.blocks.new_table(),
            })
        };
        let table = match parse() {
            Err(Unreadable::Disk(error)) => return Err(error.into()),
            Err(Unreadable::Damaged) => None,
            Ok(table) => Some(table),
        };
        let index_crc = meta.checksum()?;
        if index_crc.to_le_bytes() != crc {
            return Err(corrupt(path, "index checksum mismatch"));
        }
        match table {
            Some(mut table) => {
                table.index_crc = index_crc;
                Ok(table)
            }
            None if is_known => Err(corrupt(path, "index is damaged")),
            None => Err(corrupt(path, "unsupported data file version")),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Deletes the file once the last read that needs it has ended.
    pub fn delete_when_unused(&self) {
        // Tests put these files back to see what a crash just before this would leave.
        #[cfg(test)]
        let _ = std::fs::copy(&self.path, self.path.with_extension("deleted"));
        self.unused.store(true, SeqCst);
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    /// How much the records take up without compression.
    pub fn unpacked_size(&self) -> u64 {
        let last = self.blocks.last();
        last.map_or(0, |block| block.unpacked_offset + block.unpacked_size())
    }

    /// The checksum of all but the records.
    pub fn index_crc(&self) -> u32 {
        self.index_crc
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn max_timestamp(&self) -> u128 {
        self.max_timestamp
    }

    /// The only block that can hold `key`, or `None` if it sorts before all.
    fn block_for(&self, key: &str) -> Option<usize> {
        self.blocks
            .partition_point(|block| block.first_key.as_str() <= key)
            .checked_sub(1)
    }

    /// Reads the records of a block from the file, as they are without compression.
    fn load_block(&self, index: usize) -> Result<Vec<u8>> {
        let block = &self.blocks[index];
        let mut bytes = vec![0; block.len as usize];
        let file = self.open_files.get(self.id, &self.path)?;
        read_exact_at(&file, &mut bytes, block.offset)?;
        self.unpack(block, bytes)
    }

    /// Checks a block that was read from the file, and undoes the compression.
    fn unpack(&self, block: &BlockHandle, mut bytes: Vec<u8>) -> Result<Vec<u8>> {
        let body = checked(&bytes).ok_or_else(|| corrupt(&self.path, "block checksum mismatch"))?;
        let (len, unpacked_len) = (body.len(), block.unpacked_len as usize);
        if unpacked_len == 0 {
            bytes.truncate(len);
            return Ok(bytes);
        }
        let unpacked = lz4_flex::block::decompress(body, unpacked_len);
        unpacked
            .ok()
            .filter(|unpacked| unpacked.len() == unpacked_len)
            .ok_or_else(|| corrupt(&self.path, "block can't be decompressed"))
    }

    fn unreadable(&self) -> DatastoreError {
        corrupt(&self.path, "block holds an unreadable record")
    }

    fn block_cache(&self) -> &BlockCache {
        &self.open_files.blocks
    }

    /// The records of a block as they are in the file, for a read that needs few of them.
    fn cached_block(&self, index: usize) -> Result<Block> {
        let id = (self.in_cache, index);
        if takes_shortcuts() {
            if let Some(block) = self.block_cache().find(id) {
                return Ok(block);
            }
        }
        let block = Block::from(self.load_block(index)?);
        self.block_cache().offer(id, &block);
        Ok(block)
    }

    /// The same for a scan. Those read many blocks once, and would push out what is read often. So
    /// they only add to the cache what has room there, and don't count as a use of what they find.
    fn block_for_scan(&self, index: usize, offers: &mut usize) -> Result<Block> {
        let id = (self.in_cache, index);
        if let Some(block) = self.block_cache().peek(id) {
            return Ok(block);
        }
        let block = Block::from(self.load_block(index)?);
        if *offers > 0 {
            *offers -= 1;
            self.block_cache().offer_if_room(id, &block);
        }
        Ok(block)
    }

    /// The records of a block, in key order.
    pub fn read_block(&self, index: usize) -> Result<Vec<Record>> {
        let bytes = self.load_block(index)?;
        let mut cursor = Cursor(&bytes);
        let mut records = Vec::new();
        while !cursor.0.is_empty() {
            records.push(cursor.record().ok_or_else(|| self.unreadable())?);
        }
        Ok(records)
    }

    /// Reads the whole file, to find any damage.
    pub fn check(&self) -> Result<()> {
        let mut count = 0;
        for index in 0..self.blocks.len() {
            count += self.read_block(index)?.len() as u64;
        }
        if count != self.count {
            return Err(corrupt(&self.path, "records are missing"));
        }
        Ok(())
    }

    pub fn get(&self, key: &str) -> Result<Option<Record>> {
        match self.block_with(key) {
            Some(block) => self.find_in(&self.cached_block(block)?, key),
            None => Ok(None),
        }
    }

    /// Hands the value of a key to `read`, without a copy. `near` is the place of the part that has
    /// the key. Returns `None` if there is no value.
    pub fn read_value<T>(
        &self,
        near: &PartPlace,
        key: &str,
        read: impl FnOnce(&[u8]) -> T,
    ) -> Result<Option<T>> {
        let blocks = &self.blocks[near.blocks()];
        let after = blocks.partition_point(|block| block.first_key.as_str() <= key);
        let Some(index) = after.checked_sub(1) else {
            return Ok(None);
        };
        let block = self.cached_block(near.blocks.start + index)?;
        let mut cursor = Cursor(&block);
        cursor.find(key).ok_or_else(|| self.unreadable())?;
        if cursor.0.is_empty() {
            return Ok(None);
        }
        let value = cursor.value().ok_or_else(|| self.unreadable())?;
        Ok(value.map(read))
    }

    /// Like `get`, or `None` if that has to read from disk. Takes one off `copies` for each block
    /// that only the operating system has in memory, and leaves such blocks alone at 0.
    pub fn get_in_memory(&self, key: &str, copies: &Cell<usize>) -> Option<Option<Record>> {
        let Some(index) = self.block_with(key) else {
            return Some(None);
        };
        let id = (self.in_cache, index);
        let block = match self.block_cache().find(id) {
            Some(block) => block,
            None => {
                copies.set(copies.get().checked_sub(1)?);
                let block = Block::from(self.copy_block(index)?);
                self.block_cache().offer(id, &block);
                block
            }
        };
        // `get` reports the error, if there is one.
        self.find_in(&block, key).ok()
    }

    /// Like `load_block`, or `None` if that has to wait for the disk or the block is large.
    fn copy_block(&self, index: usize) -> Option<Vec<u8>> {
        let block = &self.blocks[index];
        if block.len.max(block.unpacked_len) as usize > MAX_QUICK_BLOCK {
            return None;
        }
        // Opening the file could wait for the disk too.
        let file = self.open_files.find(self.id)?;
        if !self.open_files.copies.should_try() {
            return None;
        }
        let mut bytes = vec![0; block.len as usize];
        if !read_if_in_memory(&file, &mut bytes, block.offset) {
            self.open_files.copies.missed();
            return None;
        }
        self.unpack(block, bytes).ok()
    }

    /// The only block that can hold `key`, or `None` if the file doesn't have it.
    fn block_with(&self, key: &str) -> Option<usize> {
        if takes_shortcuts() && (key > self.last_key.as_str() || !self.bloom.may_contain(key)) {
            return None;
        }
        self.block_for(key)
    }

    fn find_in(&self, block: &Block, key: &str) -> Result<Option<Record>> {
        let mut cursor = Cursor(block);
        cursor.find(key).ok_or_else(|| self.unreadable())?;
        if cursor.0.is_empty() {
            return Ok(None);
        }
        let record = cursor.record().ok_or_else(|| self.unreadable())?;
        Ok(Some(record))
    }

    pub fn part_cache(&self) -> &PartCache {
        &self.open_files.parts
    }

    pub fn index_cache(&self) -> &IndexCache {
        &self.open_files.indexes
    }

    fn part_of(&self, block: usize) -> u64 {
        self.blocks[block].unpacked_offset / PART_SIZE
    }

    /// The only part that can hold `key`, or `None` if the file doesn't have it.
    pub fn part_with(&self, key: &str) -> Option<u64> {
        if key > self.last_key.as_str() || !self.bloom.may_contain(key) {
            return None;
        }
        self.block_for(key).map(|block| self.part_of(block))
    }

    /// Where all parts are that have keys between the bounds. They can also have other keys.
    pub fn parts(&self, start: &Bound<String>, end: &Bound<String>) -> Vec<PartPlace> {
        let mut block = match start {
            Bound::Included(key) | Bound::Excluded(key) if *key > self.last_key => {
                self.blocks.len()
            }
            Bound::Included(key) | Bound::Excluded(key) => self.block_for(key).unwrap_or(0),
            Bound::Unbounded => 0,
        };
        let end = match end {
            Bound::Included(end) => self.blocks.partition_point(|b| b.first_key <= *end),
            Bound::Excluded(end) => self.blocks.partition_point(|b| b.first_key < *end),
            Bound::Unbounded => self.blocks.len(),
        };
        let mut places: Vec<PartPlace> = Vec::new();
        while block < end {
            let part = self.part_of(block);
            // All but the last block have at least BLOCK_SIZE bytes, so the part begins and ends
            // close by. Looking there is much faster than looking through a large file.
            const MOST: usize = PART_SIZE as usize / BLOCK_SIZE + 1;
            let near = block.saturating_sub(MOST)..self.blocks.len().min(block + MOST);
            let first = |part| {
                let before = |b: &BlockHandle| b.unpacked_offset / PART_SIZE < part;
                near.start + self.blocks[near.clone()].partition_point(before)
            };
            // After another part it begins right there.
            let begin = places
                .last()
                .map_or_else(|| first(part), |last| last.blocks.end);
            let blocks = begin..first(part + 1);
            block = blocks.end;
            places.push(PartPlace { part, blocks });
        }
        places
    }

    /// Reads a part from the file.
    pub fn read_part(&self, place: &PartPlace, is_compact: bool) -> Result<Part> {
        // One block at a time, because large values are only needed for a moment.
        let records = place.blocks.clone().flat_map(|index| {
            let (records, error) = match self.read_block(index) {
                Ok(records) => (records, None),
                Err(error) => (Vec::new(), Some(Err(error))),
            };
            records.into_iter().map(Ok).chain(error)
        });
        match is_compact {
            true => Part::compact(records),
            false => Part::exact(records),
        }
    }

    /// Goes through all records without making a copy of each, for merges.
    pub fn walk(self: &Arc<Self>) -> Result<Walk> {
        let mut walk = Walk::new(self, 0, false);
        walk.advance()?;
        Ok(walk)
    }

    /// The same from `start` on, for reads. It uses the cache of blocks.
    pub fn walk_from(self: &Arc<Self>, start: &Bound<String>) -> Result<Walk> {
        let (key, is_included) = match start {
            Bound::Unbounded => {
                let mut walk = Walk::new(self, 0, true);
                walk.advance()?;
                return Ok(walk);
            }
            Bound::Included(key) => (key, true),
            Bound::Excluded(key) => (key, false),
        };
        if takes_shortcuts() && *key > self.last_key {
            return Ok(Walk::new(self, self.blocks.len(), true));
        }
        let mut walk = Walk::new(self, self.block_for(key).unwrap_or(0), true);
        walk.advance()?;
        while !walk.is_done()
            && (walk.key() < key.as_bytes() || (!is_included && walk.key() == key.as_bytes()))
        {
            walk.advance()?;
        }
        Ok(walk)
    }

    /// All records from `start` on.
    #[cfg(any(test, fuzzing))]
    pub fn iter_from(
        self: &Arc<Self>,
        start: Bound<String>,
    ) -> impl Iterator<Item = Result<Record>> {
        let mut next = Some(self.walk_from(&start));
        std::iter::from_fn(move || {
            let mut walk = match next.take()? {
                Ok(walk) if walk.is_done() => return None,
                Ok(walk) => walk,
                Err(error) => return Some(Err(error)),
            };
            let record = walk.record().map(Record::from);
            if record.is_ok() {
                next = Some(walk.advance().map(|()| walk));
            }
            Some(record)
        })
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        self.open_files.close(self.id);
        let (open_files, in_cache) = (self.open_files.clone(), self.in_cache);
        let blocks = std::mem::take(&mut self.blocks);
        let filter = std::mem::take(&mut self.bloom.bits);
        let unused = self.unused.load(SeqCst).then(|| self.path.clone());
        let clean_up = move || {
            open_files.blocks.forget(in_cache, 0..blocks.len());
            drop((blocks, filter));
            let Some(path) = unused else {
                return;
            };
            if let Err(e) = fs::remove_file(&path) {
                // Only wasted space. The next start tries again.
                warn!("Could not delete {}: {}", path.display(), e);
            }
        };
        if self.count > MAX_QUICK_DROP {
            // If there can be no new thread, the file stays until the next start.
            let _ = thread::Builder::new()
                .name("file-delete".to_string())
                .spawn(clean_up);
        } else {
            clean_up();
        }
    }
}

/// Stands at one record of a file.
pub struct Walk {
    table: Arc<Table>,
    next_block: usize,
    is_cached: bool,
    /// How many more blocks this may add to the cache.
    offers: usize,
    /// Empty after the last record.
    block: Block,
    /// Where the record has its key and its value in the block.
    key: Range<usize>,
    value: Option<Range<usize>>,
    timestamp: u128,
    /// Where the next record starts.
    next: usize,
}

impl Walk {
    fn new(table: &Arc<Table>, next_block: usize, is_cached: bool) -> Walk {
        Walk {
            table: table.clone(),
            next_block,
            is_cached,
            offers: MAX_OFFERS,
            block: Block::new(),
            key: 0..0,
            value: None,
            timestamp: 0,
            next: 0,
        }
    }

    fn load(&mut self) -> Result<Block> {
        match self.is_cached && takes_shortcuts() {
            true => self.table.block_for_scan(self.next_block, &mut self.offers),
            false => self.table.load_block(self.next_block).map(Block::from),
        }
    }

    pub fn is_done(&self) -> bool {
        self.block.is_empty()
    }

    /// The bytes sort like the text.
    pub fn key(&self) -> &[u8] {
        &self.block[self.key.clone()]
    }

    pub fn timestamp(&self) -> u128 {
        self.timestamp
    }

    pub fn record(&self) -> Result<BorrowedRecord<'_>> {
        Ok(BorrowedRecord {
            key: std::str::from_utf8(self.key()).map_err(|_| self.table.unreadable())?,
            value: self.value.clone().map(|value| &self.block[value]),
            timestamp: self.timestamp,
        })
    }

    pub fn advance(&mut self) -> Result<()> {
        // No block is empty, but a damaged one could be.
        while self.next >= self.block.len() {
            self.next = 0;
            self.block = Block::new();
            if self.next_block >= self.table.blocks.len() {
                return Ok(());
            }
            self.block = self.load()?;
            self.next_block += 1;
        }
        self.read().ok_or_else(|| self.table.unreadable())
    }

    fn read(&mut self) -> Option<()> {
        let mut cursor = Cursor(&self.block[self.next..]);
        let key_len = cursor.u32()? as usize;
        let value_len = cursor.u32()? as usize;
        self.timestamp = cursor.u128()?;
        let [kind] = cursor.array()?;
        let key = self.block.len() - cursor.0.len();
        cursor.take(key_len)?;
        cursor.take(value_len)?;
        self.key = key..key + key_len;
        self.next = self.key.end + value_len;
        self.value = match kind {
            KIND_VALUE => Some(self.key.end..self.next),
            KIND_DELETE if value_len == 0 => None,
            _ => return None,
        };
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datastore::disk::Disk;
    use crate::datastore::folder::{CacheSizes, Folder};
    use crate::datastore::tables::write_table;

    fn record(key: String, value: Option<Vec<u8>>) -> Record {
        Record {
            key,
            value: value.map(Value::from),
            timestamp: u128::MAX,
        }
    }

    /// Sizes at which a block, or a part that is synced, is just full or just not.
    #[test]
    fn records_of_all_sizes_around_the_limits_come_back() {
        let dir = tempfile::tempdir().unwrap();
        let _disk = Disk::watch(dir.path());
        let folder = Folder::new(dir.path(), 2, CacheSizes::default());
        // What a record with a key of one byte takes up besides its value.
        let overhead = 4 + 4 + 16 + 1 + 1;
        let block = BLOCK_SIZE - overhead;
        let sizes = [0, 1, block / 2, block - 1, block, block + 1, 2 * block];
        let large = [SYNC_EVERY - overhead - 1, SYNC_EVERY - overhead, SYNC_EVERY];
        let mut id = FileId::FIRST;
        let mut write = |records: &[Record]| {
            id = id.next();
            let table = write_table(&folder, id, records).unwrap();
            table.check().unwrap();
            let table = Arc::new(table);
            let found: Result<Vec<Record>> = table.iter_from(Bound::Unbounded).collect();
            assert!(found.unwrap() == records);
            for record in records {
                assert!(table.get(&record.key).unwrap().as_ref() == Some(record));
            }
            table
        };
        assert_eq!(write(&[]).get("a").unwrap(), None);
        write(&[record(String::new(), None)]);
        write(&[record("\u{10ffff}".repeat(5000), Some(Vec::new()))]);
        let sizes = || sizes.into_iter().chain(large);
        let repeated = sizes().map(|size| vec![b'v'; size]);
        let random = sizes().map(|size| (0..size).map(|_| rand::random()).collect());
        for value in repeated.chain::<Vec<Vec<u8>>>(random.collect()) {
            write(&[record("a".into(), Some(value.clone()))]);
            write(&["a", "b", "c"].map(|key| record(key.into(), Some(value.clone()))));
            write(&[
                record("a".into(), Some(value)),
                record("b".into(), None),
                record("c".into(), Some(b"v".to_vec())),
            ]);
        }
    }

    #[test]
    fn knows_how_much_is_left_to_write() {
        let dir = tempfile::tempdir().unwrap();
        let folder = Folder::new(dir.path(), 2, CacheSizes::default());
        // The last key says nothing about how long the others are, but is in the file once more.
        for (long, count) in [(0..100, 200), (1..2, 2)] {
            let temporary = dir.path().join("t.tmp");
            let mut builder = TableBuilder::create(temporary, count).unwrap();
            for i in 0..count {
                let key = match long.contains(&i) {
                    true => format!("{i:03}{}", "k".repeat(16_000)),
                    false => format!("{i:03}"),
                };
                builder.add(&record(key, Some(vec![b'v'; 5000]))).unwrap();
            }
            let (len, rest) = (builder.len(), builder.len_of_rest());
            let id = FileId::FIRST;
            let table = builder.finish(id, &folder.path_of(id), &folder.open_files);
            let left = table.unwrap().size() - len;
            assert!(left > 16_000 * (long.end - long.start));
            assert!(rest.abs_diff(left) < left / 50, "{rest} instead of {left}");
        }
    }

    /// What follows the records is written and read in pieces. Here it is much longer than those.
    #[test]
    fn reads_long_filters_and_block_lists() {
        let dir = tempfile::tempdir().unwrap();
        let folder = Folder::new(dir.path(), 2, CacheSizes::default());
        let records: Vec<Record> = (0..100)
            .map(|i| {
                record(
                    format!("{i:03}{}", "k".repeat(16_000)),
                    Some(vec![b'v'; 5000]),
                )
            })
            .collect();
        let id = FileId::FIRST;
        let path = folder.path_of(id);
        // Sizes that end at different places in the pieces.
        for keys in [1, 5_000_000, 5_000_001, 5_123_456] {
            let mut builder = TableBuilder::create(dir.path().join("t.tmp"), keys).unwrap();
            for record in &records {
                builder.add(record).unwrap();
            }
            let table = Arc::new(builder.finish(id, &path, &folder.open_files).unwrap());
            table.check().unwrap();
            assert_eq!(table.count(), 100);
            for record in &records {
                assert!(table.get(&record.key).unwrap().as_ref() == Some(record));
            }
            drop(table);

            let good = std::fs::read(&path).unwrap();
            let end = good.len() - FOOTER_SIZE;
            for back in [1, 5, 300_000, 1_500_000] {
                let mut bad = good.clone();
                bad[end - back] ^= 1;
                std::fs::write(&path, bad).unwrap();
                folder.open_files.close(id);
                let error = Table::open(id, &path, &folder.open_files).err().unwrap();
                assert!(error.to_string().contains("checksum"), "{error}");
            }
            folder.open_files.close(id);
        }
    }

    #[test]
    fn compresses_blocks_only_if_that_saves_enough() {
        let dir = tempfile::tempdir().unwrap();
        let folder = Folder::new(dir.path(), 2, CacheSizes::default());
        let text =
            |i: usize| format!("{{\"name\":\"person {i}\",\"city\":\"Paris\"}}").into_bytes();
        let noise = |_: usize| (0..200).map(|_| rand::random()).collect::<Vec<u8>>();
        let write = |id, value: &dyn Fn(usize) -> Vec<u8>| {
            let records: Vec<Record> = (0..1000)
                .map(|i| record(format!("k{i:05}"), Some(value(i))))
                .collect();
            let table = Arc::new(write_table(&folder, FileId::new(id), &records).unwrap());
            table.check().unwrap();
            let found: Result<Vec<Record>> = table.iter_from(Bound::Unbounded).collect();
            assert!(found.unwrap() == records);
            for record in &records {
                assert!(table.get(&record.key).unwrap().as_ref() == Some(record));
            }
            // Where the blocks would be without compression.
            let entry = |r: &Record| 25 + r.key.len() + r.value.as_ref().unwrap().len();
            let entries: usize = records.iter().map(entry).sum();
            let checksums = table.blocks.len() * CRC_SIZE;
            assert_eq!(table.unpacked_size(), (entries + checksums) as u64);
            let file = std::fs::read(folder.path_of(table.id)).unwrap();
            let meta = u64::from_le_bytes(file[file.len() - 24..][..8].try_into().unwrap());
            (table, file[meta as usize])
        };
        let (small, version) = write(1, &text);
        assert_eq!(u32::from(version), VERSION);
        assert!(small.size() * 2 < small.unpacked_size());
        let (large, version) = write(2, &noise);
        assert_eq!(u32::from(version), VERSION_WITHOUT_COMPRESSION);
        assert!(large.blocks.iter().all(|block| block.unpacked_len == 0));
        let (mixed, version) = write(3, &|i| if i < 500 { text(i) } else { noise(i) });
        assert_eq!(u32::from(version), VERSION);
        assert!(mixed.blocks.iter().any(|block| block.unpacked_len == 0));
        // Parts have about the same size in memory, whatever they take up in the file.
        for table in [small, large, mixed] {
            let parts = table.parts(&Bound::Unbounded, &Bound::Unbounded);
            assert_eq!(
                parts.len() as u64,
                table.unpacked_size().div_ceil(PART_SIZE)
            );
        }
    }

    /// Without this, a filter that lets everything through would only make reads slow.
    #[test]
    fn looking_for_a_missing_key_hardly_ever_reads_the_disk() {
        let _in_use = SHORTCUTS_IN_USE.blocking_lock();
        let dir = tempfile::tempdir().unwrap();
        let disk = Disk::watch(dir.path());
        let folder = Folder::new(dir.path(), 2, CacheSizes::default());
        let records: Vec<Record> = (0..2000)
            .map(|i| record(format!("k{i:05}"), Some(vec![b'v'; 20])))
            .collect();
        let table = write_table(&folder, FileId::FIRST, &records).unwrap();
        let before = disk.operations();
        for i in 0..2000 {
            assert!(table.get(&format!("k{i:05}x")).unwrap().is_none());
        }
        let reads = disk.operations() - before;
        assert!(reads < 60, "{reads} reads for 2000 missing keys");
        for i in 0..2000 {
            assert!(table.get(&format!("k{i:05}")).unwrap().is_some());
        }
        let reads = disk.operations() - before - reads;
        assert_eq!(reads, 2000, "one block for each key");
    }

    #[test]
    fn reads_a_block_once_and_forgets_it_with_the_file() {
        let _in_use = SHORTCUTS_IN_USE.blocking_lock();
        let dir = tempfile::tempdir().unwrap();
        let disk = Disk::watch(dir.path());
        let sizes = CacheSizes {
            blocks: 1024 * 1024,
            ..CacheSizes::default()
        };
        let folder = Folder::new(dir.path(), 2, sizes);
        let records: Vec<Record> = (0..1000)
            .map(|i| {
                let value = (i % 3 > 0).then(|| vec![b'v'; i % 50]);
                record(format!("k{i:05}"), value)
            })
            .collect();
        let table = Arc::new(write_table(&folder, FileId::FIRST, &records).unwrap());
        assert!(table.blocks.len() > 3);
        let cache = &folder.open_files.blocks;

        let mut walk = table.walk().unwrap();
        while !walk.is_done() {
            walk.advance().unwrap();
        }
        drop(walk);
        table.check().unwrap();
        assert_eq!(cache.bytes(), 0, "merges and checks keep nothing");
        assert!(table.get_in_memory("k00000", &Cell::new(0)).is_none());

        let before = disk.operations();
        for record in records.iter().chain(&records) {
            assert_eq!(table.get(&record.key).unwrap().as_ref(), Some(record));
            let in_memory = table.get_in_memory(&record.key, &Cell::new(0));
            assert_eq!(in_memory, Some(Some(record.clone())));
        }
        let reads = disk.operations() - before;
        assert_eq!(reads, table.blocks.len());
        // These are not in the file, whether the filter lets them through or not.
        for i in 0..1000 {
            assert_eq!(
                table.get_in_memory(&format!("k{i:05}x"), &Cell::new(0)),
                Some(None)
            );
        }
        assert_eq!(table.get_in_memory("a", &Cell::new(0)), Some(None));
        assert_eq!(table.get_in_memory("z", &Cell::new(0)), Some(None));

        assert!(cache.bytes() > 0);
        drop(table);
        assert_eq!(cache.bytes(), 0);
    }

    #[test]
    fn scans_keep_what_has_room_and_push_nothing_out() {
        let _in_use = SHORTCUTS_IN_USE.blocking_lock();
        let dir = tempfile::tempdir().unwrap();
        let disk = Disk::watch(dir.path());
        let sizes = CacheSizes {
            blocks: 1024 * 1024,
            ..CacheSizes::default()
        };
        let folder = Folder::new(dir.path(), 2, sizes);
        let records: Vec<Record> = (0..1000)
            .map(|i| record(format!("k{i:05}"), Some(vec![b'v'; BLOCK_SIZE])))
            .collect();
        let write = |id| Arc::new(write_table(&folder, id, &records).unwrap());
        let (scanned, read) = (write(FileId::FIRST), write(FileId::FIRST.next()));
        assert!(scanned.blocks.len() > 4 * MAX_OFFERS);
        let cache = &folder.open_files.blocks;
        let reads = |table: &Arc<Table>, start: usize, count: usize| {
            let before = disk.operations();
            let start = Bound::Included(records[start].key.clone());
            let found = table.iter_from(start).take(count).map(Result::unwrap);
            assert_eq!(found.count(), count);
            disk.operations() - before
        };

        assert!(reads(&scanned, 500, 10) >= 10);
        assert_eq!(reads(&scanned, 500, 10), 0);
        // A long one doesn't keep everything, though there is room.
        reads(&scanned, 0, 1000);
        let kept = cache.bytes();
        assert!(kept < (MAX_OFFERS + 20) * 4200, "{kept}");

        // Now single reads fill the cache, and use some keys again and again.
        let hot = &records[..20];
        for record in &records {
            read.get(&record.key).unwrap();
            for record in hot {
                read.get(&record.key).unwrap();
            }
        }
        let before = cache.bytes();
        reads(&scanned, 0, 1000);
        reads(&read, 0, 1000);
        assert_eq!(cache.bytes(), before);
        let before = disk.operations();
        for record in hot {
            assert_eq!(read.get(&record.key).unwrap().as_ref(), Some(record));
        }
        assert_eq!(disk.operations(), before);
    }

    /// The filter is stored, so other bits would hide the keys of existing files.
    #[test]
    fn the_filter_of_existing_files_keeps_working() {
        let mut bloom = Bloom::new(10);
        for key in ["", "a", "user:1", "\u{e9}"] {
            bloom.insert(key);
        }
        let bits: String = bloom
            .bits
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(bits, "241009c0300a58804211810621");
    }
    /// The files were just written, so the system has them in memory.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn copies_blocks_that_the_system_has_in_memory() {
        let _in_use = SHORTCUTS_IN_USE.blocking_lock();
        let dir = tempfile::tempdir().unwrap();
        // Without memory for blocks, each read needs a copy.
        let folder = Folder::new(dir.path(), 2, CacheSizes::default());
        let mut records: Vec<Record> = (0..1000)
            .map(|i| record(format!("k{i:05}"), Some(vec![b'v'; i % 50])))
            .collect();
        records.push(record("large".into(), Some(vec![b'v'; MAX_QUICK_BLOCK])));
        let table = write_table(&folder, FileId::FIRST, &records).unwrap();

        // Some file systems, such as tmpfs, can't tell what is in memory.
        let file = std::fs::File::open(table.path()).unwrap();
        let mut byte = 0u8;
        let part = libc::iovec {
            iov_base: (&raw mut byte).cast(),
            iov_len: 1,
        };
        let fd = std::os::fd::AsRawFd::as_raw_fd(&file);
        // SAFETY: the call writes at most one byte, to `byte`.
        let read = unsafe { libc::preadv2(fd, &part, 1, 0, libc::RWF_NOWAIT) };
        let error = std::io::Error::last_os_error().raw_os_error();
        if read < 0 && error == Some(libc::EOPNOTSUPP) {
            return;
        }

        let copies = Cell::new(2);
        folder.open_files.close(FileId::FIRST);
        assert!(table.get_in_memory("k00000", &copies).is_none());
        table.get("k00000").unwrap();
        copies.set(2);
        for i in [1, 900] {
            let found = table.get_in_memory(&records[i].key, &copies);
            assert_eq!(found, Some(Some(records[i].clone())));
        }
        assert_eq!(copies.get(), 0);
        assert!(table.get_in_memory("k00001", &copies).is_none());
        copies.set(1);
        assert!(table.get_in_memory("large", &copies).is_none());

        // A damaged block is left to `get`, which reports the error.
        let mut bytes = std::fs::read(table.path()).unwrap();
        bytes[100] ^= 1;
        std::fs::write(table.path(), bytes).unwrap();
        copies.set(1);
        assert!(table.get_in_memory("k00000", &copies).is_none());
        assert!(table.get("k00000").is_err());
    }
}
