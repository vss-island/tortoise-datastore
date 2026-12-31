//! The write-ahead log, `wal.log`.
//!
//! ```text
//! log    : batch*
//! batch  : tab, header, entry*
//! header : JSON with the batch's number, length and checksum, newline
//! entry  : JSON, newline
//! ```
//!
//! A batch is written and synced as a whole before the next one starts. So after a crash or a
//! power loss only the last batch can be incomplete, and nothing in it was confirmed. Damage
//! before that means that confirmed changes are lost.
//!
//! The first batches hold the whole state at some moment. They are moved into place together,
//! so none of them is ever incomplete.
//!
//! JSON strings escape tabs, so one only ever appears at the start of a batch.
//!
//! Versions without batches drop lines that they can't read before they check the version.
//! So that they refuse this log and leave it alone, a header also passes for a bare record.

use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::ops::{Range, RangeInclusive};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};

use super::disk::{self as fs, read_exact_at, File, OpenOptions};
use super::folder::Temporary;
use super::ids::{self, zero_is_none, BranchId, FileId};
use crate::datastore::{BranchName, Record, StoredIndex};
use crate::error::DatastoreError;
use crate::Result;

/// In the first entry. Goes up when earlier versions can't read the log any more.
pub const VERSION: u32 = 3;
/// Had only values that are UTF-8 text. Versions that write it can't read the data files with
/// other ones, and have to notice that when they open the store.
const VERSION_WITH_TEXT: u32 = 2;
/// Had branches, but no batches.
const VERSION_WITHOUT_BATCHES: u32 = 1;

const BATCH_START: u8 = b'\t';
const HEADER_LEN: usize = 108;
/// Where the two numbers are in a header.
const NUMBER_AT: usize = 47;
const LEN_AT: usize = 72;

/// Large files are synced in parts of this size. A single sync at the end would hold up the
/// syncs of other files, and so all writes, for as long as it takes.
pub const SYNC_EVERY: usize = 4 * 1024 * 1024;
/// How much of the log is read at once.
const BUFFER: usize = 64 * 1024;
/// Copying this much of the log doesn't take noticeably longer than a sync.
const FEW_BYTES: u64 = 256 * 1024;
const MAX_CATCH_UPS: usize = 8;
/// New logs start with this number. A rewrite numbers the batches of the state backwards from
/// the current one, so there have to be enough below it.
const FIRST_BATCH: u64 = 1 << 32;

fn one() -> u64 {
    1
}

fn is_one(number: &u64) -> bool {
    *number == 1
}

fn header(number: u64, len: u64, crc: u32) -> String {
    format!(
        "\t{{\"key\":\"\",\"value\":null,\"timestamp\":0,\
         \"batch\":\"{number:016x}\",\"len\":\"{len:016x}\",\"crc\":\"{crc:08x}\"}}\n"
    )
}

/// One line of the log. Each line takes effect completely or, after a crash, not at all.
///
/// The log is the only place that says which data files a branch consists of. It starts
/// with the full state of the store, as `Start`, `Files`, `Recent` and `Branch` lines, and
/// continues with the changes made since.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Entry {
    Start {
        version: u32,
        next_branch: BranchId,
        next_file: FileId,
        /// How many batches the saved state has.
        #[serde(default = "one", skip_serializing_if = "is_one")]
        batches: u64,
        /// The `from` of each `Recent`, to know what to go on from if one is damaged.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        recents: Vec<Option<usize>>,
    },
    /// A list of data files, oldest first, for `Branch` lines to refer to.
    Files {
        id: usize,
        files: Vec<FileId>,
    },
    /// A set of records that are not in a data file yet. It is stored as the difference
    /// to an earlier set, because branches have most of these in common. A large one is
    /// stored in parts, each of which goes on from the one before.
    Recent {
        id: usize,
        from: Option<usize>,
        records: Vec<Record>,
        removed: Vec<String>,
    },
    Branch {
        id: BranchId,
        name: BranchName,
        parent: BranchId,
        state: SavedState,
        base: SavedState,
    },
    Create {
        id: BranchId,
        name: BranchName,
        parent: BranchId,
    },
    Write {
        branch: BranchId,
        records: Vec<Record>,
    },
    /// Adds the records to the branch's parent. They are the branch's changes so far.
    Merge {
        branch: BranchId,
        records: Vec<Record>,
    },
    /// The branch starts again from what its parent is now. The records are its own changes.
    /// Earlier versions refuse a log with this entry.
    Refresh {
        branch: BranchId,
        records: Vec<Record>,
    },
    Drop {
        branch: BranchId,
    },
    /// The branch is to be dropped at this time, in seconds since 1970, or never. Follows the
    /// `Branch` or `Create` of each branch that expires. Earlier versions refuse a log with this
    /// entry.
    Expire {
        branch: BranchId,
        at: Option<u64>,
    },
    /// All indexes that the branch now has. Follows its `Branch` too. Earlier versions refuse a log
    /// with this entry, because they would write to the branch without them.
    Indexes {
        branch: BranchId,
        indexes: Vec<StoredIndex>,
    },
    /// The branch's recent records are now in this data file. Only earlier versions write this.
    Flush {
        branch: BranchId,
        file: FileId,
    },
    /// The same, but these keys have been written again since the file was started, so their
    /// records stay. Earlier versions refuse a log with this entry.
    FlushOlder {
        branch: BranchId,
        file: FileId,
        newer: Vec<String>,
    },
    /// The recent records that these branches started with are now in this data file. All of
    /// them started with the same ones. The file follows those that the branch `after` started
    /// with, or else those that each of them started with. Earlier versions refuse a log with
    /// this entry.
    FlushBase {
        branches: Vec<BranchId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<BranchId>,
        file: FileId,
    },
    /// One data file now stands in for these neighbouring ones, in every branch.
    Replace {
        files: Vec<FileId>,
        with: FileId,
    },
    /// Only in a copy of another store, and only at the start of a batch. That batch holds this
    /// many batches of the other store, and has the number of the last. Earlier versions refuse a
    /// log with this entry.
    Joined {
        batches: u64,
    },
}

/// How a line with `Joined` starts.
const JOINED: &[u8] = b"{\"joined\":";

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct SavedState {
    pub files: usize,
    pub recent: usize,
    pub inherited: usize,
    pub written: u64,
    #[serde(with = "zero_is_none")]
    pub last_flush: Option<FileId>,
}

/// The entries of which it is faster to write a line without making them first.
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BorrowedEntry<'a> {
    FlushOlder {
        branch: BranchId,
        file: FileId,
        newer: Vec<&'a str>,
    },
}

impl Entry {
    /// The data file that this entry is the first to name.
    pub fn new_file(&self) -> Option<FileId> {
        match self {
            Entry::Flush { file, .. }
            | Entry::FlushOlder { file, .. }
            | Entry::FlushBase { file, .. } => Some(*file),
            Entry::Replace { with, .. } => Some(*with),
            _ => None,
        }
    }
}

/// The entries of a batch from another server.
pub fn parse_lines(lines: &[u8]) -> Result<Vec<Entry>> {
    let lines = lines.split_inclusive(|b| *b == b'\n');
    lines
        .map(|line| {
            serde_json::from_slice(line)
                .map_err(|e| DatastoreError::Corrupt(format!("unknown entry: {}", e)))
        })
        .collect()
}

/// Whether a saved state can start with this entry, and is of the current version.
pub fn is_known_start(entry: &Entry) -> bool {
    is_version(Some(entry), VERSION..=VERSION)
}

/// What `Wal::open` found in the file.
#[derive(Debug, Clone, Copy)]
pub struct Contents {
    /// Written by a version without branches, which logged bare records.
    pub without_branches: bool,
    /// Nothing may be appended before the log is replaced, because it is in an older format
    /// or damaged.
    pub must_replace: bool,
    /// Some of it was unreadable and has been skipped.
    pub damaged: bool,
    /// The last batch can't be read and is dropped. This is the number that the next one gets
    /// instead. Mostly nobody was told that it was saved, but that isn't certain.
    pub dropped: Option<u64>,
}

/// The write-ahead log. An entry is safe once `append` has returned `Ok`.
pub struct Wal {
    path: PathBuf,
    file: File,
    /// Length of the part of the file that is known to be complete and synced.
    synced_len: Arc<AtomicU64>,
    next_batch: u64,
    /// Set when the state of the file on disk is unknown. After a failed sync the
    /// kernel may have dropped the data, so retrying the sync proves nothing.
    failed: bool,
}

impl Wal {
    /// Opens the log at `path`, creating it if needed, and hands its entries to `replay`. The
    /// log isn't changed before that has succeeded.
    ///
    /// An incomplete last batch is dropped. Other damage is an error, unless `recover` is
    /// set. Then this keeps a copy of the log and goes on with what is readable.
    pub fn open<T>(
        path: &Path,
        recover: bool,
        replay: impl FnOnce(Contents, Entries) -> Result<T>,
    ) -> Result<(Wal, Contents, T)> {
        let (found, entries) = match read(path) {
            Err(DatastoreError::IO(e)) if e.kind() == io::ErrorKind::NotFound => (
                Found {
                    without_branches: true,
                    ..Found::default()
                },
                Entries::Parsed(Vec::new().into_iter()),
            ),
            found => found?,
        };
        if let (Some(offset), false) = (found.damaged_at, recover) {
            return Err(corrupt(
                path,
                format!(
                    "the log is damaged at byte {}, so confirmed changes are missing. Restore \
                     a backup, or set TORTOISE_RECOVER=1 to go on with what is readable",
                    offset
                ),
            ));
        }
        let damaged = found.damaged_at.is_some();
        let contents = Contents {
            without_branches: found.without_branches,
            must_replace: !found.has_batches || damaged,
            damaged,
            dropped: (found.has_batches && !damaged && found.complete_len < found.len)
                .then_some(found.next_batch),
        };
        let replayed = replay(contents, entries)?;

        if let Some(offset) = found.damaged_at {
            let copy = keep_copy(path)?;
            error!(
                "Skipped damaged parts of {}, the first at byte {}. The original is kept at {}",
                path.display(),
                offset,
                copy.display()
            );
        }

        let file = OpenOptions::new().append(true).create(true).open(path)?;
        if found.has_batches && !damaged && found.complete_len < found.len {
            if found.is_cut_off {
                info!("{} ends in an interrupted write", path.display());
            } else {
                // Most likely a power loss that saved only parts of the batch. But damage to
                // a confirmed last batch looks the same.
                let copy = keep_copy(path)?;
                warn!(
                    "The last batch in {} is unreadable, dropping it. The original is kept at {}",
                    path.display(),
                    copy.display()
                );
            }
            file.set_len(found.complete_len)?;
        }
        if found.has_batches && !damaged {
            save_again(path, found.last_batch_at..found.complete_len)?;
        }
        file.sync_all()?;
        sync_parent_dir(path)?;
        let wal = Wal::from_file(path, file, found.next_batch)?;
        Ok((wal, contents, replayed))
    }

    /// Makes a log that holds only this state, for a store that isn't open yet.
    pub fn create(
        path: &Path,
        state: impl ExactSizeIterator<Item = Result<Vec<u8>>>,
    ) -> Result<()> {
        let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
        write_batches(&mut file, FIRST_BATCH, state)?;
        file.sync_all()?;
        sync_parent_dir(path)
    }

    pub(super) fn from_file(path: &Path, file: File, next_batch: u64) -> Result<Wal> {
        let synced_len = file.metadata()?.len();
        Ok(Wal {
            path: path.to_path_buf(),
            file,
            synced_len: Arc::new(AtomicU64::new(synced_len)),
            next_batch,
            failed: false,
        })
    }

    /// Whether only opening the log again can make it usable.
    pub fn failed(&self) -> bool {
        self.failed
    }

    pub fn len(&self) -> u64 {
        self.synced_len.load(SeqCst)
    }

    #[cfg(test)]
    pub fn append(&mut self, lines: &[u8]) -> Result<()> {
        self.append_joined(1, lines)
    }

    /// Appends newline-terminated entries as one batch and syncs it to disk. After a crash
    /// either all of them are there or none. In a copy of another store, they can come from more
    /// than one of its batches.
    pub fn append_joined(&mut self, batches: u64, lines: &[u8]) -> Result<()> {
        self.check_usable()?;
        let next_batch = self.next_batch + batches;
        let batch = if batches == 1 {
            to_batch(self.next_batch, lines)
        } else {
            let mut joined = Vec::with_capacity(lines.len() + 64);
            add_line(&mut joined, &Entry::Joined { batches })?;
            joined.extend_from_slice(lines);
            to_batch(next_batch - 1, &joined)
        };
        if let Err(e) = self.file.write_all(&batch) {
            // Cut off whatever was written, so later entries start on a clean line.
            let undo = self
                .file
                .set_len(self.len())
                .and_then(|_| self.file.sync_data());
            if let Err(undo_error) = undo {
                error!("Could not undo a failed log write: {}", undo_error);
                self.failed = true;
            }
            return Err(e.into());
        }
        if let Err(e) = self.file.sync_data() {
            self.failed = true;
            return Err(e.into());
        }
        self.synced_len.fetch_add(batch.len() as u64, SeqCst);
        self.next_batch = next_batch;
        Ok(())
    }

    /// Replaces the whole log in one step. After a crash it holds either the old or the
    /// new lines.
    pub fn replace(&mut self, state: impl ExactSizeIterator<Item = Result<Vec<u8>>>) -> Result<()> {
        self.check_usable()?;
        // Opens all it needs first. Failing to once the log has been replaced, because too many
        // files are open, would stop all writes.
        let folder = open_parent_dir(&self.path)?;
        let first = self.next_batch.max(FIRST_BATCH);
        let next_batch = first + state.len() as u64;
        let (temporary, mut file) = create_temporary(&self.path)?;
        let len = write_batches(&mut file, first, state)?;
        file.sync_all()?;
        self.swap(temporary, file, folder, len)?;
        self.next_batch = next_batch;
        Ok(())
    }

    /// The number of the next batch. Goes up by one with each, also across restarts, and by more
    /// with those that are `Joined`.
    pub fn next_batch(&self) -> u64 {
        self.next_batch
    }

    /// Like `replace`, but the batch after the state gets this number, which must be at least
    /// that of the length of the state.
    pub fn replace_before(
        &mut self,
        next_batch: u64,
        state: impl ExactSizeIterator<Item = Result<Vec<u8>>>,
    ) -> Result<()> {
        self.check_usable()?;
        let folder = open_parent_dir(&self.path)?;
        let (temporary, mut file) = create_temporary(&self.path)?;
        let first = next_batch.saturating_sub(state.len() as u64);
        let len = write_batches(&mut file, first, state)?;
        file.sync_all()?;
        self.swap(temporary, file, folder, len)?;
        self.next_batch = next_batch;
        Ok(())
    }

    /// Prepares to replace the log by the current state and all that is appended from now on.
    /// `Rewrite::run` does most of the work, on any thread, and then `finish_rewrite` the rest.
    pub fn start_rewrite(&self) -> Result<Rewrite> {
        self.check_usable()?;
        let (temporary, file) = create_temporary(&self.path)?;
        Ok(Rewrite {
            old: File::open(&self.path)?,
            folder: open_parent_dir(&self.path)?,
            temporary,
            file,
            next_batch: self.next_batch,
            copied: self.len(),
            appended: self.synced_len.clone(),
            state_len: 0,
            len: 0,
        })
    }

    /// Makes the rewritten log the current one. After a crash it is either that or the old one,
    /// and they mean the same.
    pub fn finish_rewrite(&mut self, rewrite: WrittenLog) -> Result<()> {
        self.check_usable()?;
        let WrittenLog(mut rewrite) = rewrite;
        rewrite.copy_appended()?;
        rewrite.file.sync_all()?;
        self.swap(rewrite.temporary, rewrite.file, rewrite.folder, rewrite.len)
    }

    fn swap(
        &mut self,
        temporary: Temporary,
        file: File,
        folder: Option<File>,
        len: u64,
    ) -> Result<()> {
        temporary.rename(&self.path)?;
        self.file = file;
        self.synced_len = Arc::new(AtomicU64::new(len));
        if let Some(folder) = folder {
            if let Err(e) = folder.sync_all() {
                // After a power loss, the old log could be back.
                self.failed = true;
                return Err(e.into());
            }
        }
        Ok(())
    }

    fn check_usable(&self) -> Result<()> {
        if self.failed {
            return Err(DatastoreError::WriteFailed(
                "the write-ahead log failed earlier, restart the server to recover".to_string(),
            ));
        }
        Ok(())
    }
}

/// A new log on its way to replace the old one, to which more is appended meanwhile. It can't
/// do that before `run` has made it a `WrittenLog`.
pub struct Rewrite {
    old: File,
    folder: Option<File>,
    temporary: Temporary,
    file: File,
    /// The number after those of the state.
    next_batch: u64,
    /// Up to where the new log covers the old one.
    copied: u64,
    /// How much of the old log is complete and synced.
    appended: Arc<AtomicU64>,
    /// How much the state takes up.
    state_len: u64,
    len: u64,
}

/// A new log that has the whole state and most of what was appended to the old one meanwhile.
pub struct WrittenLog(Rewrite);

impl WrittenLog {
    pub fn state_len(&self) -> u64 {
        self.0.state_len
    }
}

impl Rewrite {
    /// How many batches the state can have. More would need numbers below 0.
    pub fn max_batches(&self) -> u64 {
        self.next_batch.max(1)
    }

    /// Writes the state and what is appended to the old log meanwhile. Leaves
    /// little to do for `finish_rewrite`, unless the disk can't keep up.
    pub fn run(
        mut self,
        state: impl ExactSizeIterator<Item = Result<Vec<u8>>>,
    ) -> Result<WrittenLog> {
        // So that the numbers go on without a gap.
        let first = self.next_batch.saturating_sub(state.len() as u64);
        self.state_len = write_batches(&mut self.file, first, state)?;
        self.len = self.state_len;
        for _ in 0..MAX_CATCH_UPS {
            if self.appended.load(SeqCst) - self.copied < FEW_BYTES {
                break;
            }
            self.copy_appended()?;
        }
        Ok(WrittenLog(self))
    }

    fn copy_appended(&mut self) -> Result<()> {
        let end = self.appended.load(SeqCst);
        self.old.seek(SeekFrom::Start(self.copied))?;
        while self.copied < end {
            let part = (end - self.copied).min(SYNC_EVERY as u64);
            let copied = io::copy(&mut (&self.old).take(part), &mut self.file)?;
            if copied != part {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
            self.file.sync_data()?;
            self.copied += part;
            self.len += part;
        }
        Ok(())
    }
}

/// Numbers the batches from `first` and writes them. Syncs often, because one sync of much data
/// would hold up those of the log in use. Returns how much it wrote.
fn write_batches(
    file: &mut File,
    first: u64,
    batches: impl Iterator<Item = Result<Vec<u8>>>,
) -> Result<u64> {
    let (mut len, mut unsynced) = (0, 0);
    for (number, lines) in (first..).zip(batches) {
        for part in to_batch(number, &lines?).chunks(SYNC_EVERY) {
            file.write_all(part)?;
            len += part.len() as u64;
            unsynced += part.len();
            if unsynced >= SYNC_EVERY {
                file.sync_data()?;
                unsynced = 0;
            }
        }
    }
    file.sync_data()?;
    Ok(len)
}

fn to_batch(number: u64, lines: &[u8]) -> Vec<u8> {
    let len = lines.len() as u64;
    let mut batch = header(number, len, checksum(number, len, lines)).into_bytes();
    debug_assert_eq!(batch.len(), HEADER_LEN);
    batch.extend_from_slice(lines);
    batch
}

fn checksum(number: u64, len: u64, lines: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&number.to_le_bytes());
    hasher.update(&len.to_le_bytes());
    hasher.update(lines);
    hasher.finalize()
}

/// The same batches, however long they are now, with headers that fit.
#[cfg(any(test, fuzzing))]
pub fn with_new_checksums(log: &[u8]) -> Vec<u8> {
    let mut batches = log.split(|byte| *byte == BATCH_START);
    let mut new = batches.next().unwrap_or_default().to_vec();
    for (number, batch) in (FIRST_BATCH..).zip(batches) {
        let header = batch.iter().position(|byte| *byte == b'\n');
        let lines = header.map_or(batch, |end| &batch[end + 1..]);
        new.extend(to_batch(number, lines));
    }
    new
}

/// The number of the first of the batches that this one holds.
fn first_number(number: u64, lines: &[u8]) -> Option<u64> {
    if !lines.starts_with(JOINED) {
        return Some(number);
    }
    let line = lines.split_inclusive(|b| *b == b'\n').next()?;
    match serde_json::from_slice(line) {
        Ok(Entry::Joined { batches }) => number.checked_sub(batches.checked_sub(1)?),
        _ => None,
    }
}

enum Batch {
    Complete {
        number: u64,
        lines: Vec<u8>,
    },
    /// The file ends before the batch does, as after an interrupted write.
    CutOff,
    Damaged,
}

/// Goes through a log batch by batch, because all of it could take up much more memory than
/// the state that it leads to.
pub struct Batches {
    path: PathBuf,
    file: BufReader<File>,
    /// Where the next read from `file` starts.
    position: u64,
    len: u64,
    /// Where the next batch starts.
    offset: u64,
}

impl Batches {
    fn open(path: &Path) -> Result<Batches> {
        let file = File::open(path)?;
        Ok(Batches {
            path: path.to_path_buf(),
            len: file.metadata()?.len(),
            file: BufReader::with_capacity(BUFFER, file),
            position: 0,
            offset: 0,
        })
    }

    fn go_to(&mut self, position: u64) -> Result<()> {
        if self.position != position {
            self.file.seek(SeekFrom::Start(position))?;
            self.position = position;
        }
        Ok(())
    }

    fn read(&mut self, len: u64) -> Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(len as usize);
        (&mut self.file).take(len).read_to_end(&mut bytes)?;
        self.position += bytes.len() as u64;
        if bytes.len() as u64 != len {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }
        Ok(bytes)
    }

    /// Where the first batch at or after `from` could start.
    fn find_start(&mut self, from: u64) -> Result<Option<u64>> {
        self.go_to(from)?;
        loop {
            let buffer = self.file.fill_buf()?;
            if buffer.is_empty() {
                return Ok(None);
            }
            let found = buffer.iter().position(|b| *b == BATCH_START);
            let passed = found.unwrap_or(buffer.len());
            self.file.consume(passed);
            self.position += passed as u64;
            if found.is_some() {
                return Ok(Some(self.position));
            }
        }
    }

    /// Reads the batch at `offset`, which must be before the end.
    fn read_batch(&mut self) -> Result<Batch> {
        self.go_to(self.offset)?;
        let left = self.len - self.offset;
        let start = self.read(left.min(HEADER_LEN as u64))?;
        if start[0] != BATCH_START {
            return Ok(Batch::Damaged);
        }
        if start.len() < HEADER_LEN {
            return Ok(Batch::CutOff);
        }
        let field = |at: usize| {
            let digits = std::str::from_utf8(&start[at..at + 16]).ok()?;
            u64::from_str_radix(digits, 16).ok()
        };
        let (Some(number), Some(len)) = (field(NUMBER_AT), field(LEN_AT)) else {
            return Ok(Batch::Damaged);
        };
        // Numbers go up by one, so no store ever gets there, and it couldn't go on from there.
        if number > ids::MAX {
            return Ok(Batch::Damaged);
        }
        if len > left - HEADER_LEN as u64 {
            return Ok(Batch::CutOff);
        }
        let lines = self.read(len)?;
        // Compares the whole header, so that every byte of it counts.
        if start != header(number, len, checksum(number, len, &lines)).as_bytes() {
            return Ok(Batch::Damaged);
        }
        Ok(Batch::Complete { number, lines })
    }

    /// The lines of the next readable batch, and where it starts.
    fn next_readable(&mut self) -> Result<Option<(u64, Vec<u8>)>> {
        while self.offset < self.len {
            let offset = self.offset;
            if let Batch::Complete { lines, .. } = self.read_batch()? {
                self.offset = self.position;
                return Ok(Some((offset, lines)));
            }
            self.offset = self.find_start(offset + 1)?.unwrap_or(self.len);
        }
        Ok(None)
    }

    fn entry(&self, line: &[u8], offset: u64) -> Result<Entry> {
        serde_json::from_slice(line).map_err(|e| {
            let reason = format!("unknown entry in the batch at byte {}: {}", offset, e);
            corrupt(&self.path, reason)
        })
    }

    /// Goes through the whole log to find damage. Only looks at the first entry, and returns it.
    fn examine(&mut self) -> Result<(Found, Option<Entry>)> {
        let mut found = Found {
            len: self.len,
            has_batches: true,
            ..Found::default()
        };
        let mut first = None;
        let mut state_end = 0;
        while self.offset < self.len {
            let offset = self.offset;
            let batch = self.read_batch()?;
            if let Batch::Complete { number, lines } = batch {
                // The first number can be any, because the log gets replaced.
                if offset > 0 && first_number(number, &lines) != Some(found.next_batch) {
                    found.damaged_at.get_or_insert(offset);
                }
                if first.is_none() {
                    if let Some(line) = lines.split_inclusive(|b| *b == b'\n').next() {
                        first = Some(self.entry(line, offset)?);
                    }
                }
                if let (0, Some(Entry::Start { batches, .. })) = (offset, &first) {
                    state_end = number.saturating_add(*batches);
                }
                found.next_batch = number + 1;
                found.last_batch_at = offset;
                self.offset = self.position;
                found.complete_len = self.offset;
                continue;
            }
            // Another batch was started after this one, so this one had been confirmed. The
            // first batch is also never incomplete, because it is moved into place as a whole.
            let next = self.find_start(offset + 1)?;
            if next.is_some() || offset == 0 {
                found.damaged_at.get_or_insert(offset);
            }
            let Some(next) = next else {
                self.go_to(self.len - 1)?;
                // If it ends in a whole line, the length in the header could be what is wrong.
                found.is_cut_off = matches!(batch, Batch::CutOff) && self.read(1)? != b"\n";
                break;
            };
            self.offset = next;
        }
        if found.next_batch < state_end {
            // Not an interrupted write, though it looks like one.
            found.damaged_at.get_or_insert(found.complete_len);
        }
        self.offset = 0;
        Ok((found, first))
    }
}

/// The entries of a log, without those in damaged parts of it.
pub enum Entries {
    /// From the log of an earlier version.
    Parsed(std::vec::IntoIter<Entry>),
    Batches {
        batches: Batches,
        /// The batch that is being read, where it starts, and how much of it has been read.
        lines: Vec<u8>,
        offset: u64,
        done: usize,
    },
}

impl Iterator for Entries {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        let (batches, lines, offset, done) = match self {
            Entries::Parsed(entries) => return entries.next().map(Ok),
            Entries::Batches {
                batches,
                lines,
                offset,
                done,
            } => (batches, lines, offset, done),
        };
        while *done == lines.len() {
            // Frees it before the next one is read.
            *lines = Vec::new();
            match batches.next_readable() {
                Ok(Some(next)) => (*offset, *lines) = next,
                Ok(None) => return None,
                Err(e) => return Some(Err(e)),
            }
            *done = 0;
        }
        let line = lines[*done..].split_inclusive(|b| *b == b'\n').next()?;
        *done += line.len();
        Some(batches.entry(line, *offset))
    }
}

/// What a first look at the log shows.
#[derive(Default)]
struct Found {
    len: u64,
    has_batches: bool,
    /// All entries are bare records, as the first versions wrote.
    without_branches: bool,
    /// Where the first damage is that can't come from an interrupted write.
    damaged_at: Option<u64>,
    /// Length of the part before an incomplete last batch.
    complete_len: u64,
    /// Where the last complete batch starts.
    last_batch_at: u64,
    /// The incomplete last batch is a clear case of an interrupted write.
    is_cut_off: bool,
    next_batch: u64,
}

/// Reads the formats of earlier versions, which had no checksums.
fn parse_without_batches(bytes: &[u8]) -> (Found, Vec<Entry>) {
    let mut entries = Vec::new();
    let mut bare_records = 0;
    let mut damaged_at = None;
    let mut offset = 0;
    for line in bytes.split_inclusive(|b| *b == b'\n') {
        let entry = serde_json::from_slice(line).or_else(|_| {
            let record = serde_json::from_slice(line)?;
            bare_records += 1;
            Ok::<_, serde_json::Error>(Entry::Write {
                branch: BranchId::MAIN,
                records: vec![record],
            })
        });
        match entry {
            Ok(entry) => entries.push(entry),
            Err(_) if line.ends_with(b"\n") => {
                damaged_at.get_or_insert(offset);
            }
            // An interrupted write.
            Err(_) => {}
        }
        offset += line.len() as u64;
    }
    let found = Found {
        len: offset,
        without_branches: bare_records == entries.len(),
        damaged_at,
        ..Found::default()
    };
    (found, entries)
}

fn corrupt(path: &Path, reason: String) -> DatastoreError {
    DatastoreError::Corrupt(format!("{}: {}", path.display(), reason))
}

/// Checks that the start of the log is there and of a version that this one knows, and looks
/// for damage. The entries are only read afterwards, so one of them can still be unknown.
fn read(path: &Path) -> Result<(Found, Entries)> {
    let mut batches = Batches::open(path)?;
    let (found, starts_well, entries) = if batches.find_start(0)?.is_some() {
        let (found, first) = batches.examine()?;
        let starts_well = is_version(first.as_ref(), VERSION_WITH_TEXT..=VERSION);
        let entries = Entries::Batches {
            batches,
            lines: Vec::new(),
            offset: 0,
            done: 0,
        };
        (found, starts_well, entries)
    } else {
        let (found, entries) = parse_without_batches(&fs::read(path)?);
        let only = VERSION_WITHOUT_BATCHES..=VERSION_WITHOUT_BATCHES;
        let starts_well = found.without_branches || is_version(entries.first(), only);
        (found, starts_well, Entries::Parsed(entries.into_iter()))
    };
    if !starts_well {
        return Err(corrupt(
            path,
            "the start of the log is missing or from a newer version".to_string(),
        ));
    }
    Ok((found, entries))
}

fn is_version(first: Option<&Entry>, versions: RangeInclusive<u32>) -> bool {
    matches!(first, Some(Entry::Start { version, .. }) if versions.contains(version))
}

/// The entries of an undamaged log, without changing it. An interrupted write at the end is
/// fine, because it was never confirmed.
pub fn check(path: &Path) -> Result<Entries> {
    let (found, entries) = read(path)?;
    if !found.has_batches {
        return Err(corrupt(
            path,
            "the log is empty or from an earlier version, which can't be checked".to_string(),
        ));
    }
    let unclear_end = found.complete_len < found.len && !found.is_cut_off;
    match found
        .damaged_at
        .or(unclear_end.then_some(found.complete_len))
    {
        Some(offset) => Err(corrupt(
            path,
            format!("the log is damaged at byte {}", offset),
        )),
        None => Ok(entries),
    }
}

/// Writes this part of the log once more, unchanged, and syncs it.
///
/// If the sync of the last batch failed, the system may have given up on saving it and still
/// show it to us. Another sync would then succeed without saving it, but not after this. No
/// earlier batch can be affected, because nothing is appended after a failed sync.
fn save_again(path: &Path, part: Range<u64>) -> Result<()> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let mut bytes = vec![0; (part.end - part.start) as usize];
    read_exact_at(&file, &mut bytes, part.start)?;
    file.seek(SeekFrom::Start(part.start))?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    Ok(())
}

/// Copies the log before damaged parts are dropped from it.
fn keep_copy(path: &Path) -> Result<PathBuf> {
    let copy = unused_path(path);
    fs::copy(path, &copy)?;
    File::open(&copy)?.sync_all()?;
    sync_parent_dir(&copy)?;
    Ok(copy)
}

fn unused_path(path: &Path) -> PathBuf {
    (1..)
        .map(|n| path.with_extension(format!("damaged.{}", n)))
        .find(|candidate| !candidate.exists())
        .expect("there is always an unused number")
}

pub fn add_line(lines: &mut Vec<u8>, line: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *lines, line)?;
    lines.push(b'\n');
    Ok(())
}

/// An empty file next to the log, ready to be written and renamed over it.
fn create_temporary(path: &Path) -> Result<(Temporary, File)> {
    let temporary = path.with_extension("tmp");
    let file = OpenOptions::new()
        .append(true)
        .create(true)
        .open(&temporary)?;
    file.set_len(0)?;
    Ok((Temporary::new(temporary), file))
}

/// Makes a created or renamed file survive a power loss.
pub fn sync_parent_dir(path: &Path) -> Result<()> {
    if let Some(folder) = open_parent_dir(path)? {
        folder.sync_all()?;
    }
    Ok(())
}

/// The folder that `path` is in, where the system can sync one.
fn open_parent_dir(path: &Path) -> Result<Option<File>> {
    if !cfg!(unix) {
        return Ok(None);
    }
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    Ok(Some(File::open(parent.unwrap_or(Path::new(".")))?))
}

#[cfg(test)]
mod tests {
    use super::*;

    const START: Entry = Entry::Start {
        version: VERSION,
        next_branch: BranchId::MAIN.next(),
        next_file: FileId::FIRST,
        batches: 1,
        recents: Vec::new(),
    };

    fn write(key: &str) -> Entry {
        Entry::Write {
            branch: BranchId::MAIN,
            records: vec![Record {
                key: key.to_string(),
                value: Some("v".into()),
                timestamp: u128::MAX,
            }],
        }
    }

    fn lines(entries: &[Entry]) -> Vec<u8> {
        let mut lines = Vec::new();
        for entry in entries {
            add_line(&mut lines, entry).unwrap();
        }
        lines
    }

    /// It is moved into place as a whole, so this can't be an interrupted write.
    #[test]
    fn refuses_a_log_whose_only_batch_is_damaged_or_incomplete() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let batch = to_batch(FIRST_BATCH, &lines(&[START, write("a")]));
        let changed = (1..batch.len()).map(|i| {
            let mut changed = batch.clone();
            changed[i] ^= 1;
            changed
        });
        // The first byte alone is what shows that a log has batches.
        let cut = (1..batch.len()).map(|len| batch[..len].to_vec());
        for bytes in changed.chain(cut) {
            fs::write(&path, &bytes).unwrap();
            let context = String::from_utf8_lossy(&bytes);
            assert!(Wal::open(&path, false, |_, _| Ok(())).is_err(), "{context}");
            assert!(check(&path).is_err(), "{context}");
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
    }

    #[test]
    fn a_check_tells_an_interrupted_write_from_a_damaged_last_batch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let first = to_batch(FIRST_BATCH, &lines(&[START]));
        let last = to_batch(FIRST_BATCH + 1, &lines(&[write("a")]));
        fs::write(&path, [&first[..], &last[..last.len() - 5]].concat()).unwrap();
        assert!(check(&path).is_ok());
        let mut damaged = [first, last].concat();
        *damaged.iter_mut().rev().nth(5).unwrap() ^= 1;
        fs::write(&path, &damaged).unwrap();
        assert!(check(&path).is_err());
    }

    #[test]
    fn refuses_a_batch_after_which_there_are_no_more_numbers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        for number in [u64::MAX, ids::MAX + 1] {
            fs::write(&path, to_batch(number, &lines(&[START]))).unwrap();
            assert!(Wal::open(&path, false, |_, _| Ok(())).is_err());
        }
    }

    /// A log with one batch for each list of entries, and where each batch ends.
    fn log(batches: &[&[Entry]]) -> (Vec<u8>, Vec<usize>) {
        let mut log = Vec::new();
        let mut ends = Vec::new();
        for (i, entries) in batches.iter().enumerate() {
            log.extend(to_batch(i as u64 + 7, &lines(entries)));
            ends.push(log.len());
        }
        (log, ends)
    }

    struct Opened {
        contents: Contents,
        entries: Vec<Entry>,
    }

    impl std::ops::Deref for Opened {
        type Target = Contents;

        fn deref(&self) -> &Contents {
            &self.contents
        }
    }

    fn open(path: &Path, recover: bool) -> Result<(Wal, Opened)> {
        let (wal, contents, entries) = Wal::open(path, recover, |_, entries| entries.collect())?;
        Ok((wal, Opened { contents, entries }))
    }

    struct TestLog {
        dir: tempfile::TempDir,
        path: PathBuf,
    }

    impl TestLog {
        fn new(contents: &[u8]) -> TestLog {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("wal.log");
            fs::write(&path, contents).unwrap();
            TestLog { dir, path }
        }

        fn entries(&self) -> Vec<Entry> {
            open(&self.path, false).unwrap().1.entries
        }

        fn copies(&self) -> usize {
            fs::read_dir(self.dir.path()).unwrap().count() - 1
        }
    }

    /// The types only exist in the code. A change here would make existing stores unreadable.
    #[test]
    fn borrowed_entries_have_the_lines_of_the_others() {
        let (branch, file) = (BranchId::MAIN.next(), FileId::new(5));
        for newer in [vec![], vec!["a", "\t\"é"]] {
            let entry = Entry::FlushOlder {
                branch,
                file,
                newer: newer.iter().map(|key| key.to_string()).collect(),
            };
            let borrowed = BorrowedEntry::FlushOlder {
                branch,
                file,
                newer,
            };
            let line = serde_json::to_string(&borrowed).unwrap();
            assert_eq!(line, serde_json::to_string(&entry).unwrap());
        }
    }

    #[test]
    fn numbers_and_names_are_stored_as_plain_values() {
        let state = |last_flush| SavedState {
            files: 1,
            recent: 2,
            inherited: 3,
            written: 4,
            last_flush,
        };
        let entry = Entry::Branch {
            id: BranchId::MAIN.next(),
            name: "try".parse().unwrap(),
            parent: BranchId::MAIN,
            state: state(Some(FileId::new(5))),
            base: state(None),
        };
        let line = concat!(
            r#"{"branch":{"id":1,"name":"try","parent":0,"#,
            r#""state":{"files":1,"recent":2,"inherited":3,"written":4,"last_flush":5},"#,
            r#""base":{"files":1,"recent":2,"inherited":3,"written":4,"last_flush":0}}}"#,
        );
        assert_eq!(serde_json::to_string(&entry).unwrap(), line);
        assert_eq!(serde_json::from_str::<Entry>(line).unwrap(), entry);
    }

    #[test]
    fn recovers_from_a_log_cut_at_any_byte() {
        let (full, ends) = log(&[&[START], &[write("a")], &[write("b"), write("c")]]);
        for cut in ends[0]..=full.len() {
            let test = TestLog::new(&full[..cut]);
            let (mut wal, contents) = open(&test.path, false).unwrap();
            let expected = match ends.iter().filter(|end| **end <= cut).count() {
                1 => vec![START],
                2 => vec![START, write("a")],
                _ => vec![START, write("a"), write("b"), write("c")],
            };
            assert_eq!(contents.entries, expected, "cut at {}", cut);
            assert!(!contents.damaged && !contents.must_replace);
            let at_line_end = !ends.contains(&cut) && full[cut - 1] == b'\n';
            assert_eq!(test.copies(), usize::from(at_line_end), "cut at {}", cut);

            wal.append(&lines(&[write("new")])).unwrap();
            assert_eq!(test.entries(), [&expected[..], &[write("new")]].concat());
        }
    }

    /// A power loss can save any parts of the batch that was being written.
    #[test]
    fn drops_a_last_batch_that_was_saved_in_parts() {
        let batch: Vec<_> = (0..6).map(|i| write(&i.to_string())).collect();
        let (full, ends) = log(&[&[START], &[write("a")], &batch]);
        let start = ends[1];
        let sector = (full.len() - start).div_ceil(8);
        for missing in 1..256 {
            let mut torn = full.clone();
            for (i, byte) in torn[start..].iter_mut().enumerate() {
                if missing & (1 << (i / sector)) != 0 {
                    *byte = 0;
                }
            }
            let test = TestLog::new(&torn);
            let (mut wal, contents) = open(&test.path, false).unwrap();
            assert_eq!(contents.entries, [START, write("a")], "missing {}", missing);
            wal.append(&lines(&[write("new")])).unwrap();
            assert_eq!(test.entries(), [START, write("a"), write("new")]);
        }
    }

    #[test]
    fn never_accepts_a_changed_byte() {
        let (full, ends) = log(&[&[START], &[write("a")], &[write("b")]]);
        for position in 0..full.len() {
            for change in [
                0x01,
                0x20,
                0x80,
                full[position],
                full[position] ^ BATCH_START,
                full[position] ^ b' ',
            ] {
                let mut changed = full.clone();
                changed[position] ^= change;
                if changed == full {
                    continue;
                }
                let test = TestLog::new(&changed);
                let opened = open(&test.path, false).map(|(_, contents)| contents.entries);
                if position < ends[1] {
                    assert!(opened.is_err(), "accepted a change at {}", position);
                    assert_eq!(fs::read(&test.path).unwrap(), changed);
                } else if let Ok(entries) = opened {
                    assert_eq!(entries, [START, write("a")], "changed at {}", position);
                }
            }
        }
    }

    /// Versions without batches drop lines that they can't parse, so there may be none.
    #[test]
    fn earlier_versions_find_no_damage_but_not_the_start_they_need_either() {
        let (full, _) = log(&[&[START], &[write("a")]]);
        let (found, entries) = parse_without_batches(&full);
        assert_eq!(found.damaged_at, None);
        assert!(matches!(entries[0], Entry::Write { .. }));
        assert!(!found.without_branches);
    }

    #[test]
    fn a_missing_or_repeated_batch_is_damage() {
        let (full, ends) = log(&[&[START], &[write("a")], &[write("b")]]);
        let missing = [&full[..ends[0]], &full[ends[1]..]].concat();
        let repeated = [&full[..], &full[ends[1]..]].concat();
        for bytes in [missing, repeated] {
            assert!(open(&TestLog::new(&bytes).path, false).is_err());
        }
    }

    #[test]
    fn recovering_skips_only_the_damaged_batch_and_keeps_a_copy() {
        let (mut bytes, ends) = log(&[&[START], &[write("a")], &[write("b")], &[write("c")]]);
        bytes[ends[1] - 5] ^= 1;
        let test = TestLog::new(&bytes);
        let (_, contents) = open(&test.path, true).unwrap();
        assert_eq!(contents.entries, [START, write("b"), write("c")]);
        assert!(contents.damaged && contents.must_replace);
        let copy = test.dir.path().join("wal.damaged.1");
        assert_eq!(fs::read(copy).unwrap(), bytes);
    }

    #[test]
    fn keys_and_values_cannot_look_like_a_batch() {
        let value = String::from_utf8(to_batch(8, &lines(&[write("fake")]))).unwrap();
        let entry = Entry::Write {
            branch: BranchId::MAIN,
            records: vec![Record {
                key: value.clone(),
                value: Some(value.into()),
                timestamp: 1,
            }],
        };
        let (full, _) = log(&[&[START], std::slice::from_ref(&entry)]);
        assert_eq!(full.iter().filter(|b| **b == BATCH_START).count(), 2);
        assert_eq!(TestLog::new(&full).entries(), [START, entry]);
    }

    #[test]
    fn reads_the_formats_of_earlier_versions() {
        let bare = b"{\"key\":\"a\",\"value\":null,\"timestamp\":1}\n{\"key\":\"ha";
        let (_, found) = open(&TestLog::new(bare).path, false).unwrap();
        assert!(found.without_branches && found.must_replace && !found.damaged);
        assert_eq!(found.entries.len(), 1);

        let start = Entry::Start {
            version: VERSION_WITHOUT_BATCHES,
            next_branch: BranchId::MAIN.next(),
            next_file: FileId::FIRST,
            batches: 1,
            recents: Vec::new(),
        };
        let entries = [start, write("a")];
        let (_, found) = open(&TestLog::new(&lines(&entries)).path, false).unwrap();
        assert!(!found.without_branches && found.must_replace && !found.damaged);
        assert_eq!(found.entries, entries);

        let damaged = [&lines(&entries)[..], b"\0\0\n", &lines(&[write("b")])].concat();
        assert!(open(&TestLog::new(&damaged).path, false).is_err());
        let (_, found) = open(&TestLog::new(&damaged).path, true).unwrap();
        assert!(found.damaged);
        assert_eq!(found.entries.len(), 3);
    }

    /// A newer version may have written it, and has to find it as it was.
    #[test]
    fn changes_nothing_if_an_entry_is_unknown_or_cannot_be_applied() {
        let (mut full, _) = log(&[&[START], &[write("a")]]);
        let known = full.len();
        full.extend(to_batch(9, b"{\"unknown\":{}}\n"));
        full.extend(to_batch(10, &lines(&[write("b")])));
        // Both with an interrupted write, and with damage.
        for damage in [false, true] {
            full.truncate(full.len() - 5);
            full[known - 5] ^= u8::from(damage);
            let test = TestLog::new(&full);
            assert!(open(&test.path, true).is_err());
            let refused = Err::<(), _>(corrupt(&test.path, "refused".to_string()));
            assert!(Wal::open(&test.path, true, |_, _| refused).is_err());
            assert_eq!(fs::read(&test.path).unwrap(), full);
            assert_eq!(test.copies(), 0);
        }
    }

    #[test]
    fn refuses_a_log_without_its_start_or_from_a_newer_version() {
        let newer = Entry::Start {
            version: VERSION + 1,
            next_branch: BranchId::MAIN.next(),
            next_file: FileId::FIRST,
            batches: 1,
            recents: Vec::new(),
        };
        for entries in [[write("a")], [newer]] {
            for bytes in [log(&[&entries]).0, lines(&entries)] {
                let test = TestLog::new(&bytes);
                assert!(open(&test.path, true).is_err());
                assert_eq!(fs::read(&test.path).unwrap(), bytes);
                assert_eq!(test.copies(), 0);
            }
        }
    }

    #[test]
    fn replacing_the_log_keeps_only_the_new_lines_and_later_ones() {
        let test = TestLog::new(b"");
        let (mut wal, _) = open(&test.path, false).unwrap();
        wal.append(&lines(&[START, write("a")])).unwrap();
        wal.replace([Ok(lines(&[START]))].into_iter()).unwrap();
        wal.append(&lines(&[write("b")])).unwrap();
        assert_eq!(wal.len(), fs::metadata(&test.path).unwrap().len());
        assert_eq!(test.entries(), [START, write("b")]);
    }

    /// They are moved into place together, so a missing end isn't an interrupted write.
    #[test]
    fn refuses_a_log_that_ends_within_the_saved_state() {
        let start = Entry::Start {
            version: VERSION,
            next_branch: BranchId::MAIN.next(),
            next_file: FileId::FIRST,
            batches: 3,
            recents: Vec::new(),
        };
        let entries: [&[Entry]; 4] = [&[start], &[write("a")], &[write("b")], &[write("c")]];
        let (bytes, ends) = log(&entries);
        for len in 1..bytes.len() {
            let test = TestLog::new(&bytes[..len]);
            let opened = open(&test.path, false);
            assert_eq!(opened.is_ok(), len >= ends[2], "cut at {}", len);
        }
        let test = TestLog::new(&bytes[..ends[1]]);
        let (_, found) = open(&test.path, true).unwrap();
        assert!(found.damaged && found.must_replace);
        assert_eq!(found.entries.len(), 2);
    }

    #[test]
    fn batches_of_another_store_can_share_one() {
        let test = TestLog::new(b"");
        let (mut wal, _) = open(&test.path, false).unwrap();
        wal.append(&lines(&[START])).unwrap();
        let start = fs::read(&test.path).unwrap();
        let first = wal.next_batch();
        wal.append_joined(3, &lines(&[write("a"), write("b")]))
            .unwrap();
        assert_eq!(wal.next_batch(), first + 3);
        wal.append_joined(1, &lines(&[write("c")])).unwrap();
        drop(wal);

        let whole = fs::read(&test.path).unwrap();
        let (wal, found) = open(&test.path, false).unwrap();
        assert_eq!(wal.next_batch(), first + 4);
        let joined = Entry::Joined { batches: 3 };
        let all = [START, joined, write("a"), write("b"), write("c")];
        assert_eq!(found.entries, all);

        // It counts from before all of them if it is cut off.
        let test = TestLog::new(&whole[..start.len() + HEADER_LEN + 5]);
        let (wal, found) = open(&test.path, false).unwrap();
        assert_eq!((wal.next_batch(), found.entries), (first, vec![START]));

        // Missing ones are still noticed, whichever number is wrong.
        for (number, batches) in [(3, 3), (1, 3), (2, 2), (2, 0), (2, u64::MAX)] {
            let joined = lines(&[Entry::Joined { batches }, write("a")]);
            let log = [&start[..], &to_batch(first + number, &joined)].concat();
            let test = TestLog::new(&log);
            assert!(open(&test.path, false).is_err(), "{number} {batches}");
        }
    }

    #[test]
    fn a_rewritten_log_has_the_state_and_all_that_was_appended_meanwhile() {
        let test = TestLog::new(b"");
        let (mut wal, _) = open(&test.path, false).unwrap();
        wal.append(&lines(&[START, write("a")])).unwrap();
        wal.append(&lines(&[write("b")])).unwrap();
        let rewrite = wal.start_rewrite().unwrap();
        wal.append(&lines(&[write("c")])).unwrap();
        let rewritten = rewrite
            .run([Ok(lines(&[START, write("a and b")]))].into_iter())
            .unwrap();
        wal.append(&lines(&[write("d")])).unwrap();
        // Until the end, the old log is the one that counts.
        let old = [START, write("a"), write("b"), write("c"), write("d")];
        assert_eq!(test.entries(), old);

        wal.finish_rewrite(rewritten).unwrap();
        wal.append(&lines(&[write("e")])).unwrap();
        assert_eq!(wal.len(), fs::metadata(&test.path).unwrap().len());
        let new = [START, write("a and b"), write("c"), write("d"), write("e")];
        assert_eq!(test.entries(), new);

        // One that is given up leaves nothing behind.
        let temporary = test.path.with_extension("tmp");
        let rewrite = wal.start_rewrite().unwrap();
        assert!(temporary.exists());
        drop(rewrite);
        assert!(!temporary.exists());
        assert_eq!(test.entries(), new);
    }

    #[test]
    fn a_failed_write_is_reported_and_blocks_later_ones() {
        let test = TestLog::new(b"");
        // Writing through a read-only handle fails, and so does undoing it.
        let mut wal = Wal::from_file(&test.path, File::open(&test.path).unwrap(), 0).unwrap();
        assert!(matches!(wal.append(b"x\n"), Err(DatastoreError::IO(_))));
        assert!(matches!(
            wal.append(b"x\n"),
            Err(DatastoreError::WriteFailed(_))
        ));
    }
}
