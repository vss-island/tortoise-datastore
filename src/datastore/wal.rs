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

use std::io::{self, Read as _, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};

use super::disk::{self as fs, read_exact_at, File, OpenOptions};
use super::folder::Temporary;
use super::ids::{zero_is_none, BranchId, FileId};
use crate::datastore::{BranchName, Record};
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
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct SavedState {
    pub files: usize,
    pub recent: usize,
    pub inherited: usize,
    pub written: u64,
    #[serde(with = "zero_is_none")]
    pub last_flush: Option<FileId>,
}

/// What `Wal::open` found in the file.
#[derive(Debug, Default)]
pub struct Contents {
    pub entries: Vec<Entry>,
    /// Written by a version without branches, which logged bare records.
    pub without_branches: bool,
    /// Nothing may be appended before the log is replaced, because it is in an older format
    /// or damaged.
    pub must_replace: bool,
    /// Some of it was unreadable and has been skipped.
    pub damaged: bool,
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
    /// Opens the log at `path`, creating it if needed, and returns its entries.
    ///
    /// An incomplete last batch is dropped. Other damage is an error, unless `recover` is
    /// set. Then this keeps a copy of the log and returns what is readable.
    pub fn open(path: &Path, recover: bool) -> Result<(Wal, Contents)> {
        let Read {
            len,
            has_batches,
            without_branches,
            parsed,
        } = match read(path) {
            Err(DatastoreError::IO(e)) if e.kind() == io::ErrorKind::NotFound => Read {
                len: 0,
                has_batches: false,
                without_branches: true,
                parsed: Parsed::default(),
            },
            found => found?,
        };
        if let Some(offset) = parsed.damaged_at {
            if !recover {
                return Err(corrupt(
                    path,
                    format!(
                        "the log is damaged at byte {}, so confirmed changes are missing. Restore \
                     a backup, or set TORTOISE_RECOVER=1 to go on with what is readable",
                        offset
                    ),
                ));
            }
            let copy = keep_copy(path)?;
            error!(
                "Skipped damaged parts of {}, the first at byte {}. The original is kept at {}",
                path.display(),
                offset,
                copy.display()
            );
        }

        let file = OpenOptions::new().append(true).create(true).open(path)?;
        let damaged = parsed.damaged_at.is_some();
        if has_batches && !damaged && parsed.complete_len < len {
            if parsed.is_cut_off {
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
            file.set_len(parsed.complete_len as u64)?;
        }
        if has_batches && !damaged {
            save_again(path, parsed.last_batch_at..parsed.complete_len)?;
        }
        file.sync_all()?;
        sync_parent_dir(path)?;
        let contents = Contents {
            entries: parsed.entries,
            without_branches,
            must_replace: !has_batches || damaged,
            damaged,
        };
        Ok((Wal::from_file(path, file, parsed.next_batch)?, contents))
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

    /// Appends newline-terminated entries as one batch and syncs it to disk. After a crash
    /// either all of them are there or none.
    pub fn append(&mut self, lines: &[u8]) -> Result<()> {
        self.check_usable()?;
        let batch = to_batch(self.next_batch, lines);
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
        self.next_batch += 1;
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

enum Batch<'a> {
    Complete {
        number: u64,
        lines: &'a [u8],
    },
    /// The bytes end before the batch does, as after an interrupted write.
    CutOff,
    Damaged,
}

/// Reads the batch at the start of `bytes`.
fn read_batch(bytes: &[u8]) -> Batch<'_> {
    if bytes[0] != BATCH_START {
        return Batch::Damaged;
    }
    let Some((start, rest)) = bytes.split_at_checked(HEADER_LEN) else {
        return Batch::CutOff;
    };
    let field = |at: usize| {
        let digits = std::str::from_utf8(&start[at..at + 16]).ok()?;
        u64::from_str_radix(digits, 16).ok()
    };
    let (Some(number), Some(len)) = (field(NUMBER_AT), field(LEN_AT)) else {
        return Batch::Damaged;
    };
    let Some(lines) = usize::try_from(len).ok().and_then(|len| rest.get(..len)) else {
        return Batch::CutOff;
    };
    // Compares the whole header, so that every byte of it counts.
    if start != header(number, len, checksum(number, len, lines)).as_bytes() {
        return Batch::Damaged;
    }
    Batch::Complete { number, lines }
}

#[derive(Default)]
struct Parsed {
    entries: Vec<Entry>,
    /// How many of the entries were bare records, as the first versions wrote.
    bare_records: usize,
    /// Where the first damage is that can't come from an interrupted write.
    damaged_at: Option<usize>,
    /// Length of the part before an incomplete last batch.
    complete_len: usize,
    /// Where the last complete batch starts.
    last_batch_at: usize,
    /// The incomplete last batch is a clear case of an interrupted write.
    is_cut_off: bool,
    next_batch: u64,
}

fn parse_batches(bytes: &[u8]) -> std::result::Result<Parsed, String> {
    let mut parsed = Parsed::default();
    let mut offset = 0;
    let mut state_end = 0;
    while offset < bytes.len() {
        let rest = &bytes[offset..];
        let batch = read_batch(rest);
        if let Batch::Complete { number, lines } = batch {
            // The first number can be any, because the log gets replaced.
            if offset > 0 && number != parsed.next_batch {
                parsed.damaged_at.get_or_insert(offset);
            }
            for line in lines.split_inclusive(|b| *b == b'\n') {
                let entry = serde_json::from_slice(line)
                    .map_err(|e| format!("unknown entry in the batch at byte {}: {}", offset, e))?;
                parsed.entries.push(entry);
            }
            if offset == 0 {
                if let Some(Entry::Start { batches, .. }) = parsed.entries.first() {
                    state_end = number.saturating_add(*batches);
                }
            }
            parsed.next_batch = number.saturating_add(1);
            parsed.last_batch_at = offset;
            offset += HEADER_LEN + lines.len();
            parsed.complete_len = offset;
            continue;
        }
        // Another batch was started after this one, so this one had been confirmed. The first
        // batch is also never incomplete, because it is moved into place as a whole.
        let next = rest[1..].iter().position(|b| *b == BATCH_START);
        if next.is_some() || offset == 0 {
            parsed.damaged_at.get_or_insert(offset);
        }
        match next {
            Some(next) => offset += 1 + next,
            None => {
                // If it ends in a whole line, the length in the header could be what is wrong.
                parsed.is_cut_off = matches!(batch, Batch::CutOff) && !rest.ends_with(b"\n");
                break;
            }
        }
    }
    if parsed.next_batch < state_end {
        // Not an interrupted write, though it looks like one.
        parsed.damaged_at.get_or_insert(parsed.complete_len);
    }
    Ok(parsed)
}

/// Reads the formats of earlier versions, which had no checksums.
fn parse_without_batches(bytes: &[u8]) -> Parsed {
    let mut parsed = Parsed::default();
    let mut offset = 0;
    for line in bytes.split_inclusive(|b| *b == b'\n') {
        let entry = serde_json::from_slice(line).or_else(|_| {
            let record = serde_json::from_slice(line)?;
            parsed.bare_records += 1;
            Ok::<_, serde_json::Error>(Entry::Write {
                branch: BranchId::MAIN,
                records: vec![record],
            })
        });
        match entry {
            Ok(entry) => parsed.entries.push(entry),
            Err(_) if line.ends_with(b"\n") => {
                parsed.damaged_at.get_or_insert(offset);
            }
            // An interrupted write.
            Err(_) => {}
        }
        offset += line.len();
    }
    parsed
}

fn corrupt(path: &Path, reason: String) -> DatastoreError {
    DatastoreError::Corrupt(format!("{}: {}", path.display(), reason))
}

struct Read {
    len: usize,
    has_batches: bool,
    without_branches: bool,
    parsed: Parsed,
}

/// Reads the log and checks that its start is there and of a version that this one knows.
fn read(path: &Path) -> Result<Read> {
    let bytes = fs::read(path)?;
    let has_batches = bytes.contains(&BATCH_START);
    let parsed = if has_batches {
        parse_batches(&bytes).map_err(|reason| corrupt(path, reason))?
    } else {
        parse_without_batches(&bytes)
    };
    let without_branches = parsed.bare_records == parsed.entries.len();
    let versions = if has_batches {
        VERSION_WITH_TEXT..=VERSION
    } else {
        VERSION_WITHOUT_BATCHES..=VERSION_WITHOUT_BATCHES
    };
    let starts_well = match parsed.entries.first() {
        Some(Entry::Start { version, .. }) => versions.contains(version),
        _ => without_branches && !has_batches,
    };
    if !starts_well {
        return Err(corrupt(
            path,
            "the start of the log is missing or from a newer version".to_string(),
        ));
    }
    Ok(Read {
        len: bytes.len(),
        has_batches,
        without_branches,
        parsed,
    })
}

/// The entries of an undamaged log, without changing it. An interrupted write at the end is
/// fine, because it was never confirmed.
pub fn check(path: &Path) -> Result<Vec<Entry>> {
    let found = read(path)?;
    if !found.has_batches {
        return Err(corrupt(
            path,
            "the log is empty or from an earlier version, which can't be checked".to_string(),
        ));
    }
    let parsed = &found.parsed;
    let unclear_end = parsed.complete_len < found.len && !parsed.is_cut_off;
    match parsed
        .damaged_at
        .or(unclear_end.then_some(parsed.complete_len))
    {
        Some(offset) => Err(corrupt(
            path,
            format!("the log is damaged at byte {}", offset),
        )),
        None => Ok(found.parsed.entries),
    }
}

/// Writes this part of the log once more, unchanged, and syncs it.
///
/// If the sync of the last batch failed, the system may have given up on saving it and still
/// show it to us. Another sync would then succeed without saving it, but not after this. No
/// earlier batch can be affected, because nothing is appended after a failed sync.
fn save_again(path: &Path, part: Range<usize>) -> Result<()> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let mut bytes = vec![0; part.len()];
    read_exact_at(&file, &mut bytes, part.start as u64)?;
    file.seek(SeekFrom::Start(part.start as u64))?;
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
            Wal::open(&self.path, false).unwrap().1.entries
        }

        fn copies(&self) -> usize {
            fs::read_dir(self.dir.path()).unwrap().count() - 1
        }
    }

    /// The types only exist in the code. A change here would make existing stores unreadable.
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
            let (mut wal, contents) = Wal::open(&test.path, false).unwrap();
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
            let (mut wal, contents) = Wal::open(&test.path, false).unwrap();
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
                let opened = Wal::open(&test.path, false).map(|(_, contents)| contents.entries);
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
        let parsed = parse_without_batches(&full);
        assert_eq!(parsed.damaged_at, None);
        assert!(matches!(parsed.entries[0], Entry::Write { .. }));
        assert_ne!(parsed.bare_records, parsed.entries.len());
    }

    #[test]
    fn a_missing_or_repeated_batch_is_damage() {
        let (full, ends) = log(&[&[START], &[write("a")], &[write("b")]]);
        let missing = [&full[..ends[0]], &full[ends[1]..]].concat();
        let repeated = [&full[..], &full[ends[1]..]].concat();
        for bytes in [missing, repeated] {
            assert!(Wal::open(&TestLog::new(&bytes).path, false).is_err());
        }
    }

    #[test]
    fn recovering_skips_only_the_damaged_batch_and_keeps_a_copy() {
        let (mut bytes, ends) = log(&[&[START], &[write("a")], &[write("b")], &[write("c")]]);
        bytes[ends[1] - 5] ^= 1;
        let test = TestLog::new(&bytes);
        let (_, contents) = Wal::open(&test.path, true).unwrap();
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
        let (_, found) = Wal::open(&TestLog::new(bare).path, false).unwrap();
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
        let (_, found) = Wal::open(&TestLog::new(&lines(&entries)).path, false).unwrap();
        assert!(!found.without_branches && found.must_replace && !found.damaged);
        assert_eq!(found.entries, entries);

        let damaged = [&lines(&entries)[..], b"\0\0\n", &lines(&[write("b")])].concat();
        assert!(Wal::open(&TestLog::new(&damaged).path, false).is_err());
        let (_, found) = Wal::open(&TestLog::new(&damaged).path, true).unwrap();
        assert!(found.damaged);
        assert_eq!(found.entries.len(), 3);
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
                assert!(Wal::open(&test.path, true).is_err());
                assert_eq!(fs::read(&test.path).unwrap(), bytes);
                assert_eq!(test.copies(), 0);
            }
        }
    }

    #[test]
    fn replacing_the_log_keeps_only_the_new_lines_and_later_ones() {
        let test = TestLog::new(b"");
        let (mut wal, _) = Wal::open(&test.path, false).unwrap();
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
            let opened = Wal::open(&test.path, false);
            assert_eq!(opened.is_ok(), len >= ends[2], "cut at {}", len);
        }
        let test = TestLog::new(&bytes[..ends[1]]);
        let (_, found) = Wal::open(&test.path, true).unwrap();
        assert!(found.damaged && found.must_replace);
        assert_eq!(found.entries.len(), 2);
    }

    #[test]
    fn a_rewritten_log_has_the_state_and_all_that_was_appended_meanwhile() {
        let test = TestLog::new(b"");
        let (mut wal, _) = Wal::open(&test.path, false).unwrap();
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
