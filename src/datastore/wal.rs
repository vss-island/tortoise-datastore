use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use tracing::{error, warn};

use crate::datastore::Record;
use crate::error::DatastoreError;
use crate::Result;

/// The branch that every store starts with.
pub const MAIN: u64 = 0;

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
        next_branch: u64,
        next_file: u64,
    },
    /// A list of data files, oldest first, for `Branch` lines to refer to.
    Files {
        id: usize,
        files: Vec<u64>,
    },
    /// A set of records that are not in a data file yet. It is stored as the difference
    /// to an earlier set, because branches have most of these in common.
    Recent {
        id: usize,
        from: Option<usize>,
        records: Vec<Record>,
        removed: Vec<String>,
    },
    Branch {
        id: u64,
        name: String,
        parent: u64,
        state: SavedState,
        base: SavedState,
    },
    Create {
        id: u64,
        name: String,
        parent: u64,
    },
    Write {
        branch: u64,
        records: Vec<Record>,
    },
    /// Adds the records to the branch's parent. They are the branch's changes so far.
    Merge {
        branch: u64,
        records: Vec<Record>,
    },
    Drop {
        branch: u64,
    },
    /// The branch's recent records are now in this data file.
    Flush {
        branch: u64,
        file: u64,
    },
    /// One data file now stands in for these neighbouring ones, in every branch.
    Replace {
        files: Vec<u64>,
        with: u64,
    },
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct SavedState {
    pub files: usize,
    pub recent: usize,
    pub inherited: usize,
    pub written: u64,
    pub last_flush: u64,
}

/// What `Wal::open` found in the file.
pub struct Contents {
    pub entries: Vec<Entry>,
    /// Written by a version without branches, which logged bare records.
    pub without_branches: bool,
    /// Some lines were unreadable and have been skipped.
    pub damaged: bool,
}

/// The write-ahead log. An entry is safe once `append` has returned `Ok`.
pub struct Wal {
    path: PathBuf,
    file: File,
    /// Length of the part of the file that is known to be complete and synced.
    synced_len: u64,
    /// Set when the state of the file on disk is unknown. After a failed sync the
    /// kernel may have dropped the data, so retrying the sync proves nothing.
    failed: bool,
}

impl Wal {
    /// Opens the log at `path`, creating it if needed, and returns its entries.
    ///
    /// A crash can leave a half-written entry behind. Such an entry was never
    /// confirmed, so it is dropped and every readable entry is kept.
    pub fn open(path: &Path) -> Result<(Wal, Contents)> {
        let contents = match fs::read(path) {
            Ok(contents) => contents,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e.into()),
        };
        let Parsed {
            entries,
            readable,
            bare_records,
            damage,
        } = parse(&contents);
        if damage.any() {
            repair(path, &readable, &damage)?;
        }
        let without_branches = bare_records == entries.len();
        if !without_branches && !matches!(entries[0], Entry::Start { version: 1, .. }) {
            return Err(DatastoreError::Corrupt(format!(
                "{}: the start of the log is missing or from a newer version",
                path.display()
            )));
        }

        let file = OpenOptions::new().append(true).create(true).open(path)?;
        file.sync_all()?;
        sync_parent_dir(path)?;
        let contents = Contents {
            entries,
            without_branches,
            damaged: damage.bad_lines > 0,
        };
        Ok((Wal::from_file(path, file)?, contents))
    }

    pub(super) fn from_file(path: &Path, file: File) -> Result<Wal> {
        let synced_len = file.metadata()?.len();
        Ok(Wal {
            path: path.to_path_buf(),
            file,
            synced_len,
            failed: false,
        })
    }

    /// Whether only opening the log again can make it usable.
    pub fn failed(&self) -> bool {
        self.failed
    }

    pub fn len(&self) -> u64 {
        self.synced_len
    }

    /// Appends newline-terminated entries and syncs them to disk.
    pub fn append(&mut self, lines: &[u8]) -> Result<()> {
        self.check_usable()?;
        if let Err(e) = self.file.write_all(lines) {
            // Cut off whatever was written, so later entries start on a clean line.
            let undo = self
                .file
                .set_len(self.synced_len)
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
        self.synced_len += lines.len() as u64;
        Ok(())
    }

    /// Replaces the whole log in one step. After a crash it holds either the old or the
    /// new lines.
    pub fn replace(&mut self, lines: &[u8]) -> Result<()> {
        self.check_usable()?;
        let temporary = write_temporary(&self.path, lines)?;
        fs::rename(&temporary, &self.path)?;
        // From here on the open file is no longer the log, so nothing may be appended to it.
        self.failed = true;
        sync_parent_dir(&self.path)?;
        self.file = OpenOptions::new().append(true).open(&self.path)?;
        self.synced_len = lines.len() as u64;
        self.failed = false;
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

#[derive(Default)]
struct Damage {
    /// The file does not end in a newline, as after an interrupted write.
    unterminated: bool,
    /// Complete lines that are not valid entries.
    bad_lines: usize,
}

impl Damage {
    fn any(&self) -> bool {
        self.unterminated || self.bad_lines > 0
    }
}

#[derive(Default)]
struct Parsed {
    entries: Vec<Entry>,
    /// The lines that `entries` came from.
    readable: Vec<u8>,
    /// How many of the entries were bare records, as earlier versions wrote.
    bare_records: usize,
    damage: Damage,
}

fn parse(contents: &[u8]) -> Parsed {
    let mut parsed = Parsed::default();
    for line in contents.split_inclusive(|b| *b == b'\n') {
        let terminated = line.ends_with(b"\n");
        parsed.damage.unterminated |= !terminated;
        let entry = serde_json::from_slice(line).or_else(|_| {
            let record = serde_json::from_slice(line)?;
            parsed.bare_records += 1;
            Ok::<_, serde_json::Error>(Entry::Write {
                branch: MAIN,
                records: vec![record],
            })
        });
        match entry {
            Ok(entry) => {
                parsed.entries.push(entry);
                parsed.readable.extend_from_slice(line);
                if !terminated {
                    parsed.readable.push(b'\n');
                }
            }
            Err(_) if terminated => parsed.damage.bad_lines += 1,
            Err(_) => {}
        }
    }
    parsed
}

/// Replaces the log with one that holds only the readable lines.
fn repair(path: &Path, readable: &[u8], damage: &Damage) -> Result<()> {
    if damage.bad_lines > 0 {
        // More than an interrupted last write, so keep the original for inspection.
        let copy = unused_path(path);
        fs::copy(path, &copy)?;
        File::open(&copy)?.sync_all()?;
        error!(
            "Skipped {} unreadable lines in {}, the original is kept at {}",
            damage.bad_lines,
            path.display(),
            copy.display()
        );
    } else {
        warn!(
            "{} ends in an interrupted write, repairing it",
            path.display()
        );
    }
    let temporary = write_temporary(path, readable)?;
    fs::rename(&temporary, path)?;
    sync_parent_dir(path)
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

/// Writes and syncs a file next to `path`, ready to be renamed over it.
fn write_temporary(path: &Path, contents: &[u8]) -> Result<PathBuf> {
    let temporary = path.with_extension("tmp");
    let mut file = File::create(&temporary)?;
    file.write_all(contents)?;
    file.sync_all()?;
    Ok(temporary)
}

/// Makes a created or renamed file survive a power loss.
pub fn sync_parent_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const START: Entry = Entry::Start {
        version: 1,
        next_branch: 1,
        next_file: 1,
    };

    fn write(key: &str) -> Entry {
        Entry::Write {
            branch: MAIN,
            records: vec![Record {
                key: key.to_string(),
                value: Some("v".to_string()),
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

    #[test]
    fn recovers_from_a_log_cut_at_any_byte() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let start = lines(&[START]).len();
        let full = lines(&[START, write("a"), write("b"), write("c")]);
        let line = (full.len() - start) / 3;

        for cut in start..=full.len() {
            fs::write(&path, &full[..cut]).unwrap();
            let (mut wal, contents) = Wal::open(&path).unwrap();
            let found = contents.entries.len();
            assert!(found > (cut - start) / line, "lost a full entry at {}", cut);
            assert!(!contents.damaged);

            // New entries must not be glued onto the leftover of the old one.
            wal.append(&lines(&[write("new")])).unwrap();
            let (_, after) = Wal::open(&path).unwrap();
            assert_eq!(after.entries.len(), found + 1, "cut at {}", cut);
            assert_eq!(after.entries.last(), Some(&write("new")));
        }
    }

    #[test]
    fn keeps_readable_entries_around_a_damaged_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let mut contents = lines(&[START, write("a")]);
        contents.extend_from_slice(b"\0\0\xff\0\n");
        contents.extend(lines(&[write("b")]));
        fs::write(&path, &contents).unwrap();

        let (_, found) = Wal::open(&path).unwrap();
        assert_eq!(found.entries, [START, write("a"), write("b")]);
        assert!(found.damaged);
        assert_eq!(
            fs::read(dir.path().join("wal.damaged.1")).unwrap(),
            contents
        );
    }

    #[test]
    fn reads_bare_records_and_refuses_a_log_without_its_start() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        fs::write(&path, "{\"key\":\"a\",\"value\":null,\"timestamp\":1}\n").unwrap();
        let (_, found) = Wal::open(&path).unwrap();
        assert!(found.without_branches);
        assert_eq!(found.entries.len(), 1);

        fs::write(&path, lines(&[write("a")])).unwrap();
        assert!(Wal::open(&path).is_err());
    }

    #[test]
    fn replacing_the_log_keeps_only_the_new_lines_and_later_ones() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let (mut wal, _) = Wal::open(&path).unwrap();
        wal.append(&lines(&[START, write("a")])).unwrap();
        wal.replace(&lines(&[START])).unwrap();
        wal.append(&lines(&[write("b")])).unwrap();
        assert_eq!(wal.len(), fs::metadata(&path).unwrap().len());
        let (_, found) = Wal::open(&path).unwrap();
        assert_eq!(found.entries, [START, write("b")]);
    }

    #[test]
    fn a_failed_write_is_reported_and_blocks_later_ones() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        fs::write(&path, "").unwrap();
        // Writing through a read-only handle fails, and so does undoing it.
        let mut wal = Wal::from_file(&path, File::open(&path).unwrap()).unwrap();
        assert!(matches!(wal.append(b"x\n"), Err(DatastoreError::IO(_))));
        assert!(matches!(
            wal.append(b"x\n"),
            Err(DatastoreError::WriteFailed(_))
        ));
    }
}
