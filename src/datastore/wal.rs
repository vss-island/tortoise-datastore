use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use tracing::{error, warn};

use crate::datastore::Record;
use crate::error::DatastoreError;
use crate::Result;

/// The write-ahead log. A record is safe once `append` has returned `Ok`.
pub struct Wal {
    file: File,
    /// Length of the part of the file that is known to be complete and synced.
    synced_len: u64,
    /// Set when the state of the file on disk is unknown. After a failed sync the
    /// kernel may have dropped the data, so retrying the sync proves nothing.
    failed: bool,
}

impl Wal {
    /// Opens the log at `path`, creating it if needed, and returns its records.
    ///
    /// A crash can leave a half-written record behind. Such a record was never
    /// confirmed, so it is dropped and every readable record is kept.
    pub fn open(path: &Path) -> Result<(Wal, Vec<Record>)> {
        let contents = match fs::read(path) {
            Ok(contents) => contents,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e.into()),
        };
        let (records, damage) = parse(&contents);
        if damage.any() {
            repair(path, &records, &damage)?;
        }

        let file = OpenOptions::new().append(true).create(true).open(path)?;
        file.sync_all()?;
        sync_parent_dir(path)?;
        Ok((Wal::from_file(file)?, records))
    }

    pub(super) fn from_file(file: File) -> Result<Wal> {
        let synced_len = file.metadata()?.len();
        Ok(Wal {
            file,
            synced_len,
            failed: false,
        })
    }

    pub fn len(&self) -> u64 {
        self.synced_len
    }

    /// Appends newline-terminated records and syncs them to disk.
    pub fn append(&mut self, lines: &[u8]) -> Result<()> {
        self.check_usable()?;
        if let Err(e) = self.file.write_all(lines) {
            // Cut off whatever was written, so later records start on a clean line.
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

    /// Empties the log. Only call this once its records are safe elsewhere.
    pub fn clear(&mut self) -> Result<()> {
        self.check_usable()?;
        let result = self.file.set_len(0).and_then(|_| self.file.sync_data());
        if let Err(e) = result {
            self.failed = true;
            return Err(e.into());
        }
        self.synced_len = 0;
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
    /// Complete lines that are not valid records.
    bad_lines: usize,
}

impl Damage {
    fn any(&self) -> bool {
        self.unterminated || self.bad_lines > 0
    }
}

fn parse(contents: &[u8]) -> (Vec<Record>, Damage) {
    let mut records = Vec::new();
    let mut damage = Damage::default();
    for line in contents.split_inclusive(|b| *b == b'\n') {
        let terminated = line.ends_with(b"\n");
        damage.unterminated |= !terminated;
        match serde_json::from_slice(line) {
            Ok(record) => records.push(record),
            Err(_) if terminated => damage.bad_lines += 1,
            Err(_) => {}
        }
    }
    (records, damage)
}

/// Replaces the log with one that holds only `records`.
fn repair(path: &Path, records: &[Record], damage: &Damage) -> Result<()> {
    if damage.bad_lines > 0 {
        // More than an interrupted last write, so keep the original for inspection.
        let copy = unused_path(path);
        fs::copy(path, &copy)?;
        File::open(&copy)?.sync_all()?;
        error!(
            "Skipped {} unreadable records in {}, the original is kept at {}",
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
    write_file_atomically(path, &to_lines(records)?)
}

fn unused_path(path: &Path) -> PathBuf {
    (1..)
        .map(|n| path.with_extension(format!("damaged.{}", n)))
        .find(|candidate| !candidate.exists())
        .expect("there is always an unused number")
}

pub fn to_lines<'a>(records: impl IntoIterator<Item = &'a Record>) -> Result<Vec<u8>> {
    let mut lines = Vec::new();
    for record in records {
        serde_json::to_writer(&mut lines, record)?;
        lines.push(b'\n');
    }
    Ok(lines)
}

/// Writes a file so that after a crash `path` holds either its old or its new
/// contents, never part of them.
pub fn write_file_atomically(path: &Path, contents: &[u8]) -> Result<()> {
    let temporary = path.with_extension("tmp");
    let mut file = File::create(&temporary)?;
    file.write_all(contents)?;
    file.sync_all()?;
    fs::rename(&temporary, path)?;
    sync_parent_dir(path)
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

    fn record(key: &str) -> Record {
        Record {
            key: key.to_string(),
            value: Some("v".to_string()),
            timestamp: 1,
        }
    }

    fn keys(records: &[Record]) -> Vec<&str> {
        records.iter().map(|r| r.key.as_str()).collect()
    }

    #[test]
    fn recovers_from_a_log_cut_at_any_byte() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let full = to_lines(&[record("a"), record("b"), record("c")]).unwrap();
        let line = full.len() / 3;

        for cut in 0..=full.len() {
            fs::write(&path, &full[..cut]).unwrap();
            let (mut wal, records) = Wal::open(&path).unwrap();
            assert!(records.len() >= cut / line, "lost a full record at {}", cut);

            // New records must not be glued onto the leftover of the old one.
            wal.append(&to_lines(&[record("new")]).unwrap()).unwrap();
            let (_, after) = Wal::open(&path).unwrap();
            assert_eq!(after.len(), records.len() + 1, "cut at {}", cut);
            assert_eq!(after.last().unwrap().key, "new");
        }
    }

    #[test]
    fn keeps_readable_records_around_a_damaged_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let mut contents = to_lines(&[record("a")]).unwrap();
        contents.extend_from_slice(b"\0\0\xff\0\n");
        contents.extend(to_lines(&[record("b")]).unwrap());
        fs::write(&path, &contents).unwrap();

        let (_, records) = Wal::open(&path).unwrap();
        assert_eq!(keys(&records), ["a", "b"]);
        assert_eq!(
            fs::read(dir.path().join("wal.damaged.1")).unwrap(),
            contents
        );
    }

    #[test]
    fn a_failed_write_is_reported_and_blocks_later_ones() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        fs::write(&path, "").unwrap();
        // Writing through a read-only handle fails, and so does undoing it.
        let mut wal = Wal::from_file(File::open(&path).unwrap()).unwrap();
        assert!(matches!(wal.append(b"x\n"), Err(DatastoreError::IO(_))));
        assert!(matches!(
            wal.append(b"x\n"),
            Err(DatastoreError::WriteFailed(_))
        ));
    }
}
