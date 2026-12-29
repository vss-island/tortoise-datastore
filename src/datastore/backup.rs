//! Backups of a running store, and checking a store that isn't running.
//!
//! A backup is the store at one moment, with all branches, as a data folder of its own. So
//! restoring one means starting the server on it, or on a copy of it.
//!
//! Data files never change, and what reads see is always safe on disk. So a backup takes a
//! snapshot as a read does, copies the files that it lists, and writes a log that holds only
//! that state. Writes go on meanwhile, and the files stay until the copy is done.
//!
//! Most data files are usually in the backup before too. Those aren't written again: the new
//! backup gets a hard link to them, so each backup is complete on its own, and any can be deleted.

use std::fs::TryLockError;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use super::branches::Branches;
use super::disk::{self as fs, File};
use super::folder::{CacheSizes, Folder};
use super::table::sync_dir;
use super::tables::write_guard;
use super::wal::{self, sync_parent_dir, Wal};
use crate::error::DatastoreError;
use crate::Result;

/// How many data files a check keeps open. It reads one after the other.
const OPEN_FILES: usize = 4;

/// What a backup or a checked store holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checked {
    pub branches: usize,
    pub data_files: usize,
    /// The size of the data files and the log.
    pub bytes: u64,
}

/// Writes the state to the new folder `to`, and reads all of it back to check it. Shares the
/// data files that the backup `before` has too. Also returns how many bytes are new. The folder
/// has another name until it is complete. Once `cancelled` is set, this stops after the current
/// file and removes the folder.
pub fn write(
    state: &Branches,
    to: &Path,
    before: Option<&Path>,
    cancelled: &AtomicBool,
) -> Result<(Checked, u64)> {
    if to.exists() {
        return Err(already_exists(to));
    }
    let mut partial = to.as_os_str().to_owned();
    partial.push(".partial");
    let partial = PathBuf::from(partial);
    // Fails if it is there already, so what is removed below is always our own.
    fs::create_dir(&partial).map_err(|e| match e.kind() {
        std::io::ErrorKind::AlreadyExists => already_exists(&partial),
        _ => e.into(),
    })?;
    let written = fill(state, &partial, before, cancelled)
        .and_then(|shared| Ok((check(&partial, cancelled)?, shared)))
        .and_then(|(checked, shared)| {
            fs::rename(&partial, to)?;
            // After an error there must be no backup, else it would be listed as a good one.
            sync_parent_dir(to).inspect_err(|_| {
                let _ = fs::remove_dir_all(to);
            })?;
            let new = checked.bytes - shared;
            Ok((checked, new))
        });
    if written.is_err() {
        let _ = fs::remove_dir_all(&partial);
    }
    written
}

fn already_exists(path: &Path) -> DatastoreError {
    let reason = format!("{} already exists", path.display());
    std::io::Error::new(std::io::ErrorKind::AlreadyExists, reason).into()
}

fn go_on(cancelled: &AtomicBool) -> Result<()> {
    if cancelled.load(SeqCst) {
        let reason = "the backup was cancelled";
        return Err(std::io::Error::new(std::io::ErrorKind::Interrupted, reason).into());
    }
    Ok(())
}

/// Returns the size of the files that are shared.
fn fill(state: &Branches, to: &Path, before: Option<&Path>, cancelled: &AtomicBool) -> Result<u64> {
    let mut shared = 0;
    let sst = to.join("sst");
    fs::create_dir(&sst)?;
    for file in state.files() {
        go_on(cancelled)?;
        let table = file.table();
        let name = format!("{}.sst", file.id);
        let copy = sst.join(&name);
        let same = before.map(|before| before.join("sst").join(&name));
        // If that doesn't work for any reason, such as a file system without links, copy it.
        if same.is_some_and(|same| share(table.path(), &same, &copy).unwrap_or(false)) {
            shared += table.size();
        } else {
            // Some network file systems report an error though they made the link. Writing the
            // copy would then change the older backup.
            match fs::remove_file(&copy) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
            fs::copy(table.path(), &copy)?;
        }
        File::open(&copy)?.sync_all()?;
    }
    go_on(cancelled)?;
    write_guard(&sst)?;
    sync_dir(&sst)?;
    Wal::create(&to.join("wal.log"), state.save(u64::MAX)?)?;
    sync_dir(to)?;
    Ok(shared)
}

/// Makes `copy` another name of the file `same`, if that has the same content as `file`. The
/// number of a file isn't enough to know, because `same` can be damaged, or come from another
/// store that began as a copy of this one.
fn share(file: &Path, same: &Path, copy: &Path) -> std::io::Result<bool> {
    const BUFFER: usize = 1 << 18;
    // A link to a symbolic link would lead nowhere from another folder.
    if !same.symlink_metadata()?.is_file() {
        return Ok(false);
    }
    if fs::metadata(file)?.len() != fs::metadata(same)?.len() {
        return Ok(false);
    }
    let (mut a, mut b) = (File::open(file)?, File::open(same)?);
    let (mut from_a, mut from_b) = (Vec::new(), Vec::new());
    loop {
        from_a.clear();
        from_b.clear();
        (&mut a).take(BUFFER as u64).read_to_end(&mut from_a)?;
        (&mut b).take(BUFFER as u64).read_to_end(&mut from_b)?;
        if from_a != from_b {
            return Ok(false);
        }
        if from_a.is_empty() {
            break;
        }
    }
    fs::hard_link(same, copy)?;
    Ok(true)
}

/// Reads everything in a store that isn't running, and changes nothing. Fails if anything in
/// it is damaged or missing.
pub fn check_store(path: &Path) -> Result<Checked> {
    check(path, &AtomicBool::new(false))
}

fn check(path: &Path, cancelled: &AtomicBool) -> Result<Checked> {
    go_on(cancelled)?;
    let sst = path.join("sst");
    // A backup has no lock file until it is opened.
    let _lock = match File::open(sst.join("LOCK")) {
        Ok(lock) => {
            lock.try_lock().map_err(|e| match e {
                TryLockError::WouldBlock => {
                    let reason = "a running server uses this folder. Stop it first, or make a \
                                  backup and check that";
                    std::io::Error::new(std::io::ErrorKind::WouldBlock, reason)
                }
                TryLockError::Error(e) => e,
            })?;
            Some(lock)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let log = path.join("wal.log");
    let folder = Folder::new(&sst, OPEN_FILES, CacheSizes::default());
    let state = Branches::load(&folder, wal::check(&log)?, false)?;
    let mut checked = Checked {
        branches: state.ids().count(),
        data_files: 0,
        bytes: fs::metadata(&log)?.len(),
    };
    for file in state.files() {
        go_on(cancelled)?;
        file.open(&folder)?;
        file.table().check()?;
        checked.data_files += 1;
        checked.bytes += file.table().size();
    }
    Ok(checked)
}
