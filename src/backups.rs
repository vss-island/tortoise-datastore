use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;

use time::OffsetDateTime;
use tokio::sync::Mutex;
use tracing::{error, info};

use crate::error::{DatastoreError, Result};
use crate::{Checked, LsmEngine};

/// Where the server keeps backups. The server can only make some if it has one.
#[derive(Clone)]
pub struct BackupFolder {
    path: PathBuf,
    /// One at a time, because each takes as much room and reading as the whole store.
    running: Arc<Mutex<()>>,
    cancelled: Arc<AtomicBool>,
}

impl BackupFolder {
    pub fn new(path: impl Into<PathBuf>) -> BackupFolder {
        BackupFolder {
            path: path.into(),
            running: Arc::default(),
            cancelled: Arc::default(),
        }
    }

    /// Cancels a backup that is running, and waits until what there is of it is removed. No
    /// backup can be made after this.
    pub async fn stop(&self) {
        self.cancelled.store(true, SeqCst);
        drop(self.running.lock().await);
    }

    /// Returns the name of the new backup once it is complete and has been read back. The backup
    /// goes on if the caller stops waiting. Also returns how many of its bytes the backup before
    /// doesn't have.
    pub(crate) async fn create(&self, engine: LsmEngine) -> Result<(String, Checked, u64)> {
        let running = self.running.clone().try_lock_owned();
        let running = running.map_err(|_| DatastoreError::BackupRunning)?;
        let name = name_at(OffsetDateTime::now_utc());
        let folder = self.path.clone();
        let cancelled = self.cancelled.clone();
        let new_name = name.clone();
        let made = tokio::task::spawn_blocking(move || {
            let _running = running;
            let to = folder.join(&new_name);
            let before = names_in(&folder)?.pop().map(|name| folder.join(name));
            let made = engine.backup_blocking(&to, before.as_deref(), &cancelled);
            match &made {
                Ok((_, new)) => info!("Made the backup {} with {} new bytes", to.display(), new),
                Err(_) if cancelled.load(SeqCst) => {
                    info!("Gave up the backup {}, to stop", to.display())
                }
                Err(e) => error!("Could not make the backup {}: {}", to.display(), e),
            }
            made
        });
        let (checked, new_bytes) = made.await??;
        Ok((name, checked, new_bytes))
    }

    /// The names of the complete backups, oldest first.
    pub(crate) async fn list(&self) -> Result<Vec<String>> {
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || names_in(&path)).await?
    }
}

/// Sorts by time, and is valid as a file name everywhere.
fn name_at(time: OffsetDateTime) -> String {
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}.{:03}Z",
        time.year(),
        u8::from(time.month()),
        time.day(),
        time.hour(),
        time.minute(),
        time.second(),
        time.millisecond()
    )
}

fn names_in(path: &Path) -> Result<Vec<String>> {
    let entries: io::Result<Vec<_>> = std::fs::read_dir(path)?.collect();
    let mut names: Vec<_> = entries?
        .into_iter()
        .filter(|entry| entry.path().join("wal.log").is_file())
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|name| !name.ends_with(".partial"))
        .collect();
    names.sort();
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_sort_by_time() {
        let at =
            |ms: i128| name_at(OffsetDateTime::from_unix_timestamp_nanos(ms * 1_000_000).unwrap());
        assert_eq!(at(1_798_480_000_045), "20261228T174640.045Z");
        assert!(at(1_798_480_000_999) < at(1_798_480_001_000));
    }
}
