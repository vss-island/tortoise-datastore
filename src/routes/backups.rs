use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;

use actix_web::{web::Data, HttpResponse};
use serde::Serialize;
use serde_json::json;
use time::OffsetDateTime;
use tokio::sync::Mutex;
use tracing::{error, info};

use super::error_response;
use crate::auth::{Access, AccessError, Caller};
use crate::error::Result;
use crate::Checked;

/// Where the server keeps backups. Without it as app data, there are none.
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
}

#[derive(Serialize)]
struct Created {
    name: String,
    #[serde(flatten)]
    checked: Checked,
}

fn not_set_up() -> HttpResponse {
    HttpResponse::Conflict().body("Set TORTOISE_BACKUP_DIR and restart the server to make backups")
}

/// Answers once the backup is complete and has been read back.
pub async fn create(
    caller: Caller,
    folder: Option<Data<BackupFolder>>,
) -> std::result::Result<HttpResponse, AccessError> {
    let store = caller.store(Access::Write)?;
    let Some(folder) = folder else {
        return Ok(not_set_up());
    };
    let Ok(running) = folder.running.clone().try_lock_owned() else {
        return Ok(HttpResponse::Conflict().body("Another backup is running"));
    };
    let name = name_at(OffsetDateTime::now_utc());
    let to = folder.path.join(&name);
    let engine = store.clone();
    // Else revoking the caller's token would have to wait for the whole backup.
    drop(store);
    let cancelled = folder.cancelled.clone();
    // This goes on if the client leaves, so the lock has to stay with it.
    let made = tokio::task::spawn_blocking(move || {
        let _running = running;
        let made = engine.backup_blocking(&to, &cancelled);
        match &made {
            Ok(_) => info!("Made the backup {}", to.display()),
            Err(e) => error!("Could not make the backup {}: {}", to.display(), e),
        }
        made
    });
    Ok(match made.await.unwrap_or_else(|e| Err(e.into())) {
        Ok(checked) => HttpResponse::Created().json(Created { name, checked }),
        Err(e) => error_response(e),
    })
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

/// The complete backups, oldest first.
pub async fn list(
    caller: Caller,
    folder: Option<Data<BackupFolder>>,
) -> std::result::Result<HttpResponse, AccessError> {
    let _store = caller.store(Access::Read)?;
    let Some(folder) = folder else {
        return Ok(not_set_up());
    };
    let path = folder.path.clone();
    let names = tokio::task::spawn_blocking(move || names_in(&path)).await;
    Ok(match names.unwrap_or_else(|e| Err(e.into())) {
        Ok(names) => {
            let items: Vec<_> = names.iter().map(|name| json!({ "name": name })).collect();
            HttpResponse::Ok().json(json!({ "items": items }))
        }
        Err(e) => error_response(e),
    })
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
