use actix_web::{web::Data, HttpResponse};
use serde::Serialize;
use serde_json::json;

use super::error_response;
use crate::auth::{Access, AccessError, Caller};
use crate::error::DatastoreError;
use crate::{BackupFolder, Checked};

#[derive(Serialize)]
struct Created {
    name: String,
    #[serde(flatten)]
    checked: Checked,
}

/// Answers once the backup is complete and has been read back.
pub async fn create(
    caller: Caller,
    folder: Option<Data<BackupFolder>>,
) -> Result<HttpResponse, AccessError> {
    // Not kept, or revoking the caller's token would have to wait for the whole backup.
    let engine = caller.store(Access::Write)?.clone();
    let made = match folder {
        Some(folder) => folder.create(engine).await,
        None => Err(DatastoreError::NoBackupFolder),
    };
    Ok(match made {
        Ok((name, checked)) => HttpResponse::Created().json(Created { name, checked }),
        Err(e) => error_response(e),
    })
}

/// The complete backups, oldest first.
pub async fn list(
    caller: Caller,
    folder: Option<Data<BackupFolder>>,
) -> Result<HttpResponse, AccessError> {
    let _store = caller.store(Access::Read)?;
    let names = match folder {
        Some(folder) => folder.list().await,
        None => Err(DatastoreError::NoBackupFolder),
    };
    Ok(match names {
        Ok(names) => {
            let items: Vec<_> = names.iter().map(|name| json!({ "name": name })).collect();
            HttpResponse::Ok().json(json!({ "items": items }))
        }
        Err(e) => error_response(e),
    })
}
