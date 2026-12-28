mod backups;
mod branches;
mod kv;
mod operations;
mod tokens;
mod updates;

use actix_web::{web, HttpResponse};
use tracing::error;

use crate::error::DatastoreError;

/// Adds the whole API. It expects an `LsmEngine` and an `AccessControl` as app data, and takes
/// backups only if there is a `BackupFolder` too. Handlers
/// get at the data through a `Caller`, which checks what the request's token allows.
pub fn configure(config: &mut web::ServiceConfig) {
    // The same requests work on the main branch and, below its path, on any other. So a client
    // that is given the address of a branch can't change another one by mistake.
    for prefix in ["", "/branches/{branch}"] {
        config
            .service(
                web::resource(format!("{prefix}/kv"))
                    .route(web::get().to(kv::scan_keys))
                    .route(web::post().to(updates::update)),
            )
            .service(
                web::resource(format!("{prefix}/kv/{{key:.+}}"))
                    .route(web::get().to(kv::get_key))
                    .route(web::put().to(kv::put_key))
                    .route(web::delete().to(kv::delete_key)),
            );
    }
    config
        .route("/health", web::get().to(operations::health))
        .route("/metrics", web::get().to(operations::metrics))
        .route("/branches", web::get().to(branches::list))
        .service(
            web::resource("/branches/{branch}")
                .route(web::put().to(branches::create))
                .route(web::delete().to(branches::delete)),
        )
        .route(
            "/branches/{branch}/changes",
            web::get().to(branches::changes),
        )
        .route("/branches/{branch}/merge", web::post().to(branches::merge))
        .route(
            "/branches/{branch}/refresh",
            web::post().to(branches::refresh),
        )
        .service(
            web::resource("/backups")
                .route(web::get().to(backups::list))
                .route(web::post().to(backups::create)),
        )
        .service(
            web::resource("/tokens")
                .route(web::get().to(tokens::list))
                .route(web::post().to(tokens::create)),
        )
        .route("/tokens/{id}", web::delete().to(tokens::revoke));
}

fn error_response(e: DatastoreError) -> HttpResponse {
    let mut response = match e {
        DatastoreError::NoBranch(_) => HttpResponse::NotFound(),
        DatastoreError::BranchExists(_)
        | DatastoreError::NoParent(_)
        | DatastoreError::NoAdminToken
        | DatastoreError::NoBackupFolder
        | DatastoreError::BackupRunning => HttpResponse::Conflict(),
        DatastoreError::MainBranch
        | DatastoreError::BranchName
        | DatastoreError::TokenLifetime
        | DatastoreError::InvalidVersion
        | DatastoreError::RepeatedKey(_) => HttpResponse::BadRequest(),
        _ => {
            error!("Datastore error: {}", e);
            return HttpResponse::InternalServerError().body("Datastore error");
        }
    };
    response.body(e.to_string())
}
