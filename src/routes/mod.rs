mod branches;
mod kv;
mod operations;

use actix_web::{web, HttpResponse};
use tracing::error;

use crate::error::DatastoreError;

/// Adds the whole API. It expects an `LsmEngine` as app data.
pub fn configure(config: &mut web::ServiceConfig) {
    // The same requests work on the main branch and, below its path, on any other. So a client
    // that is given the address of a branch can't change another one by mistake.
    for prefix in ["", "/branches/{branch}"] {
        config
            .route(&format!("{prefix}/kv"), web::get().to(kv::scan_keys))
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
        .route("/branches/{branch}/merge", web::post().to(branches::merge));
}

fn error_response(e: DatastoreError) -> HttpResponse {
    let mut response = match e {
        DatastoreError::NoBranch(_) => HttpResponse::NotFound(),
        DatastoreError::BranchExists(_) | DatastoreError::NoParent(_) => HttpResponse::Conflict(),
        DatastoreError::MainBranch | DatastoreError::BranchName => HttpResponse::BadRequest(),
        _ => {
            error!("Datastore error: {}", e);
            return HttpResponse::InternalServerError().body("Datastore error");
        }
    };
    response.body(e.to_string())
}
