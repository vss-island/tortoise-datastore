mod branches;
mod kv;
mod tokens;

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use actix_web::{
    dev::Payload,
    error::ErrorRequestTimeout,
    web::{self, Bytes},
    FromRequest, HttpRequest, HttpResponse,
};
use tracing::error;

use crate::error::DatastoreError;

/// Adds the whole API. It expects an `LsmEngine` and an `AccessControl` as app data. Handlers
/// get at the data through a `Caller`, which checks what the request's token allows.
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
        .service(
            web::resource("/tokens")
                .route(web::get().to(tokens::list))
                .route(web::post().to(tokens::create)),
        )
        .route("/tokens/{id}", web::delete().to(tokens::revoke));
}

/// How long a client may take to send a body.
const BODY_TIMEOUT: Duration = Duration::from_secs(30);

/// A whole request body, which has to arrive in time.
pub struct Body(Bytes);

impl FromRequest for Body {
    type Error = actix_web::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self, Self::Error>>>>;

    fn from_request(request: &HttpRequest, payload: &mut Payload) -> Self::Future {
        let bytes = Bytes::from_request(request, payload);
        Box::pin(async move {
            match tokio::time::timeout(BODY_TIMEOUT, bytes).await {
                Ok(bytes) => Ok(Body(bytes?)),
                Err(_) => Err(ErrorRequestTimeout("The body took too long to arrive")),
            }
        })
    }
}

fn error_response(e: DatastoreError) -> HttpResponse {
    let mut response = match e {
        DatastoreError::NoBranch(_) => HttpResponse::NotFound(),
        DatastoreError::BranchExists(_)
        | DatastoreError::NoParent(_)
        | DatastoreError::NoAdminToken => HttpResponse::Conflict(),
        DatastoreError::MainBranch | DatastoreError::BranchName | DatastoreError::TokenLifetime => {
            HttpResponse::BadRequest()
        }
        _ => {
            error!("Datastore error: {}", e);
            return HttpResponse::InternalServerError().body("Datastore error");
        }
    };
    response.body(e.to_string())
}
