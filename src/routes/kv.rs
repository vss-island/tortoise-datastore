use actix_web::{
    dev::Payload,
    error::{ErrorBadRequest, InternalError},
    web::{self, Bytes},
    FromRequest, HttpRequest, HttpResponse,
};
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use std::future::{ready, Ready};

use super::{error_response, updates};
use crate::auth::{Access, AccessError, Caller};
use crate::datastore::key_range;
use crate::error::DatastoreError;
use crate::{BranchName, PageLimit, Updated, Version};

/// The branch in the request path, or the main branch if the path has none.
pub struct BranchPath {
    pub branch: BranchName,
}

impl FromRequest for BranchPath {
    type Error = actix_web::Error;
    type Future = Ready<Result<Self, Self::Error>>;

    fn from_request(request: &HttpRequest, payload: &mut Payload) -> Self::Future {
        #[derive(Deserialize)]
        struct Text {
            branch: Option<String>,
        }
        let text = web::Path::<Text>::from_request(request, payload).into_inner();
        ready(match text.map(web::Path::into_inner) {
            Ok(Text { branch: None }) => Ok(BranchPath {
                branch: BranchName::main(),
            }),
            Ok(Text { branch: Some(name) }) => existing(&name).map(|branch| BranchPath { branch }),
            Err(e) => Err(e),
        })
    }
}

/// The name of a branch that should be there. No branch has an invalid name, so that gets the
/// same answer as any other missing one.
fn existing(name: &str) -> actix_web::Result<BranchName> {
    name.parse().map_err(|_| {
        let response = error_response(DatastoreError::NoBranch(name.to_string()));
        InternalError::from_response("no such branch", response).into()
    })
}

/// The branch and key in the request path. `web::Path` replaces bytes that aren't UTF-8, which
/// would make different keys the same, so this decodes the original path and rejects them.
pub struct KeyPath {
    branch: BranchName,
    key: String,
}

impl FromRequest for KeyPath {
    type Error = actix_web::Error;
    type Future = Ready<Result<Self, Self::Error>>;

    fn from_request(request: &HttpRequest, _: &mut Payload) -> Self::Future {
        let decode = |part: &str| Some(percent_decode_str(part).decode_utf8().ok()?.into_owned());
        let path = request.uri().path();
        let parts = match path.strip_prefix("/branches/") {
            Some(rest) => rest
                .split_once("/kv/")
                .and_then(|(branch, key)| Some((Some(decode(branch)?), decode(key)?))),
            None => path
                .strip_prefix("/kv/")
                .and_then(|key| Some((None, decode(key)?))),
        };
        ready(match parts {
            None => Err(ErrorBadRequest("The key must be UTF-8 text")),
            Some((None, key)) => Ok(KeyPath {
                branch: BranchName::main(),
                key,
            }),
            Some((Some(branch), key)) => existing(&branch).map(|branch| KeyPath { branch, key }),
        })
    }
}

#[derive(Debug, Deserialize)]
pub struct ScanQuery {
    prefix: Option<String>,
    start: Option<String>,
    end: Option<String>,
    limit: Option<usize>,
}

#[derive(Debug, Serialize)]
struct ScanItem {
    key: String,
    value: String,
    version: Option<Version>,
}

#[derive(Debug, Serialize)]
struct ScanResponse {
    items: Vec<ScanItem>,
    /// Pass as `start` to read the next page. Null on the last page.
    next: Option<String>,
}

pub async fn get_key(caller: Caller, path: KeyPath) -> Result<HttpResponse, AccessError> {
    let KeyPath { branch, key } = path;
    Ok(match caller.branch(&branch, Access::Read)?.get(key).await {
        Ok(record) => match record.and_then(|record| Some((record.version(), record.value?))) {
            Some((version, value)) => updates::with_version(HttpResponse::Ok(), version)
                .content_type("text/plain; charset=utf-8")
                .body(value),
            None => HttpResponse::NotFound().body("Key not found"),
        },
        Err(e) => error_response(e),
    })
}

pub async fn put_key(
    caller: Caller,
    path: KeyPath,
    request: HttpRequest,
    body: Bytes,
) -> Result<HttpResponse, AccessError> {
    let KeyPath { branch, key } = path;
    let branch = caller.branch(&branch, Access::Write)?;
    let value = match String::from_utf8(body.to_vec()) {
        Ok(value) => value,
        Err(_) => return Ok(HttpResponse::BadRequest().body("The value must be UTF-8 text")),
    };
    let update = match updates::single(&request, key, Some(value)) {
        Ok(update) => update,
        Err(response) => return Ok(response),
    };
    Ok(match branch.update(update).await {
        Ok(Updated::Done { versions, .. }) => {
            let version = versions.first().and_then(|written| written.version);
            updates::with_version(HttpResponse::NoContent(), version).finish()
        }
        Ok(Updated::Refused(_)) => updates::refused(),
        Err(e) => error_response(e),
    })
}

pub async fn delete_key(
    caller: Caller,
    path: KeyPath,
    request: HttpRequest,
) -> Result<HttpResponse, AccessError> {
    let KeyPath { branch, key } = path;
    let branch = caller.branch(&branch, Access::Write)?;
    let update = match updates::single(&request, key, None) {
        Ok(update) => update,
        Err(response) => return Ok(response),
    };
    Ok(match branch.update(update).await {
        Ok(Updated::Done { written: 0, .. }) => HttpResponse::NotFound().body("Key not found"),
        Ok(Updated::Done { .. }) => HttpResponse::NoContent().finish(),
        Ok(Updated::Refused(_)) => updates::refused(),
        Err(e) => error_response(e),
    })
}

pub async fn scan_keys(
    caller: Caller,
    path: BranchPath,
    query: web::Query<ScanQuery>,
) -> Result<HttpResponse, AccessError> {
    let query = query.into_inner();
    let limit = match page_size(query.limit) {
        Ok(limit) => limit,
        Err(response) => return Ok(response),
    };
    let branch = caller.branch(&path.branch, Access::Read)?;

    let (start, end) = key_range(query.prefix, query.start, query.end);
    Ok(match branch.scan_page(start, end, limit).await {
        Ok(page) => {
            let items = page
                .items
                .into_iter()
                .filter_map(|record| {
                    Some(ScanItem {
                        version: record.version(),
                        key: record.key,
                        value: record.value?,
                    })
                })
                .collect();
            HttpResponse::Ok().json(ScanResponse {
                items,
                next: page.next,
            })
        }
        Err(e) => error_response(e),
    })
}

pub fn page_size(limit: Option<usize>) -> Result<PageLimit, HttpResponse> {
    PageLimit::for_client(limit).map_err(|reason| HttpResponse::BadRequest().body(reason))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AccessControl, LsmEngine};
    use actix_web::{
        http::StatusCode,
        test::{call_service, init_service, TestRequest},
        App,
    };

    #[actix_web::test]
    async fn reports_a_write_that_could_not_be_saved() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::with_unwritable_log(dir.path());
        let app = init_service(
            App::new()
                .app_data(web::Data::new(engine.clone()))
                .app_data(web::Data::new(AccessControl::disabled()))
                .configure(crate::configure),
        )
        .await;
        let request = TestRequest::put()
            .uri("/kv/a")
            .set_payload("v")
            .to_request();
        assert_eq!(
            call_service(&app, request).await.status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert!(engine.get("a".to_string()).await.unwrap().is_none());
    }
}
