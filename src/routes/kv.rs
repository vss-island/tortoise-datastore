use actix_web::{
    dev::Payload,
    error::ErrorBadRequest,
    web::{self, Bytes},
    FromRequest, HttpRequest, HttpResponse, Responder,
};
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use std::future::{ready, Ready};
use std::ops::Bound;

use super::error_response;
use crate::LsmEngine;

const DEFAULT_SCAN_LIMIT: usize = 100;
const MAX_SCAN_LIMIT: usize = 1000;

fn main_branch() -> String {
    "main".to_string()
}

#[derive(Deserialize)]
pub struct BranchPath {
    #[serde(default = "main_branch")]
    pub branch: String,
}

/// The branch and key in the request path. `web::Path` replaces bytes that aren't UTF-8, which
/// would make different keys the same, so this decodes the original path and rejects them.
pub struct KeyPath {
    branch: String,
    key: String,
}

impl FromRequest for KeyPath {
    type Error = actix_web::Error;
    type Future = Ready<Result<Self, Self::Error>>;

    fn from_request(request: &HttpRequest, _: &mut Payload) -> Self::Future {
        let decode = |part: &str| Some(percent_decode_str(part).decode_utf8().ok()?.into_owned());
        let path = request.uri().path();
        let parts = match path.strip_prefix("/branches/") {
            Some(rest) => rest.split_once("/kv/"),
            None => path.strip_prefix("/kv/").map(|key| ("main", key)),
        };
        let parsed = parts.and_then(|(branch, key)| {
            Some(KeyPath {
                branch: decode(branch)?,
                key: decode(key)?,
            })
        });
        ready(parsed.ok_or_else(|| ErrorBadRequest("The key must be UTF-8 text")))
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
}

#[derive(Debug, Serialize)]
struct ScanResponse {
    items: Vec<ScanItem>,
    /// Pass as `start` to read the next page. Null on the last page.
    next: Option<String>,
}

pub async fn get_key(path: KeyPath, engine: web::Data<LsmEngine>) -> impl Responder {
    let KeyPath { branch, key } = path;
    match engine.branch(branch).get(key).await {
        Ok(record) => match record.and_then(|record| record.value) {
            Some(value) => HttpResponse::Ok()
                .content_type("text/plain; charset=utf-8")
                .body(value),
            None => HttpResponse::NotFound().body("Key not found"),
        },
        Err(e) => error_response(e),
    }
}

pub async fn put_key(path: KeyPath, body: Bytes, engine: web::Data<LsmEngine>) -> impl Responder {
    let value = match String::from_utf8(body.to_vec()) {
        Ok(value) => value,
        Err(_) => return HttpResponse::BadRequest().body("The value must be UTF-8 text"),
    };
    let KeyPath { branch, key } = path;
    match engine.branch(branch).put(key, value).await {
        Ok(()) => HttpResponse::NoContent().finish(),
        Err(e) => error_response(e),
    }
}

pub async fn delete_key(path: KeyPath, engine: web::Data<LsmEngine>) -> impl Responder {
    let KeyPath { branch, key } = path;
    match engine.branch(branch).delete(key).await {
        Ok(true) => HttpResponse::NoContent().finish(),
        Ok(false) => HttpResponse::NotFound().body("Key not found"),
        Err(e) => error_response(e),
    }
}

pub async fn scan_keys(
    path: web::Path<BranchPath>,
    query: web::Query<ScanQuery>,
    engine: web::Data<LsmEngine>,
) -> impl Responder {
    let query = query.into_inner();
    let limit = match page_size(query.limit) {
        Ok(limit) => limit,
        Err(response) => return response,
    };
    let branch = engine.branch(&path.branch);

    let prefix = query.prefix.unwrap_or_default();
    // A prefix is the range from the prefix itself up to the first key past it, so it combines
    // with start and end by taking the narrower of each.
    let start = query.start.unwrap_or_default().max(prefix.clone());
    let end = match (query.end, prefix_end(&prefix)) {
        (Some(end), Some(prefix_end)) => Some(end.min(prefix_end)),
        (end, prefix_end) => end.or(prefix_end),
    };
    if matches!(&end, Some(end) if *end <= start) {
        return HttpResponse::Ok().json(ScanResponse {
            items: Vec::new(),
            next: None,
        });
    }

    let end = end.map_or(Bound::Unbounded, Bound::Excluded);
    // One extra record tells us whether there is another page, and where it starts.
    match branch.scan(Bound::Included(start), end, limit + 1).await {
        Ok(mut records) => {
            let next = if records.len() > limit {
                records.pop().map(|record| record.key)
            } else {
                None
            };
            let items = records
                .into_iter()
                .filter_map(|record| {
                    Some(ScanItem {
                        key: record.key,
                        value: record.value?,
                    })
                })
                .collect();
            HttpResponse::Ok().json(ScanResponse { items, next })
        }
        Err(e) => error_response(e),
    }
}

pub fn page_size(limit: Option<usize>) -> Result<usize, HttpResponse> {
    let limit = limit.unwrap_or(DEFAULT_SCAN_LIMIT);
    if limit == 0 || limit > MAX_SCAN_LIMIT {
        return Err(HttpResponse::BadRequest()
            .body(format!("limit must be between 1 and {}", MAX_SCAN_LIMIT)));
    }
    Ok(limit)
}

/// The smallest string greater than every string that starts with `prefix`, if there is one.
fn prefix_end(prefix: &str) -> Option<String> {
    let mut end = prefix.to_string();
    while let Some(last) = end.pop() {
        // `find_map` skips the surrogate range, which has no valid `char`.
        if let Some(next) = (last as u32 + 1..=char::MAX as u32).find_map(char::from_u32) {
            end.push(next);
            return Some(end);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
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

    #[test]
    fn prefix_end_is_just_past_the_prefix() {
        assert_eq!(prefix_end("user:"), Some("user;".to_string()));
        assert_eq!(prefix_end("a\u{10FFFF}"), Some("b".to_string()));
        assert_eq!(prefix_end("\u{D7FF}"), Some("\u{E000}".to_string()));
        assert_eq!(prefix_end("\u{10FFFF}"), None);
        assert_eq!(prefix_end(""), None);
    }
}
