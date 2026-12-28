//! Changes that depend on what keys hold, and changes to several keys at once.

use actix_web::http::header::{HeaderName, ETAG, IF_MATCH, IF_NONE_MATCH};
use actix_web::web::{self, Bytes};
use actix_web::{HttpRequest, HttpResponse, HttpResponseBuilder};
use serde::Deserialize;
use serde_json::json;

use super::error_response;
use super::kv::BranchPath;
use crate::auth::{Access, AccessError, Caller};
use crate::datastore::required;
use crate::{Expected, Update, Updated, Version};

/// How many conditions, and how many changes, one update can have. The writer thread looks up
/// each of their keys while other writes wait.
const MAX_KEYS: usize = 1000;
/// Longer keys might not fit into a URL, so other requests couldn't use them.
const MAX_KEY_LEN: usize = 16 * 1024;

/// A misspelt condition must not turn into no condition, so unknown and missing fields are
/// errors everywhere.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateBody {
    #[serde(default, rename = "if")]
    conditions: Vec<ConditionBody>,
    changes: Vec<ChangeBody>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConditionBody {
    key: String,
    /// Null if the key must not exist.
    #[serde(deserialize_with = "required")]
    version: Option<Version>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChangeBody {
    key: String,
    /// Null to delete the key.
    #[serde(deserialize_with = "required")]
    value: Option<String>,
}

impl UpdateBody {
    fn into_update(self) -> Result<Update, String> {
        if self.conditions.len() > MAX_KEYS || self.changes.len() > MAX_KEYS {
            return Err(format!(
                "An update can have up to {MAX_KEYS} conditions and {MAX_KEYS} changes"
            ));
        }
        let mut keys = self.changes.iter().map(|change| &change.key);
        if keys.any(|key| key.is_empty() || key.len() > MAX_KEY_LEN) {
            return Err(format!("Keys must have 1 to {MAX_KEY_LEN} bytes"));
        }
        let expected = |version: Option<_>| version.map_or(Expected::Missing, Expected::Version);
        Ok(Update {
            conditions: self
                .conditions
                .into_iter()
                .map(|condition| (condition.key, expected(condition.version)))
                .collect(),
            changes: self
                .changes
                .into_iter()
                .map(|change| (change.key, change.value))
                .collect(),
        })
    }
}

/// Takes the body as JSON whatever its content type is, so that `curl -d` just works.
pub async fn update(
    caller: Caller,
    path: web::Path<BranchPath>,
    body: Bytes,
) -> Result<HttpResponse, AccessError> {
    let branch = caller.branch(&path.branch, Access::Write)?;
    let update = serde_json::from_slice(&body)
        .map_err(|e| e.to_string())
        .and_then(UpdateBody::into_update);
    let update = match update {
        Ok(update) => update,
        Err(reason) => return Ok(HttpResponse::BadRequest().body(reason)),
    };
    Ok(match branch.update(update).await {
        Ok(Updated::Done { versions, .. }) => HttpResponse::Ok().json(json!({ "items": versions })),
        Ok(Updated::Refused(keys)) => {
            HttpResponse::PreconditionFailed().json(json!({ "refused": keys }))
        }
        Err(e) => error_response(e),
    })
}

/// The update for a request that changes one key, with the condition from its headers.
pub fn single(
    request: &HttpRequest,
    key: String,
    value: Option<String>,
) -> Result<Update, HttpResponse> {
    let condition = condition(request).map_err(|e| HttpResponse::BadRequest().body(e))?;
    Ok(Update {
        conditions: condition
            .map(|expected| (key.clone(), expected))
            .into_iter()
            .collect(),
        changes: vec![(key, value)],
    })
}

/// Rejects what it can't check, because ignoring it would overwrite what the client meant to
/// protect.
fn condition(request: &HttpRequest) -> Result<Option<Expected>, String> {
    let header = |name: HeaderName| {
        let mut values = request.headers().get_all(&name);
        let value = values.next().map(|value| value.to_str().unwrap_or(""));
        if values.next().is_some() {
            return Err(format!("Send only one {name} header"));
        }
        Ok(value.map(str::trim))
    };
    match (header(IF_MATCH)?, header(IF_NONE_MATCH)?) {
        (None, None) => Ok(None),
        (Some("*"), None) => Ok(Some(Expected::Exists)),
        (Some(tag), None) => {
            let version = tag
                .strip_prefix('"')
                .and_then(|tag| tag.strip_suffix('"'))
                .unwrap_or(tag)
                .parse()
                .map_err(|_| "If-Match must be * or one ETag, exactly as the server sent it")?;
            Ok(Some(Expected::Version(version)))
        }
        (None, Some("*")) => Ok(Some(Expected::Missing)),
        (None, Some(_)) => Err("If-None-Match must be *".to_string()),
        (Some(_), Some(_)) => Err("Send If-Match or If-None-Match, not both".to_string()),
    }
}

pub fn refused() -> HttpResponse {
    HttpResponse::PreconditionFailed()
        .body("Nothing was changed, because the key isn't in the state that the request requires")
}

pub fn with_version(
    mut response: HttpResponseBuilder,
    version: Option<Version>,
) -> HttpResponseBuilder {
    if let Some(version) = version {
        response.insert_header((ETAG, format!("\"{version}\"")));
    }
    response
}
