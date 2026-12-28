use std::ops::Bound;

use actix_web::{web, HttpResponse};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::error_response;
use super::kv::{page_size, BranchPath};
use crate::auth::{Access, AccessError, Caller};
use crate::error::DatastoreError;
use crate::{first_page, BranchName, Change, Conflict, Merged, OnConflict, PageLimit};

#[derive(Deserialize)]
pub struct CreateQuery {
    from: Option<String>,
}

#[derive(Deserialize)]
pub struct ChangesQuery {
    start: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct ChangesResponse {
    items: Vec<Change>,
    /// Pass as `start` to read the next page. Null on the last page.
    next: Option<String>,
}

#[derive(Deserialize)]
pub struct MergeQuery {
    #[serde(default)]
    on_conflict: Resolve,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "lowercase")]
enum Resolve {
    #[default]
    Fail,
    Branch,
    Parent,
}

impl MergeQuery {
    fn on_conflict(&self) -> OnConflict {
        match self.on_conflict {
            Resolve::Fail => OnConflict::Fail,
            Resolve::Branch => OnConflict::UseBranch,
            Resolve::Parent => OnConflict::UseParent,
        }
    }
}

pub async fn list(caller: Caller) -> Result<HttpResponse, AccessError> {
    let items = caller.store(Access::Read)?.branches();
    Ok(HttpResponse::Ok().json(json!({ "items": items })))
}

pub async fn create(
    caller: Caller,
    name: web::Path<String>,
    query: web::Query<CreateQuery>,
) -> Result<HttpResponse, AccessError> {
    let engine = caller.store(Access::Write)?;
    let name: BranchName = match name.parse() {
        Ok(name) => name,
        Err(e) => return Ok(error_response(e)),
    };
    let parent = match &query.from {
        Some(from) => match from.parse() {
            Ok(from) => engine.branch(from),
            Err(_) => return Ok(error_response(DatastoreError::NoBranch(from.clone()))),
        },
        None => engine.main(),
    };
    Ok(match parent.create_branch(name).await {
        Ok(branch) => {
            HttpResponse::Created().json(json!({ "name": branch.name(), "parent": parent.name() }))
        }
        Err(e) => error_response(e),
    })
}

pub async fn delete(caller: Caller, path: BranchPath) -> Result<HttpResponse, AccessError> {
    Ok(match caller.delete_branch(&path.branch).await? {
        Ok(()) => HttpResponse::NoContent().finish(),
        Err(e) => error_response(e),
    })
}

pub async fn changes(
    caller: Caller,
    path: BranchPath,
    query: web::Query<ChangesQuery>,
) -> Result<HttpResponse, AccessError> {
    let branch = caller.branch(&path.branch, Access::Read)?;
    let query = query.into_inner();
    let limit = match page_size(query.limit) {
        Ok(limit) => limit,
        Err(response) => return Ok(response),
    };
    let start = Bound::Included(query.start.unwrap_or_default());
    Ok(match branch.changes_page(start, limit).await {
        Ok(page) => HttpResponse::Ok().json(ChangesResponse {
            items: page.items,
            next: page.next,
        }),
        Err(e) => error_response(e),
    })
}

pub async fn merge(
    caller: Caller,
    path: BranchPath,
    query: web::Query<MergeQuery>,
) -> Result<HttpResponse, AccessError> {
    // A merge changes the branch's parent too, so access to the branch isn't enough.
    let engine = caller.store(Access::Write)?;
    let branch = engine.branch(path.branch);
    Ok(match branch.merge(query.on_conflict()).await {
        Ok(Merged::Done(count)) => HttpResponse::Ok().json(json!({ "merged": count })),
        Ok(Merged::Conflicts(conflicts)) => conflict_response(conflicts),
        Err(e) => error_response(e),
    })
}

pub async fn refresh(
    caller: Caller,
    path: BranchPath,
    query: web::Query<MergeQuery>,
) -> Result<HttpResponse, AccessError> {
    // It shows what is in the branch's parent now, so access to the branch isn't enough.
    let engine = caller.store(Access::Write)?;
    let branch = engine.branch(path.branch);
    Ok(match branch.refresh(query.on_conflict()).await {
        Ok(Merged::Done(count)) => HttpResponse::Ok().json(json!({ "changes": count })),
        Ok(Merged::Conflicts(conflicts)) => conflict_response(conflicts),
        Err(e) => error_response(e),
    })
}

fn conflict_response(conflicts: Vec<Conflict>) -> HttpResponse {
    let total = conflicts.len();
    // Only the first ones, because there can be as many as the branch has changes.
    match first_page(conflicts.into_iter().map(Ok), PageLimit::MAX) {
        Ok(page) => {
            HttpResponse::Conflict().json(json!({ "conflicts": page.items, "total": total }))
        }
        Err(e) => error_response(e),
    }
}
