use std::ops::Bound;

use actix_web::{web, HttpResponse, Responder};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::error_response;
use super::kv::{page_size, BranchPath};
use crate::{Change, LsmEngine, Merged, OnConflict};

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

pub async fn list(engine: web::Data<LsmEngine>) -> impl Responder {
    HttpResponse::Ok().json(json!({ "items": engine.branches() }))
}

pub async fn create(
    path: web::Path<BranchPath>,
    query: web::Query<CreateQuery>,
    engine: web::Data<LsmEngine>,
) -> impl Responder {
    let parent = match &query.from {
        Some(name) => engine.branch(name),
        None => engine.main(),
    };
    match parent.create_branch(&path.branch).await {
        Ok(branch) => {
            HttpResponse::Created().json(json!({ "name": branch.name(), "parent": parent.name() }))
        }
        Err(e) => error_response(e),
    }
}

pub async fn delete(path: web::Path<BranchPath>, engine: web::Data<LsmEngine>) -> impl Responder {
    match engine.branch(&path.branch).drop_branch().await {
        Ok(()) => HttpResponse::NoContent().finish(),
        Err(e) => error_response(e),
    }
}

pub async fn changes(
    path: web::Path<BranchPath>,
    query: web::Query<ChangesQuery>,
    engine: web::Data<LsmEngine>,
) -> impl Responder {
    let query = query.into_inner();
    let limit = match page_size(query.limit) {
        Ok(limit) => limit,
        Err(response) => return response,
    };
    let start = Bound::Included(query.start.unwrap_or_default());
    // One extra change tells us whether there is another page, and where it starts.
    match engine.branch(&path.branch).changes(start, limit + 1).await {
        Ok(mut items) => {
            let next = (items.len() > limit)
                .then(|| items.pop())
                .flatten()
                .map(|change| change.key);
            HttpResponse::Ok().json(ChangesResponse { items, next })
        }
        Err(e) => error_response(e),
    }
}

pub async fn merge(
    path: web::Path<BranchPath>,
    query: web::Query<MergeQuery>,
    engine: web::Data<LsmEngine>,
) -> impl Responder {
    let on_conflict = match query.on_conflict {
        Resolve::Fail => OnConflict::Fail,
        Resolve::Branch => OnConflict::UseBranch,
        Resolve::Parent => OnConflict::UseParent,
    };
    match engine.branch(&path.branch).merge(on_conflict).await {
        Ok(Merged::Done(count)) => HttpResponse::Ok().json(json!({ "merged": count })),
        Ok(Merged::Conflicts(conflicts)) => {
            HttpResponse::Conflict().json(json!({ "conflicts": conflicts }))
        }
        Err(e) => error_response(e),
    }
}
