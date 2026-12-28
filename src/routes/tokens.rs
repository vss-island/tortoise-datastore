use actix_web::{
    web::{self, Bytes},
    HttpResponse,
};
use serde::Serialize;
use serde_json::json;

use super::error_response;
use crate::auth::{AccessError, Caller, NewToken, TokenInfo};

#[derive(Serialize)]
struct CreatedToken {
    token: String,
    #[serde(flatten)]
    info: TokenInfo,
}

pub async fn list(caller: Caller) -> Result<HttpResponse, AccessError> {
    Ok(match caller.tokens()?.list() {
        Ok(items) => HttpResponse::Ok().json(json!({ "items": items })),
        Err(e) => error_response(e),
    })
}

/// Takes the body as JSON whatever its content type is, so that `curl -d` just works.
pub async fn create(caller: Caller, body: Bytes) -> Result<HttpResponse, AccessError> {
    let tokens = caller.tokens()?;
    let new: NewToken = match serde_json::from_slice(&body) {
        Ok(new) => new,
        Err(e) => return Ok(HttpResponse::BadRequest().body(e.to_string())),
    };
    Ok(match tokens.create(new).await {
        Ok((token, info)) => HttpResponse::Created()
            .insert_header(("Cache-Control", "no-store"))
            .json(CreatedToken { token, info }),
        Err(e) => error_response(e),
    })
}

pub async fn revoke(caller: Caller, id: web::Path<String>) -> Result<HttpResponse, AccessError> {
    Ok(match caller.tokens()?.revoke(id.into_inner()).await {
        Ok(true) => HttpResponse::NoContent().finish(),
        Ok(false) => HttpResponse::NotFound().body("Token not found"),
        Err(e) => error_response(e),
    })
}
