use actix_web::{web::Data, HttpResponse, Responder};
use prometheus::TextEncoder;
use tracing::error;

use crate::auth::{Access, AccessError, Caller};
use crate::{HttpMetrics, LsmEngine, RespMetrics};

/// Fails only if a restart is needed, so that it can be used to trigger one.
pub async fn health(engine: Data<LsmEngine>) -> impl Responder {
    if engine.is_writable() {
        HttpResponse::Ok().body("ok")
    } else {
        HttpResponse::ServiceUnavailable()
            .body("Changes can't be saved until the server is restarted")
    }
}

pub async fn metrics(
    caller: Caller,
    http: Option<Data<HttpMetrics>>,
    resp: Option<Data<RespMetrics>>,
) -> Result<HttpResponse, AccessError> {
    let mut families = caller.store(Access::Read)?.metrics();
    if let Some(http) = http {
        families.extend(http.collect());
    }
    if let Some(resp) = resp {
        families.extend(resp.collect());
    }
    // Before a request is answered there is nothing to report about requests, and the
    // encoder refuses empty families.
    families.retain(|family| !family.get_metric().is_empty());
    Ok(match TextEncoder::new().encode_to_string(&families) {
        Ok(text) => HttpResponse::Ok()
            .content_type("text/plain; version=0.0.4; charset=utf-8")
            .body(text),
        Err(e) => {
            error!("Could not write metrics: {}", e);
            HttpResponse::InternalServerError().body("Could not write metrics")
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::http::StatusCode;
    use actix_web::test::{call_and_read_body, call_service, init_service, TestRequest};
    use actix_web::App;

    #[actix_web::test]
    async fn reports_a_log_that_can_not_be_written_any_more() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::with_unwritable_log(dir.path());
        let app = init_service(
            App::new()
                .app_data(Data::new(engine.clone()))
                .app_data(Data::new(crate::AccessControl::disabled()))
                .configure(crate::configure),
        )
        .await;
        let get = |uri| TestRequest::get().uri(uri).to_request();
        assert_eq!(
            call_service(&app, get("/health")).await.status(),
            StatusCode::OK
        );

        assert!(engine.put("a".into(), "v".into()).await.is_err());

        assert_eq!(
            call_service(&app, get("/health")).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let body = call_and_read_body(&app, get("/metrics")).await;
        let text = std::str::from_utf8(&body).unwrap();
        for line in ["tortoise_writable 0", "tortoise_log_write_failures_total 1"] {
            assert!(text.lines().any(|l| l == line), "no {line} in {text}");
        }
    }
}
