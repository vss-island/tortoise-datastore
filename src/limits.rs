use std::time::Duration;

use actix_web::body::{BoxBody, MessageBody};
use actix_web::dev::{Payload, ServiceRequest, ServiceResponse};
use actix_web::http::header::RETRY_AFTER;
use actix_web::middleware::Next;
use actix_web::web::{Bytes, Data};
use actix_web::{Error, HttpResponse};
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::auth::is_open;

/// How long a client may take to send the body of a request.
const BODY_TIMEOUT: Duration = Duration::from_secs(30);

/// How many conditions, and how many changes, one update can have. The writer thread looks up
/// each of their keys while other writes wait.
pub(crate) const MAX_KEYS: usize = 1000;
/// Longer keys might not fit into a URL, so other requests couldn't use them.
pub(crate) const MAX_KEY_LEN: usize = 16 * 1024;
/// Requests over HTTP are limited to less, as that is what actix accepts.
pub(crate) const MAX_VALUE_LEN: usize = 4 * 1024 * 1024;

/// How much work the server takes on at once. All workers must share one.
pub struct Limits {
    requests: Semaphore,
    body_timeout: Duration,
}

impl Limits {
    pub fn new(max_requests: usize) -> Limits {
        Limits {
            requests: Semaphore::new(max_requests.min(Semaphore::MAX_PERMITS)),
            body_timeout: BODY_TIMEOUT,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_timeout(max_requests: usize, body_timeout: Duration) -> Limits {
        Limits {
            body_timeout,
            ..Limits::new(max_requests)
        }
    }

    /// How long a client may take to send a request.
    pub(crate) fn body_timeout(&self) -> Duration {
        self.body_timeout
    }

    /// The place of one request, until it is dropped. `None` if all are taken.
    pub(crate) fn try_start(&self) -> Option<SemaphorePermit<'_>> {
        self.requests.try_acquire().ok()
    }
}

/// Middleware that refuses requests above the `Limits` of the app. Refusing at once keeps
/// memory bounded, and the requests that were accepted fast.
pub async fn limit_requests(
    limits: Data<Limits>,
    mut request: ServiceRequest,
    next: Next<impl MessageBody + 'static>,
) -> Result<ServiceResponse<BoxBody>, Error> {
    // These must work above all when the server is busy, and they are cheap.
    if is_open(request.path()) || request.path() == "/metrics" {
        return Ok(next.call(request).await?.map_into_boxed_body());
    }
    let Some(_permit) = limits.try_start() else {
        let response = HttpResponse::ServiceUnavailable()
            .insert_header((RETRY_AFTER, "1"))
            .body("Too many requests at once, try again later");
        return Ok(request.into_response(response));
    };
    // Reads the body here, so that a client that stops sending can't keep its place forever.
    let body = request.extract::<Bytes>();
    let Ok(body) = tokio::time::timeout(limits.body_timeout, body).await else {
        let response = HttpResponse::RequestTimeout().body("The request body took too long");
        return Ok(request.into_response(response));
    };
    request.set_payload(Payload::from(body?));
    Ok(next.call(request).await?.map_into_boxed_body())
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::http::StatusCode;
    use actix_web::middleware::from_fn;
    use actix_web::test::{call_service, init_service, read_body, TestRequest};
    use actix_web::{web, App};
    use std::future::pending;

    macro_rules! app {
        ($limits:expr) => {
            init_service(
                App::new()
                    .app_data(Data::new($limits))
                    .wrap(from_fn(limit_requests))
                    .route("/echo", web::post().to(|body: Bytes| async { body }))
                    .route("/health", web::get().to(|| async { "ok" }))
                    .route(
                        "/hang",
                        web::get().to(|| async {
                            pending::<()>().await;
                            "never"
                        }),
                    ),
            )
            .await
        };
    }

    #[actix_web::test]
    async fn refuses_requests_above_the_limit_until_one_ends() {
        let app = app!(Limits::new(1));
        let echo = || {
            TestRequest::post()
                .uri("/echo")
                .set_payload("hi")
                .to_request()
        };
        let mut hanging = Box::pin(call_service(
            &app,
            TestRequest::get().uri("/hang").to_request(),
        ));
        let waited = tokio::time::timeout(Duration::from_millis(20), &mut hanging).await;
        assert!(waited.is_err());

        let refused = call_service(&app, echo()).await;
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(refused.headers().get(RETRY_AFTER).unwrap(), "1");
        let health = TestRequest::get().uri("/health").to_request();
        assert_eq!(call_service(&app, health).await.status(), StatusCode::OK);

        // As when the client disconnects.
        drop(hanging);
        let accepted = call_service(&app, echo()).await;
        assert_eq!(accepted.status(), StatusCode::OK);
        assert_eq!(read_body(accepted).await, "hi");
    }

    #[actix_web::test]
    async fn gives_up_on_a_body_that_does_not_arrive() {
        let app = app!(Limits {
            body_timeout: Duration::from_millis(20),
            ..Limits::new(1)
        });
        let request = TestRequest::post().uri("/echo").to_request();
        let never: Payload = Payload::Stream {
            payload: Box::pin(futures_util::stream::pending()),
        };
        let (request, _) = request.replace_payload(never);
        let response = call_service(&app, request).await;
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    }
}
