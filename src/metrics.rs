use std::time::Instant;

use actix_web::body::MessageBody;
use actix_web::dev::{ServiceRequest, ServiceResponse};
use actix_web::http::Method;
use actix_web::middleware::Next;
use actix_web::{web::Data, Error};
use prometheus::core::Collector;
use prometheus::proto::MetricFamily;
use prometheus::{HistogramOpts, HistogramVec, IntCounterVec, IntGauge, Opts};

/// Upper bounds of the histogram buckets, from a cached read to a disk that hangs.
pub const SECONDS: [f64; 13] = [
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 10.0,
];

/// Counts requests. All workers must share one.
pub struct HttpMetrics {
    requests: IntCounterVec,
    seconds: HistogramVec,
    in_progress: IntGauge,
}

impl Default for HttpMetrics {
    fn default() -> HttpMetrics {
        let requests = Opts::new(
            "tortoise_http_requests_total",
            "Answered requests. The route has no keys or branch names.",
        );
        let seconds = HistogramOpts::new(
            "tortoise_http_request_seconds",
            "Time from the head of a request to the start of its answer.",
        )
        .buckets(SECONDS.to_vec());
        let valid = "the names and labels are valid";
        HttpMetrics {
            requests: IntCounterVec::new(requests, &["method", "route", "status"]).expect(valid),
            seconds: HistogramVec::new(seconds, &["method", "route"]).expect(valid),
            in_progress: IntGauge::new(
                "tortoise_http_requests_in_progress",
                "Requests that have no answer yet.",
            )
            .expect(valid),
        }
    }
}

impl HttpMetrics {
    pub(crate) fn collect(&self) -> Vec<MetricFamily> {
        [
            self.requests.collect(),
            self.seconds.collect(),
            self.in_progress.collect(),
        ]
        .concat()
    }
}

/// Also counts down if the client goes away and the request is dropped.
pub(crate) struct InProgress(IntGauge);

impl InProgress {
    pub(crate) fn new(gauge: &IntGauge) -> InProgress {
        gauge.inc();
        InProgress(gauge.clone())
    }
}

impl Drop for InProgress {
    fn drop(&mut self) {
        self.0.dec();
    }
}

/// Middleware that records each request in the `HttpMetrics` of the app.
pub async fn record_requests(
    metrics: Data<HttpMetrics>,
    request: ServiceRequest,
    next: Next<impl MessageBody>,
) -> Result<ServiceResponse<impl MessageBody>, Error> {
    let started = Instant::now();
    let _in_progress = InProgress::new(&metrics.in_progress);
    // Clients choose the path and the method, so using those as they are would let them
    // create any number of time series.
    let route = request.match_pattern().unwrap_or_else(|| "none".into());
    let method = match request.method() {
        known @ (&Method::GET | &Method::PUT | &Method::POST | &Method::DELETE | &Method::HEAD) => {
            known.to_string()
        }
        _ => "other".to_string(),
    };

    let result = next.call(request).await;

    let status = match &result {
        Ok(response) => response.status(),
        Err(e) => e.as_response_error().status_code(),
    };
    metrics
        .requests
        .with_label_values(&[method.as_str(), &route, status.as_str()])
        .inc();
    metrics
        .seconds
        .with_label_values(&[method.as_str(), &route])
        .observe(started.elapsed().as_secs_f64());
    result
}
