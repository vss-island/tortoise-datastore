use std::time::Instant;

use prometheus::core::Collector;
use prometheus::proto::MetricFamily;
use prometheus::{HistogramOpts, HistogramVec, IntCounterVec, IntGauge, Opts};

use super::reply::Reply;
use crate::metrics::SECONDS;

/// Counts commands and connections.
pub struct RespMetrics {
    commands: IntCounterVec,
    seconds: HistogramVec,
    pub(super) connections: IntGauge,
    pub(super) copies: IntGauge,
}

impl Default for RespMetrics {
    fn default() -> RespMetrics {
        let commands = Opts::new(
            "tortoise_resp_commands_total",
            "Answered commands. The result is ok or the first word of the error.",
        );
        let seconds = HistogramOpts::new(
            "tortoise_resp_command_seconds",
            "Time from reading a command to having its answer.",
        )
        .buckets(SECONDS.to_vec());
        let valid = "the names and labels are valid";
        RespMetrics {
            commands: IntCounterVec::new(commands, &["command", "result"]).expect(valid),
            seconds: HistogramVec::new(seconds, &["command"]).expect(valid),
            connections: IntGauge::new("tortoise_resp_connections", "Connected clients.")
                .expect(valid),
            copies: IntGauge::new(
                "tortoise_copies",
                "Servers that are connected to be a copy of this one.",
            )
            .expect(valid),
        }
    }
}

impl RespMetrics {
    pub(crate) fn collect(&self) -> Vec<MetricFamily> {
        [
            self.commands.collect(),
            self.seconds.collect(),
            self.connections.collect(),
            self.copies.collect(),
        ]
        .concat()
    }

    /// `command` must come from a fixed list, or clients could create any number of time series.
    pub(super) fn record(&self, command: &'static str, started: Instant, reply: &Reply) {
        let result = match reply {
            Reply::Failure(failure) => failure.code,
            _ => "ok",
        };
        self.commands.with_label_values(&[command, result]).inc();
        self.seconds
            .with_label_values(&[command])
            .observe(started.elapsed().as_secs_f64());
    }
}
