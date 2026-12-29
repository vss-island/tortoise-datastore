use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use prometheus::core::Collector;
use prometheus::proto::MetricFamily;
use prometheus::{Gauge, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, Opts};

use super::reply::Reply;
use crate::copying::Progress;
use crate::metrics::SECONDS;

/// Counts commands and connections.
pub struct RespMetrics {
    commands: IntCounterVec,
    seconds: HistogramVec,
    pub(super) connections: IntGauge,
    pub(super) copies: IntGauge,
    progress: Mutex<Vec<Weak<Progress>>>,
    pub(crate) following: IntGauge,
    /// Only set on a server that follows another one.
    heard_leader: Mutex<Option<Instant>>,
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
            progress: Mutex::default(),
            following: IntGauge::new(
                "tortoise_following",
                "Only on a copy: 1 if it is connected and gets each change, 0 if not.",
            )
            .expect(valid),
            heard_leader: Mutex::default(),
        }
    }
}

fn seconds(name: &str, help: &str, value: Duration) -> Vec<MetricFamily> {
    let gauge = Gauge::new(name, help).expect("the name is valid");
    gauge.set(value.as_secs_f64());
    gauge.collect()
}

impl RespMetrics {
    pub(crate) fn collect(&self) -> Vec<MetricFamily> {
        let mut families = [
            self.commands.collect(),
            self.seconds.collect(),
            self.connections.collect(),
            self.copies.collect(),
        ]
        .concat();
        if let Some(behind) = self.copies_behind() {
            families.extend(seconds(
                "tortoise_copy_behind_seconds",
                "Age of the oldest change that a connected copy lacks. The highest of all copies.",
                behind,
            ));
        }
        if let Some(silence) = self.leader_silence() {
            families.extend(self.following.collect());
            families.extend(seconds(
                "tortoise_following_silence_seconds",
                "Only on a copy: time since it last heard from the server that it follows.",
                silence,
            ));
        }
        families
    }

    pub(super) fn new_copy(&self) -> Arc<Progress> {
        let new = Arc::new(Progress::new());
        let mut all = self.progress.lock().unwrap();
        all.retain(|progress| progress.strong_count() > 0);
        all.push(Arc::downgrade(&new));
        new
    }

    /// Whether any copy has been connected since the start.
    pub(super) fn had_copies(&self) -> bool {
        !self.progress.lock().unwrap().is_empty()
    }

    /// How far the slowest connected copy is behind.
    fn copies_behind(&self) -> Option<Duration> {
        let all = self.progress.lock().unwrap();
        let connected = all.iter().filter_map(Weak::upgrade);
        connected.map(|progress| progress.behind()).max()
    }

    pub(crate) fn heard_leader(&self) {
        *self.heard_leader.lock().unwrap() = Some(Instant::now());
    }

    /// `None` on a server that doesn't follow another one.
    pub(super) fn leader_silence(&self) -> Option<Duration> {
        self.heard_leader.lock().unwrap().map(|at| at.elapsed())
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
