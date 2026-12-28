use prometheus::IntGauge;

/// Upper bounds of the histogram buckets, from a cached read to a disk that hangs.
pub const SECONDS: [f64; 13] = [
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 10.0,
];

/// Also counts down if the task that it is part of is cancelled.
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
