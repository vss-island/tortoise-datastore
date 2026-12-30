use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};

use prometheus::core::Collector;
use prometheus::proto::MetricFamily;
use prometheus::{Histogram, HistogramOpts, IntCounter, IntGauge};

use super::blocks::BlockCache;
use super::branches::Branches;
use super::vectors::PartCache;
use super::wal::Wal;

/// What the writer thread counts, for `LsmEngine::metrics`.
pub struct EngineMetrics {
    log_failed: AtomicBool,
    next_batch: AtomicU64,
    log_bytes: IntGauge,
    pub log_write_seconds: Histogram,
    pub log_rewrite_seconds: Histogram,
    pub log_write_failures: IntCounter,
    pub merges: IntCounter,
    pub data_file_failures: IntCounter,
}

impl Default for EngineMetrics {
    fn default() -> EngineMetrics {
        EngineMetrics {
            log_failed: AtomicBool::new(false),
            next_batch: AtomicU64::new(0),
            log_bytes: gauge("tortoise_log_bytes", "Size of the write-ahead log."),
            log_write_seconds: histogram(
                "tortoise_log_write_seconds",
                "Time to write a batch of changes to the log and sync it.",
            ),
            log_rewrite_seconds: histogram(
                "tortoise_log_rewrite_seconds",
                "Time to shorten the log. No change is saved meanwhile.",
            ),
            log_write_failures: counter(
                "tortoise_log_write_failures_total",
                "Failed attempts to write or shorten the log.",
            ),
            merges: counter(
                "tortoise_data_file_merges_total",
                "Merges of data files that were completed.",
            ),
            data_file_failures: counter(
                "tortoise_data_file_failures_total",
                "Failed attempts to write or merge data files. They are tried again.",
            ),
        }
    }
}

impl EngineMetrics {
    pub fn log_changed(&self, log: &Wal) {
        self.log_failed.store(log.failed(), SeqCst);
        self.next_batch.store(log.next_batch(), SeqCst);
        self.log_bytes.set(log.len() as i64);
    }

    pub fn log_failed(&self) -> bool {
        self.log_failed.load(SeqCst)
    }

    /// The number of the next batch of changes.
    pub fn next_batch(&self) -> u64 {
        self.next_batch.load(SeqCst)
    }

    pub fn collect(
        &self,
        branches: &Branches,
        vectors: &PartCache,
        blocks: &BlockCache,
        writable: bool,
    ) -> Vec<MetricFamily> {
        let current = |name, help, value| {
            let gauge = gauge(name, help);
            gauge.set(value);
            gauge.collect()
        };
        let vector_reads = counter(
            "tortoise_vector_reads_total",
            "Parts of data files that searches had to read, because they were not in memory.",
        );
        vector_reads.inc_by(vectors.loads());
        let block_hits = counter(
            "tortoise_block_hits_total",
            "Blocks of data files that reads of single keys found in memory.",
        );
        let (hits, misses) = blocks.hits_and_misses();
        block_hits.inc_by(hits);
        let block_reads = counter(
            "tortoise_block_reads_total",
            "Blocks of data files that reads of single keys had to read, because they were not in memory.",
        );
        block_reads.inc_by(misses);
        let (mut files, mut bytes, mut unpacked_bytes) = (0, 0, 0);
        for (size, unpacked_size) in branches.file_sizes() {
            files += 1;
            bytes += size;
            unpacked_bytes += unpacked_size;
        }
        [
            current(
                "tortoise_writable",
                "1 if changes can be saved, 0 if the server must be restarted.",
                i64::from(writable),
            ),
            current(
                "tortoise_branches",
                "Branches, including main.",
                branches.count() as i64,
            ),
            current("tortoise_data_files", "Data files in use.", files),
            current(
                "tortoise_data_file_bytes",
                "Total size of the data files in use.",
                bytes as i64,
            ),
            current(
                "tortoise_uncompressed_bytes",
                "Size of the records in the data files in use, without compression.",
                unpacked_bytes as i64,
            ),
            current(
                "tortoise_vector_memory_bytes",
                "Memory used for vectors and their words, so that searches need not read them again.",
                vectors.bytes() as i64,
            ),
            current(
                "tortoise_block_memory_bytes",
                "Memory used for blocks of data files, so that reads need not get them again.",
                blocks.bytes() as i64,
            ),
            current(
                "tortoise_recent_bytes",
                "Memory for changes that are not in a data file yet.",
                branches.memory.used() as i64,
            ),
            self.log_bytes.collect(),
            self.log_write_seconds.collect(),
            self.log_rewrite_seconds.collect(),
            self.log_write_failures.collect(),
            self.merges.collect(),
            self.data_file_failures.collect(),
            vector_reads.collect(),
            block_hits.collect(),
            block_reads.collect(),
        ]
        .concat()
    }
}

fn gauge(name: &str, help: &str) -> IntGauge {
    IntGauge::new(name, help).expect("the name is valid")
}

fn counter(name: &str, help: &str) -> IntCounter {
    IntCounter::new(name, help).expect("the name is valid")
}

fn histogram(name: &str, help: &str) -> Histogram {
    let options = HistogramOpts::new(name, help).buckets(crate::metrics::SECONDS.to_vec());
    Histogram::with_opts(options).expect("the name and buckets are valid")
}
