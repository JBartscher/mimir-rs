//! Gap-based object-storage range partitioning.
//!
//! Ported from github.com/grafana/mimir/pkg/storegateway/partitioner.go.

#![allow(non_snake_case)]

use mimir_ring::kv::Registerer;
use prometheus::{Counter, Registry};

pub trait Partitioner: Send + Sync {
    fn partition(&self, length: usize, range: &dyn Fn(usize) -> (u64, u64)) -> Vec<Part>;
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Part {
    pub start: u64,
    pub end: u64,
    pub elem_rng: [usize; 2],
}

impl Part {
    /// Go-style accessors used by tests.
    pub fn Start(&self) -> u64 {
        self.start
    }
    pub fn End(&self) -> u64 {
        self.end
    }
    pub fn ElemRng(&self) -> [usize; 2] {
        self.elem_rng
    }
}

pub struct BlockPartitioners {
    pub chunks: Box<dyn Partitioner>,
    pub series: Box<dyn Partitioner>,
    pub postings: Box<dyn Partitioner>,
}

/// Go: newGapBasedPartitioners. Each partitioner registers its counters wrapped with
/// `data_type="chunks|series|postings"`.
pub fn new_gap_based_partitioners(
    max_gap_bytes_chunks: u64,
    max_gap_bytes_series: u64,
    max_gap_bytes_postings: u64,
    registry: Option<&Registry>,
) -> BlockPartitioners {
    let registerer = registry.map(Registerer::new);
    new_gap_based_partitioners_with_metrics(
        max_gap_bytes_chunks,
        max_gap_bytes_series,
        max_gap_bytes_postings,
        &BlockPartitionersMetrics::new(registerer.as_ref()),
    )
}

/// Builds partitioners that share already-registered counters, so the partitioners used by
/// every tenant store and block report into the same series (Go shares one set).
pub fn new_gap_based_partitioners_with_metrics(
    max_gap_bytes_chunks: u64,
    max_gap_bytes_series: u64,
    max_gap_bytes_postings: u64,
    metrics: &BlockPartitionersMetrics,
) -> BlockPartitioners {
    BlockPartitioners {
        chunks: Box::new(GapBasedPartitioner::with_counters(
            max_gap_bytes_chunks,
            metrics.chunks.clone(),
        )),
        series: Box::new(GapBasedPartitioner::with_counters(
            max_gap_bytes_series,
            metrics.series.clone(),
        )),
        postings: Box::new(GapBasedPartitioner::with_counters(
            max_gap_bytes_postings,
            metrics.postings.clone(),
        )),
    }
}

/// Counters of one gapBasedPartitioner.
#[derive(Clone, Default)]
pub struct PartitionerCounters {
    requested_bytes: Option<Counter>,
    requested_ranges: Option<Counter>,
    expanded_bytes: Option<Counter>,
    expanded_ranges: Option<Counter>,
    extended_ranges: Option<Counter>,
}

impl PartitionerCounters {
    /// Go newGapBasedPartitioner's promauto registrations. Registration failures are
    /// returned instead of silently dropping the counters.
    pub fn register(registerer: Option<&Registerer>) -> prometheus::Result<Self> {
        let Some(reg) = registerer else {
            return Ok(Self::default());
        };
        let make = |name: &str, help: &str| -> prometheus::Result<Option<Counter>> {
            let counter = Counter::with_opts(prometheus::Opts::new(name, help))?;
            reg.register(Box::new(counter.clone()))?;
            Ok(Some(counter))
        };
        Ok(Self {
            requested_bytes: make(
                "cortex_bucket_store_partitioner_requested_bytes_total",
                "Total size of byte ranges required to fetch from the storage before they are extended by the partitioner.",
            )?,
            expanded_bytes: make(
                "cortex_bucket_store_partitioner_expanded_bytes_total",
                "Total size of byte ranges required to fetch from the storage after they are extended by the partitioner.",
            )?,
            requested_ranges: make(
                "cortex_bucket_store_partitioner_requested_ranges_total",
                "Total number of byte ranges required to fetch from the storage before they are passed to the partitioner.",
            )?,
            expanded_ranges: make(
                "cortex_bucket_store_partitioner_expanded_ranges_total",
                "Total number of byte ranges returned by the partitioner after they've been combined together to reduce the number of bucket API calls.",
            )?,
            extended_ranges: make(
                "cortex_bucket_store_partitioner_extended_ranges_total",
                "Total number of byte ranges that were not adjacent or overlapping but were joined because they were closer than the configured maximum gap.",
            )?,
        })
    }
}

/// Counters of the three block partitioners, labelled by `data_type`.
#[derive(Clone, Default)]
pub struct BlockPartitionersMetrics {
    pub chunks: PartitionerCounters,
    pub series: PartitionerCounters,
    pub postings: PartitionerCounters,
}

impl BlockPartitionersMetrics {
    pub fn new(registerer: Option<&Registerer>) -> Self {
        let make = |data_type: &str| {
            let reg = registerer.map(|r| r.wrap_with([("data_type", data_type)]));
            match PartitionerCounters::register(reg.as_ref()) {
                Ok(counters) => counters,
                Err(err) => panic!("register {data_type} partitioner metrics: {err}"),
            }
        };
        Self {
            chunks: make("chunks"),
            series: make("series"),
            postings: make("postings"),
        }
    }
}

/// Go: gapBasedPartitioner.
pub struct GapBasedPartitioner {
    pub max_gap_bytes: u64,
    requested_bytes: Option<Counter>,
    requested_ranges: Option<Counter>,
    expanded_bytes: Option<Counter>,
    expanded_ranges: Option<Counter>,
    extended_ranges: Option<Counter>,
}

impl GapBasedPartitioner {
    /// Go: newGapBasedPartitioner.
    pub fn new(max_gap_bytes: u64, registry: Option<&Registry>) -> Self {
        let registerer = registry.map(Registerer::new);
        match PartitionerCounters::register(registerer.as_ref()) {
            Ok(counters) => Self::with_counters(max_gap_bytes, counters),
            Err(err) => panic!("register partitioner metrics: {err}"),
        }
    }

    pub fn with_counters(max_gap_bytes: u64, counters: PartitionerCounters) -> Self {
        Self {
            max_gap_bytes,
            requested_bytes: counters.requested_bytes,
            requested_ranges: counters.requested_ranges,
            expanded_bytes: counters.expanded_bytes,
            expanded_ranges: counters.expanded_ranges,
            extended_ranges: counters.extended_ranges,
        }
    }

    /// Go: partition (unexported core).
    pub fn partition_parts(
        &self,
        length: usize,
        range: &dyn Fn(usize) -> (u64, u64),
    ) -> (Vec<Part>, PartitionStats) {
        let mut parts = Vec::new();
        let mut stats = PartitionStats::default();
        let mut k = 0usize;
        while k < length {
            let j = k;
            k += 1;
            let (start, end) = range(j);
            let mut p = Part {
                start,
                end,
                elem_rng: [j, k],
            };
            stats.requested_bytes_total += p.end - p.start;
            while k < length {
                let (s, e) = range(k);
                if p.end >= s {
                    if p.end < e {
                        stats.requested_bytes_total += e - p.end;
                    }
                } else if p.end + self.max_gap_bytes >= s {
                    stats.extended_non_overlapping_ranges += 1;
                    stats.requested_bytes_total += e - s;
                } else {
                    break;
                }
                if p.end <= e {
                    p.end = e;
                }
                k += 1;
            }
            p.elem_rng = [j, k];
            parts.push(p);
        }
        (parts, stats)
    }
}

impl Partitioner for GapBasedPartitioner {
    fn partition(&self, length: usize, range: &dyn Fn(usize) -> (u64, u64)) -> Vec<Part> {
        let (parts, stats) = self.partition_parts(length, range);
        let expanded_bytes: u64 = parts.iter().map(|p| p.end - p.start).sum();
        if let Some(c) = &self.requested_bytes {
            c.inc_by(stats.requested_bytes_total as f64);
        }
        if let Some(c) = &self.expanded_bytes {
            c.inc_by(expanded_bytes as f64);
        }
        if let Some(c) = &self.requested_ranges {
            c.inc_by(length as f64);
        }
        if let Some(c) = &self.expanded_ranges {
            c.inc_by(parts.len() as f64);
        }
        if let Some(c) = &self.extended_ranges {
            c.inc_by(stats.extended_non_overlapping_ranges as f64);
        }
        parts
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PartitionStats {
    pub extended_non_overlapping_ranges: usize,
    pub requested_bytes_total: u64,
}
