//! Query resource limiters.
//!
//! Ported from github.com/grafana/mimir/pkg/storegateway/limiter.go.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use mimir_config::limits::LimitError;
use prometheus::Counter;

pub trait ChunksLimiter: Send + Sync {
    fn reserve(&self, num: u64) -> Result<(), LimiterError>;
}

pub trait SeriesLimiter: Send + Sync {
    fn reserve(&self, num: u64) -> Result<(), LimiterError>;
}

pub type ChunksLimiterFactory = Arc<dyn Fn(Counter) -> Arc<dyn ChunksLimiter> + Send + Sync>;
pub type SeriesLimiterFactory = Arc<dyn Fn(Counter) -> Arc<dyn SeriesLimiter> + Send + Sync>;

/// Go: Limiter.
pub struct Limiter {
    limit: u64,
    reserved: AtomicU64,
    limit_error_msg: String,
    failed_counter: Counter,
    failed_once: OnceLock<()>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LimiterError {
    pub message: String,
    pub http_status: u16,
}

/// Go `httpgrpc.Error(422, msg).Error()`.
impl fmt::Display for LimiterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "rpc error: code = Code({}) desc = {}",
            self.http_status, self.message
        )
    }
}

impl std::error::Error for LimiterError {}

impl Limiter {
    /// Go: NewLimiter. A limit of 0 disables the limiter.
    pub fn new(
        limit: u64,
        failed_counter: Counter,
        limit_error_func: Option<fn(u64) -> LimitError>,
    ) -> Self {
        let limit_error_msg = limit_error_func
            .map(|f| f(limit).to_string())
            .unwrap_or_default();
        Self {
            limit,
            reserved: AtomicU64::new(0),
            limit_error_msg,
            failed_counter,
            failed_once: OnceLock::new(),
        }
    }

    pub fn reserved(&self) -> u64 {
        self.reserved.load(Ordering::SeqCst)
    }
}

impl ChunksLimiter for Limiter {
    fn reserve(&self, num: u64) -> Result<(), LimiterError> {
        if self.limit == 0 {
            return Ok(());
        }
        if self.reserved.fetch_add(num, Ordering::SeqCst) + num > self.limit {
            if self.failed_once.set(()).is_ok() {
                self.failed_counter.inc();
            }
            return Err(LimiterError {
                message: self.limit_error_msg.clone(),
                http_status: 422,
            });
        }
        Ok(())
    }
}

impl SeriesLimiter for Limiter {
    fn reserve(&self, num: u64) -> Result<(), LimiterError> {
        ChunksLimiter::reserve(self, num)
    }
}

const CARDINALITY_STRATEGY: &str = "Consider reducing the time range and/or number of series selected by the query. One way to reduce the number of selected series is to add more label matchers to the query";

/// Go: pkg/util/limiter.NewMaxSeriesHitLimitError.
pub fn new_max_series_hit_limit_error(max_series_per_query: u64) -> LimitError {
    LimitError(mimir_common::errors::MAX_SERIES_PER_QUERY.message_with_strategy_and_per_tenant_limit_config(
        &format!("the query exceeded the maximum number of series (limit: {max_series_per_query} series)"),
        CARDINALITY_STRATEGY,
        "querier.max-fetched-series-per-query",
        &[],
    ))
}

/// Go: pkg/util/limiter.NewMaxChunksPerQueryLimitError.
pub fn new_max_chunks_per_query_limit_error(max_chunks_per_query: u64) -> LimitError {
    LimitError(mimir_common::errors::MAX_CHUNKS_PER_QUERY.message_with_strategy_and_per_tenant_limit_config(
        &format!("the query exceeded the maximum number of chunks (limit: {max_chunks_per_query} chunks)"),
        CARDINALITY_STRATEGY,
        "querier.max-fetched-chunks-per-query",
        &[],
    ))
}

/// Go: NewChunksLimiterFactory.
pub fn new_chunks_limiter_factory(
    limits_extractor: Arc<dyn Fn() -> u64 + Send + Sync>,
) -> ChunksLimiterFactory {
    Arc::new(move |failed_counter| {
        Arc::new(Limiter::new(
            limits_extractor(),
            failed_counter,
            Some(new_max_chunks_per_query_limit_error),
        ))
    })
}

/// Go: NewSeriesLimiterFactory.
pub fn new_series_limiter_factory(
    limits_extractor: Arc<dyn Fn() -> u64 + Send + Sync>,
) -> SeriesLimiterFactory {
    Arc::new(move |failed_counter| {
        Arc::new(Limiter::new(
            limits_extractor(),
            failed_counter,
            Some(new_max_series_hit_limit_error),
        ))
    })
}
