//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/querydetails/details.go.

use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime};

use mimir_proto::statspb::SafeStats;

/// QueryDetails is the per-request query metadata shared with middleware.
#[derive(Clone, Debug, Default)]
pub struct QueryDetails {
    pub querier_stats: SafeStats,
    pub start: Option<SystemTime>,
    pub end: Option<SystemTime>,
    pub min_t: Option<SystemTime>,
    pub max_t: Option<SystemTime>,
    pub step: Duration,
    pub lookback_delta: Duration,
    pub results_cache_miss_bytes: i64,
    pub results_cache_miss_count: i64,
    pub results_cache_hit_bytes: i64,
    pub results_cache_hit_count: i64,
    pub results_cache_set_count: i64,
    pub response_series_count: i64,
    pub response_samples_count: i64,
}

/// Shared, mutable query details stored in a request.
pub type SharedQueryDetails = Arc<RwLock<QueryDetails>>;

/// Request extension carrying the QueryDetails created by the transport handler.
#[derive(Clone, Debug, Default)]
pub struct QueryDetailsContext {
    pub details: SharedQueryDetails,
}

impl QueryDetailsContext {
    pub fn new_empty() -> Self {
        Self {
            details: Arc::new(RwLock::new(QueryDetails::default())),
        }
    }
}

/// Returns the query details from a request extension, if present.
pub fn query_details_from_extension<B>(request: &http::Request<B>) -> Option<SharedQueryDetails> {
    request
        .extensions()
        .get::<QueryDetailsContext>()
        .map(|ctx| ctx.details.clone())
}

/// Attaches empty query details to a request and returns the shared handle.
pub fn context_with_empty_details<B>(request: &mut http::Request<B>) -> SharedQueryDetails {
    let ctx = QueryDetailsContext::new_empty();
    let details = ctx.details.clone();
    let stats = details
        .read()
        .map(|d| d.querier_stats.clone())
        .unwrap_or_else(|poisoned| poisoned.into_inner().querier_stats.clone());
    request.extensions_mut().insert(ctx);
    request.extensions_mut().insert(stats);
    details
}

/// Go-compatible write lock helper.
pub fn details_lock(
    details: &SharedQueryDetails,
) -> std::sync::LockResult<std::sync::RwLockWriteGuard<'_, QueryDetails>> {
    details.write()
}

/// Go-compatible read lock helper.
pub fn details_read(
    details: &SharedQueryDetails,
) -> std::sync::LockResult<std::sync::RwLockReadGuard<'_, QueryDetails>> {
    details.read()
}
