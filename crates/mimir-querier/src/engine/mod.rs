//! Ported from github.com/grafana/mimir/pkg/querier/engine/config.go and query_tracker.go

use std::time::Duration;

use mimir_common::rootqueryid;
use mimir_streamingpromql::types::QueryTimeRange;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MimirQueryEngineConfig {
    pub enable_common_subexpression_elimination: bool,
    pub enable_subset_selector_elimination: bool,
    pub enable_range_query_range_vector_cse: bool,
    pub enable_narrow_binary_selectors: bool,
    pub enable_eliminate_deduplicate_and_merge: bool,
    pub enable_propagate_matchers: bool,
    pub enable_reduce_matchers: bool,
    pub enable_multi_aggregation: bool,
    pub enable_remove_statically_empty_expressions: bool,
}

impl Default for MimirQueryEngineConfig {
    fn default() -> Self {
        Self {
            enable_common_subexpression_elimination: true,
            enable_subset_selector_elimination: true,
            enable_range_query_range_vector_cse: true,
            enable_narrow_binary_selectors: false,
            enable_eliminate_deduplicate_and_merge: true,
            enable_propagate_matchers: false,
            enable_reduce_matchers: true,
            enable_multi_aggregation: true,
            enable_remove_statically_empty_expressions: true,
        }
    }
}

impl MimirQueryEngineConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.enable_subset_selector_elimination && !self.enable_common_subexpression_elimination
        {
            return Err(
                "cannot enable subset selector elimination without common subexpression elimination"
                    .into(),
            );
        }
        if self.enable_range_query_range_vector_cse
            && !self.enable_common_subexpression_elimination
        {
            return Err("cannot enable range query range vector common subexpression elimination without common subexpression elimination".into());
        }
        if self.enable_multi_aggregation && !self.enable_common_subexpression_elimination {
            return Err(
                "cannot enable multi-aggregation without common subexpression elimination".into(),
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub max_concurrent: usize,
    pub timeout: Duration,
    pub max_samples: usize,
    pub default_evaluation_interval: Duration,
    pub lookback_delta: Duration,
    pub enable_delayed_name_removal_prometheus_engine: bool,
    pub mimir_query_engine: MimirQueryEngineConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_concurrent: 8,
            timeout: Duration::from_secs(120),
            max_samples: 50_000_000,
            default_evaluation_interval: Duration::from_secs(60),
            lookback_delta: Duration::from_secs(300),
            enable_delayed_name_removal_prometheus_engine: false,
            mimir_query_engine: MimirQueryEngineConfig::default(),
        }
    }
}

impl Config {
    /// Returns the effective max concurrency, clamping values below 4 to 4 per Go flag semantics.
    pub fn effective_max_concurrent(&self) -> usize {
        self.max_concurrent.max(4)
    }

    pub fn validate(&self) -> Result<(), String> {
        self.mimir_query_engine.validate()
    }
}

pub fn generate_activity_description(
    tenant_id: Option<&str>,
    root_query_id: Option<&str>,
    trace_id: Option<&str>,
    query: &str,
    stage: &str,
    time_range: QueryTimeRange,
    include_time_range: bool,
) -> String {
    let mut out = String::new();
    let mut sep = "";
    if let Some(trace_id) = trace_id.filter(|id| !id.is_empty()) {
        out.push_str("traceID=");
        out.push_str(trace_id);
        sep = " ";
    }
    if let Some(tenant_id) = tenant_id.filter(|id| !id.is_empty()) {
        out.push_str(sep);
        out.push_str("tenant=");
        out.push_str(tenant_id);
        sep = " ";
    }
    let root_query_id = root_query_id
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .or_else(|| {
            let id = rootqueryid::id_from_context();
            (!id.is_empty()).then_some(id)
        });
    if let Some(root_query_id) = root_query_id {
        out.push_str(sep);
        out.push_str(rootqueryid::FIELD_NAME);
        out.push('=');
        out.push_str(&root_query_id);
        sep = " ";
    }
    if !stage.is_empty() {
        out.push_str(sep);
        out.push_str("stage=");
        out.push_str(stage);
        sep = " ";
    }
    if include_time_range {
        out.push_str(sep);
        if time_range.is_instant {
            out.push_str(&format!("instant_ts_ms={}", time_range.start_t));
        } else {
            out.push_str(&format!(
                "start_ts_ms={} end_ts_ms={} interval_ms={}",
                time_range.start_t, time_range.end_t, time_range.interval_milliseconds
            ));
        }
        sep = " ";
    }
    out.push_str(sep);
    out.push_str("query=");
    out.push_str(&format!("{query:?}"));
    out
}

#[derive(Clone, Default)]
pub struct QueryTracker {
    activity_tracker: Option<std::sync::Arc<mimir_common::activitytracker::ActivityTracker>>,
    next_id: std::sync::Arc<std::sync::atomic::AtomicU64>,
    active: std::sync::Arc<std::sync::Mutex<Vec<(u64, isize)>>>,
}

impl std::fmt::Debug for QueryTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryTracker")
            .field("has_activity_tracker", &self.activity_tracker.is_some())
            .field("active_count", &self.active_count())
            .finish()
    }
}

impl QueryTracker {
    pub fn with_activity_tracker(
        tracker: std::sync::Arc<mimir_common::activitytracker::ActivityTracker>,
    ) -> Self {
        Self {
            activity_tracker: Some(tracker),
            next_id: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            active: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }

    pub fn get_max_concurrent(&self) -> i64 {
        -1
    }

    pub fn insert(&self, query: &str) -> u64 {
        self.insert_with_details(query, "", false, QueryTimeRange::default())
    }

    pub fn insert_with_details(
        &self,
        query: &str,
        stage: &str,
        include_time_range: bool,
        time_range: QueryTimeRange,
    ) -> u64 {
        let tracker_idx = if let Some(tracker) = &self.activity_tracker {
            let query_owned = query.to_string();
            let stage_owned = stage.to_string();
            tracker.insert(move || {
                generate_activity_description(
                    None,
                    None,
                    None,
                    &query_owned,
                    &stage_owned,
                    time_range,
                    include_time_range,
                )
            })
        } else {
            -1
        };
        let id = self
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((id, tracker_idx));
        id
    }

    pub fn delete(&self, id: u64) {
        let tracker_idx = {
            let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
            active
                .iter()
                .position(|(candidate, _)| *candidate == id)
                .map(|pos| active.remove(pos).1)
        };
        if let (Some(tracker), Some(idx)) = (&self.activity_tracker, tracker_idx) {
            if idx >= 0 {
                tracker.delete(idx);
            }
        }
    }

    pub fn active_count(&self) -> usize {
        self.active.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}
