//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/interface.go and the
//! QueryPlanVersionProvider types in pkg/streamingpromql/planning.go.

use std::any::Any;
use std::sync::Arc;

use mimir_promql::Expr;

use super::{QueryParameters, QueryPlan, QueryPlanVersion, MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION};

/// Per-query state threaded through planning and materialization, standing in for the Go
/// `context.Context` of the request (tenant, request options, hints, stats, cancellation).
pub trait QueryContextValue: Any + Send + Sync {
    fn as_any(&self) -> &dyn Any;

    /// Go `requestoptions.OptionsFromContext(ctx).CacheDisabled`.
    fn cache_disabled(&self) -> bool {
        false
    }

    /// Go `stats.FromContext(ctx)`.
    fn query_stats(&self) -> Option<mimir_proto::statspb::SafeStats> {
        None
    }

    /// Go `user.ExtractOrgID(ctx)`.
    fn org_id(&self) -> Option<&str> {
        None
    }

    /// Go `stats.FromContext(ctx).AddSplitRangeVectors(count)`.
    fn add_split_range_vectors(&self, count: u32) {
        if let Some(stats) = self.query_stats() {
            stats.add_split_range_vectors(count);
        }
    }

    /// Go `querydetails.QueryDetailsFromContext(ctx)`'s results cache counters.
    fn add_results_cache_stats(&self, _stats: ResultsCacheStats) {}
}

/// The results cache counters of Go's `querydetails.QueryDetails`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResultsCacheStats {
    pub hit_count: i64,
    pub miss_count: i64,
    pub hit_bytes: i64,
    pub miss_bytes: i64,
    pub set_count: i64,
}

pub type QueryContext = Arc<dyn QueryContextValue>;

pub trait AstOptimizationPass: Send + Sync {
    fn name(&self) -> &str;
    fn apply(
        &self,
        ctx: Option<&QueryContext>,
        expr: Expr,
        params: &QueryParameters,
    ) -> Result<Expr, String>;
}

pub trait QueryPlanOptimizationPass: Send + Sync {
    fn name(&self) -> &str;
    fn apply(
        &self,
        ctx: Option<&QueryContext>,
        plan: QueryPlan,
        maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String>;
}

pub trait QueryPlanVersionProvider: Send + Sync {
    fn get_maximum_supported_query_plan_version(
        &self,
        ctx: Option<&QueryContext>,
    ) -> Result<QueryPlanVersion, String>;
}

/// Go `NewStaticQueryPlanVersionProvider`.
#[derive(Clone, Copy, Debug)]
pub struct StaticQueryPlanVersionProvider(pub QueryPlanVersion);

impl QueryPlanVersionProvider for StaticQueryPlanVersionProvider {
    fn get_maximum_supported_query_plan_version(
        &self,
        _ctx: Option<&QueryContext>,
    ) -> Result<QueryPlanVersion, String> {
        Ok(self.0)
    }
}

/// Go `NewMaximumSupportedVersionQueryPlanVersionProvider`.
pub fn maximum_supported_version_query_plan_version_provider() -> StaticQueryPlanVersionProvider {
    StaticQueryPlanVersionProvider(MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION)
}

/// The passes and version provider registered on a planner on top of its built-in passes
/// (Go `RegisterASTOptimizationPass` / `RegisterQueryPlanOptimizationPass`).
#[derive(Clone, Default)]
pub struct PlannerExtensions {
    /// Go registers range vector splitting from `NewQueryPlanner`, ahead of skip histogram
    /// decoding.
    pub range_vector_splitting:
        Option<Arc<crate::optimize::plan::rangevectorsplitting::planning::OptimizationPass>>,
    pub ast_passes: Vec<Arc<dyn AstOptimizationPass>>,
    pub plan_passes: Vec<Arc<dyn QueryPlanOptimizationPass>>,
    pub version_provider: Option<Arc<dyn QueryPlanVersionProvider>>,
}
