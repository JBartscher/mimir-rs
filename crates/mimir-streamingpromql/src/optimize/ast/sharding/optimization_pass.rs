//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/optimization_pass.go

use std::rc::Rc;

use mimir_promql::Expr;

use super::astmapper::{contains_spun_off_subquery, ConcatSquasher, QueryShardSummer, Squasher};

#[derive(Clone, Debug)]
pub struct EstimatedSeriesCount {
    pub estimated_series_count: u64,
}

pub trait ShardingLimits {
    fn query_sharding_total_shards(&self, tenant: &str) -> i64;
    fn query_sharding_max_regexp_size_bytes(&self, tenant: &str) -> i64 {
        let _ = tenant;
        0
    }
    fn query_sharding_max_sharded_queries(&self, tenant: &str) -> i64 {
        let _ = tenant;
        0
    }
}

pub trait CardinalityEstimator {
    fn estimate_series_count(
        &self,
        original_expression: &str,
        expr: &Expr,
        time_range: crate::types::QueryTimeRange,
        lookback_delta_ms: i64,
    ) -> Result<Option<EstimatedSeriesCount>, String>;
}

pub struct OptimizationPass {
    pub limits: Box<dyn ShardingLimits>,
    pub max_series_per_shard: u64,
    pub estimator: Option<Box<dyn CardinalityEstimator>>,
    pub squasher: Rc<dyn Squasher>,
}

impl OptimizationPass {
    pub fn new(
        limits: Box<dyn ShardingLimits>,
        max_series_per_shard: u64,
        estimator: Option<Box<dyn CardinalityEstimator>>,
    ) -> Self {
        Self {
            limits,
            max_series_per_shard,
            estimator,
            squasher: Rc::new(ConcatSquasher),
        }
    }

    pub fn name(&self) -> &str {
        "Sharding"
    }

    #[allow(clippy::too_many_arguments)]
    pub fn apply(
        &self,
        expr: &mut Expr,
        time_range: crate::types::QueryTimeRange,
        lookback_delta_ms: i64,
        tenant: &str,
        requested_shard_count: i64,
        total_queries: i64,
        sharding_disabled: bool,
        original_expression: &str,
        hints: Option<&EstimatedSeriesCount>,
    ) -> Result<(), String> {
        if sharding_disabled || contains_spun_off_subquery(expr) {
            return Ok(());
        }

        if self.apply_to_evaluation_roots(
            expr,
            time_range,
            lookback_delta_ms,
            tenant,
            requested_shard_count,
            total_queries,
            original_expression,
            hints,
        )? {
            return Ok(());
        }

        let series_count = match &self.estimator {
            Some(estimator) => estimator.estimate_series_count(
                original_expression,
                expr,
                time_range,
                lookback_delta_ms,
            )?,
            None => hints.cloned(),
        };
        self.shard(
            expr,
            time_range,
            tenant,
            requested_shard_count,
            total_queries,
            series_count,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_to_evaluation_roots(
        &self,
        expr: &mut Expr,
        time_range: crate::types::QueryTimeRange,
        lookback_delta_ms: i64,
        tenant: &str,
        requested_shard_count: i64,
        total_queries: i64,
        original_expression: &str,
        hints: Option<&EstimatedSeriesCount>,
    ) -> Result<bool, String> {
        let mut found = false;
        self.visit_evaluation_roots(
            expr,
            time_range,
            lookback_delta_ms,
            tenant,
            requested_shard_count,
            total_queries,
            original_expression,
            hints,
            &mut found,
        )?;
        Ok(found)
    }

    #[allow(clippy::too_many_arguments)]
    fn visit_evaluation_roots(
        &self,
        expr: &mut Expr,
        time_range: crate::types::QueryTimeRange,
        lookback_delta_ms: i64,
        tenant: &str,
        requested_shard_count: i64,
        total_queries: i64,
        original_expression: &str,
        hints: Option<&EstimatedSeriesCount>,
        found: &mut bool,
    ) -> Result<(), String> {
        if let Expr::Call(call) = expr {
            if call.func.name == crate::planning::core::VECTOR_EVALUATION_ROOT_FUNCTION_NAME
                || call.func.name == crate::planning::core::SCALAR_EVALUATION_ROOT_FUNCTION_NAME
            {
                *found = true;
                if let Some(inner) = call.args.0.first_mut() {
                    let series_count = match &self.estimator {
                        Some(estimator) => estimator.estimate_series_count(
                            original_expression,
                            inner,
                            time_range,
                            lookback_delta_ms,
                        )?,
                        None => hints.cloned(),
                    };
                    self.shard(
                        inner,
                        time_range,
                        tenant,
                        requested_shard_count,
                        total_queries,
                        series_count,
                    )?;
                }
                return Ok(());
            }
        }

        let children_time_range = match expr {
            Expr::Subquery(s) => {
                crate::planning::core::subquery_children_time_range_with_offset_ms(
                    time_range,
                    std::time::Duration::from_nanos(s.range_ns.max(0) as u64),
                    std::time::Duration::from_nanos(s.step_ns.max(1) as u64),
                    s.original_offset_ns / 1_000_000,
                    s.timestamp,
                )
            }
            _ => time_range,
        };

        for child in super::astmapper::children_mut(expr) {
            self.visit_evaluation_roots(
                child,
                children_time_range,
                lookback_delta_ms,
                tenant,
                requested_shard_count,
                total_queries,
                original_expression,
                hints,
                found,
            )?;
        }
        Ok(())
    }

    fn shard(
        &self,
        expr: &mut Expr,
        _time_range: crate::types::QueryTimeRange,
        tenant: &str,
        requested_shard_count: i64,
        total_queries: i64,
        series_count: Option<EstimatedSeriesCount>,
    ) -> Result<(), String> {
        let mut total_shards = self.limits.query_sharding_total_shards(tenant).max(0);
        if total_shards <= 1 {
            return Ok(());
        }

        if requested_shard_count > 0 {
            total_shards = requested_shard_count;
        }

        if let Some(series_count) = &series_count {
            if let Some(estimated) = series_count
                .estimated_series_count
                .checked_div(self.max_series_per_shard)
            {
                total_shards = total_shards.min(estimated as i64 + 1);
            }
        }

        let analysis = super::astmapper::ShardingAnalyzer.analyze(expr)?;
        if !analysis.will_shard_all_selectors || analysis.sharded_selectors == 0 {
            return Ok(());
        }
        let num_shardable_legs = analysis.sharded_selectors as i64;

        let max_sharded_queries = self.limits.query_sharding_max_sharded_queries(tenant);
        if max_sharded_queries > 0 {
            let total_queries = total_queries.max(1);
            total_shards = (total_shards.max(1))
                .min((max_sharded_queries / total_queries) / num_shardable_legs);
            total_shards = total_shards.max(1);
        }

        if total_shards > 1 {
            total_shards = next_power_of_two(total_shards);
        }

        if total_shards <= 1 {
            return Ok(());
        }

        let mut summer = QueryShardSummer::new(total_shards as usize, Rc::clone(&self.squasher));
        summer.map(expr)?;
        if summer.sharded_queries.get() == 0 {
            return Ok(());
        }
        Ok(())
    }
}

fn next_power_of_two(value: i64) -> i64 {
    if value <= 1 {
        return 1;
    }
    let mut power = 1i64;
    while power < value {
        power = power.saturating_mul(2);
    }
    power
}
