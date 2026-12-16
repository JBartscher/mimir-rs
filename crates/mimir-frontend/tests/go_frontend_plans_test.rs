//! Ported from github.com/grafana/mimir/pkg/mimir/modules.go (createQueryFrontendQueryPlanner):
//! the plans the query-frontend sends to queriers with remote execution, sharding and subquery
//! spin-off inside MQE, planned by Go (testdata/ours/go_frontend_plans/generate.go) for a corpus
//! of queries, shard counts, cardinality estimates and querier plan versions, must print and
//! encode byte-for-byte the same with the Rust planner.

use std::sync::Arc;

use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::mqe_sharding::{
    CardinalityEstimator, ShardingOptimizationPass,
};
use mimir_frontend::querymiddleware::mqe_subqueryspinoff::SubquerySpinOffOptimizationPass;
use mimir_frontend::querymiddleware::querysharding::QuerySharder;
use mimir_frontend::querymiddleware::roundtrip::Context;
use mimir_frontend::querymiddleware::subqueryspinoff::metrics::Metrics as SpinOffMetrics;
use mimir_frontend::querymiddleware::subqueryspinoff::Options as SpinOffOptions;
use mimir_frontend::querymiddleware::{EstimatedSeriesCount, Hints};
use mimir_frontend::v2::frontend::{context_with_user, RequestContext};
use mimir_frontend::v2::remoteexec::RemoteExecutionQueryContext;
use mimir_streamingpromql::engine::QueryPlanner;
use mimir_streamingpromql::optimize::plan::remoteexec::OptimizationPass as RemoteExecutionPass;
use mimir_streamingpromql::planning::{
    default_query_plan_encoding_options, QueryContext, QueryPlanVersion,
    StaticQueryPlanVersionProvider,
};
use mimir_streamingpromql::types::QueryTimeRange;
use mimir_streamingpromql::EngineOptions;
use prost::Message;

fn fixture() -> serde_json::Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/testdata/ours/go_frontend_plans/go_frontend_plans.json"
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// createQueryFrontendQueryPlanner's pass registration: remote execution, subquery spin-off, then
/// sharding.
fn planner(variant: &serde_json::Value) -> QueryPlanner {
    let opts = EngineOptions::default();
    let limits = Arc::new(MockLimits {
        total_shards: variant["total_shards"].as_u64().unwrap() as usize,
        max_sharded_queries: 128,
        max_regexp_size_bytes: 4096,
        subquery_spin_off_enabled: true,
        ..MockLimits::default()
    });
    let mut planner = QueryPlanner::new(opts.clone());
    planner.set_query_plan_version_provider(Arc::new(StaticQueryPlanVersionProvider(
        QueryPlanVersion(variant["max_version"].as_u64().unwrap()),
    )));
    planner.register_query_plan_optimization_pass(Arc::new(RemoteExecutionPass::new()));
    planner.register_ast_optimization_pass(Arc::new(SubquerySpinOffOptimizationPass::new(
        limits.clone(),
        Arc::clone(&opts.no_step_subquery_interval_fn.0),
        SpinOffOptions::default(),
        SpinOffMetrics::new(None),
    )));
    let target_series_per_shard = variant["target_series_per_shard"].as_u64().unwrap();
    let estimator = if target_series_per_shard > 0 {
        CardinalityEstimator::RequestHints
    } else {
        CardinalityEstimator::None
    };
    planner.register_ast_optimization_pass(Arc::new(ShardingOptimizationPass::new(
        QuerySharder::new(limits, target_series_per_shard, Default::default()),
        estimator,
    )));
    planner
}

fn query_context(tenant: &str, variant: &serde_json::Value) -> QueryContext {
    let estimated = variant["estimated_series_count"].as_u64().unwrap();
    let hints = (estimated > 0).then_some(Hints {
        total_queries: 0,
        estimated_series_count: Some(EstimatedSeriesCount {
            estimated_series_count: estimated,
        }),
    });
    Arc::new(RemoteExecutionQueryContext::new(
        context_with_user(&RequestContext::background(), tenant),
        Context::background().with_tenant(tenant),
        Default::default(),
        hints,
    ))
}

#[test]
fn rust_frontend_plans_remote_execution_like_go() {
    let fixture = fixture();
    let tenant = fixture["tenant"].as_str().unwrap();
    let variants = fixture["variants"].as_array().unwrap();
    let instant = QueryTimeRange::new_instant(fixture["instant_ms"].as_i64().unwrap());
    let range = QueryTimeRange::new_range(
        fixture["start_ms"].as_i64().unwrap(),
        fixture["end_ms"].as_i64().unwrap(),
        fixture["step_ms"].as_i64().unwrap(),
    );
    let lookback_delta_ms = fixture["lookback_delta_ms"].as_i64().unwrap();

    let mut checked = 0;
    let mut failures = Vec::new();
    for entry in fixture["plans"].as_array().unwrap() {
        let expr = entry["expr"].as_str().unwrap();
        let is_instant = entry["instant"].as_bool().unwrap();
        let time_range = if is_instant { instant } else { range };
        for variant_idx in entry["variants"].as_array().unwrap() {
            let variant = &variants[variant_idx.as_u64().unwrap() as usize];
            let context = format!(
                "{expr} (instant={is_instant}, {})",
                variant["name"].as_str().unwrap()
            );
            checked += 1;
            let ctx = query_context(tenant, variant);
            let result = planner(variant).new_query_plan_with_context(
                expr,
                time_range,
                lookback_delta_ms,
                false,
                Vec::new(),
                Some(&ctx),
            );
            if let Some(go_error) = entry["error"].as_str() {
                if let Ok(plan) = result {
                    failures.push(format!(
                        "{context}: Go failed with {go_error:?}, Rust planned:\n{plan}"
                    ));
                }
                continue;
            }
            let plan = match result {
                Ok(plan) => plan,
                Err(err) => {
                    failures.push(format!("{context}: Rust failed: {err}"));
                    continue;
                }
            };
            let go_plan = entry["plan"].as_str().unwrap();
            if plan.to_string() != go_plan {
                failures.push(format!(
                    "{context}: plan differs\n--- Go\n{go_plan}\n--- Rust\n{plan}"
                ));
                continue;
            }
            if plan.version.0 != entry["version"].as_u64().unwrap() {
                failures.push(format!(
                    "{context}: plan version {} differs from Go's {}",
                    plan.version, entry["version"]
                ));
            }
            let (encoded, _) = plan
                .to_encoded_plan(default_query_plan_encoding_options(), &[])
                .unwrap();
            let encoded = hex(&encoded.encode_to_vec());
            if encoded != entry["plan_hex"].as_str().unwrap() {
                failures.push(format!(
                    "{context}: encoded plan differs\n--- Go\n{}\n--- Rust\n{encoded}",
                    entry["plan_hex"].as_str().unwrap()
                ));
            }
        }
    }
    assert!(checked > 300, "only {checked} plans checked");
    assert!(
        failures.is_empty(),
        "{} of {checked} plans differ from Go:\n\n{}",
        failures.len(),
        failures
            .iter()
            .take(10)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n\n")
    );
}
