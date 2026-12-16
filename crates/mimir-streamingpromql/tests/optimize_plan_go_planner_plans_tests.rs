//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go
//! and optimize/plan/multiaggregation/optimization_pass_test.go: every expression of those tests,
//! planned by Go's NewQueryPlanner under the option and query plan version combinations the passes
//! gate on (testdata/ours/go_encoded_plans/generate_planner.go), must plan, print and encode
//! byte-for-byte the same with the Rust planner.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_streamingpromql::engine::QueryPlanner;
use mimir_streamingpromql::planning::{
    default_query_plan_encoding_options, QueryPlanVersion, StaticQueryPlanVersionProvider,
};
use mimir_streamingpromql::types::QueryTimeRange;
use mimir_streamingpromql::EngineOptions;
use prost::Message;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn fixture() -> serde_json::Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/testdata/ours/go_encoded_plans/go_planner_plans.json"
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn planner(variant: &serde_json::Value, registry: &prometheus::Registry) -> QueryPlanner {
    let opts = EngineOptions {
        enable_subset_selector_elimination: variant["sse"].as_bool().unwrap(),
        enable_range_query_range_vector_cse: variant["rqrv"].as_bool().unwrap(),
        metrics_registry: Some(registry.clone()),
        ..EngineOptions::default()
    };
    let mut planner = QueryPlanner::new(opts);
    planner.set_query_plan_version_provider(Arc::new(StaticQueryPlanVersionProvider(
        QueryPlanVersion(variant["max_version"].as_u64().unwrap()),
    )));
    planner
}

fn pass_metrics(registry: &prometheus::Registry) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    for family in registry.gather() {
        let name = family.get_name();
        if !name.starts_with("cortex_mimir_query_engine_common_subexpression_elimination_")
            && !name.starts_with("cortex_mimir_query_engine_multiaggregation_")
        {
            continue;
        }
        for metric in family.get_metric() {
            let mut key = name.to_string();
            for label in metric.get_label() {
                key.push_str(&format!("{{{}={}}}", label.get_name(), label.get_value()));
            }
            let value = metric.get_counter().get_value();
            if value != 0.0 {
                out.insert(key, value);
            }
        }
    }
    out
}

#[test]
fn rust_planner_plans_cse_and_multi_aggregation_test_expressions_like_go() {
    let fixture = fixture();
    let variants = fixture["variants"].as_array().unwrap();
    let instant = QueryTimeRange::new_instant(fixture["end_ms"].as_i64().unwrap());
    let range = QueryTimeRange::new_range(
        fixture["start_ms"].as_i64().unwrap(),
        fixture["end_ms"].as_i64().unwrap(),
        fixture["step_ms"].as_i64().unwrap(),
    );

    let mut checked = 0;
    let mut failures = Vec::new();
    for entry in fixture["plans"].as_array().unwrap() {
        let expr = entry["expr"].as_str().unwrap();
        let is_instant = entry["instant"].as_bool().unwrap();
        let time_range = if is_instant { instant } else { range };
        for variant_idx in entry["variants"].as_array().unwrap() {
            let variant_idx = variant_idx.as_u64().unwrap() as usize;
            let context = format!(
                "{expr} (instant={is_instant}, {})",
                variants[variant_idx]["name"].as_str().unwrap()
            );
            checked += 1;
            let registry = prometheus::Registry::new();
            let result = planner(&variants[variant_idx], &registry).new_query_plan(
                expr,
                time_range,
                5 * 60_000,
                false,
                Vec::new(),
            );
            let go_metrics: BTreeMap<String, f64> = entry["metrics"]
                .as_object()
                .map(|metrics| {
                    metrics
                        .iter()
                        .map(|(k, v)| (k.clone(), v.as_f64().unwrap()))
                        .collect()
                })
                .unwrap_or_default();
            let rust_metrics = pass_metrics(&registry);
            if rust_metrics != go_metrics {
                failures.push(format!(
                    "{context}: pass metrics differ\n--- Go\n{go_metrics:?}\n--- Rust\n{rust_metrics:?}"
                ));
            }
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
    assert!(checked > 1000, "only {checked} plans checked");
    assert!(
        failures.is_empty(),
        "{} of {checked} plans differ from Go:\n\n{}",
        failures.len(),
        failures
            .iter()
            .take(40)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n\n")
    );
}
