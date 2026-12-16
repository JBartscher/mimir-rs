//! Metrics registered by Go streamingpromql.NewQueryPlanner / NewEngine / compat.NewEngineWithFallback
//! and streamingpromql.NewCardinalityEstimationMetrics.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_streamingpromql::engine::{Engine, EngineOptions, QueryLimits, QueryPlanner};
use mimir_streamingpromql::operators::selectors::MemoryStorage;
use mimir_streamingpromql::optimize::ast::sharding::new_cardinality_estimation_metrics;
use mimir_streamingpromql::types::data::QueryTimeRange;
use prometheus::proto::MetricFamily;
use prometheus::Registry;

fn families(registry: &Registry) -> BTreeMap<String, MetricFamily> {
    registry
        .gather()
        .into_iter()
        .map(|mf| (mf.get_name().to_string(), mf))
        .collect()
}

fn counter(mfs: &BTreeMap<String, MetricFamily>, name: &str) -> f64 {
    mfs.get(name)
        .unwrap_or_else(|| panic!("missing {name}"))
        .get_metric()[0]
        .get_counter()
        .get_value()
}

const PLANNER_FAMILIES: &[&str] = &[
    "cortex_mimir_query_engine_common_subexpression_elimination_duplication_nodes_introduced_total",
    "cortex_mimir_query_engine_common_subexpression_elimination_selectors_eliminated_total",
    "cortex_mimir_query_engine_common_subexpression_elimination_selectors_inspected_total",
    "cortex_mimir_query_engine_eliminate_dedupe_attempted_total",
    "cortex_mimir_query_engine_eliminate_dedupe_modified_total",
    "cortex_mimir_query_engine_multiaggregation_aggregation_nodes_replaced_total",
    "cortex_mimir_query_engine_multiaggregation_duplicate_nodes_examined_total",
    "cortex_mimir_query_engine_multiaggregation_duplicate_nodes_replaced_total",
    "cortex_mimir_query_engine_reduce_matchers_attempted_total",
    "cortex_mimir_query_engine_reduce_matchers_modified_total",
    "cortex_mimir_query_engine_remove_statically_empty_expressions_attempted_total",
    "cortex_mimir_query_engine_remove_statically_empty_expressions_modified_total",
    "cortex_mimir_query_engine_step_invariant_nodes_total",
    "cortex_mimir_query_engine_step_invariant_steps_saved_total",
];

const ENGINE_FAMILIES: &[&str] = &[
    "cortex_mimir_query_engine_estimated_query_peak_memory_consumption",
    "cortex_mimir_query_engine_range_vector_splitting_nodes_materialized_split_total",
];

fn plan(planner: &QueryPlanner, expr: &str) {
    planner
        .new_query_plan(
            expr,
            QueryTimeRange::new_instant(60_000),
            300_000,
            false,
            Vec::new(),
        )
        .unwrap();
}

#[test]
fn planner_registers_default_optimization_pass_metrics() {
    let registry = Registry::new();
    let _planner = QueryPlanner::new(EngineOptions {
        metrics_registry: Some(registry.clone()),
        ..EngineOptions::default()
    });
    let mfs = families(&registry);
    for name in PLANNER_FAMILIES {
        assert!(mfs.contains_key(*name), "missing {name}");
    }
    let reasons: Vec<&str> = mfs
        ["cortex_mimir_query_engine_common_subexpression_elimination_selectors_eliminated_total"]
        .get_metric()
        .iter()
        .map(|m| m.get_label()[0].get_value())
        .collect();
    assert_eq!(reasons, vec!["duplicate", "subset"]);
    for name in ENGINE_FAMILIES {
        assert!(
            !mfs.contains_key(*name),
            "{name} belongs to the engine, not the planner"
        );
    }
}

#[test]
fn planner_skips_metrics_of_disabled_passes() {
    let registry = Registry::new();
    let _planner = QueryPlanner::new(EngineOptions {
        metrics_registry: Some(registry.clone()),
        enable_reduce_matchers: false,
        enable_eliminate_deduplicate_and_merge: false,
        enable_remove_statically_empty_expressions: false,
        enable_common_subexpression_elimination: false,
        enable_multi_aggregation: true,
        ..EngineOptions::default()
    });
    let mfs = families(&registry);
    for name in PLANNER_FAMILIES {
        let expected = name.contains("step_invariant");
        assert_eq!(mfs.contains_key(*name), expected, "{name}");
    }
}

#[test]
fn optimization_pass_counters_follow_go_semantics() {
    let registry = Registry::new();
    let planner = QueryPlanner::new(EngineOptions {
        metrics_registry: Some(registry.clone()),
        ..EngineOptions::default()
    });
    plan(&planner, r#"metric{a="1", a="1"}"#);
    plan(&planner, r#"metric{a="1", a="2"}"#);
    plan(&planner, "sum(rate(metric[5m]))");
    let mfs = families(&registry);
    assert_eq!(
        counter(
            &mfs,
            "cortex_mimir_query_engine_reduce_matchers_attempted_total"
        ),
        3.0
    );
    assert_eq!(
        counter(
            &mfs,
            "cortex_mimir_query_engine_reduce_matchers_modified_total"
        ),
        1.0
    );
    assert_eq!(
        counter(
            &mfs,
            "cortex_mimir_query_engine_remove_statically_empty_expressions_attempted_total"
        ),
        3.0
    );
    assert_eq!(
        counter(
            &mfs,
            "cortex_mimir_query_engine_remove_statically_empty_expressions_modified_total"
        ),
        1.0
    );
    assert_eq!(
        counter(
            &mfs,
            "cortex_mimir_query_engine_eliminate_dedupe_attempted_total"
        ),
        3.0
    );
    assert_eq!(
        counter(
            &mfs,
            "cortex_mimir_query_engine_eliminate_dedupe_modified_total"
        ),
        1.0
    );
}

#[test]
fn remove_statically_empty_expressions_requires_plan_v10() {
    let registry = Registry::new();
    let planner = QueryPlanner::new(EngineOptions {
        metrics_registry: Some(registry.clone()),
        maximum_supported_plan_version: mimir_streamingpromql::planning::QUERY_PLAN_V9,
        ..EngineOptions::default()
    });
    plan(&planner, r#"metric{a="1", a="2"}"#);
    let mfs = families(&registry);
    assert_eq!(
        counter(
            &mfs,
            "cortex_mimir_query_engine_remove_statically_empty_expressions_attempted_total"
        ),
        0.0
    );
}

#[test]
fn engine_records_peak_memory_and_supported_queries() {
    let registry = Registry::new();
    let engine = Engine::new(
        EngineOptions {
            metrics_registry: Some(registry.clone()),
            ..EngineOptions::default()
        },
        QueryLimits::default(),
    )
    .unwrap()
    .with_fallback_metrics(&registry)
    .unwrap();
    let mut q = engine
        .new_instant_query(Arc::new(MemoryStorage::default()), "vector(1)", 60_000)
        .unwrap();
    assert!(q.exec().error.is_none());
    assert!(engine
        .new_range_query(
            Arc::new(MemoryStorage::default()),
            "vector(1)",
            0,
            60_000,
            0
        )
        .is_err());
    let mfs = families(&registry);
    let peak =
        &mfs["cortex_mimir_query_engine_estimated_query_peak_memory_consumption"].get_metric()[0];
    assert_eq!(peak.get_histogram().get_sample_count(), 1);
    assert_eq!(
        counter(&mfs, "cortex_mimir_query_engine_supported_queries_total"),
        1.0
    );
    assert_eq!(
        counter(
            &mfs,
            "cortex_mimir_query_engine_range_vector_splitting_nodes_materialized_split_total"
        ),
        0.0
    );
}

#[test]
fn engine_with_shared_planner_registers_only_engine_metrics() {
    let planner_registry = Registry::new();
    let engine_registry = Registry::new();
    let planner = QueryPlanner::new(EngineOptions {
        metrics_registry: Some(planner_registry.clone()),
        ..EngineOptions::default()
    });
    let _engine = Engine::new_with_planner(
        EngineOptions {
            metrics_registry: Some(engine_registry.clone()),
            ..EngineOptions::default()
        },
        QueryLimits::default(),
        planner,
    )
    .unwrap();
    let mfs = families(&engine_registry);
    for name in ENGINE_FAMILIES {
        assert!(mfs.contains_key(*name), "missing {name}");
    }
    for name in PLANNER_FAMILIES {
        assert!(
            !mfs.contains_key(*name),
            "{name} registered by the shared planner, not the engine"
        );
    }
}

#[test]
fn cardinality_estimation_metrics_preinitialise_label_values() {
    let registry = Registry::new();
    let _m = new_cardinality_estimation_metrics(&registry).unwrap();
    let mfs = families(&registry);
    for name in [
        "cortex_mimir_query_engine_cardinality_estimation_cache_keys_per_query",
        "cortex_mimir_query_engine_cardinality_estimation_cache_keys_per_query_bytes",
        "cortex_mimir_query_engine_cardinality_estimation_cache_key_size_bytes",
    ] {
        let mut ops: Vec<&str> = mfs[name]
            .get_metric()
            .iter()
            .map(|m| m.get_label()[0].get_value())
            .collect();
        ops.sort();
        assert_eq!(ops, vec!["read", "seen", "write"], "{name}");
    }
    let mut outcomes: Vec<&str> = mfs
        ["cortex_mimir_query_engine_cardinality_estimation_lookups_total"]
        .get_metric()
        .iter()
        .map(|m| m.get_label()[0].get_value())
        .collect();
    outcomes.sort();
    assert_eq!(outcomes, vec!["hit", "partial_miss", "total_miss"]);
}
