//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation.go
//! and pkg/mimir/modules.go (createQueryFrontendPromQLEngineOptions): the cardinality cache entries
//! the query-frontend writes after a query and the estimates it reads back must be Go's, byte for
//! byte, so Go and Rust query-frontends can share the cache (testdata/ours/go_cardinality_cache,
//! see generate.go).

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_frontend::mimir_cache::mock::MockCache;
use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::mqe_sharding::{
    CardinalityEstimation, CardinalityEstimator, CardinalityStoringPostProcessor,
    ShardingOptimizationPass,
};
use mimir_frontend::querymiddleware::querysharding::QuerySharder;
use mimir_frontend::querymiddleware::roundtrip::Context;
use mimir_frontend::v2::frontend::{context_with_user, RequestContext};
use mimir_frontend::v2::remoteexec::RemoteExecutionQueryContext;
use mimir_proto::statspb::{LabelMatcher, SafeStats, SelectorCardinality};
use mimir_streamingpromql::engine::QueryPlanner;
use mimir_streamingpromql::optimize::ast::sharding::CardinalityEstimationConfig;
use mimir_streamingpromql::planning::QueryContext;
use mimir_streamingpromql::query::QueryPostProcessor;
use mimir_streamingpromql::types::QueryTimeRange;
use mimir_streamingpromql::EngineOptions;

fn fixture() -> Vec<serde_json::Value> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/testdata/ours/go_cardinality_cache/go_cardinality_cache.json"
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn selector_cardinalities(value: &serde_json::Value) -> Vec<SelectorCardinality> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|sc| SelectorCardinality {
            matchers: sc["matchers"]
                .as_array()
                .unwrap()
                .iter()
                .map(|m| LabelMatcher {
                    r#type: m["type"].as_i64().unwrap(),
                    name: m["name"].as_str().unwrap().to_string(),
                    value: m["value"].as_str().unwrap().to_string(),
                })
                .collect(),
            min_t: sc["min_t"].as_i64().unwrap(),
            max_t: sc["max_t"].as_i64().unwrap(),
            series_count: sc["series_count"].as_u64().unwrap(),
        })
        .collect()
}

fn entries(value: &serde_json::Value) -> BTreeMap<String, String> {
    value
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
        .collect()
}

fn cache_entries(cache: &MockCache) -> BTreeMap<String, String> {
    cache
        .get_items()
        .into_iter()
        .map(|(k, item)| (k, item.data.iter().map(|b| format!("{b:02x}")).collect()))
        .collect()
}

#[test]
fn rust_frontend_writes_and_reads_the_cardinality_cache_like_go() {
    for case in fixture() {
        let name = case["name"].as_str().unwrap();
        let tenant = case["tenant"].as_str().unwrap();
        let expr = case["expr"].as_str().unwrap();
        let time_range = if case["instant"].as_bool().unwrap() {
            QueryTimeRange::new_instant(case["end_ms"].as_i64().unwrap())
        } else {
            QueryTimeRange::new_range(
                case["start_ms"].as_i64().unwrap(),
                case["end_ms"].as_i64().unwrap(),
                case["step_ms"].as_i64().unwrap(),
            )
        };
        let lookback_delta =
            std::time::Duration::from_millis(case["lookback_delta_ms"].as_u64().unwrap());
        let parsed = mimir_streamingpromql::expression::parse_expression(expr).unwrap();

        let cache = Arc::new(MockCache::new());
        let estimation = Arc::new(CardinalityEstimation::new(
            CardinalityEstimationConfig {
                use_cryptographic_hash: case["use_cryptographic_hash"].as_bool().unwrap(),
                ..CardinalityEstimationConfig::default()
            },
            cache.clone(),
            false,
        ));
        let post_processor = CardinalityStoringPostProcessor::new(Arc::clone(&estimation));

        let run = |seen: &[SelectorCardinality]| {
            let stats = SafeStats::new();
            let request =
                context_with_user(&RequestContext::background(), tenant).with_stats(stats.clone());
            let qctx = Arc::new(RemoteExecutionQueryContext::new(
                request,
                Context::background().with_tenant(tenant),
                Default::default(),
                None,
            ));
            let estimate = estimation
                .estimate_series_count(&qctx, expr, &parsed, time_range, lookback_delta)
                .unwrap_or_else(|err| panic!("{name}: {err}"));
            for sc in seen {
                stats.add_seen_selector_cardinality(sc.clone());
            }
            let ctx: QueryContext = qctx;
            post_processor
                .post_process(Some(&ctx), expr)
                .unwrap_or_else(|err| panic!("{name}: {err}"));
            (estimate, stats.load_estimated_selector_cardinalities())
        };

        let (first_estimate, _) = run(&selector_cardinalities(&case["seen"]));
        assert_eq!(
            first_estimate,
            case["first_estimate"].as_u64(),
            "{name}: first estimate"
        );
        assert_eq!(
            cache_entries(&cache),
            entries(&case["entries_after_first"]),
            "{name}: cache entries after the first query"
        );

        let (second_estimate, mut estimated) = run(&selector_cardinalities(&case["second_seen"]));
        assert_eq!(
            second_estimate,
            case["second_estimate"].as_u64(),
            "{name}: second estimate"
        );
        estimated.sort_by_key(|sc| sc.min_t);
        assert_eq!(
            estimated,
            selector_cardinalities(&case["second_estimated"]),
            "{name}: estimated selector cardinalities"
        );
        assert_eq!(
            cache_entries(&cache),
            entries(&case["entries_after_second"]),
            "{name}: cache entries after the second query"
        );
    }
}

// Upstream: pkg/mimir/modules.go (createQueryFrontendQueryPlanner): with splitting and caching inside
// MQE, the sharding pass sizes shards from the cardinality cache the post-processor fills, like the
// request hints estimate in optimization_pass_test.go's "estimated series count available" case.
#[test]
fn sharding_pass_sizes_shards_from_the_cardinality_cache() {
    let cache = Arc::new(MockCache::new());
    let estimation = Arc::new(CardinalityEstimation::new(
        CardinalityEstimationConfig::default(),
        cache.clone(),
        false,
    ));
    let limits = Arc::new(MockLimits {
        total_shards: 16,
        max_sharded_queries: 128,
        ..MockLimits::default()
    });
    let mut planner = QueryPlanner::new(EngineOptions::default());
    planner.register_ast_optimization_pass(Arc::new(ShardingOptimizationPass::new(
        QuerySharder::new(limits, 1000, Default::default()),
        CardinalityEstimator::Cache(Arc::clone(&estimation)),
    )));
    let time_range = QueryTimeRange::new_instant(1_764_547_200_000);
    let stats = SafeStats::new();
    let qctx = Arc::new(RemoteExecutionQueryContext::new(
        context_with_user(&RequestContext::background(), "tenant-a").with_stats(stats.clone()),
        Context::background().with_tenant("tenant-a"),
        Default::default(),
        None,
    ));
    let ctx: QueryContext = qctx;
    let shards = |planner: &QueryPlanner| {
        planner
            .new_query_plan_with_context(
                "sum(foo)",
                time_range,
                5 * 60_000,
                false,
                Vec::new(),
                Some(&ctx),
            )
            .unwrap()
            .to_string()
            .matches("__query_shard__=")
            .count()
    };
    assert_eq!(
        shards(&planner),
        16,
        "no cached estimate: all configured shards"
    );
    assert!(stats.load_estimated_selector_cardinalities().is_empty());

    let (min_t, max_t) = (time_range.start_t - 5 * 60_000 + 1, time_range.end_t);
    for shard in 1..=16 {
        stats.add_seen_selector_cardinality(SelectorCardinality {
            matchers: vec![
                LabelMatcher {
                    r#type: 0,
                    name: "__name__".into(),
                    value: "foo".into(),
                },
                LabelMatcher {
                    r#type: 0,
                    name: "__query_shard__".into(),
                    value: format!("{shard}_of_16"),
                },
            ],
            min_t,
            max_t,
            series_count: 1500 / 16,
        });
    }
    CardinalityStoringPostProcessor::new(Arc::clone(&estimation))
        .post_process(Some(&ctx), "sum(foo)")
        .unwrap();
    assert_eq!(cache.get_items().len(), 1);

    assert_eq!(
        shards(&planner),
        2,
        "1488 cached series at 1000 series per shard"
    );
    assert_eq!(stats.load_estimated_series_count(), 1488);
}
