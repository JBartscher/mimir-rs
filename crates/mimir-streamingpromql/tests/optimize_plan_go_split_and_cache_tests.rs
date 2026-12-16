//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache
//! (node.go, cache_operator.go, split_operator.go): runs query plans encoded by Mimir's Go planner
//! with splitting and caching enabled (testdata/ours/go_encoded_plans, see
//! generate_split_and_cache.go) and checks the cache entries against the ones Go's engine wrote.

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_proto::streamingpromqlpb::planning::EncodedQueryPlan;
use mimir_proto::streamingpromqlpb::splitandcache as pb;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::CacheBackend;
use mimir_streamingpromql::optimize::plan::splitandcache::planning::{
    register_split_and_cache_materializers, CacheMaterializerOptions, LimitsProvider,
    OptimizationPass, ResultsCacheMetrics,
};
use mimir_streamingpromql::planning::{
    decode_nodes, decode_parameters, QueryContext, QueryContextValue, QueryPlanOptimizationPass,
    QueryPlanVersion,
};
use prost::Message;
use support::*;

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

struct Fixture {
    data: String,
    tenant: String,
    plans: Vec<GoPlan>,
}

struct GoPlan {
    expr: String,
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
    plan_hex: String,
    description: String,
    entries: Vec<(String, Vec<u8>, i64)>,
    second_hits: f64,
}

fn decode_hex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

fn fixture() -> Fixture {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/testdata/ours/go_encoded_plans/go_split_and_cache.json"
    );
    let value: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    Fixture {
        data: value["data"].as_str().unwrap().to_string(),
        tenant: value["tenant"].as_str().unwrap().to_string(),
        plans: value["plans"]
            .as_array()
            .unwrap()
            .iter()
            .map(|plan| GoPlan {
                expr: plan["expr"].as_str().unwrap().to_string(),
                start_ms: plan["start_ms"].as_i64().unwrap(),
                end_ms: plan["end_ms"].as_i64().unwrap(),
                step_ms: plan["step_ms"].as_i64().unwrap(),
                plan_hex: plan["plan_hex"].as_str().unwrap().to_string(),
                description: plan["description"].as_str().unwrap().to_string(),
                entries: plan["entries"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|entry| {
                        (
                            entry["key"].as_str().unwrap().to_string(),
                            decode_hex(entry["value_hex"].as_str().unwrap()),
                            entry["ttl_ns"].as_i64().unwrap(),
                        )
                    })
                    .collect(),
                second_hits: plan["second_hits"].as_f64().unwrap(),
            })
            .collect(),
    }
}

fn decode_plan(plan: &GoPlan) -> QueryPlan {
    let encoded = EncodedQueryPlan::decode(decode_hex(&plan.plan_hex).as_slice()).unwrap();
    let mut root = decode_nodes(&encoded, &[encoded.root_node]).unwrap();
    QueryPlan {
        root: Some(root.remove(0)),
        parameters: Some(decode_parameters(&encoded)),
        version: QueryPlanVersion(encoded.version),
    }
}

#[derive(Default)]
struct TestCache {
    entries: Mutex<HashMap<String, (Vec<u8>, Duration)>>,
}

impl CacheBackend for TestCache {
    fn get_multi(&self, keys: &[String]) -> Result<HashMap<String, Vec<u8>>, String> {
        let entries = self.entries.lock().unwrap();
        Ok(keys
            .iter()
            .filter_map(|key| {
                entries
                    .get(key)
                    .map(|(value, _)| (key.clone(), value.clone()))
            })
            .collect())
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) -> Result<(), String> {
        self.entries.lock().unwrap().insert(key, (value, ttl));
        Ok(())
    }
}

struct TestLimits {
    ttl: Duration,
}

impl LimitsProvider for TestLimits {
    fn get_min_results_cache_ttl(&self, _ctx: Option<&QueryContext>) -> Result<Duration, String> {
        Ok(self.ttl)
    }

    fn get_min_out_of_order_results_cache_ttl(
        &self,
        _ctx: Option<&QueryContext>,
    ) -> Result<Duration, String> {
        Ok(self.ttl)
    }

    fn get_max_cache_freshness(&self, _ctx: Option<&QueryContext>) -> Result<Duration, String> {
        Ok(Duration::from_secs(600))
    }

    fn get_max_out_of_order_time_window(
        &self,
        _ctx: Option<&QueryContext>,
    ) -> Result<Duration, String> {
        Ok(Duration::ZERO)
    }

    fn allow_caching_unaligned_queries(&self, _ctx: Option<&QueryContext>) -> Result<bool, String> {
        Ok(false)
    }
}

struct TestContext;

impl QueryContextValue for TestContext {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

struct ReplaceRootPass {
    root: Mutex<Option<Box<dyn Node>>>,
}

impl QueryPlanOptimizationPass for ReplaceRootPass {
    fn name(&self) -> &str {
        "Replace root with the plan encoded by Go"
    }

    fn apply(
        &self,
        _ctx: Option<&QueryContext>,
        mut plan: QueryPlan,
        _maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        plan.root = Some(
            self.root
                .lock()
                .unwrap()
                .take()
                .ok_or("Go-encoded root already used")?,
        );
        Ok(plan)
    }
}

struct Run {
    result: QueryResult,
    metrics: ResultsCacheMetrics,
}

fn run(
    plan: &GoPlan,
    storage: &Arc<dyn Storage>,
    tenant: &str,
    cache: Arc<TestCache>,
    ttl: Duration,
) -> Run {
    let mut planner = QueryPlanner::new(EngineOptions::default());
    planner.register_query_plan_optimization_pass(Arc::new(ReplaceRootPass {
        root: Mutex::new(decode_plan(plan).root),
    }));
    let engine =
        Engine::new_with_planner(EngineOptions::default(), QueryLimits::default(), planner)
            .unwrap();
    let metrics = ResultsCacheMetrics::new("query_range", None).unwrap();
    let prefix = format!("{tenant}:");
    register_split_and_cache_materializers(
        &engine,
        true,
        None,
        None,
        CacheMaterializerOptions {
            enabled: true,
            backend: Some(cache),
            prefix_generator: Arc::new(move |_| Ok(prefix.clone())),
            limits: Arc::new(TestLimits { ttl }),
            min_cache_extent: Duration::from_secs(300),
            metrics: Some(Arc::new(metrics.clone())),
            cache_unconsumed_results: true,
            time_now: Arc::new(std::time::SystemTime::now),
        },
    )
    .unwrap();
    let ctx: QueryContext = Arc::new(TestContext);
    let mut query = engine
        .new_range_query_with_context(
            Arc::clone(storage),
            &plan.expr,
            plan.start_ms,
            plan.end_ms,
            plan.step_ms,
            None,
            ctx,
        )
        .unwrap_or_else(|err| panic!("{}: {err}", plan.expr));
    let result = query.exec();
    query.close();
    assert!(result.error.is_none(), "{}: {:?}", plan.expr, result.error);
    Run { result, metrics }
}

fn baseline(plan: &GoPlan, storage: &Arc<dyn Storage>) -> QueryResult {
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let mut query = engine
        .new_range_query(
            Arc::clone(storage),
            &plan.expr,
            plan.start_ms,
            plan.end_ms,
            plan.step_ms,
        )
        .unwrap();
    let result = query.exec();
    query.close();
    result
}

fn normalized(value: &[u8]) -> pb::CacheEntry {
    let mut entry = pb::CacheEntry::decode(value).unwrap();
    for extent in &mut entry.extents {
        extent.oldest_evaluation_time = 0;
        extent.newest_evaluation_trace_id.clear();
        extent.annotations.warnings.sort();
        extent.annotations.infos.sort();
    }
    entry
}

#[test]
fn go_split_and_cache_plans_decode_and_print_like_go() {
    for plan in fixture().plans {
        assert_eq!(
            plan.description,
            decode_plan(&plan).to_string(),
            "{}",
            plan.expr
        );
    }
}

#[test]
fn go_cache_entries_reencode_byte_for_byte() {
    for plan in fixture().plans {
        for (key, value, _) in &plan.entries {
            assert_eq!(
                value,
                &pb::CacheEntry::decode(value.as_slice())
                    .unwrap()
                    .encode_to_vec(),
                "{} {key}",
                plan.expr
            );
        }
    }
}

#[test]
fn rust_writes_the_cache_entries_go_writes() {
    let fixture = fixture();
    let storage = storage_from(&fixture.data);
    for plan in &fixture.plans {
        let cache = Arc::new(TestCache::default());
        let first = run(plan, &storage, &fixture.tenant, Arc::clone(&cache), 7 * DAY);
        let expected = baseline(plan, &storage);
        assert_eq!(
            format!("{:?}", expected.value),
            format!("{:?}", first.result.value),
            "{}",
            plan.expr
        );

        let written = cache.entries.lock().unwrap().clone();
        let mut written_keys: Vec<&String> = written.keys().collect();
        written_keys.sort();
        let go_keys: Vec<&String> = plan.entries.iter().map(|(key, _, _)| key).collect();
        assert_eq!(go_keys, written_keys, "{}", plan.expr);
        for (key, go_value, go_ttl_ns) in &plan.entries {
            let (value, ttl) = &written[key];
            assert_eq!(*go_ttl_ns, ttl.as_nanos() as i64, "{} {key}", plan.expr);
            assert_eq!(
                normalized(go_value),
                normalized(value),
                "{} {key}",
                plan.expr
            );
            assert_eq!(
                normalized(go_value).encode_to_vec(),
                normalized(value).encode_to_vec(),
                "{} {key}",
                plan.expr
            );
        }

        let second = run(plan, &storage, &fixture.tenant, Arc::clone(&cache), 7 * DAY);
        assert_eq!(
            plan.second_hits,
            second.metrics.cache_hits.get(),
            "{}",
            plan.expr
        );
        assert_eq!(0.0, second.metrics.evaluated_extents.get(), "{}", plan.expr);
        assert_eq!(
            format!("{:?}", expected.value),
            format!("{:?}", second.result.value),
            "{}",
            plan.expr
        );
    }
}

#[test]
fn rust_reads_the_cache_entries_go_wrote() {
    let fixture = fixture();
    let storage = storage_from(&fixture.data);
    for plan in &fixture.plans {
        let cache = Arc::new(TestCache::default());
        for (key, value, _) in &plan.entries {
            cache
                .entries
                .lock()
                .unwrap()
                .insert(key.clone(), (value.clone(), 7 * DAY));
        }
        let run = run(
            plan,
            &storage,
            &fixture.tenant,
            Arc::clone(&cache),
            36500 * DAY,
        );
        assert_eq!(
            plan.entries.len() as f64,
            run.metrics.cache_hits.get(),
            "{}",
            plan.expr
        );
        assert_eq!(0.0, run.metrics.evaluated_extents.get(), "{}", plan.expr);
        let expected = baseline(plan, &storage);
        assert_eq!(
            format!("{:?}", expected.value),
            format!("{:?}", run.result.value),
            "{}",
            plan.expr
        );
    }
}

#[test]
fn rust_pass_plans_splitting_and_caching_like_go() {
    let attempted = prometheus::Counter::new("attempted", "attempted").unwrap();
    let skipped =
        prometheus::CounterVec::new(prometheus::Opts::new("skipped", "skipped"), &["reason"])
            .unwrap();
    let mut planner = QueryPlanner::new(EngineOptions::default());
    planner.register_query_plan_optimization_pass(Arc::new(OptimizationPass::new(
        true,
        Duration::from_secs(3600),
        true,
        Arc::new(TestLimits { ttl: 7 * DAY }),
        Some(attempted.clone()),
        Some(skipped.clone()),
    )));
    let ctx: QueryContext = Arc::new(TestContext);
    let mut mismatches = Vec::new();
    for plan in fixture().plans {
        let rust = planner
            .new_query_plan_with_context(
                &plan.expr,
                QueryTimeRange::new_range(plan.start_ms, plan.end_ms, plan.step_ms),
                300_000,
                false,
                Vec::new(),
                Some(&ctx),
            )
            .unwrap();
        if rust.to_string() != plan.description {
            mismatches.push(format!(
                "{}\n--- go\n{}\n--- rust\n{}",
                plan.expr, plan.description, rust
            ));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n\n"));
    assert_eq!(8.0, attempted.get());
    assert_eq!(
        1.0,
        skipped.with_label_values(&["unaligned-time-range"]).get()
    );
}

#[test]
fn go_range_vector_split_plans_run_unsplit_like_a_go_querier_without_splitting() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/testdata/ours/go_encoded_plans/go_split_and_cache.json"
    );
    let value: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let storage = storage_from(value["data"].as_str().unwrap());
    let plans = value["range_vector_split_plans"].as_array().unwrap();
    assert!(!plans.is_empty());
    for plan in plans {
        let expr = plan["expr"].as_str().unwrap();
        let start_ms = plan["start_ms"].as_i64().unwrap();
        let end_ms = plan["end_ms"].as_i64().unwrap();
        let step_ms = plan["step_ms"].as_i64().unwrap();
        let encoded =
            EncodedQueryPlan::decode(decode_hex(plan["plan_hex"].as_str().unwrap()).as_slice())
                .unwrap();
        let mut root = decode_nodes(&encoded, &[encoded.root_node]).unwrap();
        let decoded = QueryPlan {
            root: Some(root.remove(0)),
            parameters: Some(decode_parameters(&encoded)),
            version: QueryPlanVersion(encoded.version),
        };
        assert_eq!(
            plan["description"].as_str().unwrap(),
            decoded.to_string(),
            "{expr}"
        );
        let mut computed = QueryPlan {
            root: decoded.root.as_ref().map(|root| root.clone_box()),
            parameters: decoded.parameters.clone(),
            version: QueryPlanVersion(0),
        };
        computed.determine_plan_version().unwrap();
        assert_eq!(
            plan["version"].as_u64().unwrap(),
            computed.version.0,
            "{expr}"
        );

        let registry = prometheus::Registry::new();
        let options = EngineOptions {
            metrics_registry: Some(registry.clone()),
            ..EngineOptions::default()
        };
        let mut planner = QueryPlanner::new(EngineOptions::default());
        planner.register_query_plan_optimization_pass(Arc::new(ReplaceRootPass {
            root: Mutex::new(decoded.root),
        }));
        let engine = Engine::new_with_planner(options, QueryLimits::default(), planner).unwrap();
        let baseline_engine =
            Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
        let (mut query, mut expected) = if plan["instant"].as_bool().unwrap() {
            (
                engine
                    .new_instant_query(Arc::clone(&storage), expr, start_ms)
                    .unwrap(),
                baseline_engine
                    .new_instant_query(Arc::clone(&storage), expr, start_ms)
                    .unwrap(),
            )
        } else {
            (
                engine
                    .new_range_query(Arc::clone(&storage), expr, start_ms, end_ms, step_ms)
                    .unwrap(),
                baseline_engine
                    .new_range_query(Arc::clone(&storage), expr, start_ms, end_ms, step_ms)
                    .unwrap(),
            )
        };
        let actual = query.exec();
        let expected = expected.exec();
        assert!(actual.error.is_none(), "{expr}: {:?}", actual.error);
        assert_eq!(
            format!("{:?}", expected.value),
            format!("{:?}", actual.value),
            "{expr}"
        );
        let splits = encoded
            .nodes
            .iter()
            .filter(|node| node.node_type == NodeType::SplitFunctionOverRangeVector.as_i32())
            .count() as f64;
        let unsplit = registry
            .gather()
            .into_iter()
            .find(|family| {
                family.get_name()
                    == "cortex_mimir_query_engine_range_vector_splitting_nodes_materialized_unsplit_total"
            })
            .and_then(|family| {
                family
                    .get_metric()
                    .iter()
                    .find(|m| m.get_label().iter().any(|l| l.get_value() == "disabled"))
                    .map(|m| m.get_counter().get_value())
            })
            .unwrap_or(0.0);
        assert_eq!(splits, unsplit, "{expr}");
    }
}
