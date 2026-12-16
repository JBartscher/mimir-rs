//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting
//! (node.go, operator.go, functions.go, cache/cache.go): runs the query plans Mimir's Go planner
//! encodes with range vector splitting enabled and checks results, annotations, metrics and the
//! intermediate results cache entries against the ones Go's engine produced
//! (testdata/ours/go_encoded_plans, see generate_range_vector_splitting.go).

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_proto::statspb::SafeStats;
use mimir_proto::streamingpromqlpb::planning::EncodedQueryPlan;
use mimir_streamingpromql::expression::RangeVectorSplittingOptions;
use mimir_streamingpromql::operators::selectors::{MemorySeries, StorageSample, StorageSeries};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::CacheBackend;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::planning::functions::{
    from_histogram_proto, to_histogram_proto,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::planning::{
    CacheFactory, LimitsProvider,
};
use mimir_streamingpromql::planning::{
    decode_nodes, decode_parameters, QueryContext, QueryContextValue, QueryPlanEncodingOptions,
    QueryPlanOptimizationPass, QueryPlanVersion,
};
use mimir_streamingpromql::result::Value;
use prost::Message;
use support::*;

const SPLIT_INTERVAL: Duration = Duration::from_secs(3600);

struct Fixture {
    storage: Arc<dyn Storage>,
    tenant: String,
    eval_ms: i64,
    ttl: Duration,
    queries: Vec<GoQuery>,
    range_query: GoQuery,
}

#[derive(Clone, Debug, PartialEq)]
struct Run {
    samples: Vec<(String, i64, String, String)>,
    warnings: Vec<String>,
    infos: Vec<String>,
    metrics: BTreeMap<String, f64>,
    split_range_vectors: u32,
}

struct GoQuery {
    expr: String,
    plan_hex: String,
    description: String,
    entries: Vec<(String, Vec<u8>, i64)>,
    first: Run,
    second: Run,
    disabled: Run,
}

fn decode_hex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

fn encode_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The metrics the Rust port registers: range vector splitting and the intermediate results cache.
fn relevant_metric(name: &str) -> bool {
    name.contains("range_vector_splitting") || name.contains("intermediate_result_cache")
}

fn strings(value: &serde_json::Value) -> Vec<String> {
    value
        .as_array()
        .map(|values| {
            values
                .iter()
                .map(|v| v.as_str().unwrap().to_string())
                .collect()
        })
        .unwrap_or_default()
}

fn go_run(value: &serde_json::Value) -> Run {
    Run {
        samples: value["samples"]
            .as_array()
            .map(|samples| {
                samples
                    .iter()
                    .map(|s| {
                        (
                            s["metric"].as_str().unwrap().to_string(),
                            s["t"].as_i64().unwrap(),
                            s["float_bits"].as_str().unwrap_or_default().to_string(),
                            s["histogram_hex"].as_str().unwrap_or_default().to_string(),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default(),
        warnings: strings(&value["warnings"]),
        infos: strings(&value["infos"]),
        metrics: value["metrics"]
            .as_object()
            .unwrap()
            .iter()
            .filter(|(name, _)| relevant_metric(name))
            .map(|(name, v)| (name.clone(), v.as_f64().unwrap()))
            .collect(),
        split_range_vectors: value["split_range_vectors"].as_u64().unwrap() as u32,
    }
}

fn go_query(value: &serde_json::Value) -> GoQuery {
    GoQuery {
        expr: value["expr"].as_str().unwrap().to_string(),
        plan_hex: value["plan_hex"].as_str().unwrap().to_string(),
        description: value["description"].as_str().unwrap().to_string(),
        entries: value["entries"]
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
        first: go_run(&value["first"]),
        second: go_run(&value["second"]),
        disabled: go_run(&value["disabled"]),
    }
}

fn fixture() -> Fixture {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/testdata/ours/go_encoded_plans/go_range_vector_splitting.json"
    );
    let value: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    Fixture {
        storage: stored_storage(&value["stored"]),
        tenant: value["tenant"].as_str().unwrap().to_string(),
        eval_ms: value["eval_ms"].as_i64().unwrap(),
        ttl: Duration::from_nanos(value["ttl_ns"].as_u64().unwrap()),
        queries: value["queries"]
            .as_array()
            .unwrap()
            .iter()
            .map(go_query)
            .collect(),
        range_query: go_query(&value["range_query"]),
    }
}

/// The samples exactly as Go's TSDB returned them: its chunk layout decides the counter reset
/// hints of native histograms, which the test storage does not reproduce.
fn stored_storage(value: &serde_json::Value) -> Arc<dyn Storage> {
    let series = value
        .as_array()
        .unwrap()
        .iter()
        .map(|series| {
            let mut pairs: Vec<(String, String)> = series["labels"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
                .collect();
            pairs.sort();
            let labels = Labels::from_pairs(pairs.iter().map(|(k, v)| (k.as_str(), v.as_str())));
            let samples = series["samples"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| {
                    let t = s["t"].as_i64().unwrap();
                    match s["histogram_hex"].as_str().filter(|h| !h.is_empty()) {
                        Some(h) => {
                            let proto =
                                mimir_proto::cortexpb::Histogram::decode(decode_hex(h).as_slice())
                                    .unwrap();
                            StorageSample::Histogram(HPoint::new(
                                t,
                                Some(Arc::new(from_histogram_proto(&proto))),
                            ))
                        }
                        None => StorageSample::Float(FPoint::new(
                            t,
                            f64::from_bits(
                                u64::from_str_radix(s["float_bits"].as_str().unwrap(), 16).unwrap(),
                            ),
                        )),
                    }
                })
                .collect();
            Arc::new(MemorySeries { labels, samples }) as Arc<dyn StorageSeries>
        })
        .collect();
    Arc::new(MemoryStorage::new(series))
}

fn decode_plan(plan_hex: &str) -> QueryPlan {
    let encoded = EncodedQueryPlan::decode(decode_hex(plan_hex).as_slice()).unwrap();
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
    fn get_max_out_of_order_time_window(
        &self,
        _: Option<&QueryContext>,
    ) -> Result<Duration, String> {
        Ok(Duration::ZERO)
    }

    fn get_min_results_cache_ttl(&self, _: Option<&QueryContext>) -> Result<Duration, String> {
        Ok(self.ttl)
    }
}

struct TestContext {
    stats: SafeStats,
}

impl QueryContextValue for TestContext {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn query_stats(&self) -> Option<SafeStats> {
        Some(self.stats.clone())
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

fn options(enabled: bool, registry: &prometheus::Registry) -> EngineOptions {
    EngineOptions {
        metrics_registry: Some(registry.clone()),
        range_vector_splitting: RangeVectorSplittingOptions {
            enabled,
            split_interval: SPLIT_INTERVAL,
            enable_subquery_splitting: enabled,
        },
        ..EngineOptions::default()
    }
}

fn metrics(registry: &prometheus::Registry) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    for mf in registry.gather() {
        if mf.get_field_type() != prometheus::proto::MetricType::COUNTER
            || !relevant_metric(mf.get_name())
        {
            continue;
        }
        for m in mf.get_metric() {
            let mut labels: Vec<_> = m.get_label().iter().collect();
            labels.sort_by(|a, b| a.get_name().cmp(b.get_name()));
            let mut name = mf.get_name().to_string();
            for label in labels {
                name.push_str(&format!(",{}={}", label.get_name(), label.get_value()));
            }
            out.insert(name, m.get_counter().get_value());
        }
    }
    out
}

fn samples(value: &Value) -> Vec<(String, i64, String, String)> {
    let mut out = Vec::new();
    let mut add = |metric: String, t: i64, f: f64, h: Option<&FloatHistogram>| match h {
        Some(h) => out.push((
            metric,
            t,
            String::new(),
            encode_hex(&to_histogram_proto(h).encode_to_vec()),
        )),
        None => out.push((metric, t, format!("{:x}", f.to_bits()), String::new())),
    };
    match value {
        Value::Vector(vector) => {
            for s in vector {
                add(s.metric.to_string(), s.t, s.f, s.h.as_deref());
            }
        }
        Value::Matrix(matrix) => {
            for series in matrix {
                for p in &series.floats {
                    add(series.metric.to_string(), p.t, p.f, None);
                }
                for p in &series.histograms {
                    add(series.metric.to_string(), p.t, 0.0, p.h.as_deref());
                }
            }
        }
        other => panic!("unexpected result {other:?}"),
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

struct Engines {
    engine: Engine,
    registry: prometheus::Registry,
}

/// An engine evaluating `go_root` (or its own plan when absent) with the intermediate results
/// cache backed by `cache`. Like Go's, the planner always splits; `enabled` is the engine's
/// setting, and only an enabled engine has a cache.
fn engines(
    fixture: &Fixture,
    enabled: bool,
    go_root: Option<Box<dyn Node>>,
    cache: Arc<TestCache>,
) -> Engines {
    let registry = prometheus::Registry::new();
    let mut planner = QueryPlanner::try_new(options(true, &registry)).unwrap();
    if let Some(root) = go_root {
        planner.register_query_plan_optimization_pass(Arc::new(ReplaceRootPass {
            root: Mutex::new(Some(root)),
        }));
    }
    let engine =
        Engine::new_with_planner(options(enabled, &registry), QueryLimits::default(), planner)
            .unwrap();
    if !enabled {
        return Engines { engine, registry };
    }
    let prefix = format!("{}:", fixture.tenant);
    let factory = CacheFactory::new(
        Some(cache as Arc<dyn CacheBackend>),
        Arc::new(TestLimits { ttl: fixture.ttl }),
        Arc::new(move |_| Ok(prefix.clone())),
        Some(&registry),
        &HashMap::new(),
    )
    .unwrap();
    engine
        .set_range_vector_splitting_cache(factory, None)
        .unwrap();
    Engines { engine, registry }
}

fn run(
    engines: &Engines,
    storage: &Arc<dyn Storage>,
    expr: &str,
    time_range: QueryTimeRange,
) -> Run {
    let stats = SafeStats::new();
    let ctx: QueryContext = Arc::new(TestContext {
        stats: stats.clone(),
    });
    let mut query = if time_range.is_instant {
        engines.engine.new_instant_query_with_context(
            Arc::clone(storage),
            expr,
            time_range.start_t,
            None,
            ctx,
        )
    } else {
        engines.engine.new_range_query_with_context(
            Arc::clone(storage),
            expr,
            time_range.start_t,
            time_range.end_t,
            time_range.interval_milliseconds,
            None,
            ctx,
        )
    }
    .unwrap_or_else(|err| panic!("{expr}: {err}"));
    let result = query.exec();
    query.close();
    assert!(result.error.is_none(), "{expr}: {:?}", result.error);
    let mut warnings = result.warnings.clone();
    warnings.sort();
    let mut infos = result.infos.clone();
    infos.sort();
    Run {
        samples: samples(&result.value),
        warnings,
        infos,
        metrics: metrics(&engines.registry),
        split_range_vectors: stats.load_split_range_vectors(),
    }
}

fn instant(fixture: &Fixture) -> QueryTimeRange {
    QueryTimeRange::new_instant(fixture.eval_ms)
}

fn written(cache: &TestCache) -> Vec<(String, Vec<u8>, i64)> {
    let mut entries: Vec<_> = cache
        .entries
        .lock()
        .unwrap()
        .iter()
        .map(|(key, (value, ttl))| (key.clone(), value.clone(), ttl.as_nanos() as i64))
        .collect();
    entries.sort();
    entries
}

/// Planner counters only exist in runs that planned the query; materializer and cache counters
/// exist in every run.
fn without_planner_metrics(run: &Run) -> Run {
    let mut run = run.clone();
    run.metrics
        .retain(|name, _| !name.contains("nodes_introduced") && !name.contains("function_nodes_"));
    run
}

#[test]
fn go_range_vector_splitting_plans_decode_and_print_like_go() {
    let fixture = fixture();
    for query in fixture.queries.iter().chain([&fixture.range_query]) {
        assert_eq!(
            query.description,
            decode_plan(&query.plan_hex).to_string(),
            "{}",
            query.expr
        );
    }
}

#[test]
fn rust_writes_the_intermediate_cache_entries_go_writes() {
    let fixture = fixture();
    let storage = Arc::clone(&fixture.storage);
    for query in &fixture.queries {
        let cache = Arc::new(TestCache::default());
        let engines = engines(
            &fixture,
            true,
            decode_plan(&query.plan_hex).root,
            Arc::clone(&cache),
        );
        let first = run(&engines, &storage, &query.expr, instant(&fixture));
        assert_eq!(query.entries, written(&cache), "{}", query.expr);
        assert_eq!(
            without_planner_metrics(&query.first),
            without_planner_metrics(&first),
            "{}",
            query.expr
        );
    }
}

#[test]
fn rust_reads_the_intermediate_cache_entries_go_wrote() {
    let fixture = fixture();
    let storage = Arc::clone(&fixture.storage);
    for query in &fixture.queries {
        let cache = Arc::new(TestCache::default());
        for (key, value, _) in &query.entries {
            cache
                .entries
                .lock()
                .unwrap()
                .insert(key.clone(), (value.clone(), fixture.ttl));
        }
        let engines = engines(
            &fixture,
            true,
            decode_plan(&query.plan_hex).root,
            Arc::clone(&cache),
        );
        let second = run(&engines, &storage, &query.expr, instant(&fixture));
        let mut expected = without_planner_metrics(&query.second);
        // Go's second run follows a first run on the same engine: keep only its cache read.
        for (name, value) in expected.metrics.iter_mut() {
            let first = query.first.metrics.get(name).copied().unwrap_or_default();
            *value -= first;
        }
        expected.metrics.retain(|_, value| *value != 0.0);
        let mut actual = without_planner_metrics(&second);
        actual.metrics.retain(|_, value| *value != 0.0);
        assert_eq!(expected, actual, "{}", query.expr);
        assert_eq!(query.entries, written(&cache), "{}", query.expr);
    }
}

#[test]
fn rust_engine_without_splitting_runs_go_split_plans_unsplit_like_go() {
    let fixture = fixture();
    let storage = Arc::clone(&fixture.storage);
    for query in &fixture.queries {
        let engines = engines(
            &fixture,
            false,
            decode_plan(&query.plan_hex).root,
            Arc::new(TestCache::default()),
        );
        let disabled = run(&engines, &storage, &query.expr, instant(&fixture));
        assert_eq!(query.disabled, disabled, "{}", query.expr);
    }
}

#[test]
fn rust_planner_splits_and_encodes_like_go() {
    let fixture = fixture();
    let storage = Arc::clone(&fixture.storage);
    for (query, time_range) in fixture
        .queries
        .iter()
        .map(|q| (q, instant(&fixture)))
        .chain([(
            &fixture.range_query,
            QueryTimeRange::new_range(fixture.eval_ms - 600_000, fixture.eval_ms, 60_000),
        )])
    {
        let registry = prometheus::Registry::new();
        let planner = QueryPlanner::try_new(options(true, &registry)).unwrap();
        let plan = planner
            .new_query_plan(&query.expr, time_range, 300_000, false, Vec::new())
            .unwrap();
        assert_eq!(query.description, plan.to_string(), "{}", query.expr);
        let (encoded, _) = plan
            .to_encoded_plan(
                QueryPlanEncodingOptions {
                    include_descriptions: false,
                    include_details: true,
                    include_node_id: true,
                },
                &[],
            )
            .unwrap();
        assert_eq!(
            query.plan_hex,
            encode_hex(&encoded.encode_to_vec()),
            "{}",
            query.expr
        );

        let cache = Arc::new(TestCache::default());
        let engines = engines(&fixture, true, None, Arc::clone(&cache));
        let first = run(&engines, &storage, &query.expr, time_range);
        assert_eq!(query.first, first, "{}", query.expr);
        assert_eq!(query.entries, written(&cache), "{}", query.expr);
        let second = run(&engines, &storage, &query.expr, time_range);
        assert_eq!(query.second, second, "{}", query.expr);
    }
}
