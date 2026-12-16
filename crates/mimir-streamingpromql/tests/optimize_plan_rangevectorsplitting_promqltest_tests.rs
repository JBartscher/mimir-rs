//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/promqltest_test.go.
//!
//! Every script of the upstream, ours and package corpora is run through the promqltest runner on
//! an engine with range vector splitting enabled and an intermediate results cache.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use mimir_streamingpromql::engine::QueryPlanner;
use mimir_streamingpromql::expression::RangeVectorSplittingOptions;
use mimir_streamingpromql::optimize::plan::kinds::Function;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::{
    Cache, CacheBackend, CacheFactory, CacheKeyGenerator, InMemoryCache, SplitCodec,
    StaticPrefixGenerator, StaticTtl,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::planning::{
    CacheFactory as PlanningCacheFactory, LimitsProvider,
};
use mimir_streamingpromql::planning::QueryContext;

include!("comparisons_runner_support/mod.rs");

const SPLIT_INTERVALS: [Duration; 3] = [
    Duration::from_secs(10),
    Duration::from_secs(5 * 60),
    Duration::from_secs(2 * 60 * 60),
];

fn testdata_dir(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/testdata")
        .join(name)
}

fn test_files(dir: &Path, suffix: &str) -> Vec<String> {
    let mut files: Vec<String> = fs::read_dir(dir)
        .unwrap_or_else(|err| panic!("reading {}: {err}", dir.display()))
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(suffix))
        .collect();
    files.sort();
    files
}

#[derive(Default)]
struct CountingCache {
    entries: Mutex<HashMap<String, (Vec<u8>, Duration)>>,
    hits: AtomicU64,
    writes: AtomicU64,
}

impl CacheBackend for CountingCache {
    fn get_multi(&self, keys: &[String]) -> Result<HashMap<String, Vec<u8>>, String> {
        let entries = self.entries.lock().unwrap();
        let found: HashMap<_, _> = keys
            .iter()
            .filter_map(|key| {
                entries
                    .get(key)
                    .map(|(value, _)| (key.clone(), value.clone()))
            })
            .collect();
        self.hits.fetch_add(found.len() as u64, Ordering::SeqCst);
        Ok(found)
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) -> Result<(), String> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.entries.lock().unwrap().insert(key, (value, ttl));
        Ok(())
    }
}

struct StaticLimits;

impl LimitsProvider for StaticLimits {
    fn get_max_out_of_order_time_window(
        &self,
        _: Option<&QueryContext>,
    ) -> Result<Duration, String> {
        Ok(Duration::ZERO)
    }

    fn get_min_results_cache_ttl(&self, _: Option<&QueryContext>) -> Result<Duration, String> {
        Ok(Duration::from_secs(3600))
    }
}

/// What a splitting engine did while the scripts ran.
#[derive(Default)]
struct Observed {
    caches: Mutex<Vec<Arc<CountingCache>>>,
    registries: Mutex<Vec<prometheus::Registry>>,
}

impl Observed {
    fn cache_hits(&self) -> u64 {
        self.caches
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.hits.load(Ordering::SeqCst))
            .sum()
    }

    fn cache_writes(&self) -> u64 {
        self.caches
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.writes.load(Ordering::SeqCst))
            .sum()
    }

    fn counter(&self, name: &str) -> f64 {
        self.registries
            .lock()
            .unwrap()
            .iter()
            .flat_map(|r| r.gather())
            .filter(|family| family.get_name() == name)
            .flat_map(|family| family.get_metric().to_vec())
            .map(|m| m.get_counter().get_value())
            .sum()
    }

    fn split_nodes(&self) -> f64 {
        self.counter(
            "cortex_mimir_query_engine_range_vector_splitting_nodes_materialized_split_total",
        )
    }
}

fn splitting_engine(
    observed: &Observed,
    split_interval: Duration,
    delayed_name_removal: bool,
    eliminate_deduplicate_and_merge: bool,
) -> Result<Engine, String> {
    let registry = prometheus::Registry::new();
    let options = EngineOptions {
        enable_per_step_stats: true,
        enable_eliminate_deduplicate_and_merge: eliminate_deduplicate_and_merge,
        metrics_registry: Some(registry.clone()),
        range_vector_splitting: RangeVectorSplittingOptions {
            enabled: true,
            split_interval,
            enable_subquery_splitting: true,
        },
        ..EngineOptions::default()
    };
    let planner = QueryPlanner::try_new(options.clone())?;
    let engine = Engine::new_with_planner(
        options,
        QueryLimits {
            enable_delayed_name_removal: delayed_name_removal,
            ..QueryLimits::default()
        },
        planner,
    )?;
    let cache = Arc::new(CountingCache::default());
    let factory = PlanningCacheFactory::new(
        Some(cache.clone() as Arc<dyn CacheBackend>),
        Arc::new(StaticLimits),
        Arc::new(|_| Ok(String::new())),
        Some(&registry),
        &HashMap::new(),
    )?;
    engine.set_range_vector_splitting_cache(factory, None)?;
    observed.caches.lock().unwrap().push(cache);
    observed.registries.lock().unwrap().push(registry);
    Ok(engine)
}

/// Comments out the cases where the split implementation legitimately diverges from the
/// non-split engines (Go `skipUnsupportedTests`).
fn skip_unsupported(relative: &Path, script: &str) -> Result<String, String> {
    let cases: &[&str] = match relative.to_string_lossy().as_ref() {
        "native_histograms.test" => &[
            "eval instant at 14m histogram_count(sum_over_time(mixed[10m]))\n  expect warn msg: PromQL warning: conflicting counter resets during histogram aggregation (1:31)\n  expect no_info\n  {} 93",
            "eval instant at 11m histogram_count(sum_over_time(mixed[2m]))\n  expect warn msg: PromQL warning: conflicting counter resets during histogram aggregation (1:31)\n  expect no_info\n  {} 21",
            "eval instant at 5m histogram_count(sum_over_time(reset{timing=\"late\"}[5m]))\n    expect warn msg: PromQL warning: conflicting counter resets during histogram aggregation (1:31)\n    {timing=\"late\"} 7",
            "eval instant at 14m histogram_count(avg_over_time(mixed[10m]))\n  expect warn msg: PromQL warning: conflicting counter resets during histogram aggregation (1:31)\n  expect no_info\n  {} 9.3",
            "eval instant at 11m histogram_count(avg_over_time(mixed[2m]))\n  expect warn msg: PromQL warning: conflicting counter resets during histogram aggregation (1:31)\n  expect no_info\n  {} 10.5",
            "eval instant at 6m avg_over_time(histogram_sum_over_time_incremental_4[7m:1m])\n    {} {{schema:0 count:3.9967044783747367e+307 sum:0.9}}",
        ],
        _ => return Ok(script.to_string()),
    };
    let mut modified = script.to_string();
    for (i, case) in cases.iter().enumerate() {
        if !modified.contains(case) {
            return Err(format!(
                "could not find skipped case {i} in {}; the test file may have changed:\n{case}",
                relative.display()
            ));
        }
        let commented: Vec<String> = case
            .lines()
            .map(|line| format!("# SKIPPED FOR QUERY SPLITTING: {line}"))
            .collect();
        modified = modified.replacen(case, &commented.join("\n"), 1);
    }
    Ok(modified)
}

/// Failing evals as `<script>:<line>`, given the script's path relative to the corpus root.
fn run_suite(
    dir: &Path,
    split_interval: Duration,
    delayed_name_removal_files: bool,
    eliminate: bool,
) -> (Observed, Vec<String>) {
    let observed = Observed::default();
    let factory = |delayed: bool| splitting_engine(&observed, split_interval, delayed, eliminate);
    let upstream = dir.file_name().is_some_and(|name| name == "upstream");
    let transform = move |relative: &Path, script: &str| {
        if upstream {
            skip_unsupported(relative, script)
        } else {
            Ok(script.to_string())
        }
    };
    let messages = collect_dir_failures(dir, delayed_name_removal_files, &factory, &transform);
    let suite = dir.file_name().unwrap().to_string_lossy().into_owned();
    let pattern = Regex::new(r"(?:\S*/)?([^/\s:]+\.test):(\d+): ").unwrap();
    let mut failing: Vec<String> = messages
        .iter()
        .flat_map(|m| {
            pattern
                .captures_iter(m)
                .map(|c| format!("{suite}/{}:{}", &c[1], &c[2]))
                .collect::<Vec<_>>()
        })
        .collect();
    let unattributed = messages.iter().filter(|m| !pattern.is_match(m)).count();
    assert_eq!(
        0, unattributed,
        "failures that are not tied to an eval: {messages:#?}"
    );
    failing.sort();
    failing.dedup();
    (observed, failing)
}

fn assert_no_failures(suite: &str, interval: Duration, failing: &[String]) {
    assert!(
        failing.is_empty(),
        "split interval {interval:?}, {suite}: evals differ from the non-split engine: {failing:#?}"
    );
}

// Wrong results and annotation texts of the split implementation at small split intervals:
// increase/rate extrapolation over windows with sparse samples (anchored/extended vectors),
// avg_over_time with extreme values, and annotations that lack "for metric name <name>".
// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/promqltest_test.go::TestQuerySplitting_UpstreamTestCases
#[test]
fn test_query_splitting_upstream_test_cases() {
    let dir = testdata_dir("upstream");
    assert!(!test_files(&dir, ".test").is_empty());
    for interval in SPLIT_INTERVALS {
        let (observed, failing) = run_suite(&dir, interval, false, false);
        if interval < Duration::from_secs(2 * 60 * 60) {
            assert!(
                observed.split_nodes() > 0.0,
                "split interval {interval:?}: no query was split"
            );
        }
        assert_no_failures("upstream", interval, &failing);
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/promqltest_test.go::TestQuerySplitting_OurTestCases
#[test]
fn test_query_splitting_our_test_cases() {
    let ours = testdata_dir("ours");
    let ours_only = testdata_dir("ours-only");
    let files = test_files(&ours, ".test");
    assert!(files.iter().any(|name| name == "multi_aggregation.test"));
    assert!(!test_files(&ours_only, ".test").is_empty());
    for interval in SPLIT_INTERVALS {
        let (observed, mut failing) = run_suite(&ours, interval, true, true);
        assert!(
            observed.split_nodes() > 0.0,
            "split interval {interval:?}: no query was split"
        );
        failing.extend(run_suite(&ours_only, interval, true, true).1);
        assert_no_failures("ours", interval, &failing);
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/promqltest_test.go::TestQuerySplitting_RangeVectorSplittingTestCases
#[test]
fn test_query_splitting_range_vector_splitting_test_cases() {
    let dir = testdata_dir("rangevectorsplitting");
    assert_eq!(
        vec!["range_vector_splitting_2h.test".to_string()],
        test_files(&dir, ".test")
    );
    for interval in SPLIT_INTERVALS {
        let (observed, failing) = run_suite(&dir, interval, false, true);
        assert!(
            observed.split_nodes() > 0.0,
            "split interval {interval:?}: no query was split"
        );
        assert!(
            observed.cache_writes() > 0,
            "split interval {interval:?}: nothing was cached"
        );
        assert!(
            observed.cache_hits() > 0,
            "split interval {interval:?}: the repeated evals must be served from the cache"
        );
        assert_no_failures("package", interval, &failing);
    }
}

fn assert_evals_appear_twice(content: &str, file_name: &str) {
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for line in content.lines() {
        if line.starts_with("load ") || line == "clear" {
            for (eval, count) in &counts {
                assert!(
                    *count >= 2,
                    "{file_name}: eval appears {count} time(s): {eval}"
                );
            }
            counts.clear();
        } else if line.starts_with("eval ") {
            *counts.entry(line.to_string()).or_default() += 1;
        }
    }
    for (eval, count) in &counts {
        assert!(
            *count >= 2,
            "{file_name}: eval appears {count} time(s): {eval}"
        );
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/promqltest_test.go::TestQuerySplitting_EvalsRunTwice
#[test]
fn test_query_splitting_evals_run_twice() {
    let dir = testdata_dir("rangevectorsplitting");
    let files = test_files(&dir, ".test");
    assert!(!files.is_empty());
    for file in files {
        let content = fs::read_to_string(dir.join(&file)).unwrap();
        assert_evals_appear_twice(&content, &file);
    }
}

#[derive(Debug)]
struct TestCodec;

impl SplitCodec<i64> for TestCodec {
    fn marshal(&self, results: &[i64]) -> Result<Vec<u8>, String> {
        Ok(results.iter().map(|v| *v as u8).collect())
    }

    fn unmarshal(&self, data: &[u8]) -> Result<Vec<i64>, String> {
        Ok(data.iter().map(|v| *v as i64).collect())
    }
}

#[test]
fn test_promqltest_cache_factory_and_codec_are_usable() {
    let backend = std::sync::Arc::new(InMemoryCache::new());
    let factory = CacheFactory::new(
        backend,
        std::sync::Arc::new(StaticTtl(std::time::Duration::from_secs(60))),
        CacheKeyGenerator::new(
            std::sync::Arc::new(StaticPrefixGenerator(String::new())),
            false,
        ),
    );
    let cache = Cache::new(&factory, std::sync::Arc::new(TestCodec));
    let mut stats = Default::default();
    cache
        .set(
            Function::SUM_OVER_TIME,
            b"inner",
            0,
            1,
            Vec::new(),
            Default::default(),
            &[1],
            Vec::new(),
            1,
            &mut stats,
        )
        .unwrap();
}
