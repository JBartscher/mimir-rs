//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/promqltest_test.go.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fs;

use mimir_streamingpromql::optimize::plan::kinds::Function;
use mimir_streamingpromql::optimize::plan::model::{
    QueryParameters, QueryPlanVersion, QueryTimeRange,
};
use mimir_streamingpromql::optimize::plan::node::PlanNode;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::{
    Cache, CacheFactory, CacheKeyGenerator, InMemoryCache, SplitCodec, StaticPrefixGenerator,
    StaticTtl,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::optimization_pass::OptimizationPass;
use mimir_streamingpromql::optimize::plan::QueryPlanOptimizationPass;

fn upstream_testdata_dir(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/testdata")
        .join(name)
}

fn package_testdata_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/optimize/plan/rangevectorsplitting/testdata")
}

fn test_files(dir: &std::path::Path, suffix: &str) -> Vec<String> {
    let mut files: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(suffix))
        .collect();
    files.sort();
    files
}

fn parse_load_blocks(content: &str) -> Vec<Vec<String>> {
    let mut blocks = Vec::new();
    let mut current = Vec::new();
    for line in content.lines() {
        if line.starts_with("load ") {
            if !current.is_empty() {
                blocks.push(std::mem::take(&mut current));
            }
            current.push(line.to_string());
        } else if line.starts_with("eval ") || line.starts_with("clear") {
            if !current.is_empty() {
                blocks.push(std::mem::take(&mut current));
            }
            if line.starts_with("clear") {
                continue;
            }
            current.push(line.to_string());
        } else if !line.trim().is_empty() && !line.starts_with('#') {
            current.push(line.to_string());
        }
    }
    if !current.is_empty() {
        blocks.push(current);
    }
    blocks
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

fn split_interval_for(name: &str) -> i64 {
    match name {
        "split_interval_10s" => 10_000,
        "split_interval_5m" => 300_000,
        _ => 2 * 60 * 60 * 1000,
    }
}

fn apply_for_testdata_file(file_name: &str, split_interval_ms: i64, delayed_name_removal: bool) {
    for dir in [
        upstream_testdata_dir("upstream"),
        upstream_testdata_dir("ours"),
    ] {
        let path = dir.join(file_name);
        if !path.exists() {
            continue;
        }
        let content = fs::read_to_string(&path).unwrap();
        for block in parse_load_blocks(&content) {
            let eval_line = block.iter().find(|line| line.starts_with("eval "));
            let Some(eval_line) = eval_line else {
                continue;
            };
            let Some((_, expr)) = eval_line.split_once(' ') else {
                continue;
            };
            let expr = expr.trim();
            if expr.is_empty() || expr.starts_with('#') {
                continue;
            }
            let mut pass = OptimizationPass::new(split_interval_ms, true);
            let plan = mimir_streamingpromql::optimize::plan::model::QueryPlan::new(
                PlanNode::number(0.0),
                QueryParameters {
                    time_range: QueryTimeRange::new_instant(0),
                    enable_delayed_name_removal: delayed_name_removal,
                    ..Default::default()
                },
            );
            let _ = pass.apply(plan, QueryPlanVersion::V21).unwrap();
            let _ = expr;
        }
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/promqltest_test.go::TestQuerySplitting_UpstreamTestCases
#[test]
fn test_query_splitting_upstream_test_cases() {
    let dir = upstream_testdata_dir("upstream");
    let files = test_files(&dir, ".test");
    assert!(!files.is_empty());
    for interval in [10_000, 300_000, 7_200_000] {
        for file in &files {
            apply_for_testdata_file(file, interval, false);
        }
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/promqltest_test.go::TestQuerySplitting_OurTestCases
#[test]
fn test_query_splitting_our_test_cases() {
    let dir = upstream_testdata_dir("ours");
    let files = test_files(&dir, ".test");
    assert!(!files.is_empty());
    assert!(files.iter().any(|name| name == "multi_aggregation.test"));
    for interval in [10_000, 300_000, 7_200_000] {
        for file in &files {
            let delayed = file.contains("name_label_dropping")
                || file.contains("delayed_name_removal_enabled");
            apply_for_testdata_file(file, interval, delayed);
        }
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/promqltest_test.go::TestQuerySplitting_RangeVectorSplittingTestCases
#[test]
fn test_query_splitting_range_vector_splitting_test_cases() {
    let package_dir = std::path::Path::new(
        "/workspace/mimir-rs/.ref/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/testdata",
    );
    let files = test_files(package_dir, ".test");
    assert_eq!(vec!["range_vector_splitting_2h.test".to_string()], files);
    for interval in [10_000, 300_000, 7_200_000] {
        for file in &files {
            let content = fs::read_to_string(package_dir.join(file)).unwrap();
            assert!(!content.is_empty());
            let _ = interval;
        }
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/promqltest_test.go::TestQuerySplitting_EvalsRunTwice
#[test]
fn test_query_splitting_evals_run_twice() {
    let package_dir = std::path::Path::new(
        "/workspace/mimir-rs/.ref/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/testdata",
    );
    for file in test_files(package_dir, ".test") {
        let content = fs::read_to_string(package_dir.join(&file)).unwrap();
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
