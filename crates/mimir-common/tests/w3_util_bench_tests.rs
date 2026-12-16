#![allow(clippy::unwrap_used)]
//! Upstream tests for pkg/util/bench/query_loader.go.

use std::time::Duration;

use mimir_common::bench::{
    extract_label_matchers, load_query_logs_from_file, sample_queries, Query, QueryLoader,
    QueryLoaderConfig, NUM_SEGMENTS,
};

fn test_queries(n: usize) -> Vec<Query> {
    (0..n)
        .map(|i| Query {
            query_id: i,
            query: format!("metric_{i}"),
            ..Default::default()
        })
        .collect()
}

// Upstream: pkg/util/bench/query_loader_test.go::TestExtractLabelMatchers
#[test]
fn test_extract_label_matchers() {
    let cases: &[(&str, &str, usize, &[&[&str]])] = &[
        ("simple metric", "up", 1, &[&["__name__=\"up\""]]),
        (
            "metric with label",
            "container_memory_working_set_bytes{namespace=\"default\"}",
            1,
            &[&[
                "__name__=\"container_memory_working_set_bytes\"",
                "namespace=\"default\"",
            ]],
        ),
        (
            "metric with multiple labels",
            "node_cpu_seconds_total{mode=\"idle\",cpu=\"0\"}",
            1,
            &[&[
                "__name__=\"node_cpu_seconds_total\"",
                "mode=\"idle\"",
                "cpu=\"0\"",
            ]],
        ),
        (
            "aggregation query",
            "sum by(pod) (container_memory_working_set_bytes{namespace=\"default\"})",
            1,
            &[&[
                "__name__=\"container_memory_working_set_bytes\"",
                "namespace=\"default\"",
            ]],
        ),
        (
            "binary operation",
            "up + down",
            2,
            &[&["__name__=\"up\""], &["__name__=\"down\""]],
        ),
        (
            "rate with label matchers",
            "rate(container_cpu_usage_seconds_total{namespace=~\"kube.*\"}[5m])",
            1,
            &[&[
                "__name__=\"container_cpu_usage_seconds_total\"",
                "namespace=~\"kube.*\"",
            ]],
        ),
        ("scalar query", "time()", 0, &[]),
    ];
    for (name, query, count, expected) in cases {
        let sets = extract_label_matchers(query).unwrap();
        assert_eq!(sets.len(), *count, "{name}");
        for (i, expected_set) in expected.iter().enumerate() {
            let mut actual: Vec<String> = sets[i].iter().map(|m| m.to_string()).collect();
            let mut expected_set: Vec<String> =
                expected_set.iter().map(|s| s.to_string()).collect();
            actual.sort();
            expected_set.sort();
            assert_eq!(actual, expected_set, "{name} selector {i}");
        }
    }
}

// Upstream: pkg/util/bench/query_loader_test.go::TestExtractLabelMatchers_InvalidQuery
#[test]
fn test_extract_label_matchers_invalid_query() {
    assert!(extract_label_matchers("invalid query {{").is_err());
}

const CACHED: &str = r#"{"labels":{"method":"POST","param_query":"up","param_start":"2025-10-15T14:56:20Z","param_end":"2025-10-15T14:56:23Z","param_step":"15"},"timestamp":"2025-10-15T14:56:24.337Z"}
{"labels":{"method":"POST","param_query":"node_cpu_seconds_total"},"timestamp":"2025-10-15T14:56:24.437Z"}
"#;

// Upstream: pkg/util/bench/query_loader_test.go::TestPrepareQueries_Caching
#[test]
fn test_prepare_queries_caching() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cached_queries.json");
    std::fs::write(&file, CACHED).unwrap();
    let qc = QueryLoader::new();
    let config = QueryLoaderConfig {
        filepath: file.to_string_lossy().into_owned(),
        tenant_id: String::new(),
        query_ids: Vec::new(),
        sample_fraction: 1.0,
        seed: 1,
    };
    let (first, _) = qc.prepare_queries(&config).unwrap();
    assert_eq!(first.len(), 2);
    let (second, _) = qc.prepare_queries(&config).unwrap();
    assert_eq!(second, first);

    let mut config2 = config.clone();
    config2.sample_fraction = 0.5;
    let (third, _) = qc.prepare_queries(&config2).unwrap();
    assert_eq!(third.len(), 2);

    std::fs::write(
        &file,
        "{\"labels\":{\"param_query\":\"up\"},\"timestamp\":\"2025-10-15T14:56:24.337Z\"}\n",
    )
    .unwrap();
    let (fourth, _) = qc.prepare_queries(&config).unwrap();
    assert_eq!(fourth.len(), 2);
}

// Upstream: pkg/util/bench/query_loader_test.go::TestPrepareQueries_TenantFiltering
#[test]
fn test_prepare_queries_tenant_filtering() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("tenant_queries.json");
    std::fs::write(
        &file,
        r#"{"labels":{"method":"POST","param_query":"up","user":"tenant1"},"timestamp":"2025-10-15T14:56:24.337Z"}
{"labels":{"method":"POST","param_query":"node_cpu_seconds_total","user":"tenant2"},"timestamp":"2025-10-15T14:56:24.437Z"}
{"labels":{"method":"POST","param_query":"process_cpu_seconds_total","user":"tenant1"},"timestamp":"2025-10-15T14:56:24.537Z"}
{"labels":{"method":"POST","param_query":"go_goroutines","user":"tenant3"},"timestamp":"2025-10-15T14:56:24.637Z"}
"#,
    )
    .unwrap();
    let qc = QueryLoader::new();
    let config = |tenant: &str| QueryLoaderConfig {
        filepath: file.to_string_lossy().into_owned(),
        tenant_id: tenant.to_string(),
        query_ids: Vec::new(),
        sample_fraction: 1.0,
        seed: 1,
    };
    assert_eq!(qc.prepare_queries(&config("")).unwrap().0.len(), 4);
    let tenant1 = qc.prepare_queries(&config("tenant1")).unwrap().0;
    assert_eq!(tenant1.len(), 2);
    assert!(tenant1.iter().all(|q| q.user == "tenant1"));
    let tenant2 = qc.prepare_queries(&config("tenant2")).unwrap().0;
    assert_eq!(tenant2.len(), 1);
    assert_eq!(tenant2[0].user, "tenant2");
    assert!(qc
        .prepare_queries(&config("nonexistent"))
        .unwrap()
        .0
        .is_empty());
}

// Upstream: pkg/util/bench/query_loader_test.go::TestLoadQueryLogsFromFile
#[test]
fn test_load_query_logs_from_file() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("queries.json");
    std::fs::write(
        &file,
        r#"{"labels":{"method":"POST","param_query":"up","param_start":"2025-10-15T14:56:20Z","param_end":"2025-10-15T14:56:23Z","param_step":"15"},"timestamp":"2025-10-15T14:56:24.337Z"}
{"labels":{"method":"POST","param_query":"node_cpu_seconds_total","param_start":"2025-10-15T15:00:20Z","param_end":"2025-10-15T15:01:20Z","param_step":"30"},"timestamp":"2025-10-15T14:56:24.437Z"}
{"labels":{"method":"GET","param_query":"should_be_skipped"},"timestamp":"2025-10-15T14:56:24.437Z"}
{"labels":{"param_query":"query_without_method"},"timestamp":"2025-10-15T14:56:24.437Z"}
"#,
    )
    .unwrap();
    let (queries, stats) = load_query_logs_from_file(&file, &[]).unwrap();
    assert_eq!(queries.len(), 4);
    assert_eq!(stats.malformed_lines, 0);
    assert_eq!(queries[0].query, "up");
    assert_eq!(
        queries[0]
            .start
            .unwrap()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap(),
        Duration::from_secs(1760540180)
    );
    assert_eq!(
        queries[0]
            .end
            .unwrap()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap(),
        Duration::from_secs(1760540183)
    );
    assert_eq!(queries[0].step, Duration::from_secs(15));
    assert_eq!(queries[1].query, "node_cpu_seconds_total");
    assert!(queries[1].start.is_some());
    assert!(queries[1].end.is_some());
    assert_eq!(queries[1].step, Duration::from_secs(30));
    assert_eq!(queries[2].query, "should_be_skipped");
    assert_eq!(queries[3].query, "query_without_method");
}

// Upstream: pkg/util/bench/query_loader_test.go::TestLoadQueryLogsFromFile_EmptyFile
#[test]
fn test_load_query_logs_from_file_empty_file() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("empty.json");
    std::fs::write(&file, "").unwrap();
    let (queries, stats) = load_query_logs_from_file(&file, &[]).unwrap();
    assert!(queries.is_empty());
    assert_eq!(stats.malformed_lines, 0);
}

// Upstream: pkg/util/bench/query_loader_test.go::TestLoadQueryLogsFromFile_NonExistent
#[test]
fn test_load_query_logs_from_file_non_existent() {
    assert!(load_query_logs_from_file("/nonexistent/file.json", &[]).is_err());
}
// Upstream: pkg/util/bench/query_loader_test.go::TestLoadQueryLogsFromFile_MalformedLines
#[test]
fn test_load_query_logs_from_file_malformed_lines() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("malformed.json");
    std::fs::write(
        &file,
        r#"{"labels":{"param_query":"up"},"timestamp":"2025-10-15T14:56:24.337Z"}
this is not valid json
{"labels":{"param_query":"down"},"timestamp":"2025-10-15T14:56:24.437Z"}
{incomplete json
{"labels":{"param_query":"process_cpu_seconds_total"},"timestamp":"2025-10-15T14:56:24.537Z"}
"#,
    )
    .unwrap();
    let (queries, stats) = load_query_logs_from_file(&file, &[]).unwrap();
    assert_eq!(queries.len(), 3);
    assert_eq!(queries[0].query, "up");
    assert_eq!(queries[1].query, "down");
    assert_eq!(queries[2].query, "process_cpu_seconds_total");
    assert_eq!(stats.malformed_lines, 2);
}

// Upstream: pkg/util/bench/query_loader_test.go::TestSampleQueries
#[test]
fn test_sample_queries() {
    let queries = test_queries(1000);
    for (fraction, seed, expected, distribute) in [
        (1.0, 42, 1000, false),
        (0.5, 42, 500, false),
        (0.1, 42, 100, false),
        (0.0, 42, 0, false),
        (0.1, 123, 100, true),
    ] {
        let sampled = sample_queries(&queries, fraction, seed);
        assert_eq!(sampled.len(), expected);
        if distribute {
            let segment_size = queries.len() / NUM_SEGMENTS;
            let mut segments = std::collections::HashSet::new();
            for q in &sampled {
                let idx = queries
                    .iter()
                    .position(|orig| orig.query_id == q.query_id)
                    .unwrap();
                segments.insert(idx / segment_size);
            }
            assert!(segments.len() >= NUM_SEGMENTS * 8 / 10);
        }
    }
}

// Upstream: pkg/util/bench/query_loader_test.go::TestSampleQueries_Deterministic
#[test]
fn test_sample_queries_deterministic() {
    let queries = test_queries(1000);
    let sample1 = sample_queries(&queries, 0.5, 42);
    let sample2 = sample_queries(&queries, 0.5, 42);
    assert_eq!(sample1.len(), sample2.len());
    for (a, b) in sample1.iter().zip(&sample2) {
        assert_eq!(a.query_id, b.query_id);
    }
    let sample3 = sample_queries(&queries, 0.5, 99);
    let set1: std::collections::HashSet<usize> = sample1.iter().map(|q| q.query_id).collect();
    let set3: std::collections::HashSet<usize> = sample3.iter().map(|q| q.query_id).collect();
    let different = set1.difference(&set3).count();
    assert!(different > sample1.len() / 10);
}

// Upstream: pkg/util/bench/query_loader_test.go::TestSampleQueries_SmallSet
#[test]
fn test_sample_queries_small_set() {
    let queries = test_queries(10);
    let sampled = sample_queries(&queries, 0.5, 42);
    assert!(!sampled.is_empty());
    assert!(sampled.len() <= queries.len());
}
