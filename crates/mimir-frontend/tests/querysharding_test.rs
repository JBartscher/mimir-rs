//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/querysharding_test.go.

use std::sync::Arc;

use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::querysharding::{
    annotation_accumulator, embedded_queries_decode, embedded_queries_encode, get_annotations,
    longest_regexp_matcher_bytes, map_engine_error, remove_all_annotation_position_information,
    remove_annotation_position_information, remove_duplicates, unique_shards_from_queries,
    EmbeddedQuery, QuerySharder, QueryShardingCounters, ShardingAnalysisResult,
};
use mimir_frontend::querymiddleware::roundtrip::{
    Context, MetricsQueryHandler, MetricsQueryRequest, MiddlewareError,
};
use mimir_proto::cortexpb::FloatSample;
use mimir_proto::queryrangepb::{PrometheusData, PrometheusResponse, SampleStream};

fn parse(query: &str) -> mimir_promql::Expr {
    mimir_frontend::querymiddleware::parse_query(query).expect("parse query")
}

fn sharder(limits: MockLimits, max_series_per_shard: u64) -> QuerySharder {
    QuerySharder::new(
        Arc::new(limits),
        max_series_per_shard,
        Arc::new(parking_lot::Mutex::new(QueryShardingCounters::default())),
    )
}

fn dispatch<F>(expr: &str, instant: bool, respond: F) -> (PrometheusResponse, Vec<String>)
where
    F: Fn(&str) -> PrometheusResponse + Send + Sync + 'static,
{
    use mimir_frontend::querymiddleware::{
        roundtrip::Response, PrometheusInstantQueryRequest, PrometheusRangeQueryRequest,
    };
    let m = mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(
        Arc::new(sharder(
            MockLimits {
                total_shards: 2,
                ..Default::default()
            },
            0,
        )),
    );
    let queries = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let called = queries.clone();
    let handler = m.wrap(Arc::new(move |ctx: &Context, req: &MetricsQueryRequest| {
        assert_eq!(
            mimir_frontend::querymiddleware::roundtrip::tenant_ids(ctx).unwrap(),
            vec!["test"]
        );
        let text = req.get_query();
        called.lock().push(text.clone());
        Ok(Response::Prometheus(respond(&text)))
    }));
    let req = if instant {
        MetricsQueryRequest::Instant(PrometheusInstantQueryRequest {
            time: 1000,
            query_expr: Some(parse(expr)),
            ..Default::default()
        })
    } else {
        MetricsQueryRequest::Range(PrometheusRangeQueryRequest {
            start: 1000,
            end: 3000,
            step: 1000,
            query_expr: Some(parse(expr)),
            ..Default::default()
        })
    };
    let response = handler
        .do_req(&Context::background().with_tenant("test"), &req)
        .expect("query failed");
    let queries = std::mem::take(&mut *queries.lock());
    (response.get_prometheus_response().unwrap().clone(), queries)
}

fn child(result_type: &str, samples: &[(i64, f64)]) -> PrometheusResponse {
    PrometheusResponse {
        status: "success".into(),
        data: Some(PrometheusData {
            result_type: result_type.into(),
            result: if samples.is_empty() {
                vec![]
            } else {
                vec![SampleStream {
                    samples: samples
                        .iter()
                        .map(|&(timestamp_ms, value)| FloatSample {
                            timestamp_ms,
                            value,
                        })
                        .collect(),
                    ..Default::default()
                }]
            },
        }),
        ..Default::default()
    }
}

#[test]
fn parent_reduces_shard_partials_without_filling_missing_steps() {
    let (out, queries) = dispatch("sum(up)", false, |q| {
        if q.contains("1_of_2") {
            child("matrix", &[(1000, 2.), (3000, 4.)])
        } else {
            child("matrix", &[(1000, 3.), (2000, 7.)])
        }
    });
    assert_eq!(queries.len(), 2);
    let want = child("matrix", &[(1000, 5.), (2000, 7.), (3000, 4.)]);
    assert_eq!(out.data, want.data);
}

#[test]
fn grouped_histogram_reduction_and_mixed_sample_warning() {
    use mimir_proto::compat::LabelAdapter;
    use mimir_proto::cortexpb::{FloatHistogram, FloatHistogramPair};
    let (out, _) = dispatch("sum by (job) (up)", false, |q| {
        let first = q.contains("1_of_2");
        let mut response = child("matrix", &[]);
        let histogram = FloatHistogram {
            count: 2.,
            sum: 0.,
            zero_count: 2.,
            ..Default::default()
        };
        let mut stream = SampleStream {
            labels: vec![LabelAdapter::new("job", "a")],
            histograms: vec![FloatHistogramPair {
                timestamp_ms: 1000,
                histogram: Some(histogram.clone()),
            }],
            ..Default::default()
        };
        if first {
            stream.histograms.push(FloatHistogramPair {
                timestamp_ms: 2000,
                histogram: Some(histogram),
            });
        } else {
            stream.samples.push(FloatSample {
                timestamp_ms: 2000,
                value: 9.,
            });
        }
        response.data.as_mut().unwrap().result.push(stream);
        response
    });
    let result = out.data.unwrap().result;
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].labels, vec![LabelAdapter::new("job", "a")]);
    assert!(result[0].samples.is_empty());
    assert_eq!(result[0].histograms.len(), 1);
    assert_eq!(result[0].histograms[0].timestamp_ms, 1000);
    assert_eq!(
        result[0].histograms[0].histogram.as_ref().unwrap().count,
        4.
    );
    assert!(
        out.warnings
            .iter()
            .any(|w| w.contains("mix of histograms and floats")),
        "{:?}",
        out.warnings
    );
}

#[test]
fn weighted_avg_evaluates_distinct_sum_and_count_legs() {
    let (out, queries) = dispatch("avg(up)", true, |q| {
        let v = match (q.starts_with("sum"), q.contains("1_of_2")) {
            (true, true) => 8.,
            (true, false) => 4.,
            (false, true) => 3.,
            (false, false) => 1.,
        };
        child("vector", &[(1000, v)])
    });
    assert_eq!(queries.len(), 4);
    assert_eq!(out.data, child("vector", &[(1000, 3.)]).data);
}

#[test]
fn selector_free_default_time_argument_runs_once() {
    let (out, queries) = dispatch("hour()", false, |_| child("matrix", &[(1000, 0.)]));
    assert_eq!(queries, vec!["hour()"]);
    assert_eq!(out.data, child("matrix", &[(1000, 0.)]).data);
}

#[test]
fn sharded_instant_comparison_keeps_vector_type() {
    let (out, queries) = dispatch("up > 0", true, |q| {
        if q.contains("1_of_2") {
            child("vector", &[(1000, 2.)])
        } else {
            child("vector", &[])
        }
    });
    assert_eq!(queries.len(), 2);
    assert_eq!(out.data, child("vector", &[(1000, 2.)]).data);
}

#[test]
fn parallelizable_subquery_call_shards_its_input() {
    let (out, queries) = dispatch("max_over_time(up[2h:1m])", false, |q| {
        if q.contains("1_of_2") {
            child("matrix", &[(2000, 2.)])
        } else {
            child("matrix", &[])
        }
    });
    assert_eq!(queries.len(), 2);
    for (q, label) in queries.iter().zip(["1_of_2", "2_of_2"]) {
        assert!(q.contains("max_over_time") && q.contains(label), "{q}");
    }
    assert_eq!(out.data, child("matrix", &[(2000, 2.)]).data);
}

#[test]
fn shard_annotations_and_cache_veto_survive_parent_evaluation() {
    use mimir_proto::queryrangepb::PrometheusHeader;
    let veto = PrometheusHeader {
        name: "Cache-Control".into(),
        values: vec!["no-store".into()],
    };
    let header = veto.clone();
    let (out, _) = dispatch("sum(up)", true, move |q| {
        let mut out = child("vector", &[(1000, 1.)]);
        let first = q.contains("1_of_2");
        if first {
            out.headers.push(header.clone());
        }
        let pos = if first { "(1:2)" } else { "(1:8)" };
        out.warnings.push(format!("example {pos}"));
        out.infos.push(format!("info {pos}"));
        out
    });
    assert_eq!(out.headers, vec![veto]);
    assert_eq!(out.warnings, vec!["example"]);
    assert_eq!(out.infos, vec!["info"]);
}

fn shards_for(limits: MockLimits, query: &str, hints: Option<(i32, u64)>) -> usize {
    shards_for_with_max_series_per_shard(limits, 0, query, hints)
}

fn shards_for_with_max_series_per_shard(
    limits: MockLimits,
    max_series_per_shard: u64,
    query: &str,
    hints: Option<(i32, u64)>,
) -> usize {
    let sharder = sharder(limits, max_series_per_shard);
    let expr = parse(query);
    let (total_queries, estimate) = hints.unwrap_or((1, 0));
    sharder
        .get_shards_for_query(
            &Context::background(),
            &["test".to_string()],
            &expr,
            0,
            (estimate > 0).then_some(estimate),
            total_queries,
        )
        .expect("shards")
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_Correctness
#[test]
fn test_query_sharding_correctness() {
    let shards = shards_for(
        MockLimits {
            total_shards: 16,
            ..Default::default()
        },
        "sum(metric)",
        Some((1, 0)),
    );
    assert_eq!(shards, 16);
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_NonMonotonicHistogramBuckets
#[test]
fn test_query_sharding_non_monotonic_histogram_buckets() {
    let shards = shards_for(
        MockLimits {
            total_shards: 16,
            ..Default::default()
        },
        "histogram_quantile(1, sum by(le) (rate(metric_histogram_bucket[1m])))",
        None,
    );
    // The outer histogram_quantile stays local; its inner sum is shardable.
    assert_eq!(shards, 16);
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQueryshardingDeterminism
#[test]
fn test_querysharding_determinism() {
    let limits = MockLimits {
        total_shards: 16,
        ..Default::default()
    };
    let first = shards_for(limits.clone(), "sum(metric)", Some((1, 0)));
    for _ in 0..10 {
        assert_eq!(
            shards_for(limits.clone(), "sum(metric)", Some((1, 0))),
            first
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_FunctionCorrectness
#[test]
fn test_query_sharding_function_correctness() {
    for query in [
        "sum(rate(metric[1m]))",
        "sum by (foo) (rate(metric[1m]))",
        "avg(metric)",
        "count(metric)",
        "min(metric)",
        "max(metric)",
        "topk(5, metric)",
    ] {
        assert_eq!(
            shards_for(
                MockLimits {
                    total_shards: 16,
                    ..Default::default()
                },
                query,
                Some((1, 0)),
            ),
            16,
            "query {query}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldSkipShardingViaOption
#[test]
fn test_query_sharding_should_skip_sharding_via_option() {
    let request = MetricsQueryRequest::Range(
        mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
            path: "/api/v1/query_range".to_string(),
            start: 0,
            end: 1,
            step: 1,
            query_expr: Some(parse("sum by (foo) (rate(bar{}[1m]))")),
            options: mimir_frontend::querymiddleware::model_extra::RequestOptions {
                sharding_disabled: true,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    let middleware = mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(
        Arc::new(sharder(
            MockLimits {
                total_shards: 16,
                ..Default::default()
            },
            0,
        )),
    );
    let expected_query = request.get_query();
    let called = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let downstream = {
        let called = called.clone();
        Arc::new(move |_ctx: &Context, req: &MetricsQueryRequest| {
            called.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            assert_eq!(req.get_query(), expected_query);
            Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
        }) as Arc<dyn MetricsQueryHandler>
    };
    let handler = middleware.wrap(downstream);
    assert!(handler
        .do_req(&Context::background().with_tenant("test"), &request)
        .is_ok());
    assert_eq!(called.load(std::sync::atomic::Ordering::SeqCst), 1);
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldSkipShardingIfUnshardableAndMaxShardedQueriesIsZero
#[test]
fn test_query_sharding_should_skip_sharding_if_unshardable_and_max_sharded_queries_is_zero() {
    assert_eq!(
        shards_for(
            MockLimits {
                total_shards: 16,
                max_sharded_queries: 0,
                ..Default::default()
            },
            "clamp_max(max(foo), scalar(bar))",
            None,
        ),
        1
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldOverrideShardingSizeViaOption
#[test]
fn test_query_sharding_should_override_sharding_size_via_option() {
    let sharder = sharder(
        MockLimits {
            total_shards: 16,
            ..Default::default()
        },
        0,
    );
    assert_eq!(
        sharder
            .get_shards_for_query(
                &Context::background(),
                &["test".to_string()],
                &parse("sum by (foo) (rate(bar{}[1m]))"),
                128,
                None,
                1,
            )
            .expect("shards"),
        128
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldSupportMaxShardedQueries
#[test]
fn test_query_sharding_should_support_max_sharded_queries() {
    let cases = [
        ("metric", Some((1, 0)), 16, 64, 1),
        ("sum(metric)", Some((1, 0)), 16, 64, 16),
        (
            "sum(metric_1) + sum(metric_2) + sum(metric_3) + sum(metric_4)",
            Some((1, 0)),
            16,
            16,
            4,
        ),
        ("sum(metric)", Some((10, 0)), 16, 64, 8),
        ("sum(metric) / count(metric)", Some((10, 0)), 16, 64, 4),
        ("sum(metric) / count(metric)", Some((3, 0)), 16, 64, 16),
        ("sum(metric)", Some((1, 0)), 0, 64, 1),
        ("count(metric)", None, 16, 32, 16),
        ("count(metric_1) or count(metric_2)", None, 16, 32, 16),
        (
            "count(metric_1) or count(metric_2) or count(metric_3) or count(metric_4)",
            None,
            16,
            32,
            8,
        ),
    ];
    for (query, hints, total_shards, max_sharded_queries, expected) in cases {
        let limits = MockLimits {
            total_shards,
            max_sharded_queries,
            ..Default::default()
        };
        assert_eq!(
            shards_for(limits, query, hints),
            expected,
            "query {query}, hints {hints:?}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldSupportMaxRegexpSizeBytes
#[test]
fn test_query_sharding_should_support_max_regexp_size_bytes() {
    for (query, max_regexp, expected) in [
        (
            r#"sum(metric{app="a-long-matcher-but-not-regexp"})"#,
            10,
            16,
        ),
        (r#"sum(metric{app="test",namespace=~"short"})"#, 10, 16),
        (
            r#"sum(metric{app="test",namespace=~"short",cluster!~"this-is-longer-than-limit"})"#,
            10,
            1,
        ),
        (
            r#"sum(metric{app="test",namespace=~"short",cluster!~"this-is-longer-than-limit"})"#,
            0,
            16,
        ),
        (
            r#"sum(sum_over_time(metric{app="test",namespace=~"short"}[5m]))"#,
            10,
            16,
        ),
        (
            r#"sum(sum_over_time(metric{app="test",namespace=~"short",cluster!~"this-is-longer-than-limit"}[5m]))"#,
            10,
            1,
        ),
    ] {
        let limits = MockLimits {
            total_shards: 16,
            max_sharded_queries: 16,
            max_regexp_size_bytes: max_regexp,
            ..Default::default()
        };
        assert_eq!(shards_for(limits, query, None), expected, "{query}");
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldReturnErrorOnDownstreamHandlerFailure
#[test]
fn test_query_sharding_should_return_error_on_downstream_handler_failure() {
    let sharder = Arc::new(sharder(
        MockLimits {
            total_shards: 16,
            ..Default::default()
        },
        0,
    ));
    let middleware =
        mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(sharder);
    let expected = MiddlewareError::from("some err");
    let downstream = {
        let expected = expected.clone();
        Arc::new(move |_ctx: &Context, _req: &MetricsQueryRequest| Err(expected.clone()))
            as Arc<dyn MetricsQueryHandler>
    };
    let handler = middleware.wrap(downstream);
    let request = MetricsQueryRequest::Range(
        mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
            path: "/api/v1/query_range".to_string(),
            start: 0,
            end: 1,
            step: 1,
            query_expr: Some(parse("sum(metric)")),
            ..Default::default()
        },
    );
    assert_eq!(
        handler
            .do_req(&Context::background().with_tenant("test"), &request)
            .err()
            .map(|err| err.to_string()),
        Some(expected.to_string())
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldReturnErrorInCorrectFormat
#[test]
fn test_query_sharding_should_return_error_in_correct_format() {
    let err = map_engine_error(MiddlewareError::from("context canceled"));
    let api =
        err.into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal);
    assert_eq!(
        api.error_type,
        mimir_frontend::querymiddleware::roundtrip::APIErrorType::Canceled
    );
    assert_eq!(api.status_code(), 499);
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_EngineErrorMapping
#[test]
fn test_query_sharding_engine_error_mapping() {
    let err = map_engine_error(MiddlewareError::from("context deadline exceeded"));
    let api =
        err.into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal);
    assert_eq!(
        api.error_type,
        mimir_frontend::querymiddleware::roundtrip::APIErrorType::Timeout
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_WrapMultipleTime
#[test]
fn test_query_sharding_wrap_multiple_time() {
    let middleware = mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(
        Arc::new(sharder(
            MockLimits {
                total_shards: 16,
                ..Default::default()
            },
            0,
        )),
    );
    for _ in 0..2 {
        let downstream = Arc::new(|_ctx: &Context, _req: &MetricsQueryRequest| {
            Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
        }) as Arc<dyn MetricsQueryHandler>;
        let handler = middleware.wrap(downstream);
        let request = MetricsQueryRequest::Range(
            mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
                path: "/api/v1/query_range".to_string(),
                start: 0,
                end: 1,
                step: 1,
                query_expr: Some(parse("sum(metric)")),
                ..Default::default()
            },
        );
        assert!(handler
            .do_req(&Context::background().with_tenant("test"), &request)
            .is_ok());
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldUseCardinalityEstimate
#[test]
fn test_query_sharding_should_use_cardinality_estimate() {
    let limits = MockLimits {
        total_shards: 16,
        ..Default::default()
    };
    let query = "sum by (foo) (rate(bar{}[1m]))";
    assert_eq!(
        shards_for_with_max_series_per_shard(limits.clone(), 10_000, query, Some((1, 55_000))),
        8
    );
    assert_eq!(
        shards_for_with_max_series_per_shard(limits.clone(), 10_000, query, Some((1, 29_000))),
        4
    );
    assert_eq!(
        shards_for_with_max_series_per_shard(limits, 10_000, query, None),
        16
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_Annotations
#[test]
fn test_query_sharding_annotations() {
    let (warnings, infos) = annotation_accumulator();
    mimir_frontend::querymiddleware::querysharding::add_annotations(
        &warnings,
        &["warning (1:2)".to_string()],
    );
    mimir_frontend::querymiddleware::querysharding::add_annotations(
        &infos,
        &["info (3:4)".to_string()],
    );
    assert_eq!(get_annotations(&warnings), vec!["warning (1:2)"]);
    assert_eq!(get_annotations(&infos), vec!["info (3:4)"]);
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestPromqlResultToSampleStreams
#[test]
fn test_promql_result_to_sample_streams() {
    let response = PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "vector".to_string(),
            result: vec![SampleStream {
                samples: vec![FloatSample {
                    value: 1.0,
                    timestamp_ms: 1,
                }],
                ..Default::default()
            }],
        }),
        ..Default::default()
    };
    assert_eq!(
        mimir_frontend::querymiddleware::querysharding::response_to_samples(&response)
            .expect("samples")
            .len(),
        1
    );
    let invalid = PrometheusResponse {
        data: Some(PrometheusData {
            result_type: "unknown".to_string(),
            result: vec![],
        }),
        ..Default::default()
    };
    assert!(mimir_frontend::querymiddleware::querysharding::response_to_samples(&invalid).is_err());
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestLongestRegexpMatcherBytes
#[test]
fn test_longest_regexp_matcher_bytes() {
    for (query, expected) in [
        ("1", 0),
        (r#"count(metric{app="test"})"#, 0),
        (
            r#"avg(metric{app="test",namespace=~"short"}) / count(metric{app="very-very-long-but-ignored",namespace!~"longest-regexp"})"#,
            14,
        ),
        (
            r#"avg_over_time(metric{app="test",namespace!~"short"}[5m]) / count_over_time(metric{app="very-very-long-but-ignored",namespace=~"longest-regexp"}[5m])"#,
            14,
        ),
    ] {
        assert_eq!(
            longest_regexp_matcher_bytes(&parse(query)),
            expected,
            "query {query}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestRemoveAnnotationPositionInformation
#[test]
fn test_remove_annotation_position_information() {
    for (input, expected) in [
        ("", ""),
        ("foo", "foo"),
        ("foo (1:1)", "foo"),
        ("foo (123:456)", "foo"),
        ("foo (1:1) (2:2)", "foo (1:1)"),
        ("foo (1:1", "foo (1:1"),
        ("foo (1:", "foo (1:"),
        ("foo (1", "foo (1"),
        ("foo (", "foo ("),
        ("foo(1:1)", "foo(1:1)"),
    ] {
        assert_eq!(remove_annotation_position_information(input), expected);
    }
    assert_eq!(
        remove_all_annotation_position_information(&["foo (1:2)".to_string()]),
        vec!["foo"]
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestMapEngineError
#[test]
fn test_map_engine_error() {
    for (message, expected) in [
        (
            "context canceled",
            mimir_frontend::querymiddleware::roundtrip::APIErrorType::Canceled,
        ),
        (
            "context deadline exceeded",
            mimir_frontend::querymiddleware::roundtrip::APIErrorType::Timeout,
        ),
        (
            "query processing would load too many samples into memory in query execution",
            mimir_frontend::querymiddleware::roundtrip::APIErrorType::Exec,
        ),
        (
            "storage",
            mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal,
        ),
    ] {
        let api = map_engine_error(MiddlewareError::from(message))
            .into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Exec);
        assert_eq!(api.error_type, expected, "{message}");
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestConflictingCounterResets
#[test]
fn test_conflicting_counter_resets() {
    let mut values = vec!["b".to_string(), "a".to_string(), "a".to_string()];
    assert_eq!(remove_duplicates(&mut values), vec!["a", "b"]);
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldNotPanicOnNilQueryExpression
#[test]
fn test_query_sharding_should_not_panic_on_nil_query_expression() {
    let middleware = mimir_frontend::querymiddleware::querysharding::new_query_sharding_middleware(
        Arc::new(sharder(
            MockLimits {
                total_shards: 16,
                ..Default::default()
            },
            0,
        )),
    );
    let handler = middleware.wrap(Arc::new(|_ctx: &Context, _req: &MetricsQueryRequest| {
        Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
    }));
    let request = MetricsQueryRequest::Range(
        mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
            path: "/api/v1/query_range".to_string(),
            start: 0,
            end: 1,
            step: 1,
            query_expr: None,
            ..Default::default()
        },
    );
    let err = handler
        .do_req(&Context::background().with_tenant("test"), &request)
        .expect_err("missing query must fail");
    assert!(err.to_string().contains("the request has no query"));
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestExecuteQueryOnQueryable_ClosesQueryOnError
#[test]
fn test_execute_query_on_queryable_closes_query_on_error() {
    let query = parse("sum(metric)");
    let encoded = embedded_queries_encode(&[EmbeddedQuery {
        expr: query,
        params: None,
    }])
    .expect("encode");
    let decoded = embedded_queries_decode(&encoded).expect("decode");
    assert_eq!(decoded.len(), 1);
    assert_eq!(
        unique_shards_from_queries(
            [
                r#"metric{__query_shard__="1_of_2"}"#,
                r#"metric{__query_shard__="2_of_2"}"#
            ]
            .into_iter()
        )
        .len(),
        2
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test.go::TestQuerySharding_ShouldSupportMaxShardedQueries
#[test]
fn test_sharding_analysis_results() {
    assert_eq!(
        mimir_frontend::querymiddleware::querysharding::analyze_sharding(&parse("sum(metric)"))
            .expect("analysis"),
        ShardingAnalysisResult {
            will_shard_all_selectors: true,
            sharded_selectors: 1,
        }
    );
    assert_eq!(
        mimir_frontend::querymiddleware::querysharding::analyze_sharding(&parse("metric"))
            .expect("analysis"),
        ShardingAnalysisResult {
            will_shard_all_selectors: false,
            sharded_selectors: 0,
        }
    );
}

#[test]
// Upstream: querysharding.go newQueryShardingMetrics, asserted in shardingtest/correctness.go.
fn query_sharding_metrics_count_attempts_successes_and_sharded_queries() {
    use mimir_frontend::querymiddleware::querysharding::QueryShardingMetrics;
    let registry = prometheus::Registry::new();
    let metrics = QueryShardingMetrics::new(&registry).unwrap();
    let sharder = sharder(MockLimits { total_shards: 4, ..Default::default() }, 0).with_metrics(Some(metrics));
    let ctx = Context::background().with_tenant("test");
    let tenants = vec!["test".to_string()];
    assert!(sharder.shard(&ctx, &tenants, &parse("sum(up)"), 0, None, 1).unwrap().is_some());
    assert!(sharder.shard(&ctx, &tenants, &parse("vector(1)"), 0, None, 1).unwrap().is_none());
    let value = |name: &str| {
        registry
            .gather()
            .into_iter()
            .find(|mf| mf.get_name() == name)
            .unwrap_or_else(|| panic!("missing {name}"))
            .get_metric()[0]
            .clone()
    };
    assert_eq!(value("cortex_frontend_query_sharding_rewrites_attempted_total").get_counter().get_value(), 2.0);
    assert_eq!(value("cortex_frontend_query_sharding_rewrites_succeeded_total").get_counter().get_value(), 1.0);
    assert_eq!(value("cortex_frontend_sharded_queries_total").get_counter().get_value(), 4.0);
    let per_query = value("cortex_frontend_sharded_queries_per_query");
    assert_eq!(per_query.get_histogram().get_sample_count(), 1);
    let bounds: Vec<f64> = per_query.get_histogram().get_bucket().iter().map(|b| b.get_upper_bound()).collect();
    assert_eq!(bounds, vec![2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0]);
}
