//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/spin_off_subqueries_test.go.

use std::time::Duration;

use mimir_frontend::querymiddleware::astmapper::astmapper::MapContext;
use mimir_frontend::querymiddleware::astmapper::subquery_spin_off_wrapper::SelectorSubquerySpinOffWrapper;
use mimir_frontend::querymiddleware::spin_off_subqueries::{
    map_query, subquery_spin_off_child_time_range,
};
use mimir_frontend::querymiddleware::subqueryspinoff::metrics::{
    Metrics, SKIPPED_REASON_NO_SUBQUERIES, SKIPPED_REASON_PARSING_FAILED,
};
use mimir_frontend::querymiddleware::subqueryspinoff::Options;
use mimir_promql::parse_expr;

fn parse(input: &str) -> mimir_promql::Expr {
    let (expr, result) = parse_expr(input);
    assert!(result.is_ok(), "parse error for {input:?}: {result:?}");
    expr.unwrap_or_else(|| panic!("no expression for {input:?}"))
}

fn default_step(_: i64) -> i64 {
    60_000
}

fn run_mapping(query: &str) -> (Option<mimir_promql::Expr>, Metrics) {
    let metrics = Metrics::new(None);
    let wrapper = SelectorSubquerySpinOffWrapper::new();
    let expr = parse(query);
    let mapped = map_query(
        &MapContext::background(),
        Some(&expr),
        &wrapper,
        &metrics,
        &default_step,
        Options::default(),
    )
    .unwrap_or_else(|err| panic!("mapping failed: {err}"));
    (mapped, metrics)
}

// Upstream: pkg/frontend/querymiddleware/spin_off_subqueries_test.go::TestSubquerySpinOff_Correctness
#[test]
fn test_subquery_spin_off_correctness() {
    for (query, expected_spinoffs) in [
        (
            "max_over_time(rate(metric_counter[1m])[2h:1m])",
            1,
        ),
        (
            "max_over_time(rate(metric_counter[1m])[2h:1m]) * on (group_1) group_left() max by (group_1)(rate(metric_counter[1m]))",
            1,
        ),
        ("avg_over_time(rate(metric_counter[1m])[2h:1m])", 1),
        (
            "sum by (group_1) (sum_over_time(avg by (group_1) (metric_counter{group_2=\"1\"})[1h:5m] offset 1m) * avg by (group_1) (avg_over_time(metric_counter{group_2=\"2\"}[1h:5m] offset 1m)) * 0.083333)",
            1,
        ),
        ("avg_over_time((foo * bar)[3d:1m])", 1),
        (
            "avg_over_time((foo * bar)[3d:1m]) * avg_over_time(foo[3d])",
            1,
        ),
    ] {
        let (mapped, metrics) = run_mapping(query);
        assert!(mapped.is_some(), "expected spin-off for {query:?}");
        assert_eq!(metrics.spin_off_attempts.get(), 1.0);
        assert_eq!(metrics.spin_off_successes.get(), 1.0);
        assert_eq!(metrics.spun_off_subqueries.get(), expected_spinoffs as f64);
        assert_eq!(metrics.histogram_sample_count(), 1);
    }

    for query in [
        "sum(count(count(metric_counter) by (group_1, group_2)) by (group_1))",
        "max_over_time(rate(metric_counter[1m])[30m:1m])",
        "max_over_time(rate(metric_counter[1m])[2h:15m])",
    ] {
        let (mapped, metrics) = run_mapping(query);
        assert!(mapped.is_none(), "expected no spin-off for {query:?}");
        assert_eq!(metrics.spin_off_attempts.get(), 1.0);
        assert_eq!(metrics.spin_off_successes.get(), 0.0);
        assert_eq!(metrics.skipped_count(SKIPPED_REASON_NO_SUBQUERIES), 1.0);
        assert_eq!(metrics.histogram_sample_count(), 0);
    }
}

// Upstream: pkg/frontend/querymiddleware/spin_off_subqueries_test.go::TestSubquerySpinOff_LongRangeQuery
#[test]
fn test_subquery_spin_off_long_range_query() {
    let (mapped, metrics) = run_mapping("max_over_time(rate(metric_counter[1m])[10h:1m])");
    let mapped = mapped.unwrap_or_else(|| panic!("expected long-range subquery to spin off"));
    let rendered = mapped.to_string();
    assert!(rendered.contains("__subquery_spinoff__"));
    assert!(rendered.contains("__range__=\"10h0m0s\""));
    assert!(rendered.contains("__step__=\"1m0s\""));
    assert_eq!(metrics.spun_off_subqueries.get(), 1.0);
}

// Upstream: pkg/frontend/querymiddleware/spin_off_subqueries_test.go::TestSubquerySpinOff_ShouldReturnErrorOnDownstreamHandlerFailure
#[test]
fn test_subquery_spin_off_should_return_error_on_downstream_handler_failure() {
    use mimir_frontend::querymiddleware::{
        limits::MockLimits,
        model_extra::PrometheusInstantQueryRequest,
        roundtrip::{Context, MetricsQueryRequest, MiddlewareError},
        spin_off_subqueries::new_middleware,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    const DOWNSTREAM_ERR: &str = "some err";
    // A query without subqueries goes straight downstream; a spun-off subquery is evaluated by a
    // child request. Either way the downstream failure must reach the caller.
    for query in ["vector(1)", "max_over_time(sum(up)[2h:1m])"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let middleware = new_middleware(
            Arc::new(MockLimits {
                subquery_spin_off_enabled: true,
                ..Default::default()
            }),
            None,
            Options::default(),
            Metrics::new(None),
        );
        let handler = middleware.wrap(Arc::new(move |_: &Context, _: &MetricsQueryRequest| {
            seen.fetch_add(1, Ordering::SeqCst);
            Err(MiddlewareError::internal(DOWNSTREAM_ERR))
        }));
        let req = PrometheusInstantQueryRequest::new(
            "/query".into(),
            vec![],
            7_200_000,
            Duration::from_secs(300),
            Some(parse(query)),
            Default::default(),
            None,
            String::new(),
            vec![],
        );

        let result = handler.do_req(&Context::background().with_tenant("test"), &req.into());

        let err = result.expect_err(&format!(
            "{query}: the downstream error must not be swallowed"
        ));
        assert!(err.to_string().contains(DOWNSTREAM_ERR), "{query}: {err}");
        assert!(
            calls.load(Ordering::SeqCst) >= 1,
            "{query}: the downstream handler must have been called"
        );
    }
}

#[test]
fn spun_off_subquery_without_downstream_error_succeeds() {
    use mimir_frontend::querymiddleware::{
        limits::MockLimits,
        model_extra::PrometheusInstantQueryRequest,
        roundtrip::{new_empty_prometheus_response, Context, MetricsQueryRequest},
        spin_off_subqueries::new_middleware,
    };
    use std::sync::Arc;

    let middleware = new_middleware(
        Arc::new(MockLimits {
            subquery_spin_off_enabled: true,
            ..Default::default()
        }),
        None,
        Options::default(),
        Metrics::new(None),
    );
    let handler = middleware.wrap(Arc::new(|_: &Context, _: &MetricsQueryRequest| {
        Ok(new_empty_prometheus_response())
    }));
    let req = PrometheusInstantQueryRequest::new(
        "/query".into(),
        vec![],
        7_200_000,
        Duration::from_secs(300),
        Some(parse("vector(1)")),
        Default::default(),
        None,
        String::new(),
        vec![],
    );
    assert!(handler
        .do_req(&Context::background().with_tenant("test"), &req.into())
        .is_ok());
}

// Upstream: pkg/frontend/querymiddleware/spin_off_subqueries_test.go::TestSpinOffSubqueries_ShouldNotPanicOnNilQueryExpression
#[test]
fn test_spin_off_subqueries_should_not_panic_on_nil_query_expression() {
    let metrics = Metrics::new(None);
    let wrapper = SelectorSubquerySpinOffWrapper::new();
    let result = map_query(
        &MapContext::background(),
        None,
        &wrapper,
        &metrics,
        &default_step,
        Options::default(),
    );
    assert_eq!(
        result.err().as_deref(),
        Some(mimir_frontend::querymiddleware::errors::ERR_REQUEST_NO_QUERY)
    );
    assert_eq!(metrics.spin_off_attempts.get(), 1.0);
    assert_eq!(metrics.skipped_count(SKIPPED_REASON_PARSING_FAILED), 1.0);
    assert_eq!(metrics.spin_off_successes.get(), 0.0);
}

// Upstream: pkg/frontend/querymiddleware/spin_off_subqueries_test.go::TestSubquerySpinOff_MatchesNativeEvaluation
#[test]
fn test_subquery_spin_off_matches_native_evaluation() {
    let query = "max_over_time(sum(metric)[79780s:2m])";
    let (mapped, metrics) = run_mapping(query);
    let mapped = mapped.unwrap_or_else(|| panic!("expected subquery to spin off"));
    let rendered = mapped.to_string();
    assert!(rendered.starts_with("max_over_time(__subquery_spinoff__"));
    assert!(rendered.contains("__query__=\"sum(metric)\""));
    assert!(rendered.contains("__range__=\"22h9m40s\""));
    assert!(rendered.contains("__step__=\"2m0s\""));
    assert_eq!(metrics.spun_off_subqueries.get(), 1.0);

    let (_, end) = subquery_spin_off_child_time_range(
        85_200_000,
        Duration::from_secs(79_780),
        Duration::from_secs(120),
        Duration::ZERO,
    )
    .unwrap_or_else(|| panic!("expected a non-empty child time range"));
    assert_eq!(end, 85_200_000);
}

// Upstream: pkg/frontend/querymiddleware/spin_off_subqueries_test.go::TestSubquerySpinOffChildTimeRange
#[test]
fn test_subquery_spin_off_child_time_range() {
    let step = Duration::from_secs(120);
    let step_ms = step.as_millis() as i64;

    for (query_time_ms, query_range, offset) in [
        (
            1_787_054_732_769,
            Duration::from_secs(79_780),
            Duration::ZERO,
        ),
        (
            1_787_054_732_769,
            Duration::from_secs(79_680),
            Duration::ZERO,
        ),
        (
            1_787_054_640_000,
            Duration::from_secs(79_780),
            Duration::ZERO,
        ),
        (
            1_787_054_732_769,
            Duration::from_secs(79_780),
            Duration::from_secs(300),
        ),
    ] {
        let (start, end) =
            subquery_spin_off_child_time_range(query_time_ms, query_range, step, offset)
                .unwrap_or_else(|| panic!("expected a non-empty child time range"));
        let offset_ms = offset.as_millis() as i64;
        assert_eq!(end, ((query_time_ms - offset_ms) / step_ms) * step_ms);

        let lower = query_time_ms - offset_ms - query_range.as_millis() as i64;
        assert_eq!(start % step_ms, 0);
        assert!(start > lower);
        assert!(start - step_ms <= lower);
    }

    assert_eq!(
        subquery_spin_off_child_time_range(
            1_000,
            Duration::from_millis(1),
            Duration::from_secs(120),
            Duration::ZERO,
        ),
        None
    );
}

#[test]
fn instant_chain_spins_off_to_range_splitter_only_when_enabled() {
    use mimir_frontend::querymiddleware::{
        codec::Codec,
        limits::{MockLimits, MultiTenantMockLimits},
        roundtrip::Config,
        tripperware::TripperwareBuilder,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    for (tenant, inside_engine, expect_range) in [
        ("opted-in", false, true),
        ("opted-in|disabled", false, false),
        ("opted-in", true, false),
    ] {
        let limits = MultiTenantMockLimits {
            by_tenant: [(
                "opted-in".into(),
                MockLimits {
                    subquery_spin_off_enabled: true,
                    ..Default::default()
                },
            )]
            .into(),
        };
        let config = Config {
            split_queries_by_interval: Duration::from_secs(3600),
            use_mqe_for_splitting_and_caching_results: inside_engine,
            ..Default::default()
        };
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let seen = ranges.clone();
        let transport = TripperwareBuilder::new(config, Arc::new(limits), Codec::default()).build()(
            Arc::new(move |r: &http::Request<Vec<u8>>| {
                let child = Codec::default().decode_metrics_query_request(r)?;
                let body = if expect_range {
                    assert_eq!(r.uri().path(), "/prometheus/api/v1/query_range");
                    assert_eq!(child.get_query(), "sum(up)");
                    assert_eq!(child.get_step(), 60_000);
                    let start = child.get_start();
                    seen.lock().unwrap().push((start, child.get_end()));
                    json!({"status":"success", "warnings":["child warning (1:3)"], "data":{"resultType":"matrix","result":[{"metric":{},"values":[[start/1000, if start == 60_000 { "9" } else { "2" }]]}]}})
                } else {
                    assert_eq!(r.uri().path(), "/prometheus/api/v1/query");
                    assert_eq!(child.get_query(), "max_over_time(sum(up)[2h:1m])");
                    json!({"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[7200,"3"]}]}})
                };
                Ok(http::Response::builder()
                    .header("content-type", "application/json")
                    .body(body.to_string().into_bytes())
                    .unwrap())
            }),
        );
        let req = http::Request::get(
            "/prometheus/api/v1/query?time=7200&query=max_over_time%28sum%28up%29%5B2h%3A1m%5D%29",
        )
        .header("X-Scope-OrgID", tenant)
        .body(vec![])
        .unwrap();
        let response = transport.round_trip(&req).unwrap();
        let result: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
        assert_eq!(result["data"]["resultType"], "vector");
        assert_eq!(
            result["data"]["result"][0]["value"][1],
            if expect_range { "9" } else { "3" }
        );
        if expect_range {
            let mut ranges = ranges.lock().unwrap();
            ranges.sort_unstable();
            assert_eq!(
                ranges.as_slice(),
                &[(60_000, 3_540_000), (3_600_000, 7_200_000)]
            );
            assert_eq!(result["warnings"], json!(["child warning"]));
        }
    }
}

#[test]
fn long_offset_subquery_chains_chunks_and_evaluates_downstream_sibling() {
    use mimir_frontend::querymiddleware::{
        limits::MockLimits,
        model_extra::PrometheusInstantQueryRequest,
        roundtrip::{Context, MetricsQueryRequest, Response},
        spin_off_subqueries::new_middleware,
    };
    use mimir_proto::{
        cortexpb::FloatSample,
        queryrangepb::{PrometheusData, PrometheusHeader, PrometheusResponse, SampleStream},
    };
    use std::sync::{Arc, Mutex};

    let req = PrometheusInstantQueryRequest::new(
        "/api/v1/query".into(),
        vec![],
        800_000_000,
        Duration::from_secs(300),
        Some(parse("sum_over_time(sum(metric)[8d:] offset 1h) + up")),
        Default::default(),
        None,
        String::new(),
        vec![],
    );
    let end = (req.time - 3_600_000) / 60_000 * 60_000;
    let start = end - (8 * 24 * 60 - 1) * 60_000;
    let seam = start + 11_000 * 60_000;
    let chunks = Arc::new(Mutex::new(Vec::new()));
    let seen = chunks.clone();
    let mw = new_middleware(
        Arc::new(MockLimits {
            subquery_spin_off_enabled: true,
            ..Default::default()
        }),
        None,
        Options::default(),
        mimir_frontend::querymiddleware::subqueryspinoff::metrics::Metrics::new(None),
    );
    let handler = mw.wrap(Arc::new(move |ctx: &Context, r: &MetricsQueryRequest| {
        assert_eq!(ctx.tenant_ids.as_slice(), &["a"]);
        let (kind, points) = match r {
            MetricsQueryRequest::Instant(i) => {
                assert_eq!(i.get_query(), "up");
                ("vector", vec![(i.time, 4.)])
            }
            MetricsQueryRequest::Range(r) => {
                assert_eq!(r.get_query(), "sum(metric)");
                assert_eq!(r.step, 60_000);
                seen.lock().unwrap().push((r.start, r.end));
                (
                    "matrix",
                    if r.start == start {
                        vec![(start, 1.), (seam, 2.)]
                    } else {
                        vec![(seam, 2.), (end, 3.)]
                    },
                )
            }
            _ => panic!("unexpected remote-read request"),
        };
        Ok(Response::Prometheus(PrometheusResponse {
            status: "success".into(),
            headers: vec![PrometheusHeader {
                name: "x-child-kind".into(),
                values: vec![kind.into()],
            }],
            data: Some(PrometheusData {
                result_type: kind.into(),
                result: vec![SampleStream {
                    samples: points
                        .into_iter()
                        .map(|(timestamp_ms, value)| FloatSample {
                            timestamp_ms,
                            value,
                        })
                        .collect(),
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }))
    }));
    let response = handler
        .do_req(&Context::background().with_tenant("a"), &req.into())
        .unwrap();
    let prom = response.get_prometheus_response().unwrap();
    assert_eq!(
        chunks.lock().unwrap().as_slice(),
        &[(start, seam), (seam, end)]
    );
    assert_eq!(prom.headers[0].values, vec!["vector"]);
    assert_eq!(prom.data.as_ref().unwrap().result[0].samples[0].value, 10.);
}
