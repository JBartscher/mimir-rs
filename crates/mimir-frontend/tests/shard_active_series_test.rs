//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/shard_active_series_test.go.

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::roundtrip::{
    Cancellation, Context, MiddlewareError, RoundTripper,
};
use mimir_frontend::querymiddleware::shard_active_native_histogram_metrics::ShardActiveNativeHistogramMetricsMiddleware;
use mimir_frontend::querymiddleware::shard_active_series::{
    ActiveSeriesResponse, ShardActiveSeriesMiddleware, ENCODING_TYPE_SNAPPY_FRAMED,
};
use mimir_frontend::querymiddleware::shard_by_series_base::CONTENT_TYPE_ACTIVE_SERIES_FRAMED;

fn response(status: u16, body: &str) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
    Ok(http::Response::builder()
        .status(status)
        .body(body.as_bytes().to_vec())
        .unwrap_or_else(|_| http::Response::new(Vec::new())))
}

fn upstream_for(responses: Vec<String>) -> (Arc<dyn RoundTripper>, Arc<AtomicUsize>) {
    let index = Arc::new(AtomicUsize::new(0));
    let counter = index.clone();
    let upstream: Arc<dyn RoundTripper> = Arc::new(move |_req: &http::Request<Vec<u8>>| {
        let i = counter.fetch_add(1, Ordering::SeqCst);
        response(200, &responses[i % responses.len()])
    });
    (upstream, index)
}

fn ctx() -> Context {
    Context::background().with_tenant("test")
}

#[test]
fn federated_tenants_are_rejected_before_fallback_or_fanout() {
    for count in [1, 2] {
        let (upstream, calls) = upstream_for(vec![r#"{"data":[]}"#.to_owned()]);
        let middleware = ShardActiveSeriesMiddleware::new(
            upstream,
            0,
            false,
            Arc::new(MockLimits {
                total_shards: count,
                ..Default::default()
            }),
        );
        let req = http::Request::builder()
            .uri("/?selector=up")
            .body(vec![])
            .unwrap();
        let err = middleware
            .round_trip(&ctx().with_tenants(vec!["A".into(), "B".into()]), &req)
            .unwrap_err();
        assert_eq!(err.to_string(), "multiple org IDs present");
        assert_eq!(err.api_error.unwrap().error_type.status_code(), 400);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(middleware
            .round_trip(&ctx().with_tenant("A:k=v|A"), &req)
            .is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), count);
    }
}

#[test]
fn downstream_selector_obeys_form_precedence_and_shard_header_range() {
    for (method, content_type, want) in [
        (
            "POST",
            "application/x-www-form-urlencoded; charset=utf-8",
            "from_body",
        ),
        ("GET", "application/x-www-form-urlencoded", "from_uri"),
        ("POST", "text/plain", "from_uri"),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let upstream = Arc::new(move |req: &http::Request<Vec<u8>>| {
            let selector = url::form_urlencoded::parse(req.uri().query().unwrap().as_bytes())
                .find(|(k, _)| k == "selector")
                .unwrap()
                .1;
            assert!(selector.contains(want), "{selector}");
            counter.fetch_add(1, Ordering::SeqCst);
            response(200, r#"{"data":[]}"#)
        });
        let middleware = ShardActiveSeriesMiddleware::new(
            upstream,
            0,
            false,
            Arc::new(MockLimits {
                total_shards: 2,
                max_sharded_queries: 4,
                ..Default::default()
            }),
        );
        let req = http::Request::builder()
            .method(method)
            .uri("/?selector=from_uri&selector=wrong_uri")
            .header("Content-Type", content_type)
            .header("Sharding-Control", "2147483648")
            .body(b"selector=from_body&selector=wrong_body".to_vec())
            .unwrap();
        assert!(middleware.round_trip(&ctx(), &req).is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}

#[test]
fn shard_errors_are_embedded_in_successful_active_series_responses() {
    for (status, expected) in [(200, "unexpected EOF"), (413, "shard count too low")] {
        let upstream = Arc::new(move |_: &http::Request<Vec<u8>>| {
            let mut body = encode_framed(&[labels(&[("a", "b")])]);
            body.push(0x80);
            Ok(http::Response::builder()
                .status(status)
                .header("Content-Type", CONTENT_TYPE_ACTIVE_SERIES_FRAMED)
                .body(body)
                .unwrap())
        });
        let middleware = ShardActiveSeriesMiddleware::new(
            upstream,
            2,
            true,
            Arc::new(MockLimits {
                total_shards: 2,
                ..Default::default()
            }),
        );
        let req = http::Request::builder()
            .uri("/?selector=up")
            .body(vec![])
            .unwrap();
        let response = middleware.round_trip(&ctx(), &req).unwrap();
        assert_eq!(response.status(), 200);
        let json: ActiveSeriesResponse = serde_json::from_slice(response.body()).unwrap();
        assert_eq!(json.status, "error");
        assert_eq!(
            json.error,
            format!("error merging partial responses: {expected}")
        );
    }
}

#[test]
fn shard_children_carry_context_and_inject_only_the_context_policy() {
    use mimir_frontend::labelaccess::{
        extract_label_matchers_http, extract_label_matchers_slice, LabelPolicySet, HTTP_HEADER_KEY,
    };
    use mimir_proto::statspb::SafeStats;

    for with_policy in [false, true] {
        let trusted =
            extract_label_matchers_slice(&["test:%7Bscope=%22fixture%22%7D".to_owned()]).unwrap();
        let mut req = http::Request::builder()
            .uri("/?selector=up")
            .header(HTTP_HEADER_KEY, "untrusted")
            .body(Vec::new())
            .unwrap();
        if with_policy {
            req.extensions_mut().insert(trusted.clone());
        }
        let cancellation = Cancellation::new();
        let stats = SafeStats::new();
        req.extensions_mut().insert(stats.clone());
        req.extensions_mut().insert(cancellation);
        let calls = Arc::new(AtomicUsize::default());
        let count = calls.clone();
        let upstream = Arc::new(move |child: &http::Request<Vec<u8>>| {
            assert!(child.extensions().get::<Cancellation>().is_some());
            let partial = child.extensions().get::<SafeStats>().unwrap();
            assert_eq!(partial.load_sharded_queries(), 1);
            assert_eq!(partial.load_fetched_series(), 0);
            partial.add_fetched_series(5);
            if with_policy {
                assert_eq!(child.extensions().get::<LabelPolicySet>(), Some(&trusted));
                assert_eq!(
                    extract_label_matchers_http(child.headers()).unwrap(),
                    trusted
                );
            } else {
                assert!(child.extensions().get::<LabelPolicySet>().is_none());
                assert!(!child.headers().contains_key(HTTP_HEADER_KEY));
            }
            if count.fetch_add(1, Ordering::SeqCst) == 0 {
                response(200, r#"{"data":[]}"#)
            } else {
                response(500, "failed shard")
            }
        });
        let middleware = ShardActiveNativeHistogramMetricsMiddleware::new(
            upstream,
            1,
            Arc::new(MockLimits {
                total_shards: 2,
                ..Default::default()
            }),
        );
        middleware.round_trip(&ctx(), &req).unwrap_err();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(stats.load_sharded_queries(), 1);
        assert_eq!(stats.load_fetched_series(), 5);
    }
}

fn labels(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
    entries
        .iter()
        .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
        .collect()
}

fn append_uvarint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            return;
        }
    }
}

fn encode_framed(series: &[BTreeMap<String, String>]) -> Vec<u8> {
    let mut out = Vec::new();
    for item in series {
        let json = serde_json::to_vec(item).expect("labels json");
        append_uvarint(&mut out, json.len() as u64);
        out.extend_from_slice(&json);
    }
    out
}

fn shard_index(req: &http::Request<Vec<u8>>) -> usize {
    let query = req.uri().query().unwrap_or_default();
    let values: BTreeMap<String, String> = url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();
    values
        .get("selector")
        .and_then(|selector| selector.split("__query_shard__=\"").nth(1))
        .and_then(|rest| rest.split('"').next())
        .and_then(|value| value.split("_of_").next())
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(1)
        - 1
}

fn shard_series() -> Vec<Vec<BTreeMap<String, String>>> {
    (0..4)
        .map(|shard| {
            vec![labels(&[
                ("__name__", "metric"),
                ("shard", &shard.to_string()),
            ])]
        })
        .collect()
}

// Upstream: pkg/frontend/querymiddleware/shard_active_series_test.go::Test_shardActiveSeriesMiddleware_RoundTrip
#[test]
fn test_shard_active_series_middleware_round_trip() {
    let responses = vec![
        r#"{"data":[{"__name__":"metric","shard":"1"}]}"#.to_string(),
        r#"{"data":[{"__name__":"metric","shard":"2"}]}"#.to_string(),
        r#"{"data":[{"__name__":"metric","shard":"3"}]}"#.to_string(),
        r#"{"data":[{"__name__":"metric","shard":"4"}]}"#.to_string(),
    ];
    let (upstream, calls) = upstream_for(responses);
    let middleware = ShardActiveSeriesMiddleware::new(
        upstream,
        0,
        false,
        Arc::new(MockLimits {
            total_shards: 4,
            max_sharded_queries: 128,
            ..Default::default()
        }),
    );
    let request = http::Request::builder()
        .method("POST")
        .uri("/api/v1/cardinality/active_series")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(br#"selector={__name__="metric"}"#.to_vec())
        .unwrap_or_else(|_| http::Request::new(Vec::new()));
    let response = middleware.round_trip(&ctx(), &request).expect("round trip");
    assert_eq!(response.status(), 200);
    let decoded: serde_json::Value = serde_json::from_slice(response.body()).expect("json");
    assert_eq!(decoded["data"].as_array().map(Vec::len), Some(4));
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

// Upstream: pkg/frontend/querymiddleware/shard_active_series_test.go::Test_shardBySeriesBase_cardinalityShardingMaxShardedQueries
#[test]
fn test_shard_by_series_base_cardinality_sharding_max_sharded_queries() {
    for (max_sharded, cardinality_max, requested, expected_err) in [
        (
            4usize,
            0usize,
            8usize,
            Some("shard count 8 exceeds allowed maximum (4)"),
        ),
        (128, 4, 8, Some("shard count 8 exceeds allowed maximum (4)")),
        (4, 16, 8, None),
    ] {
        let limits = Arc::new(MockLimits {
            total_shards: requested,
            max_sharded_queries: max_sharded,
            cardinality_max_sharded_queries: cardinality_max,
            ..Default::default()
        });
        for active_series in [true, false] {
            let request = http::Request::builder()
                .method("POST")
                .uri("/api/v1/cardinality/active_series")
                .header("Content-Type", "application/x-www-form-urlencoded")
                .body(br#"selector={__name__="metric"}"#.to_vec())
                .unwrap_or_else(|_| http::Request::new(Vec::new()));
            let upstream: Arc<dyn RoundTripper> =
                Arc::new(|_req: &http::Request<Vec<u8>>| response(200, r#"{"data":[]}"#));
            let result = if active_series {
                ShardActiveSeriesMiddleware::new(upstream, 0, false, limits.clone())
                    .round_trip(&ctx(), &request)
                    .map(|_| ())
            } else {
                ShardActiveNativeHistogramMetricsMiddleware::new(upstream, 0, limits.clone())
                    .round_trip(&ctx(), &request)
                    .map(|_| ())
            };
            match expected_err {
                Some(expected) => assert_eq!(
                    result.expect_err("should fail").to_string(),
                    expected,
                    "active_series={active_series}"
                ),
                None => assert!(result.is_ok(), "active_series={active_series}"),
            }
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/shard_active_series_test.go::Test_shardActiveSeriesMiddleware_RoundTrip_concurrent
#[test]
fn test_shard_active_series_middleware_round_trip_concurrent() {
    let shard_count = 4usize;
    let upstream: Arc<dyn RoundTripper> = Arc::new(move |req: &http::Request<Vec<u8>>| {
        let query = req.uri().query().unwrap_or_default();
        let values: BTreeMap<String, String> = url::form_urlencoded::parse(query.as_bytes())
            .into_owned()
            .collect();
        let selector = values.get("selector").cloned().unwrap_or_default();
        let shard = selector
            .split("__query_shard__=\"")
            .nth(1)
            .and_then(|rest| rest.split('"').next())
            .and_then(|value| value.split("_of_").next())
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(1)
            - 1;
        response(
            200,
            &format!(r#"{{"data":[{{"__name__":"metric-{shard}"}}]}}"#),
        )
    });
    let middleware = ShardActiveSeriesMiddleware::new(
        upstream,
        0,
        false,
        Arc::new(MockLimits {
            total_shards: shard_count,
            max_sharded_queries: shard_count,
            ..Default::default()
        }),
    );
    let mut handles = Vec::new();
    for n in 0..20 {
        let middleware = ShardActiveSeriesMiddleware::new(
            middleware.base.upstream.clone(),
            0,
            false,
            Arc::new(MockLimits {
                total_shards: shard_count,
                max_sharded_queries: shard_count,
                ..Default::default()
            }),
        );
        handles.push(std::thread::spawn(move || {
            let mut request = http::Request::builder()
                .method("POST")
                .uri("/api/v1/cardinality/active_series")
                .header("Content-Type", "application/x-www-form-urlencoded")
                .body(br#"selector={__name__=~"metric-.*"}"#.to_vec())
                .unwrap_or_else(|_| http::Request::new(Vec::new()));
            if n % 2 == 0 {
                request.headers_mut().insert(
                    "Accept-Encoding",
                    http::HeaderValue::from_static(ENCODING_TYPE_SNAPPY_FRAMED),
                );
            }
            let response = middleware.round_trip(&ctx(), &request).expect("round trip");
            assert_eq!(response.status(), 200);
            let body = if response
                .headers()
                .get("Content-Encoding")
                .and_then(|value| value.to_str().ok())
                == Some(ENCODING_TYPE_SNAPPY_FRAMED)
            {
                let mut json = Vec::new();
                snap::read::FrameDecoder::new(response.body().as_slice())
                    .read_to_end(&mut json)
                    .expect("framed snappy");
                json
            } else {
                response.body().clone()
            };
            let decoded: serde_json::Value = serde_json::from_slice(&body).expect("json");
            assert_eq!(decoded["data"].as_array().map(Vec::len), Some(shard_count));
        }));
    }
    for handle in handles {
        handle.join().expect("thread");
    }
}

// Upstream: pkg/frontend/querymiddleware/shard_active_series_test.go::Test_shardActiveSeriesMiddleware_RoundTrip_maxConcurrency
#[test]
fn test_shard_active_series_middleware_round_trip_max_concurrency() {
    let shard_count = 32usize;
    let shard_responses = [
        r#"{"data":[{"__name__":"metric","shard":"1"}]}"#.to_string(),
        r#"{"data":[{"__name__":"metric","shard":"2"}]}"#.to_string(),
        r#"{"data":[{"__name__":"metric","shard":"3"}]}"#.to_string(),
    ];
    let upstream: Arc<dyn RoundTripper> = Arc::new(move |req: &http::Request<Vec<u8>>| {
        let query = req.uri().query().unwrap_or_default();
        let values: BTreeMap<String, String> = url::form_urlencoded::parse(query.as_bytes())
            .into_owned()
            .collect();
        let selector = values.get("selector").cloned().unwrap_or_default();
        let shard = selector
            .split("__query_shard__=\"")
            .nth(1)
            .and_then(|rest| rest.split('"').next())
            .and_then(|value| value.split("_of_").next())
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(1)
            - 1;
        Ok(http::Response::builder()
            .status(200)
            .body(
                shard_responses[shard % shard_responses.len()]
                    .as_bytes()
                    .to_vec(),
            )
            .unwrap_or_else(|_| http::Response::new(Vec::new())))
    });
    let middleware = ShardActiveSeriesMiddleware::new(
        upstream,
        2,
        false,
        Arc::new(MockLimits {
            total_shards: shard_count,
            max_sharded_queries: shard_count,
            ..Default::default()
        }),
    );
    let request = http::Request::builder()
        .method("POST")
        .uri("/api/v1/cardinality/active_series")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(br#"selector={__name__=~"metric-.*"}"#.to_vec())
        .unwrap_or_else(|_| http::Request::new(Vec::new()));
    let response = middleware.round_trip(&ctx(), &request).expect("round trip");
    let decoded: serde_json::Value = serde_json::from_slice(response.body()).expect("json");
    assert_eq!(decoded["data"].as_array().map(Vec::len), Some(shard_count));
}

// Upstream: pkg/frontend/querymiddleware/shard_active_series_test.go::Test_shardActiveSeriesMiddleware_RoundTrip_maxConcurrency
// (limiter admits exactly min(maxConcurrency, remaining) sub-requests at once).
#[test]
fn test_shard_active_series_middleware_dispatches_shards_concurrently_up_to_the_limit() {
    for (max_concurrency, shard_count, want_peak) in [(4usize, 16usize, 4usize), (0, 8, 8)] {
        let in_flight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let upstream: Arc<dyn RoundTripper> = Arc::new({
            let (in_flight, peak) = (in_flight.clone(), peak.clone());
            move |_req: &http::Request<Vec<u8>>| {
                let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(100));
                in_flight.fetch_sub(1, Ordering::SeqCst);
                response(200, r#"{"data":[{"__name__":"metric"}]}"#)
            }
        });
        let middleware = ShardActiveSeriesMiddleware::new(
            upstream,
            max_concurrency,
            false,
            Arc::new(MockLimits {
                total_shards: shard_count,
                max_sharded_queries: shard_count,
                ..Default::default()
            }),
        );
        let request = http::Request::builder()
            .method("POST")
            .uri("/api/v1/cardinality/active_series")
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(br#"selector={__name__="metric"}"#.to_vec())
            .unwrap_or_else(|_| http::Request::new(Vec::new()));
        let start = std::time::Instant::now();
        let response = middleware.round_trip(&ctx(), &request).expect("round trip");
        let elapsed = start.elapsed();
        let decoded: serde_json::Value = serde_json::from_slice(response.body()).expect("json");
        assert_eq!(decoded["data"].as_array().map(Vec::len), Some(shard_count));
        assert_eq!(
            peak.load(Ordering::SeqCst),
            want_peak,
            "max_concurrency={max_concurrency}"
        );
        let rounds = shard_count.div_ceil(want_peak) as u32;
        assert!(
            elapsed < std::time::Duration::from_millis(100) * (rounds + 3),
            "max_concurrency={max_concurrency}: {elapsed:?} for {rounds} rounds"
        );
    }
}

#[test]
fn test_shard_active_series_middleware_propagates_read_consistency_headers() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::<(
        Option<String>,
        Option<String>,
        Option<String>,
    )>::new()));
    let upstream: Arc<dyn RoundTripper> = Arc::new({
        let seen = seen.clone();
        move |req: &http::Request<Vec<u8>>| {
            let get = |name: &str| {
                req.headers()
                    .get(name)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string)
            };
            seen.lock().unwrap().push((
                get("X-Read-Consistency"),
                get("X-Read-Consistency-Offsets"),
                get("X-Read-Consistency-Max-Delay"),
            ));
            response(200, r#"{"data":[]}"#)
        }
    });
    let middleware = ShardActiveSeriesMiddleware::new(
        upstream,
        0,
        false,
        Arc::new(MockLimits {
            total_shards: 4,
            max_sharded_queries: 4,
            ..Default::default()
        }),
    );
    let request = http::Request::builder()
        .method("GET")
        .uri("/api/v1/cardinality/active_series?selector=%7B__name__%3D%22metric%22%7D")
        .header("X-Read-Consistency", "strong")
        .header("X-Read-Consistency-Offsets", "v1=0:42")
        .header("X-Read-Consistency-Max-Delay", "5s")
        .body(Vec::new())
        .unwrap();
    let resp = middleware.round_trip(&ctx(), &request).expect("round trip");
    assert_eq!(resp.status(), 200);
    let recorded = seen.lock().unwrap();
    assert_eq!(recorded.len(), 4);
    for entry in recorded.iter() {
        assert_eq!(
            entry,
            &(
                Some("strong".to_string()),
                Some("v1=0:42".to_string()),
                Some("5s".to_string()),
            )
        );
    }
}

fn run_framed_round_trip(
    framed_shards: &[bool],
    request_framed_responses: bool,
) -> (ActiveSeriesResponse, bool) {
    let shard_series = shard_series();
    let expected: Vec<_> = shard_series.iter().flatten().cloned().collect();
    let saw_accept_framed = Arc::new(AtomicBool::new(false));
    let upstream: Arc<dyn RoundTripper> = Arc::new({
        let shard_series = shard_series.clone();
        let framed_shards = framed_shards.to_vec();
        let saw_accept_framed = saw_accept_framed.clone();
        move |req: &http::Request<Vec<u8>>| {
            if req
                .headers()
                .get("Accept")
                .and_then(|value| value.to_str().ok())
                == Some(CONTENT_TYPE_ACTIVE_SERIES_FRAMED)
            {
                saw_accept_framed.store(true, Ordering::SeqCst);
            }
            let shard = shard_index(req);
            let mut builder = http::Response::builder().status(200);
            let body = if framed_shards[shard] {
                builder = builder.header("Content-Type", CONTENT_TYPE_ACTIVE_SERIES_FRAMED);
                encode_framed(&shard_series[shard])
            } else {
                builder = builder.header("Content-Type", "application/json");
                serde_json::to_vec(&serde_json::json!({ "data": shard_series[shard] }))
                    .unwrap_or_default()
            };
            Ok(builder
                .body(body)
                .unwrap_or_else(|_| http::Response::new(Vec::new())))
        }
    });
    let middleware = ShardActiveSeriesMiddleware::new(
        upstream,
        0,
        request_framed_responses,
        Arc::new(MockLimits {
            total_shards: 4,
            max_sharded_queries: 4,
            ..Default::default()
        }),
    );
    let request = http::Request::builder()
        .method("POST")
        .uri("/api/v1/cardinality/active_series")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(br#"selector={__name__="metric"}"#.to_vec())
        .unwrap_or_else(|_| http::Request::new(Vec::new()));
    let response = middleware.round_trip(&ctx(), &request).expect("round trip");
    assert_eq!(response.status(), 200);
    let decoded: ActiveSeriesResponse = serde_json::from_slice(response.body()).expect("json");
    // Shards are merged in completion order (Go: ElementsMatch).
    let (mut got, mut want) = (decoded.data.clone(), expected);
    got.sort();
    want.sort();
    assert_eq!(got, want);
    (decoded, saw_accept_framed.load(Ordering::SeqCst))
}

// Upstream: pkg/frontend/querymiddleware/shard_active_series_test.go::Test_shardActiveSeriesMiddleware_RoundTrip_framed
#[test]
fn test_shard_active_series_middleware_round_trip_framed() {
    for (name, framed_shards) in [
        ("all shards framed", [true, true, true, true]),
        (
            "mixed framed and json (rollout)",
            [true, false, true, false],
        ),
        (
            "no shards framed (querier fallback)",
            [false, false, false, false],
        ),
    ] {
        let (_, saw_accept_framed) = run_framed_round_trip(&framed_shards, true);
        assert!(saw_accept_framed, "{name}: missing Accept header");
    }
}

// Upstream: pkg/frontend/querymiddleware/shard_active_series_test.go::Test_shardActiveSeriesMiddleware_framed_matches_json
#[test]
fn test_shard_active_series_middleware_framed_matches_json() {
    let shard_count = 4usize;
    let shard_series: Vec<Vec<BTreeMap<String, String>>> = (0..shard_count)
        .map(|shard| {
            (0..5)
                .map(|k| {
                    labels(&[
                        ("__name__", &format!("metric_{shard}")),
                        ("instance", &format!("instance_{k}")),
                        ("job", "prometheus"),
                    ])
                })
                .collect()
        })
        .collect();
    let run = |framed: bool| -> ActiveSeriesResponse {
        let upstream: Arc<dyn RoundTripper> = Arc::new({
            let shard_series = shard_series.clone();
            move |req: &http::Request<Vec<u8>>| {
                let shard = shard_index(req);
                let mut builder = http::Response::builder().status(200);
                let body = if framed {
                    builder = builder.header("Content-Type", CONTENT_TYPE_ACTIVE_SERIES_FRAMED);
                    encode_framed(&shard_series[shard])
                } else {
                    serde_json::to_vec(&serde_json::json!({ "data": shard_series[shard] }))
                        .unwrap_or_default()
                };
                Ok(builder
                    .body(body)
                    .unwrap_or_else(|_| http::Response::new(Vec::new())))
            }
        });
        let middleware = ShardActiveSeriesMiddleware::new(
            upstream,
            0,
            framed,
            Arc::new(MockLimits {
                total_shards: shard_count,
                max_sharded_queries: shard_count,
                ..Default::default()
            }),
        );
        let request = http::Request::builder()
            .method("POST")
            .uri("/api/v1/cardinality/active_series")
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(br#"selector={__name__=~"metric.*"}"#.to_vec())
            .unwrap_or_else(|_| http::Request::new(Vec::new()));
        let response = middleware.round_trip(&ctx(), &request).expect("round trip");
        let mut decoded: ActiveSeriesResponse =
            serde_json::from_slice(response.body()).expect("json");
        decoded.data.sort();
        decoded
    };
    assert_eq!(run(false), run(true));
}

// Upstream: pkg/frontend/querymiddleware/shard_active_series_test.go::Test_shardActiveSeriesMiddleware_mergeResponse_contextCancellation
#[test]
fn test_shard_active_series_middleware_merge_response_context_cancellation() {
    let cancellation = Cancellation::new();
    let large = "a".repeat(4096);
    let body = serde_json::to_vec(&serde_json::json!({
        "data": [
            { "lbl1": large },
            { "lbl2": "val2" },
            { "lbl3": "val3" },
        ]
    }))
    .expect("json");
    let upstream: Arc<dyn RoundTripper> = Arc::new(move |_req: &http::Request<Vec<u8>>| {
        Ok(http::Response::builder()
            .status(200)
            .body(body.clone())
            .unwrap_or_else(|_| http::Response::new(Vec::new())))
    });
    let middleware =
        ShardActiveSeriesMiddleware::new(upstream, 0, false, Arc::new(MockLimits::default()));
    let ctx = ctx().with_cancellation(cancellation.clone());
    let reqs = (0..2)
        .map(|_| {
            http::Request::builder()
                .uri("/")
                .body(Vec::new())
                .unwrap_or_else(|_| http::Request::new(Vec::new()))
        })
        .collect();
    let mut stream = middleware.merge_responses_stream(&ctx, reqs);
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let first = stream.read(&mut chunk).expect("read");
    buf.extend_from_slice(&chunk[..first]);
    cancellation.cancel("request canceled while streaming response");
    stream.read_to_end(&mut buf).expect("read");
    assert!(String::from_utf8_lossy(&buf).contains("request canceled while streaming response"));
}
