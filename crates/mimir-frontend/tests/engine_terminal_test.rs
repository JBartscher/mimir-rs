#![allow(clippy::unwrap_used)]
//! Upstream: pkg/frontend/querymiddleware/{roundtrip,limits}_test.go and pkg/frontend/v2/remoteexec_test.go.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mimir_frontend::querymiddleware::engine::with_evaluation_reservation;
use mimir_frontend::querymiddleware::roundtrip::{
    new_empty_prometheus_response, Config, Context, MetricsQueryRequest,
};
use mimir_frontend::querymiddleware::tripperware::TripperwareBuilder;
use mimir_frontend::querymiddleware::{Codec, MockLimits};
use mimir_frontend::v2::frontend::RequestContext;
use mimir_frontend::v2::queue_reservation::reservation_scope_from_context;

#[test]
fn only_remote_metrics_queries_use_engine_terminal() {
    for enabled in [true, false] {
        let engine_calls = Arc::new(AtomicUsize::new(0));
        let calls = engine_calls.clone();
        let config = Config {
            enable_remote_execution: enabled,
            max_retries: 0,
            ..Config::with_defaults()
        };
        let wrap = TripperwareBuilder::new(config, Arc::new(MockLimits::default()), Codec::default())
            .with_engine_handler(Arc::new(move |ctx: &Context, req: &MetricsQueryRequest| {
                assert_eq!(ctx.tenant_ids, ["tenant"]);
                assert_eq!(req.get_query(), "up");
                assert!(req.get_options().cache_disabled);
                match calls.fetch_add(1, Ordering::Relaxed) {
                    0 => assert!(matches!(req, MetricsQueryRequest::Instant(r) if r.time == 3000)),
                    1 => assert!(matches!(req, MetricsQueryRequest::Range(r) if (r.start,r.end,r.step) == (1000,7000,2000))),
                    n => panic!("extra engine call {n}"),
                }
                Ok(new_empty_prometheus_response())
            })).build();
        let http_calls = Arc::new(AtomicUsize::new(0));
        let calls = http_calls.clone();
        let transport = wrap(Arc::new(move |_: &http::Request<Vec<u8>>| {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(http::Response::builder()
                .header("Content-Type", "application/json")
                .body(
                    br#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#.to_vec(),
                )
                .unwrap())
        }));
        for path in [
            "/api/v1/query?query=up&time=3",
            "/api/v1/query_range?query=up&start=1&end=7&step=2",
            "/other",
        ] {
            let req = http::Request::builder()
                .uri(path)
                .header("X-Scope-OrgID", "tenant")
                .header("Cache-Control", "no-store")
                .body(vec![])
                .unwrap();
            assert!(transport.round_trip(&req).unwrap().status().is_success());
        }
        assert_eq!(
            engine_calls.load(Ordering::Relaxed),
            if enabled { 2 } else { 0 }
        );
        assert_eq!(
            http_calls.load(Ordering::Relaxed),
            if enabled { 1 } else { 3 }
        );
    }
}

#[test]
fn reservations_do_not_leak_into_the_next_evaluation() {
    let parent = RequestContext::background();
    for fail in [true, false] {
        let mut observed = None;
        let result = with_evaluation_reservation(&parent, true, |ctx| {
            let scope = reservation_scope_from_context(ctx).unwrap();
            scope.register().unwrap();
            observed = Some(scope);
            if fail {
                Err(())
            } else {
                Ok(())
            }
        });
        assert_eq!(result.is_err(), fail);
        assert!(observed.unwrap().is_closed());
        assert!(reservation_scope_from_context(&parent).is_none());
    }
    with_evaluation_reservation(&parent, false, |ctx| {
        assert!(reservation_scope_from_context(ctx).is_none());
        Ok::<_, ()>(())
    })
    .unwrap();
}
