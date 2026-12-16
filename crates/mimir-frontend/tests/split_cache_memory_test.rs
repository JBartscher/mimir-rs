#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/split_and_cache_test.go.
use mimir_cache::InstrumentedMockCache;
use mimir_frontend::querymiddleware::{
    codec::Codec,
    limits::Limits,
    roundtrip::{
        new_empty_prometheus_response, APIError, APIErrorType, Config, Context, MetricsQueryRequest,
    },
    tripperware::{split_memory_tracker, TripperwareBuilder},
};
use mimir_proto::client::streaming::InflightMemoryConsumptionTracker;
use std::{
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    time::Duration,
};

struct TestLimits(AtomicU64);
impl Limits for TestLimits {
    fn max_estimated_memory_consumption_per_query(&self, _: &str) -> u64 {
        self.0.load(SeqCst)
    }
    fn results_cache_ttl(&self, _: &str) -> Duration {
        Duration::from_secs(3600)
    }
}

#[test]
fn full_hits_and_split_children_charge_the_same_query_budget() {
    // Empty matrix protobuf: 9 bytes for status, 10 for data. Neither the
    // serialized cache extent nor the HTTP JSON body has this size.
    const PROTO_BYTES: u64 = 19;
    for enforce in [true, false] {
        let limits = Arc::new(TestLimits(0.into()));
        let calls = Arc::new(AtomicUsize::default());
        let mut builder = TripperwareBuilder::new(
            Config {
                cache_results: true,
                enable_remote_execution: true,
                split_queries_by_interval: Duration::from_secs(86400),
                ..Default::default()
            },
            limits.clone(),
            Codec::default(),
        )
        .with_cache(Some(Arc::new(InstrumentedMockCache::new())));
        if !enforce {
            builder = builder.with_split_memory_tracker_factory(
                InflightMemoryConsumptionTracker::new_unlimited(None),
            );
        }
        let engine_calls = calls.clone();
        let transport = builder
            .with_engine_handler(Arc::new(move |ctx: &Context, _: &MetricsQueryRequest| {
                engine_calls.fetch_add(1, SeqCst);
                let tracker = split_memory_tracker(ctx).expect("child tracker");
                tracker
                    .increase_memory_consumption(1)
                    .map_err(|err| APIError::new(APIErrorType::Exec, err.to_string()))?;
                tracker.decrease_memory_consumption(1);
                Ok(new_empty_prometheus_response())
            }))
            .build()(Arc::new(|_: &http::Request<Vec<u8>>| {
            panic!("expected engine handler")
        }));
        let query = |end: u64| {
            let req = http::Request::builder()
                .uri(format!(
                    "/api/v1/query_range?query=up&start=0&end={end}&step=60"
                ))
                .header("x-scope-orgid", "tenant")
                .body(Vec::new())
                .unwrap();
            transport.round_trip(&req)
        };
        query(86340).unwrap();
        assert_eq!(calls.load(SeqCst), 1);
        limits.0.store(PROTO_BYTES - 1, SeqCst);
        let hit = query(86340);
        if enforce {
            let err = hit.unwrap_err().api_error.unwrap();
            assert_eq!(err.error_type, APIErrorType::Exec);
            assert!(err
                .message
                .contains("err-mimir-max-estimated-memory-consumption-per-query"));
        } else {
            hit.unwrap();
        }
        assert_eq!(calls.load(SeqCst), 1);
        limits.0.store(PROTO_BYTES, SeqCst);
        query(86340).unwrap();
        // The first day's 19 bytes remain reserved during the cache miss on day two.
        let partial = query(87000);
        if enforce {
            assert_eq!(
                partial.unwrap_err().api_error.unwrap().error_type,
                APIErrorType::Exec
            );
            limits.0.store(PROTO_BYTES + 1, SeqCst);
            query(87000).unwrap();
        } else {
            partial.unwrap();
        }
        let before = calls.load(SeqCst);
        limits.0.store(2 * PROTO_BYTES - 1, SeqCst);
        let combined = query(87000);
        if enforce {
            assert_eq!(
                combined.unwrap_err().api_error.unwrap().error_type,
                APIErrorType::Exec
            );
        } else {
            combined.unwrap();
        }
        assert_eq!(calls.load(SeqCst), before);
        limits.0.store(2 * PROTO_BYTES, SeqCst);
        query(87000).unwrap();
        assert_eq!(calls.load(SeqCst), before);
    }
}
