use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_config::{LimitsConfig, ModelDuration, Overrides};
use mimir_promql::engine as classic;
use mimir_storage::lazyquery::{
    Annotations, Context as LazyContext, LabelHints, Querier, Queryable, SelectHints,
};
use mimir_storage::series::{ConcreteSeriesSet, Labels, Series, SeriesIterator, SeriesSet};
use mimir_tsdb::matcher::LabelMatcher;

use super::*;

#[derive(Clone, Debug, PartialEq)]
struct Call {
    backend: &'static str,
    method: &'static str,
    tenant: Option<String>,
    querier_min_t: i64,
    querier_max_t: i64,
    hints: Option<SelectHints>,
    label_limit: Option<usize>,
}

#[derive(Default)]
struct Recorder {
    calls: Mutex<Vec<Call>>,
}

impl Recorder {
    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }
}

struct FakeQueryable {
    backend: &'static str,
    recorder: Arc<Recorder>,
    series_to_add: u64,
}

struct FakeQuerier {
    backend: &'static str,
    recorder: Arc<Recorder>,
    series_to_add: u64,
    min_t: i64,
    max_t: i64,
}

impl Queryable for FakeQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, String> {
        Ok(Box::new(FakeQuerier {
            backend: self.backend,
            recorder: Arc::clone(&self.recorder),
            series_to_add: self.series_to_add,
            min_t: mint,
            max_t: maxt,
        }))
    }
}

impl FakeQuerier {
    fn record(&self, method: &'static str, ctx: &LazyContext, hints: Option<&SelectHints>, label_limit: Option<usize>) {
        self.recorder.calls.lock().unwrap().push(Call {
            backend: self.backend,
            method,
            tenant: ctx.tenant_id.clone(),
            querier_min_t: self.min_t,
            querier_max_t: self.max_t,
            hints: hints.cloned(),
            label_limit,
        });
    }
}

impl Querier for FakeQuerier {
    fn select(
        &self,
        ctx: &LazyContext,
        _sort_series: bool,
        hints: Option<&SelectHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.record("select", ctx, hints, None);
        let limiter = mimir_proto::client::streaming::query_limiter_from_context_with_fallback();
        for fingerprint in 0..self.series_to_add {
            if let Err(err) = limiter.add_series_hash(fingerprint) {
                return Box::new(ErrSeriesSet(err.to_string()));
            }
        }
        Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
    }

    fn label_values(
        &self,
        ctx: &LazyContext,
        _name: &str,
        hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        self.record("label_values", ctx, None, hints.map(|h| h.limit));
        Ok((vec![self.backend.to_string()], Annotations::new()))
    }

    fn label_names(
        &self,
        ctx: &LazyContext,
        hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        self.record("label_names", ctx, None, hints.map(|h| h.limit));
        Ok((vec![self.backend.to_string()], Annotations::new()))
    }

    fn close(&self) -> Result<(), String> {
        Ok(())
    }
}

struct Harness {
    recorder: Arc<Recorder>,
    queryable: Arc<dyn Queryable>,
}

fn harness(limits: LimitsConfig, query_store_after: Duration, federation: bool, series_to_add: u64) -> Harness {
    let recorder = Arc::new(Recorder::default());
    let queryable = MultiQueryable {
        distributor: Some(Arc::new(FakeQueryable {
            backend: "ingester",
            recorder: Arc::clone(&recorder),
            series_to_add,
        })),
        store: Arc::new(FakeQueryable {
            backend: "store-gateway",
            recorder: Arc::clone(&recorder),
            series_to_add: 0,
        }),
        query_metrics: Arc::new(mimir_proto::client::streaming::QueryMetrics::new(None)),
        overrides: Overrides::new(limits),
        query_store_after,
    };
    let queryable: Arc<dyn Queryable> = if federation {
        querier_queryable(Arc::new(queryable), true, false, None).unwrap()
    } else {
        Arc::new(queryable)
    };
    Harness { recorder, queryable }
}

fn ctx(tenant: &str) -> LazyContext {
    LazyContext {
        tenant_id: Some(tenant.to_string()),
        ..LazyContext::default()
    }
}

fn select_err(h: &Harness, tenant: &str, start: i64, end: i64) -> Option<String> {
    let querier = h.queryable.querier(start, end).unwrap();
    let hints = SelectHints {
        start,
        end,
        ..SelectHints::default()
    };
    let mut set = querier.select(&ctx(tenant), true, Some(&hints), &[]);
    while set.next() {}
    let err = set.err();
    querier.close().unwrap();
    err
}

const HOUR_MS: i64 = 3_600_000;

#[test]
fn multi_querier_rejects_invalid_and_multiple_tenant_ids() {
    let h = harness(LimitsConfig::default(), Duration::ZERO, false, 0);
    let now = now_ms();
    assert_eq!(
        select_err(&h, "..", now - HOUR_MS, now).as_deref(),
        Some("tenant ID is '.' or '..'")
    );
    assert_eq!(
        select_err(&h, "a/../b", now - HOUR_MS, now).as_deref(),
        Some("tenant ID 'a/../b' contains unsupported character '/'")
    );
    assert_eq!(
        select_err(&h, "a|b", now - HOUR_MS, now).as_deref(),
        Some("multiple org IDs present")
    );
    let querier = h.queryable.querier(now - HOUR_MS, now).unwrap();
    let err = querier
        .label_names(&LazyContext::default(), None, &[])
        .unwrap_err();
    assert_eq!(err, "no org id");
    assert!(h.recorder.calls().is_empty(), "no backend may see an invalid tenant");

    let federated = harness(LimitsConfig::default(), Duration::ZERO, true, 0);
    assert_eq!(select_err(&federated, "b|a", now - HOUR_MS, now), None);
    let tenants: Vec<_> = federated
        .recorder
        .calls()
        .into_iter()
        .map(|c| (c.backend, c.tenant.unwrap_or_default()))
        .collect();
    assert_eq!(
        tenants,
        vec![
            ("ingester", "a".to_string()),
            ("store-gateway", "a".to_string()),
            ("ingester", "b".to_string()),
            ("store-gateway", "b".to_string()),
        ]
    );
}

#[test]
fn query_extractor_propagates_label_policies_only_when_enabled() {
    let mut headers = HeaderMap::new();
    headers.insert(
        mimir_querier::labelaccess::HTTP_HEADER_KEY,
        "t:%7Bjob%3D%22demo%22%7D".parse().unwrap(),
    );
    let enabled = query_propagation_with(&headers, true);
    let policies = mimir_querier::labelaccess::extract_label_matchers_propagation(&enabled).unwrap();
    assert_eq!(policies.get("t").unwrap()[0].selector[0].to_string(), "job=\"demo\"");
    let empty = query_propagation_with(&HeaderMap::new(), true);
    assert!(mimir_querier::labelaccess::extract_label_matchers_propagation(&empty).unwrap().is_empty());
    let disabled = query_propagation_with(&headers, false);
    assert_eq!(
        mimir_querier::labelaccess::extract_label_matchers_propagation(&disabled),
        Err(mimir_querier::labelaccess::LabelAccessError::NoMatcherSource)
    );
}

#[test]
fn multi_querier_trims_tenant_metadata_before_reaching_backends() {
    let h = harness(LimitsConfig::default(), Duration::ZERO, false, 0);
    let now = now_ms();
    assert_eq!(select_err(&h, "team:meta=1|team", now - HOUR_MS, now), None);
    let calls = h.recorder.calls();
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|c| c.tenant.as_deref() == Some("team")));
}

#[test]
fn multi_querier_installs_per_tenant_query_limiter() {
    let limits = LimitsConfig {
        max_fetched_series_per_query: 1,
        ..LimitsConfig::default()
    };
    let h = harness(limits, Duration::ZERO, false, 2);
    let now = now_ms();
    let err = select_err(&h, "user", now - HOUR_MS, now).expect("series limit must fail the select");
    assert!(
        err.contains("the query exceeded the maximum number of series (limit: 1 series)"),
        "{err}"
    );

    let unlimited = harness(LimitsConfig::default(), Duration::ZERO, false, 2);
    assert_eq!(select_err(&unlimited, "user", now - HOUR_MS, now), None);
}

#[test]
fn multi_querier_validates_query_time_range() {
    let limits = LimitsConfig {
        max_query_lookback: ModelDuration::from_hours(1),
        ..LimitsConfig::default()
    };
    let h = harness(limits, Duration::ZERO, false, 0);
    let now = now_ms();
    assert_eq!(select_err(&h, "user", now - 3 * HOUR_MS, now), None);
    let calls = h.recorder.calls();
    assert_eq!(calls.len(), 2);
    for call in &calls {
        let hints = call.hints.as_ref().unwrap();
        assert!(hints.start >= now - HOUR_MS, "start not clamped: {call:?}");
        assert!(call.querier_min_t >= now - HOUR_MS, "querier mint not clamped: {call:?}");
        assert_eq!(hints.end, now);
    }

    let h = harness(LimitsConfig { max_query_lookback: ModelDuration::from_hours(1), ..LimitsConfig::default() }, Duration::ZERO, false, 0);
    assert_eq!(select_err(&h, "user", now - 5 * HOUR_MS, now - 4 * HOUR_MS), None);
    assert!(h.recorder.calls().is_empty(), "empty range after lookback clamp queries nothing");

    let h = harness(
        LimitsConfig {
            max_partial_query_length: ModelDuration::from_hours(1),
            ..LimitsConfig::default()
        },
        Duration::ZERO,
        false,
        0,
    );
    let err = select_err(&h, "user", now - 2 * HOUR_MS, now).unwrap();
    assert!(
        err.starts_with("the query time range exceeds the limit (query length: 2h0m0s, limit: 1h0m0s) (err-mimir-max-query-length)"),
        "{err}"
    );
    assert!(h.recorder.calls().is_empty());
}

#[test]
fn multi_querier_routes_selects_and_label_calls_by_configured_store_after_and_ingesters_within() {
    let now = now_ms();
    let h = harness(LimitsConfig::default(), Duration::from_secs(12 * 3600), false, 0);
    assert_eq!(select_err(&h, "user", now - HOUR_MS, now), None);
    let querier = h.queryable.querier(now - HOUR_MS, now).unwrap();
    let (names, _) = querier.label_names(&ctx("user"), None, &[]).unwrap();
    assert_eq!(names, vec!["ingester".to_string()]);
    assert!(h.recorder.calls().iter().all(|c| c.backend == "ingester"));

    let h = harness(LimitsConfig::default(), Duration::ZERO, false, 0);
    let querier = h.queryable.querier(now - HOUR_MS, now).unwrap();
    let (values, _) = querier.label_values(&ctx("user"), "job", None, &[]).unwrap();
    assert_eq!(values, vec!["ingester".to_string(), "store-gateway".to_string()]);

    let h = harness(
        LimitsConfig {
            query_ingesters_within: ModelDuration::from_hours(13),
            ..LimitsConfig::default()
        },
        Duration::from_secs(12 * 3600),
        false,
        0,
    );
    let querier = h.queryable.querier(now - 30 * HOUR_MS, now - 20 * HOUR_MS).unwrap();
    let (names, _) = querier.label_names(&ctx("user"), None, &[]).unwrap();
    assert_eq!(names, vec!["store-gateway".to_string()]);
}

#[test]
fn multi_querier_clamps_label_limits_with_warning() {
    let h = harness(
        LimitsConfig {
            max_label_names_limit: 5,
            ..LimitsConfig::default()
        },
        Duration::ZERO,
        false,
        0,
    );
    let now = now_ms();
    let querier = h.queryable.querier(now - HOUR_MS, now).unwrap();
    let (_, warnings) = querier
        .label_names(&ctx("user"), Some(&LabelHints { limit: 10, ..LabelHints::default() }), &[])
        .unwrap();
    assert_eq!(
        warnings.as_strings(),
        vec!["results may be truncated due to querier.max-label-names-limit (requested limit: 10, enforced: 5)".to_string()]
    );
    assert!(h.recorder.calls().iter().all(|c| c.label_limit == Some(5)));
}

struct ErrIteratorSeries;

impl Series for ErrIteratorSeries {
    fn labels(&self) -> Labels {
        Labels::from_strings(&["__name__", "up"])
    }
    fn iterator(&self) -> Box<dyn SeriesIterator> {
        mimir_storage::series::new_err_iterator("store-gateway stream broke")
    }
}

#[test]
fn classic_set_adapter_surfaces_iterator_errors() {
    let inner: Box<dyn SeriesSet> = Box::new(ConcreteSeriesSet::from_sorted_series(vec![
        Arc::new(ErrIteratorSeries) as Arc<dyn Series>,
    ]));
    let mut set = ClassicSetAdapter {
        inner: Mutex::new(inner),
        error: Mutex::new(None),
    };
    use classic::storage::SeriesSet as _;
    assert!(set.next_arc().is_none());
    assert_eq!(set.err().as_deref(), Some("store-gateway stream broke"));
    assert!(!set.next());
}

fn config(yaml: &str) -> MimirConfig {
    let mut cfg = MimirConfig::default();
    cfg.load_config_from_bytes(yaml.as_bytes(), false)
        .unwrap_or_else(|e| panic!("config: {e}"));
    cfg
}

#[test]
fn standalone_querier_starts_worker_when_scheduler_address_set() {
    let cfg = config("target: querier\nfrontend_worker:\n  scheduler_address: sched:9095\n");
    let worker = effective_worker_config(&cfg, 9095).unwrap();
    assert!(worker.is_scheduler_configured());
    assert_eq!(worker.scheduler_address, "sched:9095");

    let cfg = config("target: querier\n");
    let worker = effective_worker_config(&cfg, 9095).unwrap();
    assert!(!worker.is_scheduler_configured(), "standalone querier must not auto-configure localhost");
    assert_eq!(worker.scheduler_address, "");

    let cfg = config("target: all\n");
    let worker = effective_worker_config(&cfg, 9095).unwrap();
    assert_eq!(worker.scheduler_address, "127.0.0.1:9095");
}

#[test]
fn standalone_querier_starts_worker_in_ring_discovery_mode_with_configured_kv() {
    let cfg = config(
        "target: querier\nquery_scheduler:\n  service_discovery_mode: ring\n  ring:\n    kvstore:\n      store: consul\n      prefix: sched/\n      consul:\n        host: consul:8500\n    heartbeat_timeout: 2m\n",
    );
    let worker = effective_worker_config(&cfg, 9095).unwrap();
    assert!(worker.is_scheduler_configured());
    assert_eq!(worker.scheduler_address, "");
    let ring = &worker.query_scheduler_discovery.ring;
    assert_eq!(ring.kvstore.store, "consul");
    assert_eq!(ring.kvstore.prefix, "sched/");
    assert_eq!(ring.kvstore.consul.host, "consul:8500");
    assert_eq!(ring.heartbeat_timeout, mimir_config::GoDuration::from_secs(120));

    let cfg = config(
        "target: querier\nquery_scheduler:\n  service_discovery_mode: ring\nfrontend_worker:\n  scheduler_address: sched:9095\n",
    );
    let err = effective_worker_config(&cfg, 9095).unwrap_err().to_string();
    assert!(
        err.contains("scheduler address cannot be specified when query-scheduler service discovery mode is set to 'ring'"),
        "{err}"
    );
}

#[test]
fn worker_config_reads_id_dns_period_and_grpc_clients() {
    let cfg = config(
        "target: querier\nfrontend_worker:\n  scheduler_address: sched:9095\n  id: querier-7\n  dns_lookup_duration: 3s\n  grpc_client_config:\n    max_send_msg_size: 1234\n    health_check_grace_period: 7s\n  query_scheduler_grpc_client_config:\n    tls_enabled: true\n    max_recv_msg_size: 4321\n    grpc_compression: snappy\n    cluster_validation:\n      label: prod\nquerier:\n  max_concurrent: 16\n",
    );
    let worker = effective_worker_config(&cfg, 9095).unwrap();
    assert_eq!(worker.querier_id, "querier-7");
    assert_eq!(worker.dns_lookup_period, Duration::from_secs(3));
    assert_eq!(worker.max_concurrent_requests, 16);
    assert_eq!(worker.query_frontend_grpc_client_config.config.max_send_msg_size, 1234);
    assert_eq!(
        worker.query_frontend_grpc_client_config.health_check_grace_period,
        Duration::from_secs(7)
    );
    let sched = &worker.query_scheduler_grpc_client_config;
    assert!(sched.tls_enabled);
    assert_eq!(sched.max_recv_msg_size, 4321);
    assert_eq!(sched.grpc_compression, "snappy");
    assert_eq!(sched.cluster_validation_label, "prod");

    let cfg = config(
        "target: querier\nfrontend_worker:\n  scheduler_address: sched:9095\n  query_scheduler_grpc_client_config:\n    tls_enabled: true\n    tls_ca_path: /etc/ca.pem\n",
    );
    let err = effective_worker_config(&cfg, 9095).unwrap_err().to_string();
    assert!(err.contains("-querier.scheduler-client.tls-ca-path is not supported yet"), "{err}");
}

#[test]
fn store_gateway_client_compression_is_not_validated_like_go() {
    for compression in ["s2", "zstd"] {
        let cfg = config(&format!(
            "target: querier\nquerier:\n  store_gateway_client:\n    grpc_compression: {compression}\n"
        ));
        let client = querier_config::store_gateway_client_config(&cfg).unwrap();
        assert_eq!(client.grpc.grpc_compression, compression);
    }
}

#[test]
fn store_gateway_client_and_dynamic_replication_come_from_config() {
    let cfg = config(
        "target: querier\nquerier:\n  store_gateway_client:\n    tls_enabled: true\n    grpc_compression: gzip\n    max_recv_msg_size: 99\n    cluster_validation:\n      label: prod\nstore_gateway:\n  dynamic_replication:\n    enabled: true\n    multiple: 3\n",
    );
    let client = querier_config::store_gateway_client_config(&cfg).unwrap();
    assert!(client.grpc.tls_enabled);
    assert_eq!(client.grpc.grpc_compression, "gzip");
    assert_eq!(client.grpc.max_recv_msg_size, 99);
    assert_eq!(client.grpc.cluster_validation_label, "prod");
    let dynamic = querier_config::dynamic_replication_config(&cfg);
    assert!(dynamic.enabled);
    assert_eq!(dynamic.multiple, 3);
    assert_eq!(dynamic.max_time_threshold, Duration::from_secs(25 * 3600));

    let cfg = config("target: querier\nquerier:\n  store_gateway_client:\n    tls_server_name: sg\n");
    let err = querier_config::store_gateway_client_config(&cfg).unwrap_err().to_string();
    assert!(err.contains("-querier.store-gateway-client.tls-server-name"), "{err}");
}

#[test]
fn consistency_extractor_propagates_read_consistency_to_distributor_ring_context() {
    let mut headers = HeaderMap::new();
    headers.insert("X-Read-Consistency", "strong".parse().unwrap());
    headers.insert("X-Read-Consistency-Offsets", "1:2".parse().unwrap());
    let propagation = query_propagation(&headers);
    let consistency = read_consistency(&propagation).expect("consistency extracted");
    assert_eq!(consistency.level.as_deref(), Some("strong"));
    assert_eq!(consistency.offsets.as_ref().map(|o| o.0.as_str()), Some("1:2"));

    let lazy = LazyContext {
        tenant_id: Some("user".to_string()),
        propagation,
    };
    let query_ctx = DistributorAdapter::ctx(&lazy);
    assert_eq!(query_ctx.user_id, "user");
    let ring_value = query_ctx
        .ring
        .value::<mimir_querier::api::ReadConsistencyContext, mimir_querier::api::ReadConsistencyContext>()
        .expect("ring context carries read consistency");
    assert_eq!(ring_value.level.as_deref(), Some("strong"));

    let mut headers = HeaderMap::new();
    headers.insert("X-Read-Consistency", "bogus".parse().unwrap());
    assert!(read_consistency(&query_propagation(&headers)).is_none());
}

mod multi_searcher {
    use std::collections::BTreeMap;

    use mimir_proto::cortexpb::metric_metadata::MetricType;
    use mimir_proto::cortexpb::MetricMetadata;
    use mimir_storage::lazyquery::{
        new_err_search_result_set, new_search_result_set_from_slice, SearchOrdering, SearchResult,
    };

    use super::*;

    #[derive(Clone, Default)]
    struct MockSearch {
        names: Vec<SearchResult>,
        names_err: Option<String>,
        values: Vec<SearchResult>,
        values_err: Option<String>,
        metadata: Option<BTreeMap<String, MetricMetadata>>,
    }

    struct MockSearchQueryable(MockSearch);

    impl Queryable for MockSearchQueryable {
        fn querier(&self, _: i64, _: i64) -> Result<Box<dyn Querier>, String> {
            Ok(Box::new(MockSearchQuerier(self.0.clone())))
        }
    }

    struct MockSearchQuerier(MockSearch);

    impl Querier for MockSearchQuerier {
        fn as_search_querier(&self) -> Option<&dyn SearchQuerier> {
            Some(self)
        }
        fn as_metadata_fetcher(&self) -> Option<&dyn MetricMetadataFetcher> {
            self.0.metadata.as_ref().map(|_| self as &dyn MetricMetadataFetcher)
        }
        fn select(&self, _: &LazyContext, _: bool, _: Option<&SelectHints>, _: &[LabelMatcher]) -> Box<dyn SeriesSet> {
            Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
        }
        fn label_values(&self, _: &LazyContext, _: &str, _: Option<&LabelHints>, _: &[LabelMatcher]) -> Result<(Vec<String>, Annotations), String> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn label_names(&self, _: &LazyContext, _: Option<&LabelHints>, _: &[LabelMatcher]) -> Result<(Vec<String>, Annotations), String> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn close(&self) -> Result<(), String> {
            Ok(())
        }
    }

    impl SearchQuerier for MockSearchQuerier {
        fn search_label_names(&self, _: &LazyContext, _: Option<&SearchParams>, _: Option<&SearchHints>, _: &[LabelMatcher]) -> Box<dyn SearchResultSet> {
            match &self.0.names_err {
                Some(err) => new_err_search_result_set(err.clone()),
                None => new_search_result_set_from_slice(self.0.names.clone(), Annotations::new()),
            }
        }
        fn search_label_values(&self, _: &LazyContext, _: &str, _: Option<&SearchParams>, _: Option<&SearchHints>, _: &[LabelMatcher]) -> Box<dyn SearchResultSet> {
            match &self.0.values_err {
                Some(err) => new_err_search_result_set(err.clone()),
                None => new_search_result_set_from_slice(self.0.values.clone(), Annotations::new()),
            }
        }
    }

    impl MetricMetadataFetcher for MockSearchQuerier {
        fn fetch_metric_metadata(&self, _: &LazyContext, names: &[String], _: &[Vec<LabelMatcher>]) -> Result<BTreeMap<String, MetricMetadata>, String> {
            let md = self.0.metadata.clone().unwrap_or_default();
            Ok(names.iter().filter_map(|n| md.get(n).map(|m| (n.clone(), m.clone()))).collect())
        }
    }

    fn r(value: &str, score: f64) -> SearchResult {
        SearchResult {
            value: value.into(),
            score,
            metadata: None,
        }
    }

    fn build(dist: Option<MockSearch>, block: Option<MockSearch>, limits: LimitsConfig, min_t: i64, max_t: i64) -> Box<dyn Querier> {
        let limits = LimitsConfig {
            query_ingesters_within: ModelDuration::from_hours(0),
            ..limits
        };
        let store: Arc<dyn Queryable> = match block {
            Some(block) => Arc::new(MockSearchQueryable(block)),
            None => Arc::new(MockSearchQueryable(MockSearch::default())),
        };
        let queryable = MultiQueryable {
            distributor: dist.map(|d| Arc::new(MockSearchQueryable(d)) as Arc<dyn Queryable>),
            store,
            query_metrics: Arc::new(mimir_proto::client::streaming::QueryMetrics::new(None)),
            overrides: Overrides::new(limits),
            query_store_after: Duration::from_secs(12 * 3600),
        };
        queryable.querier(min_t, max_t).unwrap()
    }

    fn mq(dist: MockSearch, block: MockSearch) -> Box<dyn Querier> {
        build(Some(dist), Some(block), LimitsConfig::default(), 0, 1000)
    }

    fn names(values: &[(&str, f64)]) -> MockSearch {
        MockSearch {
            names: values.iter().map(|(v, s)| r(v, *s)).collect(),
            ..MockSearch::default()
        }
    }

    fn values(values: &[&str]) -> MockSearch {
        MockSearch {
            values: values.iter().map(|v| r(v, 1.0)).collect(),
            ..MockSearch::default()
        }
    }

    fn order(order_by: SearchOrdering, limit: usize) -> SearchHints {
        SearchHints {
            order_by,
            limit,
            ..SearchHints::default()
        }
    }

    struct Drained {
        values: Vec<String>,
        scores: Vec<f64>,
        warnings: Vec<String>,
        err: Option<String>,
    }

    fn drain(rs: Box<dyn SearchResultSet>) -> Drained {
        let mut d = Drained {
            values: Vec::new(),
            scores: Vec::new(),
            warnings: Vec::new(),
            err: None,
        };
        while rs.next() {
            let at = rs.at();
            d.values.push(at.value);
            d.scores.push(at.score);
        }
        d.err = rs.err();
        d.warnings = rs.warnings().as_strings();
        let _ = rs.close();
        d
    }

    fn search_names(q: &dyn Querier, hints: SearchHints) -> Drained {
        drain(q.as_search_querier().expect("multiQuerier implements search").search_label_names(&ctx("user-1"), None, Some(&hints), &[]))
    }

    fn search_values(q: &dyn Querier, hints: SearchHints) -> Drained {
        drain(q.as_search_querier().unwrap().search_label_values(&ctx("user-1"), "env", None, Some(&hints), &[]))
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_BothChildrenOK
    #[test]
    fn search_label_names_both_children_ok() {
        let q = mq(names(&[("a", 1.0), ("c", 1.0)]), names(&[("b", 1.0), ("d", 1.0)]));
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueAsc, 0));
        assert!(d.err.is_none());
        assert_eq!(d.values, vec!["a", "b", "c", "d"]);
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_DistributorErrorSurfacesViaMerge
    #[test]
    fn search_label_names_distributor_error_surfaces_via_merge() {
        let failing = MockSearch {
            names_err: Some("boom from distributor".into()),
            ..MockSearch::default()
        };
        let d = search_names(mq(failing, names(&[("b", 1.0)])).as_ref(), order(SearchOrdering::ValueAsc, 0));
        assert_eq!(d.err.as_deref(), Some("boom from distributor"));
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_BlockStoreErrorSurfacesViaMerge
    #[test]
    fn search_label_names_block_store_error_surfaces_via_merge() {
        let failing = MockSearch {
            names_err: Some("boom from blockstore".into()),
            ..MockSearch::default()
        };
        let d = search_names(mq(names(&[("a", 1.0)]), failing).as_ref(), order(SearchOrdering::ValueAsc, 0));
        assert_eq!(d.err.as_deref(), Some("boom from blockstore"));
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_BothChildrenEmptyReturnsEmpty
    #[test]
    fn search_label_names_both_children_empty_returns_empty() {
        let d = search_names(mq(MockSearch::default(), MockSearch::default()).as_ref(), order(SearchOrdering::ValueAsc, 0));
        assert!(d.err.is_none());
        assert!(d.values.is_empty());
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_TimeRangeShortCircuit
    #[test]
    fn search_label_names_time_range_short_circuit() {
        let q = build(Some(names(&[("a", 1.0)])), None, LimitsConfig::default(), 1000, 500);
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueAsc, 0));
        assert!(d.err.is_none());
        assert!(d.values.is_empty());
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_LimitClampTriggersWarning
    #[test]
    fn search_label_names_limit_clamp_triggers_warning() {
        let limits = LimitsConfig {
            max_label_names_limit: 100,
            ..LimitsConfig::default()
        };
        let q = build(Some(names(&[("a", 1.0), ("b", 1.0), ("c", 1.0)])), None, limits, 0, 1000);
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueAsc, 10_000));
        assert!(d.err.is_none());
        assert_eq!(d.warnings.len(), 1, "expected one clamp warning");
        assert!(d.warnings[0].contains(mimir_querier::querier::MAX_LABEL_NAMES_LIMIT_FLAG));
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_LimitClampNotTriggered
    #[test]
    fn search_label_names_limit_clamp_not_triggered() {
        let limits = LimitsConfig {
            max_label_names_limit: 100,
            ..LimitsConfig::default()
        };
        let q = build(Some(names(&[("a", 1.0)])), None, limits, 0, 1000);
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueAsc, 50));
        assert!(d.err.is_none());
        assert!(d.warnings.is_empty());
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_DedupAcrossSourcesKeepsHighestScoreUnderValueOrder
    #[test]
    fn search_label_names_dedup_keeps_highest_score_under_value_order() {
        let q = mq(names(&[("bar", 1.0), ("foo", 0.7)]), names(&[("baz", 1.0), ("foo", 0.9)]));
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueAsc, 0));
        assert!(d.err.is_none());
        assert_eq!(d.values, vec!["bar", "baz", "foo"]);
        assert_eq!(d.scores.len(), 3);
        assert!((d.scores[2] - 0.9).abs() < 1e-9, "duplicate value collapses to higher score under value ordering");
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_OrderByValueDesc
    #[test]
    fn search_label_names_order_by_value_desc() {
        let q = mq(names(&[("c", 1.0), ("a", 1.0)]), names(&[("d", 1.0), ("b", 1.0)]));
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueDesc, 0));
        assert!(d.err.is_none());
        assert_eq!(d.values, vec!["d", "c", "b", "a"]);
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_OrderByScoreDesc
    #[test]
    fn search_label_names_order_by_score_desc() {
        let q = mq(names(&[("alpha", 0.95), ("delta", 0.5)]), names(&[("beta", 0.9), ("gamma", 0.6)]));
        assert_eq!(
            search_names(q.as_ref(), order(SearchOrdering::ScoreDesc, 0)).values,
            vec!["alpha", "beta", "gamma", "delta"]
        );
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelValues_ForwardsLabelName
    #[test]
    fn search_label_values_forwards_label_name() {
        let q = mq(values(&["prod", "staging"]), values(&["dev", "prod"]));
        let d = search_values(q.as_ref(), order(SearchOrdering::ValueAsc, 0));
        assert!(d.err.is_none());
        assert_eq!(d.values, vec!["dev", "prod", "staging"]);
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelValues_LimitClampUsesValuesLimit
    #[test]
    fn search_label_values_limit_clamp_uses_values_limit() {
        let limits = LimitsConfig {
            max_label_values_limit: 100,
            max_label_names_limit: 50,
            ..LimitsConfig::default()
        };
        let q = build(Some(values(&["a", "b", "c"])), None, limits, 0, 1000);
        let d = search_values(q.as_ref(), order(SearchOrdering::ValueAsc, 10_000));
        assert!(d.err.is_none());
        assert_eq!(d.warnings.len(), 1);
        assert!(d.warnings[0].contains(mimir_querier::querier::MAX_LABEL_VALUES_LIMIT_FLAG));
        assert!(!d.warnings[0].contains(mimir_querier::querier::MAX_LABEL_NAMES_LIMIT_FLAG));
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_FetchMetricMetadata
    #[test]
    fn fetch_metric_metadata_delegates_to_the_distributor_child() {
        let md = MetricMetadata {
            r#type: MetricType::Counter as i32,
            help: "help a".into(),
            unit: "s".into(),
            ..MetricMetadata::default()
        };
        let dist = MockSearch {
            metadata: Some(BTreeMap::from([("a".to_string(), md.clone())])),
            ..MockSearch::default()
        };
        let q = mq(dist, MockSearch::default());
        let got = q
            .as_metadata_fetcher()
            .expect("multiQuerier fetches metadata")
            .fetch_metric_metadata(&ctx("user-1"), &["a".into(), "b".into()], &[])
            .unwrap();
        assert_eq!(got, BTreeMap::from([("a".to_string(), md)]));

        let q = build(None, Some(MockSearch::default()), LimitsConfig::default(), 0, 1000);
        let got = q.as_metadata_fetcher().unwrap().fetch_metric_metadata(&ctx("user-1"), &["a".into()], &[]).unwrap();
        assert!(got.is_empty(), "no metadata-capable source is queried");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn store_queryable_service_runs_the_store_gateway_ring_client() {
    use mimir_common::services::{start_and_await_running, stop_and_await_terminated, State};
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&format!(
        "target: querier\nblocks_storage:\n  backend: filesystem\n  filesystem:\n    dir: {}\nstore_gateway:\n  sharding_ring:\n    kvstore:\n      store: inmemory\n",
        dir.path().display()
    ));
    let registry = Registry::new();
    let overrides = Overrides::new(LimitsConfig::default());
    let (_queryable, ring) = build_store_queryable(&cfg, &overrides, None, None, &registry).unwrap();
    assert_eq!(ring.state(), State::New);
    let svc = store_queryable_service(Arc::clone(&ring));
    start_and_await_running(ServiceContext::background(), svc.as_ref())
        .await
        .unwrap();
    assert_eq!(ring.state(), State::Running, "store-gateway ring client must run with the store queryable");
    stop_and_await_terminated(ServiceContext::background(), svc.as_ref())
        .await
        .unwrap();
    assert_eq!(ring.state(), State::Terminated);
}

fn httpgrpc_request(method: &str, url: &str, headers: &[(&str, &str)]) -> HttpRequest {
    HttpRequest {
        method: method.to_string(),
        url: url.to_string(),
        headers: headers
            .iter()
            .map(|(key, value)| mimir_proto::httpgrpcpb::Header {
                key: key.to_string(),
                values: vec![value.to_string()],
            })
            .collect(),
        body: Default::default(),
    }
}

fn header_values(request: &HttpRequest, name: &str) -> Vec<String> {
    request
        .headers
        .iter()
        .filter(|header| header.key.eq_ignore_ascii_case(name))
        .flat_map(|header| header.values.clone())
        .collect()
}

#[test]
fn worker_http_requests_get_the_no_auth_tenant_like_go_http_middleware() {
    let request = httpgrpc_request("GET", "/prometheus/api/v1/labels", &[]);
    let rewritten = worker_http_request(&request, Some("anonymous"));
    assert_eq!(vec!["anonymous"], header_values(&rewritten, "X-Scope-OrgID"));

    let request = httpgrpc_request(
        "GET",
        "/prometheus/api/v1/labels",
        &[("x-scope-orgid", "client")],
    );
    let rewritten = worker_http_request(&request, Some("anonymous"));
    assert_eq!(vec!["anonymous"], header_values(&rewritten, "X-Scope-OrgID"));

    let rewritten = worker_http_request(&request, None);
    assert_eq!(vec!["client"], header_values(&rewritten, "X-Scope-OrgID"));
}

#[test]
fn worker_http_get_urls_longer_than_a_uri_become_form_posts() {
    let query = format!(
        "match%5B%5D={}&start=0&end=10",
        "x".repeat(mimir_frontend::querymiddleware::codec::MAX_URI_LEN)
    );
    let request = httpgrpc_request(
        "GET",
        &format!("/prometheus/api/v1/series?{query}"),
        &[("X-Scope-OrgID", "tenant")],
    );
    let rewritten = worker_http_request(&request, None);
    assert_eq!("POST", rewritten.method);
    assert_eq!("/prometheus/api/v1/series", rewritten.url);
    assert_eq!(query.as_bytes(), rewritten.body.as_ref());
    assert_eq!(
        vec!["application/x-www-form-urlencoded"],
        header_values(&rewritten, "Content-Type")
    );

    let short = httpgrpc_request("GET", "/prometheus/api/v1/series?match%5B%5D=up", &[]);
    assert_eq!(short, worker_http_request(&short, None));
}

#[tokio::test(flavor = "multi_thread")]
async fn range_vector_splitting_config_builds_the_querier_intermediate_results_cache_client() {
    let cfg = config(
        "target: querier\nquerier:\n  mimir_query_engine:\n    range_vector_splitting:\n      enabled: true\n      split_interval: 30m\n      enable_subquery_splitting: true\n      intermediate_results_cache:\n        backend: memcached\n        memcached:\n          addresses: 127.0.0.1:11211\n",
    );
    assert_eq!(
        mimir_streamingpromql::expression::RangeVectorSplittingOptions {
            enabled: true,
            split_interval: Duration::from_secs(30 * 60),
            enable_subquery_splitting: true,
        },
        crate::targets::mimir_query_engine_config(&cfg).range_vector_splitting
    );
    let registry = Registry::new();
    assert!(querier_intermediate_cache_client(&cfg, &registry).unwrap().is_some());
    let info = registry
        .gather()
        .into_iter()
        .find(|family| family.get_name() == "thanos_cache_client_info")
        .expect("thanos_cache_client_info");
    let labels: std::collections::BTreeMap<String, String> = info.get_metric()[0]
        .get_label()
        .iter()
        .map(|l| (l.get_name().to_string(), l.get_value().to_string()))
        .collect();
    assert_eq!(Some("querier"), labels.get("component").map(String::as_str));
    assert_eq!(Some("intermediate-result-cache"), labels.get("name").map(String::as_str));
    assert_eq!(Some("memcached"), labels.get("backend").map(String::as_str));

    let disabled = config("target: querier\n");
    assert!(!crate::targets::mimir_query_engine_config(&disabled).range_vector_splitting.enabled);
    assert!(querier_intermediate_cache_client(&disabled, &Registry::new()).unwrap().is_none());
}

fn querier_cfg(yaml: &str) -> MimirConfig {
    let mut cfg = MimirConfig::default();
    cfg.extra_sections
        .insert("querier".to_string(), serde_yaml::from_str(yaml).unwrap());
    cfg
}

fn querier_plan(cfg: &MimirConfig, expr: &str) -> String {
    querier_query_planner(cfg, &Registry::new())
        .unwrap()
        .new_query_plan(
            expr,
            mimir_streamingpromql::types::QueryTimeRange::new_instant(3_600_000),
            300_000,
            false,
            Vec::new(),
        )
        .unwrap()
        .to_string()
}

// Go initQuerierQueryPlanner / engine.NewPromQLEngineOptions: the querier's (and ruler's) MQE
// planner and engine take the -querier.mimir-query-engine.* options and the default evaluation
// interval from the querier engine config.
#[test]
fn querier_engine_reads_mimir_query_engine_options() {
    let defaults = streaming_engine_options(&MimirConfig::default()).unwrap();
    assert!(defaults.enable_common_subexpression_elimination);
    assert!(defaults.enable_multi_aggregation);
    assert!(!defaults.enable_narrow_binary_selectors);
    assert_eq!((defaults.no_step_subquery_interval_fn.0)(3_600_000), 60_000);

    let cfg = querier_cfg(
        "default_evaluation_interval: 30s\nmimir_query_engine:\n  enable_common_subexpression_elimination: false\n  enable_subset_selector_elimination: false\n  enable_range_query_range_vector_common_subexpression_elimination: false\n  enable_multi_aggregation: false\n  enable_narrow_binary_selectors: true\n  enable_reduce_matchers: false\n",
    );
    let opts = streaming_engine_options(&cfg).unwrap();
    assert!(!opts.enable_common_subexpression_elimination);
    assert!(!opts.enable_multi_aggregation);
    assert!(opts.enable_narrow_binary_selectors);
    assert!(!opts.enable_reduce_matchers);
    assert_eq!((opts.no_step_subquery_interval_fn.0)(3_600_000), 30_000);

    assert!(querier_plan(&MimirConfig::default(), "foo + foo").contains("Duplicate"));
    assert!(!querier_plan(&cfg, "foo + foo").contains("Duplicate"));
    assert!(querier_plan(&cfg, "max_over_time(foo[5m:])").contains("[5m0s:30s]"));

    let splitting = querier_cfg(
        "mimir_query_engine:\n  range_vector_splitting:\n    enabled: true\n    split_interval: 1h\n",
    );
    assert!(querier_plan(&splitting, "sum_over_time(foo[5h])").contains("SplitFunctionCall"));
    assert!(!querier_plan(&MimirConfig::default(), "sum_over_time(foo[5h])").contains("SplitFunctionCall"));
}

// Go NewQueryPlanner rejects multi-aggregation without common subexpression elimination.
#[test]
fn querier_engine_rejects_invalid_mimir_query_engine_options() {
    let cfg = querier_cfg("mimir_query_engine:\n  enable_common_subexpression_elimination: false\n");
    let registry = Registry::new();
    let planner = querier_query_planner(&cfg, &registry).unwrap();
    let err = StreamingEngine::new_with_planner(
        streaming_engine_options(&cfg).unwrap(),
        QueryLimits::default(),
        planner,
    )
    .err()
    .unwrap();
    assert_eq!(err, "cannot enable subset selector elimination without common subexpression elimination");

    let cfg = querier_cfg(
        "mimir_query_engine:\n  enable_common_subexpression_elimination: false\n  enable_subset_selector_elimination: false\n  enable_multi_aggregation: false\n  range_vector_splitting:\n    enabled: true\n    enable_subquery_splitting: true\n",
    );
    assert_eq!(
        querier_query_planner(&cfg, &registry).err().unwrap().to_string(),
        "cannot enable subquery splitting in range vector splitting without common subexpression elimination"
    );
}
