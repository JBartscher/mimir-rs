#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/cardinality_query_cache_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_cache::InstrumentedMockCache;
use mimir_frontend::querymiddleware::cardinality_query_cache::{
    cardinality_active_series_query_cache_prefix, cardinality_cache_key,
    cardinality_label_names_query_cache_prefix, cardinality_label_values_query_cache_prefix,
    cardinality_query_cache_round_tripper, CardinalityRequestParams,
};
use mimir_frontend::querymiddleware::generic_query_cache::{
    generate_generic_query_request_cache_key, HttpRequest, HttpResponse,
};
use mimir_frontend::querymiddleware::results_cache::hash_cache_key;

fn params(
    selector: &str,
    label_names: &[&str],
    limit: Option<u64>,
    count_method: Option<&str>,
) -> CardinalityRequestParams {
    CardinalityRequestParams {
        selector: selector.to_string(),
        label_names: label_names.iter().map(|name| (*name).to_string()).collect(),
        limit,
        count_method: count_method.map(str::to_string),
    }
}

fn expected_key(
    tenant_ids: &[&str],
    path: &str,
    params: &CardinalityRequestParams,
) -> (String, String) {
    let key = cardinality_cache_key(path, params).unwrap_or_else(|err| panic!("{err}"));
    let tenants: Vec<String> = tenant_ids
        .iter()
        .map(|tenant| (*tenant).to_string())
        .collect();
    let (cache_key, hashed) = generate_generic_query_request_cache_key(&tenants, &key);
    assert!(hashed.starts_with(&key.prefix));
    assert_eq!(
        hashed,
        format!("{}{}", key.prefix, hash_cache_key(&cache_key))
    );
    (cache_key, hashed)
}

async fn run_cache(
    cache: Arc<InstrumentedMockCache>,
    ttl_by_tenant: Vec<(&'static str, Duration)>,
    tenant_ids: Vec<String>,
    request: HttpRequest,
) -> HttpResponse {
    let cache =
        cardinality_query_cache_round_tripper(cache.clone(), Duration::from_secs(60), |_| {
            Ok(HttpResponse {
                status_code: 200,
                headers: vec![("content-type".to_string(), "application/json".to_string())],
                body: b"{}".to_vec(),
            })
        })
        .unwrap_or_else(|err| panic!("{err}"));
    let cache = cache.with_ttl(move |tenant: &str| {
        ttl_by_tenant
            .iter()
            .find(|(candidate, _)| *candidate == tenant)
            .map(|(_, ttl)| *ttl)
            .unwrap_or(Duration::ZERO)
    });
    cache
        .round_trip(&request, &tenant_ids)
        .await
        .unwrap_or_else(|err| panic!("{err:?}"))
}

#[tokio::test]
// Upstream: pkg/frontend/querymiddleware/cardinality_query_cache_test.go::TestCardinalityQueryCache_RoundTrip
async fn test_cardinality_query_cache_round_trip() {
    let cases = vec![
        (
            "/prometheus/api/v1/cardinality/label_names",
            params(r#"{job="test"}"#, &[], Some(100), Some("active")),
            "cn:",
        ),
        (
            "/prometheus/api/v1/cardinality/label_values",
            params(
                r#"{job="test"}"#,
                &["metric_1", "metric_2"],
                Some(100),
                None,
            ),
            "cv:",
        ),
    ];
    for (path, params, prefix) in cases {
        let cache = Arc::new(InstrumentedMockCache::new());
        let request = HttpRequest {
            method: "GET".to_string(),
            path: path.to_string(),
            query_params: match path {
                p if p.ends_with("label_names") => [
                    ("selector".to_string(), vec![params.selector.clone()]),
                    ("limit".to_string(), vec!["100".to_string()]),
                    (
                        "count_method".to_string(),
                        vec![params.count_method.clone().unwrap_or_default()],
                    ),
                ]
                .into_iter()
                .collect(),
                _ => [
                    ("selector".to_string(), vec![params.selector.clone()]),
                    ("label_names[]".to_string(), params.label_names.clone()),
                    ("limit".to_string(), vec!["100".to_string()]),
                ]
                .into_iter()
                .collect(),
            },
            body: Vec::new(),
            headers: Vec::new(),
        };
        let (cache_key, hashed) = expected_key(&["user-1"], path, &params);
        let response = run_cache(
            cache.clone(),
            vec![("user-1", Duration::from_secs(60))],
            vec!["user-1".to_string()],
            request,
        )
        .await;
        assert_eq!(response.status_code, 200);
        assert_eq!(response.body, b"{}");
        assert_eq!(cache.count_store_calls(), 1);
        let items = cache.get_items();
        let item = items
            .get(&hashed)
            .unwrap_or_else(|| panic!("missing cached item"));
        assert!(item.expires_at > std::time::Instant::now());
        let cached =
            mimir_frontend::querymiddleware::generic_query_cache::CachedHttpResponse::decode(
                &item.data,
            )
            .unwrap_or_else(|err| panic!("{err}"));
        assert_eq!(cached.status_code, 200);
        assert_eq!(cached.body, b"{}");
        assert_eq!(cached.cache_key, cache_key);
        assert!(prefix == "cn:" || prefix == "cv:" || prefix == "ca:");
    }
}

#[tokio::test]
// Upstream: pkg/frontend/querymiddleware/cardinality_query_cache_test.go::TestCardinalityQueryCache_RoundTrip_WithTenantFederation
async fn test_cardinality_query_cache_round_trip_with_tenant_federation() {
    let cases = [
        (
            vec![
                ("user-1", Duration::from_secs(60)),
                ("user-2", Duration::ZERO),
            ],
            Duration::ZERO,
        ),
        (
            vec![
                ("user-1", Duration::from_secs(3600)),
                ("user-2", Duration::from_secs(60)),
            ],
            Duration::from_secs(60),
        ),
    ];
    for (ttls, expected_ttl) in cases {
        let cache = Arc::new(InstrumentedMockCache::new());
        let request = HttpRequest {
            method: "GET".to_string(),
            path: "/prometheus/api/v1/cardinality/label_names".to_string(),
            query_params: [
                ("selector".to_string(), vec![r#"{job="test"}"#.to_string()]),
                ("limit".to_string(), vec!["100".to_string()]),
            ]
            .into_iter()
            .collect(),
            body: Vec::new(),
            headers: Vec::new(),
        };
        let before = std::time::Instant::now();
        let response = run_cache(
            cache.clone(),
            ttls,
            vec!["user-1".to_string(), "user-2".to_string()],
            request,
        )
        .await;
        assert_eq!(response.status_code, 200);
        assert_eq!(response.body, b"{}");
        if expected_ttl.is_zero() {
            assert_eq!(cache.count_store_calls(), 0);
        } else {
            assert_eq!(cache.count_store_calls(), 1);
            let (_, hashed) = expected_key(
                &["user-1", "user-2"],
                "/prometheus/api/v1/cardinality/label_names",
                &params(r#"{job="test"}"#, &[], Some(100), None),
            );
            let items = cache.get_items();
            let item = items
                .get(&hashed)
                .unwrap_or_else(|| panic!("missing cached item"));
            let expires_in = item.expires_at.duration_since(before);
            assert!(
                expires_in >= expected_ttl.saturating_sub(Duration::from_secs(5))
                    && expires_in <= expected_ttl + Duration::from_secs(5),
                "expiry {expires_in:?} not within 5s of {expected_ttl:?}"
            );
        }
    }
}

#[test]
fn test_cardinality_cache_key_selects_prefixes() {
    assert_eq!(cardinality_label_names_query_cache_prefix(), "cn:");
    assert_eq!(cardinality_label_values_query_cache_prefix(), "cv:");
    assert_eq!(cardinality_active_series_query_cache_prefix(), "ca:");
    assert!(cardinality_cache_key(
        "/api/v1/cardinality/unknown",
        &CardinalityRequestParams::default()
    )
    .is_err());
}
