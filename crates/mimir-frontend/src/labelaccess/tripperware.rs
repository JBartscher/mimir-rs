//! LBAC HTTP middleware and cache-key tripperware.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/labelaccess/tripperware.go
//! and pkg/querier/labelaccess/middleware.go.

use std::sync::Arc;

use crate::labelaccess::{
    extract_label_matchers_http, policy_hash, LabelPolicySet, LABEL_POLICY_CONTEXT_KEY,
    LABEL_POLICY_HASH_CONTEXT_KEY,
};
use crate::querymiddleware::generic_query_cache::{GenericQueryCache, HttpRequest, HttpResponse};
use crate::querymiddleware::results_cache::CacheKey;
use crate::querymiddleware::roundtrip::{Context, MetricsQueryRequest, MiddlewareError, RoundTripper};
use crate::querymiddleware::tripperware::CacheKeyGenerator;

/// HTTP middleware that parses X-Prom-Label-Policy into request extensions.
pub fn extract_policy_to_extensions(
    headers: &http::HeaderMap,
    path: &str,
    extensions: &mut http::Extensions,
) -> Result<(), String> {
    let policies = match extensions.get::<LabelPolicySet>() {
        Some(trusted) if !headers.contains_key(crate::labelaccess::HTTP_HEADER_KEY) => {
            trusted.clone()
        }
        _ => extract_label_matchers_http(headers)?,
    };
    if !policies.is_empty() {
        for unsupported in [
            "/cardinality/label_values",
            "/cardinality/label_names",
            "/cardinality/active_series",
        ] {
            if path.ends_with(unsupported) {
                return Err(format!(
                    "{path} endpoint doesn't support access policies with label-based access control"
                ));
            }
        }
    }
    extensions.insert(policies);
    Ok(())
}

pub fn label_policy_from_request<B>(request: &http::Request<B>) -> Option<&LabelPolicySet> {
    request.extensions().get::<LabelPolicySet>()
}

pub fn label_policy_hash_from_request<B>(request: &http::Request<B>) -> Option<&String> {
    request.extensions().get::<String>()
}

/// Wraps another query round-tripper and injects the policy hash into the
/// downstream request extensions before cache keys are computed.
pub struct LbacTripperware {
    next: Arc<dyn RoundTripper>,
}

impl LbacTripperware {
    pub fn new(next: Arc<dyn RoundTripper>) -> Self {
        Self { next }
    }
}

impl RoundTripper for LbacTripperware {
    fn round_trip(
        &self,
        req: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        let policies = req
            .extensions()
            .get::<LabelPolicySet>()
            .cloned()
            .unwrap_or_default();
        if policies.is_empty() {
            return self.next.round_trip(req);
        }
        let mut req = req.clone();
        crate::labelaccess::inject_label_matchers_http(req.headers_mut(), &policies)
            .map_err(MiddlewareError::internal)?;
        req.extensions_mut().insert(policy_hash(&policies));
        self.next.round_trip(&req)
    }
}

pub fn context_with_label_policy(ctx: &Context, policies: LabelPolicySet) -> Context {
    ctx.clone().with_value(LABEL_POLICY_CONTEXT_KEY, policies)
}

pub fn context_with_label_policy_hash(ctx: &Context, hash: String) -> Context {
    ctx.clone().with_value(LABEL_POLICY_HASH_CONTEXT_KEY, hash)
}

pub fn label_policy_from_context(ctx: &Context) -> Option<LabelPolicySet> {
    ctx.value::<LabelPolicySet>(LABEL_POLICY_CONTEXT_KEY)
        .map(|policies| (*policies).clone())
}

pub fn label_policy_hash_from_context(ctx: &Context) -> Option<String> {
    ctx.value::<String>(LABEL_POLICY_HASH_CONTEXT_KEY)
        .map(|hash| (*hash).clone())
}

/// Cache-key wrapper implementing querymiddleware::tripperware::CacheKeyGenerator.
/// It appends the LBAC policy hash to every tenant/cache-key namespace so
/// cached responses never cross policy boundaries.
pub struct LbacCacheKeyGenerator {
    delegate: Arc<dyn CacheKeyGenerator>,
}

impl LbacCacheKeyGenerator {
    pub fn new(delegate: Arc<dyn CacheKeyGenerator>) -> Self {
        Self { delegate }
    }

    fn tenant_with_policy(&self, ctx: &Context, tenant_id: &str) -> String {
        match label_policy_hash_from_context(ctx) {
            Some(hash) if !hash.is_empty() => format!("{tenant_id}!{hash}"),
            _ => tenant_id.to_string(),
        }
    }
}

impl CacheKeyGenerator for LbacCacheKeyGenerator {
    fn query_request(
        &self,
        ctx: &Context,
        tenant_id: &str,
        request: &MetricsQueryRequest,
    ) -> String {
        self.delegate
            .query_request(ctx, &self.tenant_with_policy(ctx, tenant_id), request)
    }

    fn query_request_error(
        &self,
        ctx: &Context,
        tenant_id: &str,
        request: &MetricsQueryRequest,
    ) -> String {
        self.delegate.query_request_error(
            ctx,
            &self.tenant_with_policy(ctx, tenant_id),
            request,
        )
    }

    fn query_request_limiter(
        &self,
        ctx: &Context,
        tenant_id: &str,
        request: &MetricsQueryRequest,
    ) -> String {
        self.delegate.query_request_limiter(
            ctx,
            &self.tenant_with_policy(ctx, tenant_id),
            request,
        )
    }

    fn label_values(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<CacheKey, String> {
        let mut key = self.delegate.label_values(request)?;
        let policies = match request.extensions().get::<LabelPolicySet>() {
            Some(policies) => policies.clone(),
            None => crate::labelaccess::extract_label_matchers_http(request.headers())?,
        };
        if !policies.is_empty() {
            key.prefix = format!("{}!{}", key.prefix, policy_hash(&policies));
        }
        Ok(key)
    }

    fn label_values_cardinality(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<CacheKey, String> {
        if request
            .extensions()
            .get::<LabelPolicySet>()
            .is_some_and(|policies| !policies.is_empty())
        {
            return Err(
                "label values cardinality caching is not supported with LBAC: unsupported request"
                    .to_string(),
            );
        }
        self.delegate.label_values_cardinality(request)
    }
}

impl LbacTripperware {
    pub fn wrap(next: Arc<dyn RoundTripper>) -> Arc<dyn RoundTripper> {
        Arc::new(Self { next })
    }
}

pub type LbacCacheNext = Arc<
    dyn Fn(&HttpRequest) -> Result<HttpResponse, crate::querymiddleware::results_cache::ApiError>
        + Send
        + Sync,
>;

pub fn lbac_labels_query_cache(
    cache: Arc<dyn mimir_cache::Cache>,
    ttl: std::time::Duration,
    generator: Arc<LbacCacheKeyGenerator>,
    next: LbacCacheNext,
) -> Result<GenericQueryCache, String> {
    GenericQueryCache::new(
        cache,
        move |request: &HttpRequest| {
            let mut http_request = http::Request::builder()
                .method(request.method.as_str())
                .uri(request.path.clone())
                .body(request.body.clone())
                .map_err(|err| err.to_string())?;
            for (name, value) in &request.headers {
                if let Ok(value) = http::HeaderValue::from_str(value) {
                    http_request.headers_mut().append(
                        http::HeaderName::from_bytes(name.as_bytes())
                            .map_err(|err| err.to_string())?,
                        value,
                    );
                }
            }
            if let Ok(policies) = crate::labelaccess::extract_label_matchers_http(
                http_request.headers(),
            ) {
                if !policies.is_empty() {
                    http_request.extensions_mut().insert(policies);
                }
            }
            generator.label_values(&http_request)
        },
        move |_: &str| ttl,
        move |request| next(request),
        "label_names_and_values",
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::labelaccess::LabelPolicy;
    use crate::querymiddleware::model_extra::PrometheusRangeQueryRequest;
    use mimir_promql::labels::{LabelMatcher, MatchType};

    fn policy_set() -> LabelPolicySet {
        let mut set = LabelPolicySet::new();
        set.insert(
            "user-1".to_string(),
            vec![LabelPolicy {
                selector: vec![LabelMatcher::new(MatchType::Equal, "foo", "bar").unwrap()],
            }],
        );
        set
    }

    struct StaticKeys;

    impl CacheKeyGenerator for StaticKeys {
        fn query_request(
            &self,
            _: &Context,
            tenant_id: &str,
            _: &MetricsQueryRequest,
        ) -> String {
            format!("{tenant_id}:key")
        }
        fn query_request_error(
            &self,
            _: &Context,
            tenant_id: &str,
            _: &MetricsQueryRequest,
        ) -> String {
            format!("EC:{tenant_id}:key")
        }
        fn query_request_limiter(
            &self,
            _: &Context,
            tenant_id: &str,
            _: &MetricsQueryRequest,
        ) -> String {
            format!("QL:{tenant_id}:key")
        }
        fn label_values(
            &self,
            _: &http::Request<Vec<u8>>,
        ) -> Result<CacheKey, String> {
            Ok(CacheKey {
                key: "labels".to_string(),
                prefix: "lv:".to_string(),
            })
        }
        fn label_values_cardinality(
            &self,
            _: &http::Request<Vec<u8>>,
        ) -> Result<CacheKey, String> {
            Ok(CacheKey {
                key: "card".to_string(),
                prefix: "cv:".to_string(),
            })
        }
    }

    #[test]
    fn tripperware_injects_policy_hash_into_extensions() {
        let seen = Arc::new(parking_lot::Mutex::new(None));
        let sink = seen.clone();
        let next: Arc<dyn RoundTripper> = Arc::new(move |req: &http::Request<Vec<u8>>| {
            *sink.lock() = req.extensions().get::<String>().cloned();
            Ok(http::Response::new(Vec::new()))
        });
        let mut req = http::Request::new(Vec::new());
        req.extensions_mut().insert(policy_set());
        LbacTripperware::new(next).round_trip(&req).unwrap();
        assert_eq!(
            seen.lock().as_deref(),
            Some(policy_hash(&policy_set()).as_str())
        );
    }

    #[test]
    fn cache_key_generator_separates_policies() {
        let lbac = LbacCacheKeyGenerator::new(Arc::new(StaticKeys));
        let req = MetricsQueryRequest::Range(PrometheusRangeQueryRequest::new(
            "/api/v1/query_range".to_string(),
            vec![],
            0,
            1000,
            10,
            std::time::Duration::from_secs(300),
            Some(mimir_promql::parse_expr("up").0.unwrap()),
            Default::default(),
            None,
            String::new(),
            vec![],
        ));
        let ctx = Context::background();
        let plain = lbac.query_request(&ctx, "tenant", &req);
        let ctx = context_with_label_policy_hash(&ctx, "abc".to_string());
        let with_policy = lbac.query_request(&ctx, "tenant", &req);
        assert_ne!(plain, with_policy);
        assert!(with_policy.starts_with("tenant!abc:"));

        let mut request = http::Request::new(Vec::new());
        request.extensions_mut().insert(policy_set());
        let key = lbac.label_values(&request).unwrap();
        assert!(key.prefix.starts_with("lv:!"));

        let request = http::Request::builder()
            .header(
                crate::labelaccess::HTTP_HEADER_KEY,
                "user-1:%7Bfoo=%22bar%22%7D",
            )
            .body(Vec::new())
            .unwrap();
        let key = lbac.label_values(&request).unwrap();
        assert!(key.prefix.starts_with("lv:!"));
    }

    #[test]
    fn http_middleware_rejects_unsupported_cardinality_endpoints() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            crate::labelaccess::HTTP_HEADER_KEY,
            http::HeaderValue::from_static("user-1:%7Bfoo=%22bar%22%7D"),
        );
        let mut extensions = http::Extensions::new();
        assert!(extract_policy_to_extensions(
            &headers,
            "/prometheus/api/v1/cardinality/label_names",
            &mut extensions,
        )
        .is_err());
        extract_policy_to_extensions(&headers, "/prometheus/api/v1/query", &mut extensions)
            .unwrap();
        assert!(extensions.get::<LabelPolicySet>().is_some());
    }
}