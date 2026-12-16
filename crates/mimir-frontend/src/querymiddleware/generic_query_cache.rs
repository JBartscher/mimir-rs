//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/generic_query_cache.go.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_cache::{Cache, CacheContext};
use mimir_proto::queryrangepb::{CachedHTTPHeader, CachedHTTPResponse};
use prometheus::{proto::MetricFamily, Counter, Opts, Registry};
use prost::Message;

use crate::querymiddleware::results_cache::{hash_cache_key, ApiError, CacheKey};

pub const CACHE_DISABLED_HEADER: &str = "Cache-Control";
pub const NO_STORE_VALUE: &str = "no-store";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CachedHttpResponse {
    pub cache_key: String,
    pub status_code: i32,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl CachedHttpResponse {
    pub fn from_http_response(cache_key: impl Into<String>, response: &HttpResponse) -> Self {
        Self {
            cache_key: cache_key.into(),
            status_code: response.status_code,
            headers: response.headers.clone(),
            body: response.body.clone(),
        }
    }

    pub fn into_http_response(self) -> HttpResponse {
        HttpResponse {
            status_code: self.status_code,
            headers: self.headers,
            body: self.body,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let headers = self
            .headers
            .iter()
            .map(|(name, value)| CachedHTTPHeader {
                name: name.clone(),
                value: value.clone(),
            })
            .collect();
        CachedHTTPResponse {
            cache_key: self.cache_key.clone(),
            status_code: self.status_code,
            headers,
            body: self.body.clone(),
        }
        .encode_to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let decoded = CachedHTTPResponse::decode(bytes).map_err(|err| err.to_string())?;
        Ok(Self {
            cache_key: decoded.cache_key,
            status_code: decoded.status_code,
            headers: decoded
                .headers
                .into_iter()
                .map(|header| (header.name, header.value))
                .collect(),
            body: decoded.body,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HttpResponse {
    pub status_code: i32,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn header_values(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
            .collect()
    }
}

#[derive(Clone, Debug)]
pub struct ResultsCacheMetrics {
    pub cache_requests: Counter,
    pub cache_hits: Counter,
}

impl ResultsCacheMetrics {
    pub fn new(query_type: &str, registry: Option<&Registry>) -> Result<Self, String> {
        let cache_requests = Counter::with_opts(
            Opts::new(
                "cortex_frontend_query_result_cache_requests_total",
                "Total number of requests (or partial requests) looked up in the results cache.",
            )
            .const_label("request_type", query_type),
        )
        .map_err(|err| err.to_string())?;
        let cache_hits = Counter::with_opts(
            Opts::new(
                "cortex_frontend_query_result_cache_hits_total",
                "Total number of requests (or partial requests) fetched from the results cache.",
            )
            .const_label("request_type", query_type),
        )
        .map_err(|err| err.to_string())?;
        if let Some(registry) = registry {
            registry
                .register(Box::new(cache_requests.clone()))
                .map_err(|err| err.to_string())?;
            registry
                .register(Box::new(cache_hits.clone()))
                .map_err(|err| err.to_string())?;
        }
        Ok(Self {
            cache_requests,
            cache_hits,
        })
    }

    pub fn gather(registry: &Registry) -> Vec<MetricFamily> {
        registry.gather()
    }
}

pub trait TenantCacheTtl {
    fn ttl(&self, user_id: &str) -> Duration;
}

impl<F> TenantCacheTtl for F
where
    F: Fn(&str) -> Duration,
{
    fn ttl(&self, user_id: &str) -> Duration {
        self(user_id)
    }
}

pub trait RequestCacheKey {
    fn cache_key(&self) -> CacheKey;
}

pub type KeyingFn<R = HttpRequest> = Arc<dyn Fn(&R) -> Result<CacheKey, String> + Send + Sync>;
pub type HttpRequestHandler<R = HttpRequest> =
    Arc<dyn Fn(&R) -> Result<HttpResponse, ApiError> + Send + Sync>;

#[derive(Clone, Debug, Default)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub query_params: BTreeMap<String, Vec<String>>,
    pub body: Vec<u8>,
    pub headers: Vec<(String, String)>,
}

impl HttpRequest {
    pub fn query(&self, name: &str) -> Option<&str> {
        self.query_params
            .get(name)
            .and_then(|values| values.first())
            .map(String::as_str)
    }
}

pub trait CacheRequestOptions {
    fn cache_disabled(&self) -> bool;
}

pub(super) fn has_no_store(headers: &http::HeaderMap) -> bool {
    headers
        .get_all(http::header::CACHE_CONTROL)
        .iter()
        .any(|value| {
            value
                .as_bytes()
                .windows(NO_STORE_VALUE.len())
                .any(|w| w == NO_STORE_VALUE.as_bytes())
        })
}

impl CacheRequestOptions for http::Request<Vec<u8>> {
    fn cache_disabled(&self) -> bool {
        has_no_store(self.headers())
    }
}

impl CacheRequestOptions for HttpRequest {
    fn cache_disabled(&self) -> bool {
        self.headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case(CACHE_DISABLED_HEADER) && value.contains(NO_STORE_VALUE)
        })
    }
}

pub struct GenericQueryCache<R = HttpRequest> {
    cache: Arc<dyn Cache>,
    tenant_ttl: Arc<dyn TenantCacheTtl + Send + Sync>,
    cache_key: KeyingFn<R>,
    next: HttpRequestHandler<R>,
    metrics: ResultsCacheMetrics,
}

impl<R: CacheRequestOptions> GenericQueryCache<R> {
    pub fn with_metrics(mut self, metrics: Option<ResultsCacheMetrics>) -> Self {
        if let Some(metrics) = metrics {
            self.metrics = metrics;
        }
        self
    }

    pub fn with_ttl(mut self, tenant_ttl: impl TenantCacheTtl + Send + Sync + 'static) -> Self {
        self.tenant_ttl = Arc::new(tenant_ttl);
        self
    }

    pub fn new(
        cache: Arc<dyn Cache>,
        cache_key: impl Fn(&R) -> Result<CacheKey, String> + Send + Sync + 'static,
        tenant_ttl: impl TenantCacheTtl + Send + Sync + 'static,
        next: impl Fn(&R) -> Result<HttpResponse, ApiError> + Send + Sync + 'static,
        query_type: &str,
        registry: Option<&Registry>,
    ) -> Result<Self, String> {
        Ok(Self {
            cache,
            tenant_ttl: Arc::new(tenant_ttl),
            cache_key: Arc::new(cache_key),
            next: Arc::new(next),
            metrics: ResultsCacheMetrics::new(query_type, registry)?,
        })
    }

    pub async fn round_trip(
        &self,
        request: &R,
        tenant_ids: &[String],
    ) -> Result<HttpResponse, ApiError> {
        if request.cache_disabled() {
            return (self.next)(request);
        }
        if tenant_ids.is_empty() {
            return Err(ApiError::new("bad_data", "no org id"));
        }

        let cache_ttl = tenant_ids
            .iter()
            .map(|tenant| self.tenant_ttl.ttl(tenant))
            .min()
            .unwrap_or_default();
        if cache_ttl <= Duration::ZERO {
            return (self.next)(request);
        }

        let key = match (self.cache_key)(request) {
            Ok(key) => key,
            Err(_) => return (self.next)(request),
        };
        self.metrics.cache_requests.inc();
        let (cache_key, hashed_cache_key) =
            generate_generic_query_request_cache_key(tenant_ids, &key);
        if let Some(response) = self
            .fetch_cached_response(&cache_key, &hashed_cache_key)
            .await?
        {
            self.metrics.cache_hits.inc();
            return Ok(response);
        }

        let response = (self.next)(request)?;
        if is_generic_query_response_cacheable(&response) {
            let cached = CachedHttpResponse::from_http_response(cache_key, &response);
            self.cache
                .set_async(hashed_cache_key, cached.encode(), cache_ttl);
        }
        Ok(response)
    }

    async fn fetch_cached_response(
        &self,
        cache_key: &str,
        hashed_cache_key: &str,
    ) -> Result<Option<HttpResponse>, ApiError> {
        let hits = self
            .cache
            .get_multi(
                &CacheContext::background(),
                &[hashed_cache_key.to_string()],
                &[],
            )
            .await;
        let Some(bytes) = hits.get(hashed_cache_key) else {
            return Ok(None);
        };
        let cached = match CachedHttpResponse::decode(bytes) {
            Ok(cached) => cached,
            Err(_) => return Ok(None),
        };
        if cached.cache_key != cache_key {
            return Ok(None);
        }
        Ok(Some(cached.into_http_response()))
    }
}

pub fn generate_generic_query_request_cache_key(
    tenant_ids: &[String],
    request: &CacheKey,
) -> (String, String) {
    let cache_key = format!("{}:{}", tenant_ids.join("|"), request.key);
    let hashed = format!("{}{}", request.prefix, hash_cache_key(&cache_key));
    (cache_key, hashed)
}

pub fn is_generic_query_response_cacheable(response: &HttpResponse) -> bool {
    (200..300).contains(&response.status_code)
}
