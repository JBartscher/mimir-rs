//! Ported from github.com/grafana/mimir/tools/querytee/proxy_backend.go

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT_ENCODING, AUTHORIZATION};
use reqwest::redirect::Policy;
use reqwest::{Client, Url};

use crate::config::{
    BackendConfig, DEFAULT_MIN_DATA_QUERIED_AGE, DEFAULT_REQUEST_PROPORTION,
    REQUEST_HEADER_X_SCOPE_ORGID_USERNAME,
};

#[derive(Debug, Clone)]
pub struct BackendResponse {
    pub elapsed: Duration,
    pub status: u16,
    pub body: Bytes,
    pub content_type: String,
    pub headers: HeaderMap,
    pub error: Option<String>,
}

impl BackendResponse {
    pub fn succeeded(&self) -> bool {
        if self.error.is_some() {
            return false;
        }
        (200..300).contains(&self.status)
            || ((400..500).contains(&self.status) && self.status != 429)
    }

    pub fn status_code(&self) -> i64 {
        if self.error.is_some() || self.status == 0 {
            500
        } else {
            i64::from(self.status)
        }
    }
}

pub trait ProxyBackend: Send + Sync {
    fn name(&self) -> &str;
    fn endpoint(&self) -> &Url;
    fn preferred(&self) -> bool;
    fn request_proportion(&self) -> f64;
    fn set_request_proportion(&self, proportion: f64);
    fn has_configured_proportion(&self) -> bool;
    fn min_data_queried_age(&self) -> Duration;
    fn should_handle_query(&self, min_query_time: Option<chrono::DateTime<chrono::Utc>>) -> bool;
    fn should_handle_tenants(&self, tenant_ids: &[String]) -> bool;
    fn forward_request(
        &self,
        req: http::Request<Bytes>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResponse> + Send + '_>>;
}

pub struct HttpProxyBackend {
    name: String,
    endpoint: Url,
    client: Client,
    preferred: bool,
    cfg: BackendConfig,
    request_proportion: AtomicU64,
    min_data_queried_age: Duration,
    exclude_tenants: BTreeSet<String>,
    include_tenants: BTreeSet<String>,
    cluster_label: String,
}

impl HttpProxyBackend {
    pub fn new(
        name: String,
        endpoint: Url,
        timeout: Duration,
        preferred: bool,
        skip_tls_verify: bool,
        cluster_label: String,
        cfg: BackendConfig,
    ) -> Self {
        let client = Client::builder()
            .redirect(Policy::none())
            .danger_accept_invalid_certs(skip_tls_verify)
            .connect_timeout(Duration::from_secs(30))
            .timeout(timeout)
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(100)
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .build()
            .unwrap_or_else(|_| Client::new());

        let request_proportion = cfg.request_proportion.unwrap_or(DEFAULT_REQUEST_PROPORTION);
        let min_data_queried_age = parse_go_duration_or_zero(&cfg.min_data_queried_age);
        Self {
            name,
            endpoint,
            client,
            preferred,
            cfg: cfg.clone(),
            request_proportion: AtomicU64::new(request_proportion.to_bits()),
            min_data_queried_age,
            exclude_tenants: cfg.exclude_tenants.iter().cloned().collect(),
            include_tenants: cfg.include_tenants.iter().cloned().collect(),
            cluster_label,
        }
    }

    pub fn create_backend_request(&self, orig: &http::Request<Bytes>) -> reqwest::Request {
        let mut url = self.endpoint.clone();
        url.set_path(&join_url_path(self.endpoint.path(), orig.uri().path()));
        url.set_query(orig.uri().query());
        let mut builder = self.client.request(orig.method().clone(), url);

        let mut headers = HeaderMap::new();
        let connection_tokens = connection_header_tokens(orig.headers());
        for (name, value) in orig.headers() {
            if name == ACCEPT_ENCODING
                || name == AUTHORIZATION
                || is_hop_by_hop_or_host(name)
                || connection_tokens.iter().any(|t| t == name.as_str())
            {
                continue;
            }
            headers.append(name.clone(), value.clone());
        }
        if !headers.contains_key(http::header::USER_AGENT) {
            headers.insert(
                http::header::USER_AGENT,
                HeaderValue::from_static("Go-http-client/1.1"),
            );
        }
        if !self.cluster_label.is_empty() {
            headers.insert(
                HeaderName::from_static("x-cluster"),
                HeaderValue::from_str(&self.cluster_label)
                    .unwrap_or_else(|_| HeaderValue::from_static("")),
            );
        }
        for (name, values) in &self.cfg.request_headers {
            let Ok(header_name) = HeaderName::from_bytes(name.as_bytes()) else {
                continue;
            };
            for value in values {
                let Ok(value) = HeaderValue::from_str(value) else {
                    continue;
                };
                headers.append(header_name.clone(), value);
            }
        }

        let client_user_pass = basic_auth(orig.headers());
        let raw_endpoint_user = self.endpoint.username();
        let endpoint_user: Vec<u8> = if raw_endpoint_user == REQUEST_HEADER_X_SCOPE_ORGID_USERNAME {
            orig.headers()
                .get("x-scope-orgid")
                .map(|v| v.as_bytes().to_vec())
                .unwrap_or_default()
        } else {
            percent_decode(raw_endpoint_user)
        };
        let endpoint_pass = self.endpoint.password().map(percent_decode);
        let auth_value = if !endpoint_user.is_empty()
            && endpoint_pass.as_deref().is_some_and(|p| !p.is_empty())
        {
            Some(encode_basic_auth(
                &endpoint_user,
                endpoint_pass.as_deref().unwrap_or(&[]),
            ))
        } else if !endpoint_user.is_empty() {
            Some(encode_basic_auth(
                &endpoint_user,
                client_user_pass
                    .as_ref()
                    .map(|(_, p)| p.as_slice())
                    .unwrap_or(&[]),
            ))
        } else {
            client_user_pass
                .as_ref()
                .map(|(u, p)| encode_basic_auth(u, p))
        };
        if let Some(value) = auth_value {
            if let Ok(value) = HeaderValue::from_str(&value) {
                headers.insert(AUTHORIZATION, value);
            }
        }
        builder = builder.headers(headers);
        if !orig.body().is_empty() {
            builder = builder.body(orig.body().clone());
        }
        match builder.build() {
            Ok(request) => request,
            Err(_) => reqwest::Request::new(reqwest::Method::GET, self.endpoint.clone()),
        }
    }
}

impl ProxyBackend for HttpProxyBackend {
    fn name(&self) -> &str {
        &self.name
    }

    fn endpoint(&self) -> &Url {
        &self.endpoint
    }

    fn preferred(&self) -> bool {
        self.preferred
    }

    fn request_proportion(&self) -> f64 {
        f64::from_bits(self.request_proportion.load(Ordering::Relaxed))
    }

    fn set_request_proportion(&self, proportion: f64) {
        self.request_proportion
            .store(proportion.to_bits(), Ordering::Relaxed);
    }

    fn has_configured_proportion(&self) -> bool {
        self.cfg.request_proportion.is_some()
    }

    fn min_data_queried_age(&self) -> Duration {
        self.min_data_queried_age
    }

    fn should_handle_query(&self, min_query_time: Option<chrono::DateTime<chrono::Utc>>) -> bool {
        let Some(min_query_time) = min_query_time else {
            return true;
        };
        if self.min_data_queried_age == DEFAULT_MIN_DATA_QUERIED_AGE {
            return true;
        }
        let cutoff = chrono::Utc::now()
            - chrono::Duration::from_std(self.min_data_queried_age).unwrap_or_default();
        min_query_time < cutoff
    }

    fn should_handle_tenants(&self, tenant_ids: &[String]) -> bool {
        if !self.include_tenants.is_empty() {
            if tenant_ids.is_empty() {
                return false;
            }
            return tenant_ids.iter().all(|t| self.include_tenants.contains(t));
        }
        if self.exclude_tenants.is_empty() || tenant_ids.is_empty() {
            return true;
        }
        tenant_ids.iter().any(|t| !self.exclude_tenants.contains(t))
    }

    fn forward_request(
        &self,
        req: http::Request<Bytes>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResponse> + Send + '_>> {
        Box::pin(async move {
            let request = self.create_backend_request(&req);
            let method = request.method().clone();
            let display_url = go_display_url(request.url());
            let start = Instant::now();
            let result = self.client.execute(request).await;
            let elapsed = start.elapsed();
            match result {
                Ok(response) => {
                    let status = response.status().as_u16();
                    let headers = response.headers().clone();
                    if let Some(location) = redirect_location(status, &headers, req.body().len()) {
                        return BackendResponse {
                            elapsed,
                            status: 0,
                            body: Bytes::new(),
                            content_type: String::new(),
                            headers: HeaderMap::new(),
                            error: Some(format!(
                                "executing backend request: {} {:?}: the query-tee proxy does not follow redirects",
                                go_url_error_op(method.as_str()),
                                location
                            )),
                        };
                    }
                    let content_type = headers
                        .get(http::header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    match response.bytes().await {
                        Ok(body) => BackendResponse {
                            elapsed,
                            status,
                            body,
                            content_type,
                            headers,
                            error: None,
                        },
                        Err(e) => BackendResponse {
                            elapsed,
                            status: 0,
                            body: Bytes::new(),
                            content_type: String::new(),
                            headers,
                            error: Some(format!(
                                "reading backend response: {}",
                                go_transport_error(&e)
                            )),
                        },
                    }
                }
                Err(e) => BackendResponse {
                    elapsed,
                    status: 0,
                    body: Bytes::new(),
                    content_type: String::new(),
                    headers: HeaderMap::new(),
                    error: Some(format!(
                        "executing backend request: {} {:?}: {}",
                        go_url_error_op(method.as_str()),
                        display_url,
                        go_transport_error(&e)
                    )),
                },
            }
        })
    }
}

fn parse_go_duration_or_zero(s: &str) -> Duration {
    if s.is_empty() {
        return DEFAULT_MIN_DATA_QUERIED_AGE;
    }
    mimir_config::parse_go_duration(s)
        .ok()
        .and_then(|nanos| u64::try_from(nanos).ok())
        .map(Duration::from_nanos)
        .unwrap_or(DEFAULT_MIN_DATA_QUERIED_AGE)
}

fn basic_auth(headers: &HeaderMap) -> Option<(Vec<u8>, Vec<u8>)> {
    use base64::Engine as _;
    const PREFIX: &[u8] = b"Basic ";
    let value = headers.get(AUTHORIZATION)?.as_bytes();
    if value.len() < PREFIX.len() || !value[..PREFIX.len()].eq_ignore_ascii_case(PREFIX) {
        return None;
    }
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(&value[PREFIX.len()..])
        .ok()?;
    let at = decoded.iter().position(|b| *b == b':')?;
    Some((decoded[..at].to_vec(), decoded[at + 1..].to_vec()))
}

fn encode_basic_auth(user: &[u8], pass: &[u8]) -> String {
    use base64::Engine as _;
    let mut raw = Vec::with_capacity(user.len() + pass.len() + 1);
    raw.extend_from_slice(user);
    raw.push(b':');
    raw.extend_from_slice(pass);
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(raw)
    )
}

fn percent_decode(value: &str) -> Vec<u8> {
    percent_encoding::percent_decode_str(value).collect()
}

fn join_url_path(base: &str, request_path: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for segment in base.split('/').chain(request_path.split('/')) {
        match segment {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            other => parts.push(other),
        }
    }
    format!("/{}", parts.join("/"))
}

pub fn is_hop_by_hop_or_host(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "host"
            | "content-length"
            | "connection"
            | "proxy-connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

pub fn connection_header_tokens(headers: &HeaderMap) -> Vec<String> {
    headers
        .get_all(http::header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|t| t.trim().to_ascii_lowercase())
        .filter(|t| !t.is_empty())
        .collect()
}

fn redirect_location(status: u16, headers: &HeaderMap, body_len: usize) -> Option<String> {
    let follows = match status {
        301..=303 => true,
        307 | 308 => body_len == 0,
        _ => false,
    };
    if !follows {
        return None;
    }
    let location = headers.get(http::header::LOCATION)?.to_str().ok()?;
    if location.is_empty() {
        None
    } else {
        Some(location.to_string())
    }
}

fn go_url_error_op(method: &str) -> String {
    if method.is_empty() {
        return "Get".to_string();
    }
    let mut chars = method.chars();
    let first = chars.next().unwrap_or('G');
    format!("{first}{}", chars.as_str().to_ascii_lowercase())
}

fn go_display_url(url: &Url) -> String {
    let mut url = url.clone();
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.to_string()
}

fn go_transport_error(err: &reqwest::Error) -> String {
    if err.is_timeout() {
        return "context deadline exceeded".to_string();
    }
    let mut chain: Vec<String> = Vec::new();
    let mut refused = false;
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = source {
        if let Some(io) = e.downcast_ref::<std::io::Error>() {
            if io.kind() == std::io::ErrorKind::ConnectionRefused {
                refused = true;
            }
        }
        chain.push(e.to_string());
        source = e.source();
    }
    let host_port = err
        .url()
        .map(|u| {
            format!(
                "{}:{}",
                u.host_str().unwrap_or(""),
                u.port_or_known_default().unwrap_or(0)
            )
        })
        .unwrap_or_default();
    if refused {
        return format!("dial tcp {host_port}: connect: connection refused");
    }
    if chain.iter().any(|c| c.contains("dns error")) {
        let host = err.url().and_then(|u| u.host_str()).unwrap_or("");
        return format!("dial tcp: lookup {host}: no such host");
    }
    if err.is_connect() {
        return format!(
            "dial tcp {host_port}: {}",
            chain.last().cloned().unwrap_or_default()
        );
    }
    chain.last().cloned().unwrap_or_else(|| err.to_string())
}

pub fn go_hostname(raw: &str) -> String {
    let rest = raw.split_once("://").map_or(raw, |(_, r)| r);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    if let Some(inner) = host_port.strip_prefix('[') {
        return inner.split(']').next().unwrap_or("").to_string();
    }
    match host_port.rsplit_once(':') {
        Some((host, port)) if !host.contains(':') && port.bytes().all(|b| b.is_ascii_digit()) => {
            host.to_string()
        }
        _ => host_port.to_string(),
    }
}

pub type SharedBackend = Arc<dyn ProxyBackend>;
