#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/tools/querytee/proxy_backend.go (Host, redirect, path, auth and error semantics)

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::Request as AxumRequest;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::any;
use axum::Router;
use bytes::Bytes;
use http::header::{HeaderValue, AUTHORIZATION};
use http::Request;
use mimir_query_tee::backend::{go_hostname, HttpProxyBackend, ProxyBackend};
use mimir_query_tee::config::BackendConfig;
use reqwest::Url;

type Captured = Arc<Mutex<Vec<(String, http::HeaderMap)>>>;

async fn spawn_capture(status: u16, location: Option<&'static str>) -> (String, Captured) {
    let captured: Captured = Arc::new(Mutex::new(Vec::new()));
    let sink = captured.clone();
    let app = Router::new().fallback(any(move |request: AxumRequest| {
        let sink = sink.clone();
        async move {
            if let Ok(mut guard) = sink.lock() {
                guard.push((request.uri().to_string(), request.headers().clone()));
            }
            let mut builder =
                Response::builder().status(StatusCode::from_u16(status).unwrap_or(StatusCode::OK));
            if let Some(location) = location {
                builder = builder.header("location", location);
            }
            builder
                .body(axum::body::Body::from("ok"))
                .unwrap_or_else(|_| Response::new(axum::body::Body::empty()))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let addr = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("addr: {e}"));
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), captured)
}

fn backend(endpoint: &str) -> HttpProxyBackend {
    HttpProxyBackend::new(
        "test".to_string(),
        Url::parse(endpoint).unwrap_or_else(|e| panic!("url: {e}")),
        Duration::from_secs(5),
        true,
        false,
        String::new(),
        BackendConfig::default(),
    )
}

fn request(
    method: &str,
    uri: &str,
    headers: &[(&str, &[u8])],
    body: &'static [u8],
) -> Request<Bytes> {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .body(Bytes::from_static(body))
        .unwrap_or_else(|e| panic!("request: {e}"));
    for (name, value) in headers {
        req.headers_mut().append(
            http::HeaderName::from_bytes(name.as_bytes()).unwrap_or_else(|e| panic!("name: {e}")),
            HeaderValue::from_bytes(value).unwrap_or_else(|e| panic!("value: {e}")),
        );
    }
    req
}

// Go: proxy_backend.go createBackendRequest sets req.Host = b.endpoint.Host.
#[tokio::test]
async fn backend_sends_its_own_host_and_drops_hop_by_hop_headers() {
    let (url, captured) = spawn_capture(200, None).await;
    let backend = backend(&url);
    let host = url.trim_start_matches("http://").to_string();
    let req = request(
        "GET",
        "/api/v1/query?query=up",
        &[
            ("host", b"qt.local:80"),
            ("connection", b"keep-alive, x-drop-me"),
            ("keep-alive", b"timeout=5"),
            ("x-drop-me", b"1"),
            ("x-keep", b"yes"),
        ],
        b"",
    );
    let response = backend.forward_request(req).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let seen = captured.lock().unwrap_or_else(|e| panic!("lock: {e}"));
    let (_, headers) = &seen[0];
    assert_eq!(
        headers.get("host").and_then(|v| v.to_str().ok()),
        Some(host.as_str())
    );
    assert!(headers.get("keep-alive").is_none());
    assert!(headers.get("x-drop-me").is_none());
    assert_eq!(
        headers.get("x-keep").and_then(|v| v.to_str().ok()),
        Some("yes")
    );
}

// Go: path.Join(b.endpoint.Path, req.URL.Path) cleans the result, dropping a trailing slash.
#[test]
fn backend_path_join_drops_trailing_slash() {
    let backend = backend("http://backend:9090/prometheus");
    for (uri, expected) in [
        ("/api/v1/labels/", "/prometheus/api/v1/labels"),
        ("/api/v1/labels", "/prometheus/api/v1/labels"),
        ("/api/v1/query?x=y", "/prometheus/api/v1/query"),
    ] {
        let built = backend.create_backend_request(&request("GET", uri, &[], b""));
        assert_eq!(built.url().path(), expected, "{uri}");
    }
}

// Go: net/http Request.BasicAuth matches the scheme case-insensitively on raw bytes.
#[test]
fn backend_basic_auth_is_case_insensitive_and_byte_exact() {
    use base64::Engine as _;
    let backend = backend("http://backend:9090");
    let mut raw = b"us\xffer:pa".to_vec();
    raw.extend_from_slice(b":ss");
    let encoded = base64::engine::general_purpose::STANDARD.encode(&raw);
    for scheme in ["Basic", "BASIC", "basic"] {
        let value = format!("{scheme} {encoded}");
        let built = backend.create_backend_request(&request(
            "GET",
            "/x",
            &[("authorization", value.as_bytes())],
            b"",
        ));
        let out = built
            .headers()
            .get(AUTHORIZATION)
            .unwrap_or_else(|| panic!("{scheme}: auth stripped"));
        assert_eq!(
            out.to_str().unwrap_or(""),
            format!("Basic {encoded}"),
            "{scheme}"
        );
    }
}

// Go: CheckRedirect returns "the query-tee proxy does not follow redirects"; the url.Error carries the Location.
#[tokio::test]
async fn backend_redirect_is_an_error() {
    let (url, _) = spawn_capture(302, Some("/elsewhere")).await;
    let response = backend(&url)
        .forward_request(request("GET", "/api/v1/query", &[], b""))
        .await;
    assert_eq!(
        response.error.as_deref(),
        Some("executing backend request: Get \"/elsewhere\": the query-tee proxy does not follow redirects")
    );
    assert!(!response.succeeded());
    assert_eq!(response.status_code(), 500);

    let (url, _) = spawn_capture(302, None).await;
    let response = backend(&url)
        .forward_request(request("GET", "/api/v1/query", &[], b""))
        .await;
    assert!(response.error.is_none());
    assert_eq!(response.status, 302);

    let (url, _) = spawn_capture(307, Some("/elsewhere")).await;
    let response = backend(&url)
        .forward_request(request("POST", "/api/v1/query", &[], b"query=up"))
        .await;
    assert!(response.error.is_none(), "{:?}", response.error);
    assert_eq!(response.status, 307);
}

// Go: errors.Wrap(err, "executing backend request") around the *url.Error text.
#[tokio::test]
async fn backend_connection_refused_error_text_matches_go() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("addr: {e}"))
        .port();
    drop(listener);
    let response = backend(&format!("http://127.0.0.1:{port}"))
        .forward_request(request("GET", "/api/v1/query?x=y", &[], b""))
        .await;
    assert_eq!(
        response.error.as_deref(),
        Some(
            format!(
                "executing backend request: Get \"http://127.0.0.1:{port}/api/v1/query?x=y\": dial tcp 127.0.0.1:{port}: connect: connection refused"
            )
            .as_str()
        )
    );
}

// Go: u.Hostname() keeps case and strips IPv6 brackets.
#[test]
fn backend_name_is_go_hostname() {
    for (raw, expected) in [
        ("http://Mimir-A:8080", "Mimir-A"),
        ("http://[::1]:9090", "::1"),
        ("http://user:pw@Host.Example/path", "Host.Example"),
        ("https://backend", "backend"),
        ("http://backend:9090/prometheus?x=y", "backend"),
    ] {
        assert_eq!(go_hostname(raw), expected, "{raw}");
    }
}
