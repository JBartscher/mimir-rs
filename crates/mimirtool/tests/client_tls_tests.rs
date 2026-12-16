//! Regression tests: a private CA and mTLS must survive plain, SigV4-signed and streamed
//! backfill requests (F28/F29). Ported behaviour: pkg/mimirtool/client/client.go (`New`).

mod tls_support;

use std::sync::Arc;
use std::time::Duration;

use mimirtool::client::backfill::{BlockMeta, InMemoryBucket, TSDB_VERSION_1};
use mimirtool::client::client::{Config, MimirClient, TlsConfig};
use mimirtool::client::sigv4::SigV4Config;
use tls_support::{testdata, TlsServer};
use ulid::Ulid;

fn start_server() -> TlsServer {
    TlsServer::start(Arc::new(|_| {
        (
            200,
            "application/json".to_string(),
            br#"{"result":"complete"}"#.to_vec(),
        )
    }))
}

fn tls_config() -> TlsConfig {
    TlsConfig {
        ca_path: testdata("ca.crt").to_string_lossy().into_owned(),
        cert_path: testdata("client.crt").to_string_lossy().into_owned(),
        key_path: testdata("client.key").to_string_lossy().into_owned(),
        insecure_skip_verify: false,
        ..Default::default()
    }
}

fn config(server: &TlsServer) -> Config {
    Config {
        address: server.url.clone(),
        id: "tenant".to_string(),
        tls: tls_config(),
        ..Default::default()
    }
}

#[test]
fn private_ca_and_mtls_client_initializes_and_sends_requests() {
    let server = start_server();
    let client =
        MimirClient::new(config(&server)).expect("valid CA and client certificate must initialize");
    let response = client
        .do_request(reqwest::Method::GET, "/prometheus/config/v1/rules", None)
        .unwrap();
    assert!(response.status().is_success());
    let seen = server.requests();
    assert_eq!(1, seen.len());
    assert!(
        seen[0].client_cert,
        "server did not receive the client certificate"
    );
}

#[test]
fn client_without_certificate_is_rejected_by_mtls_server() {
    let server = start_server();
    let mut cfg = config(&server);
    cfg.tls.cert_path.clear();
    cfg.tls.key_path.clear();
    let client = MimirClient::new(cfg).unwrap();
    assert!(client
        .do_request(reqwest::Method::GET, "/prometheus/config/v1/rules", None)
        .is_err());
}

#[test]
fn sigv4_signed_requests_keep_the_configured_tls_transport() {
    let server = start_server();
    let mut cfg = config(&server);
    cfg.sigv4 = SigV4Config {
        region: "us-east-1".to_string(),
        access_key: "test-access-key".to_string(),
        secret_key: "test-secret-key".to_string(),
        ..Default::default()
    };
    let client = MimirClient::new(cfg).unwrap();
    let response = client
        .do_request(
            reqwest::Method::POST,
            "/prometheus/config/v1/rules/ns",
            Some(b"name: group".to_vec()),
        )
        .unwrap();
    assert!(response.status().is_success());
    let seen = server.requests();
    assert!(seen[0].client_cert);
    let auth = seen[0]
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        .map(|(_, value)| value.clone())
        .unwrap();
    assert!(
        auth.starts_with("AWS4-HMAC-SHA256 Credential=test-access-key/"),
        "{auth}"
    );
}

#[test]
fn streamed_backfill_upload_keeps_the_configured_tls_transport() {
    let server = start_server();
    let client = MimirClient::new(config(&server)).unwrap();
    let block_id = Ulid::from_parts(1000, 0);
    let prefix = block_id.to_string();
    let mut bucket = InMemoryBucket::new();
    bucket.upload(
        &format!("{prefix}/meta.json"),
        serde_json::to_vec(&BlockMeta {
            ulid: block_id,
            version: TSDB_VERSION_1,
            min_time: 100,
            max_time: 200,
            thanos: Default::default(),
        })
        .unwrap(),
    );
    bucket.upload(&format!("{prefix}/index"), b"index".to_vec());
    bucket.upload(&format!("{prefix}/chunks/000001"), b"chunk".to_vec());
    client
        .backfill_block(&bucket, block_id, Duration::from_millis(0))
        .unwrap();
    let seen = server.requests();
    let uploads: Vec<_> = seen.iter().filter(|r| r.path.ends_with("/files")).collect();
    assert_eq!(2, uploads.len());
    assert!(seen.iter().all(|r| r.client_cert));
    assert!(uploads.iter().all(|r| r.method == "POST"));
}

#[test]
fn missing_ca_path_is_rejected() {
    let server = start_server();
    let mut cfg = config(&server);
    cfg.tls.ca_path = "/nonexistent/ca.crt".to_string();
    assert_eq!(
        "Mimir client initialization unsuccessful",
        MimirClient::new(cfg).unwrap_err()
    );
}

#[test]
fn cert_without_key_is_rejected() {
    let server = start_server();
    let mut cfg = config(&server);
    cfg.tls.key_path = String::new();
    assert!(MimirClient::new(cfg).is_err());
}

#[test]
fn invalid_min_version_and_cipher_suites_are_rejected() {
    let server = start_server();
    let mut cfg = config(&server);
    cfg.tls.min_version = "VersionTLS99".to_string();
    assert!(MimirClient::new(cfg).is_err());
    let mut cfg = config(&server);
    cfg.tls.cipher_suites = "NOT_A_CIPHER".to_string();
    assert!(MimirClient::new(cfg).is_err());
}

#[test]
fn server_name_and_min_version_options_are_applied() {
    let server = start_server();
    let mut cfg = config(&server);
    cfg.tls.min_version = "VersionTLS12".to_string();
    let client = MimirClient::new(cfg).unwrap();
    assert!(client
        .do_request(reqwest::Method::GET, "/prometheus/config/v1/rules", None)
        .unwrap()
        .status()
        .is_success());

    let mut cfg = config(&server);
    cfg.tls.server_name = "wrong.example.com".to_string();
    let client = MimirClient::new(cfg).unwrap();
    assert!(
        client
            .do_request(reqwest::Method::GET, "/prometheus/config/v1/rules", None)
            .is_err(),
        "a server name that does not match the certificate must fail verification"
    );
}

#[test]
fn insecure_skip_verify_without_ca_accepts_untrusted_server() {
    let server = start_server();
    let mut cfg = config(&server);
    cfg.tls.ca_path = String::new();
    cfg.tls.insecure_skip_verify = true;
    let client = MimirClient::new(cfg).unwrap();
    assert!(client
        .do_request(reqwest::Method::GET, "/prometheus/config/v1/rules", None)
        .unwrap()
        .status()
        .is_success());
}
