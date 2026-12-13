//! Regression tests: a private CA and mTLS must survive plain, SigV4-signed and streamed
//! backfill requests (F28/F29). Ported behaviour: pkg/mimirtool/client/client.go (`New`).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimirtool::client::backfill::{BlockMeta, InMemoryBucket, TSDB_VERSION_1};
use mimirtool::client::client::{Config, MimirClient, TlsConfig};
use mimirtool::client::sigv4::SigV4Config;
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use ulid::Ulid;

fn testdata(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/testdata/tls")
        .join(name)
}

#[derive(Clone, Debug)]
struct Seen {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    client_cert: bool,
}

struct TlsServer {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl TlsServer {
    fn start() -> Self {
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_file_iter(testdata("ca.crt")).unwrap() {
            roots.add(cert.unwrap()).unwrap();
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            Arc::new(rustls::crypto::ring::default_provider()),
        )
        .build()
        .unwrap();
        let certs = CertificateDer::pem_file_iter(testdata("server.crt"))
            .unwrap()
            .map(|cert| cert.unwrap())
            .collect::<Vec<_>>();
        let key = PrivateKeyDer::from_pem_file(testdata("server.key")).unwrap();
        let config = Arc::new(
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("https://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let thread_seen = Arc::clone(&seen);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let config = Arc::clone(&config);
                let seen = Arc::clone(&thread_seen);
                std::thread::spawn(move || serve(stream, config, seen));
            }
        });
        Self { url, seen }
    }

    fn requests(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

fn serve(stream: TcpStream, config: Arc<ServerConfig>, seen: Arc<Mutex<Vec<Seen>>>) {
    let conn = rustls::ServerConnection::new(config).unwrap();
    let mut tls = rustls::StreamOwned::new(conn, stream);
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        match tls.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(read) => buffer.extend_from_slice(&chunk[..read]),
        }
        if let Some(pos) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let mut request_line = lines.next().unwrap_or_default().split_whitespace();
    let method = request_line.next().unwrap_or_default().to_string();
    let target = request_line.next().unwrap_or_default().to_string();
    let mut headers = Vec::new();
    let mut length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse().unwrap_or(0);
            }
            headers.push((name.to_string(), value.trim().to_string()));
        }
    }
    while buffer.len() < header_end + length {
        match tls.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(read) => buffer.extend_from_slice(&chunk[..read]),
        }
    }
    let client_cert = tls.conn.peer_certificates().is_some_and(|c| !c.is_empty());
    seen.lock().unwrap().push(Seen {
        method,
        path: target.split('?').next().unwrap_or_default().to_string(),
        headers,
        client_cert,
    });
    let body = br#"{"result":"complete"}"#;
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = tls.write_all(response.as_bytes());
    let _ = tls.write_all(body);
    let _ = tls.flush();
    tls.conn.send_close_notify();
    let _ = tls.flush();
}

fn tls_config() -> TlsConfig {
    TlsConfig {
        ca_path: testdata("ca.crt").to_string_lossy().into_owned(),
        cert_path: testdata("client.crt").to_string_lossy().into_owned(),
        key_path: testdata("client.key").to_string_lossy().into_owned(),
        insecure_skip_verify: false,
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
    let server = TlsServer::start();
    let client = MimirClient::new(config(&server)).expect("valid CA and client certificate must initialize");
    let response = client
        .do_request(reqwest::Method::GET, "/prometheus/config/v1/rules", None)
        .unwrap();
    assert!(response.status().is_success());
    let seen = server.requests();
    assert_eq!(1, seen.len());
    assert!(seen[0].client_cert, "server did not receive the client certificate");
}

#[test]
fn client_without_certificate_is_rejected_by_mtls_server() {
    let server = TlsServer::start();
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
    let server = TlsServer::start();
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
    assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=test-access-key/"), "{auth}");
}

#[test]
fn streamed_backfill_upload_keeps_the_configured_tls_transport() {
    let server = TlsServer::start();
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
