//! `GrpcClientSettings` must run the TLS handshake with the resolved `rustls::ClientConfig`
//! (CA-only roots, minimum version, skip-verify) rather than a default tonic TLS config.
//!
//! Fixtures: `ca_a` signs the server certificate (SAN: localhost, 127.0.0.1); `ca_b` is an
//! unrelated CA.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use mimir_common::grpc::GrpcClientSettings;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tower::Service;

fn fixture(name: &str) -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/testdata/grpc_tls")
        .join(name)
        .to_string_lossy()
        .into_owned()
}

async fn serve_tls(versions: &[&'static rustls::SupportedProtocolVersion]) -> String {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(fixture("srv.pem"))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_file(fixture("srv.key")).unwrap();
    let config = rustls::ServerConfig::builder_with_protocol_versions(versions)
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(mut tls) = acceptor.accept(tcp).await {
                    let _ = tls.flush().await;
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            });
        }
    });
    addr.to_string()
}

fn settings(ca: &str) -> GrpcClientSettings {
    GrpcClientSettings {
        tls_enabled: true,
        tls_ca_path: if ca.is_empty() {
            String::new()
        } else {
            fixture(ca)
        },
        ..Default::default()
    }
}

async fn handshake(settings: &GrpcClientSettings, addr: &str) -> std::io::Result<()> {
    let mut connector = settings.connector().expect("connector");
    connector
        .call(format!("http://{addr}").parse().unwrap())
        .await
        .map(|_| ())
}

#[tokio::test]
async fn custom_ca_is_trusted() {
    let addr = serve_tls(rustls::ALL_VERSIONS).await;
    handshake(&settings("ca_a.pem"), &addr)
        .await
        .expect("server cert signed by the configured CA");
}

#[tokio::test]
async fn untrusted_custom_ca_is_rejected() {
    let addr = serve_tls(rustls::ALL_VERSIONS).await;
    handshake(&settings("ca_b.pem"), &addr)
        .await
        .expect_err("server cert not signed by the configured CA must be rejected");
}

#[tokio::test]
async fn insecure_skip_verify_accepts_untrusted_server() {
    let addr = serve_tls(rustls::ALL_VERSIONS).await;
    let mut s = settings("ca_b.pem");
    s.tls_insecure_skip_verify = true;
    handshake(&s, &addr).await.expect("skip verify");
}

#[tokio::test]
async fn min_version_is_enforced() {
    let tls12_only = serve_tls(&[&rustls::version::TLS12]).await;
    let mut s = settings("ca_a.pem");
    handshake(&s, &tls12_only)
        .await
        .expect("TLS 1.2 allowed by default");
    s.tls_min_version = "VersionTLS12".to_string();
    handshake(&s, &tls12_only).await.expect("TLS 1.2 allowed");
    s.tls_min_version = "VersionTLS13".to_string();
    handshake(&s, &tls12_only)
        .await
        .expect_err("TLS 1.2 server must be rejected with tls_min_version=VersionTLS13");
}

#[tokio::test]
async fn endpoint_connect_runs_the_resolved_tls_policy() {
    let addr = serve_tls(rustls::ALL_VERSIONS).await;
    assert!(
        settings("ca_b.pem")
            .connect(&addr)
            .unwrap()
            .connect()
            .await
            .is_err(),
        "untrusted CA must fail the endpoint connect"
    );
}

#[test]
fn zero_keepalive_falls_back_to_go_defaults() {
    let s = GrpcClientSettings {
        keepalive_time: Duration::ZERO,
        keepalive_timeout: Duration::ZERO,
        ..Default::default()
    };
    assert_eq!(
        s.keepalive_params(),
        (Duration::from_secs(20), Duration::from_secs(10))
    );
    let s = GrpcClientSettings {
        keepalive_time: Duration::from_secs(3),
        keepalive_timeout: Duration::from_secs(4),
        ..Default::default()
    };
    assert_eq!(
        s.keepalive_params(),
        (Duration::from_secs(3), Duration::from_secs(4))
    );
    GrpcClientSettings {
        keepalive_time: Duration::ZERO,
        ..Default::default()
    }
    .connect("127.0.0.1:1")
    .expect("endpoint with zero keepalive");
}

#[test]
fn https_address_without_tls_is_refused_instead_of_downgraded_to_plaintext() {
    let s = GrpcClientSettings::default();
    assert!(!s.tls_enabled);
    let err = s
        .connect("https://127.0.0.1:9095")
        .err()
        .expect("https:// with tls_enabled=false must not build an endpoint");
    assert!(err.contains("requires TLS"), "{err}");
    s.connect("http://127.0.0.1:9095")
        .expect("plain http target is fine");
    s.connect("127.0.0.1:9095").expect("bare host:port is fine");
}
