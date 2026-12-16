//! TLS-aware connector for internal gRPC clients.
//!
//! Ported from github.com/grafana/dskit/grpcclient/grpcclient.go (DialOption) and
//! crypto/tls/tls.go (GetTLSConfig). Uses the shared mimir-common TLS resolution so the
//! TLS semantics (CA-only roots, server-name override, insecure skip verify, cipher/version
//! restrictions) match the rest of the port.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::tls::{ClientConfig, ResolvedClientConfig};
use rustls::pki_types::IpAddr;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

/// Established stream, either plaintext or TLS.
pub type BoxedStream = Box<dyn AsyncReadWrite + Send + Unpin>;

pub trait AsyncReadWrite: tokio::io::AsyncRead + tokio::io::AsyncWrite {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite> AsyncReadWrite for T {}

#[derive(Clone)]
pub struct GrpcConnector {
    tls: Option<ResolvedClientConfig>,
    connect_timeout: Duration,
}

impl GrpcConnector {
    pub fn new(tls: Option<ResolvedClientConfig>, connect_timeout: Duration) -> Self {
        Self {
            tls,
            connect_timeout,
        }
    }

    pub fn tls_enabled(&self) -> bool {
        self.tls.is_some()
    }

    /// Tries every resolved address in order and returns the last error only if all fail.
    async fn dial_any(&self, host: &str, addrs: Vec<SocketAddr>) -> io::Result<BoxedStream> {
        let mut last_err = None;
        for addr in addrs {
            match self.dial(host, addr).await {
                Ok(stream) => return Ok(stream),
                Err(err) => last_err = Some(err),
            }
        }
        Err(last_err
            .unwrap_or_else(|| io::Error::new(io::ErrorKind::NotFound, "host did not resolve")))
    }

    async fn dial(&self, host: &str, addr: SocketAddr) -> io::Result<BoxedStream> {
        let tcp = if self.connect_timeout.is_zero() {
            TcpStream::connect(addr).await?
        } else {
            tokio::time::timeout(self.connect_timeout, TcpStream::connect(addr))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timed out"))??
        };
        tcp.set_nodelay(true)?;
        let Some(tls) = &self.tls else {
            return Ok(Box::new(tcp));
        };
        let server_name = match &tls.server_name {
            Some(name) => name.clone(),
            None => match host.parse::<std::net::IpAddr>() {
                Ok(ip) => rustls::pki_types::ServerName::IpAddress(IpAddr::from(ip)),
                Err(_) => rustls::pki_types::ServerName::try_from(host.to_string())
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?,
            },
        };
        let mut config = (*tls.config).clone();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let stream = TlsConnector::from(Arc::new(config))
            .connect(server_name, tcp)
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::ConnectionRefused, e))?;
        Ok(Box::new(stream))
    }
}

/// Host (without IPv6 brackets), port (80/443 default for http/https) and https flag of a dial URI.
fn dial_target(uri: &tonic::transport::Uri) -> io::Result<(String, u16, bool)> {
    let host = uri
        .host()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing host"))?;
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host)
        .to_string();
    let https = uri
        .scheme_str()
        .is_some_and(|s| s.eq_ignore_ascii_case("https"));
    let port = match uri.port_u16() {
        Some(port) => port,
        None if https => 443,
        None => 80,
    };
    Ok((host, port, https))
}

impl tower::Service<tonic::transport::Uri> for GrpcConnector {
    type Response = hyper_util::rt::TokioIo<BoxedStream>;
    type Error = io::Error;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: tonic::transport::Uri) -> Self::Future {
        let connector = self.clone();
        Box::pin(async move {
            let (host, port, https) = dial_target(&uri)?;
            if https && connector.tls.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "https target requires TLS to be enabled; refusing plaintext connection",
                ));
            }
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), port))
                .await?
                .collect();
            let stream = connector.dial_any(&host, addrs).await?;
            Ok(hyper_util::rt::TokioIo::new(stream))
        })
    }
}

/// Builds the TLS-aware connector from the scheduler's gRPC client config.
pub fn connector_for(
    tls: ClientConfig,
    tls_enabled: bool,
    connect_timeout: Duration,
) -> Result<GrpcConnector, String> {
    if !tls_enabled {
        return Ok(GrpcConnector::new(None, connect_timeout));
    }
    let resolved = tls.get_tls_config().map_err(|e| e.to_string())?;
    Ok(GrpcConnector::new(Some(resolved), connect_timeout))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower::Service;

    #[test]
    fn portless_http_and_https_targets_default_to_80_and_443() {
        let target = |uri: &str| dial_target(&uri.parse().unwrap()).unwrap();
        assert_eq!(
            target("http://example.invalid"),
            ("example.invalid".to_string(), 80, false)
        );
        assert_eq!(
            target("https://example.invalid"),
            ("example.invalid".to_string(), 443, true)
        );
        assert_eq!(target("http://example.invalid:9095").1, 9095);
        assert_eq!(target("https://example.invalid:9095").1, 9095);
    }

    #[test]
    fn ipv6_hosts_lose_their_brackets() {
        let target = |uri: &str| dial_target(&uri.parse().unwrap()).unwrap();
        assert_eq!(
            target("http://[::1]:9095"),
            ("::1".to_string(), 9095, false)
        );
        assert_eq!(
            target("https://[fc99::9a]:9095"),
            ("fc99::9a".to_string(), 9095, true)
        );
        assert_eq!(target("http://[::1]"), ("::1".to_string(), 80, false));
    }

    #[tokio::test]
    async fn https_target_without_tls_is_refused_before_any_tcp_connection() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut connector = GrpcConnector::new(None, Duration::from_secs(5));
        let error = connector
            .call(format!("https://127.0.0.1:{port}").parse().unwrap())
            .await
            .err()
            .expect("https without TLS must fail");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("requires TLS"), "{error}");
        assert_eq!(
            listener.accept().err().map(|e| e.kind()),
            Some(io::ErrorKind::WouldBlock),
            "no TCP connection may be attempted"
        );
    }

    #[tokio::test]
    async fn plaintext_connects_to_ipv6_loopback_listener() {
        let listener = tokio::net::TcpListener::bind("[::1]:0")
            .await
            .expect("IPv6 loopback must be available");
        let port = listener.local_addr().unwrap().port();
        let accept = tokio::spawn(async move { listener.accept().await.map(|_| ()) });
        let mut connector = GrpcConnector::new(None, Duration::from_secs(5));
        connector
            .call(format!("http://[::1]:{port}").parse().unwrap())
            .await
            .expect("IPv6 literal must dial");
        accept.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn dial_any_falls_back_to_next_address_after_refusal() {
        let closed = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap()
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let open = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.map(|_| ()) });
        let connector = GrpcConnector::new(None, Duration::from_secs(5));
        connector
            .dial_any("127.0.0.1", vec![closed, open])
            .await
            .expect("second address must be tried");
        accept.await.unwrap().unwrap();

        let error = connector
            .dial_any("127.0.0.1", vec![closed, closed])
            .await
            .err()
            .expect("all addresses refuse");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        let empty = connector
            .dial_any("127.0.0.1", Vec::new())
            .await
            .err()
            .unwrap();
        assert_eq!(empty.kind(), io::ErrorKind::NotFound);
    }
}
