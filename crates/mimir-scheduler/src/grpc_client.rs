//! TLS-aware connector for the scheduler's internal gRPC client.
//!
//! Ported from github.com/grafana/dskit/grpcclient/grpcclient.go (DialOption) and
//! crypto/tls/tls.go (GetTLSConfig). Uses the shared mimir-common TLS resolution so the
//! TLS semantics (CA-only roots, server-name override, insecure skip verify, cipher/version
//! restrictions) match the rest of the port.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use mimir_common::tls::{ClientConfig, ResolvedClientConfig};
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
            let host = uri
                .host()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing host"))?;
            // grpc.DialContext passes this TCP target through; the synthetic HTTP URI
            // used by tonic does not give a portless frontend an HTTP default port.
            let port = uri
                .port_u16()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing port"))?;
            let addr = tokio::net::lookup_host((host, port))
                .await?
                .next()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "host did not resolve"))?;
            let stream = connector.dial(host, addr).await?;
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

    #[tokio::test]
    async fn portless_callback_target_fails_before_network_io() {
        let mut connector = GrpcConnector::new(None, Duration::from_secs(5));
        for uri in ["http://127.0.0.1", "https://127.0.0.1"] {
            let error = connector.call(uri.parse().unwrap()).await.err().unwrap();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(error.to_string(), "missing port");
        }
    }
}
