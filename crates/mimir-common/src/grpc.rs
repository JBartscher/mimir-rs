//! gRPC stream helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/util/grpc.go

use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

pub const ERR_CLOSE_AND_EXHAUST_TIMED_OUT: &str =
    "timed out waiting to exhaust stream after calling CloseSend, will continue exhausting stream in background";

pub trait Stream<T>: Send + 'static {
    fn close_send(&mut self) -> Result<(), String>;
    fn recv(&mut self) -> Result<T, String>;
}

pub trait MessageWithBufferRef {
    fn free_buffer(&mut self);
}

pub type SharedStream<T> = Arc<Mutex<dyn Stream<T>>>;

/// Closes the send side, then drains the stream so gRPC can release resources.
pub fn close_and_exhaust<T: Send + 'static>(stream: SharedStream<T>) -> Result<(), String> {
    stream
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .close_send()?;
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        loop {
            let next = {
                let mut guard = stream.lock().unwrap_or_else(|e| e.into_inner());
                guard.recv()
            };
            match next {
                Ok(mut msg) => {
                    if let Some(buffer) = (&mut msg as &mut dyn std::any::Any)
                        .downcast_mut::<Box<dyn MessageWithBufferRef>>()
                    {
                        buffer.free_buffer();
                    }
                }
                Err(_) => break,
            }
        }
        let _ = tx.send(());
    });
    match rx.recv_timeout(Duration::from_millis(200)) {
        Ok(()) => Ok(()),
        Err(_) => Err(ERR_CLOSE_AND_EXHAUST_TIMED_OUT.to_string()),
    }
}

/// Client-side settings for an internal gRPC channel, mirroring the relevant parts of
/// dskit grpcclient.Config / Mimir GRPCClientConfig.
#[derive(Clone, Debug)]
pub struct GrpcClientSettings {
    pub max_recv_msg_size: usize,
    pub max_send_msg_size: usize,
    pub grpc_compression: String,
    pub initial_stream_window_size: u32,
    pub initial_connection_window_size: u32,
    pub tls_enabled: bool,
    pub tls_cert_path: String,
    pub tls_key_path: String,
    pub tls_ca_path: String,
    pub tls_server_name: String,
    pub tls_insecure_skip_verify: bool,
    pub tls_cipher_suites: String,
    pub tls_min_version: String,
    pub connect_timeout: Duration,
    pub keepalive_time: Duration,
    pub keepalive_timeout: Duration,
}

impl Default for GrpcClientSettings {
    fn default() -> Self {
        Self {
            max_recv_msg_size: 100 << 20,
            max_send_msg_size: 100 << 20,
            grpc_compression: String::new(),
            initial_stream_window_size: 65535,
            initial_connection_window_size: 65535,
            tls_enabled: false,
            tls_cert_path: String::new(),
            tls_key_path: String::new(),
            tls_ca_path: String::new(),
            tls_server_name: String::new(),
            tls_insecure_skip_verify: false,
            tls_cipher_suites: String::new(),
            tls_min_version: String::new(),
            connect_timeout: Duration::from_secs(5),
            keepalive_time: Duration::from_secs(20),
            keepalive_timeout: Duration::from_secs(10),
        }
    }
}

impl GrpcClientSettings {
    pub fn tls_client_config(&self) -> Result<tonic::transport::ClientTlsConfig, String> {
        let tls = crate::tls::ClientConfig {
            cert_path: self.tls_cert_path.clone(),
            key_path: self.tls_key_path.clone(),
            ca_path: self.tls_ca_path.clone(),
            server_name: self.tls_server_name.clone(),
            insecure_skip_verify: self.tls_insecure_skip_verify,
            cipher_suites: self.tls_cipher_suites.clone(),
            min_version: self.tls_min_version.clone(),
        };
        let resolved = tls.get_tls_config().map_err(|e| e.to_string())?;
        let mut config = tonic::transport::ClientTlsConfig::new()
            .with_enabled_roots()
            .assume_http2(true);
        if let Some(server_name) = resolved.server_name {
            config = config.domain_name(server_name.to_str().to_string());
        }
        if !self.tls_ca_path.is_empty() {
            let pem = std::fs::read(&self.tls_ca_path).map_err(|e| {
                format!("failed to read TLS CA certificate {}: {e}", self.tls_ca_path)
            })?;
            config = config.ca_certificate(tonic::transport::Certificate::from_pem(pem));
        }
        if !self.tls_cert_path.is_empty() {
            let cert = std::fs::read(&self.tls_cert_path).map_err(|e| {
                format!(
                    "failed to read TLS client certificate {}: {e}",
                    self.tls_cert_path
                )
            })?;
            let key = std::fs::read(&self.tls_key_path).map_err(|e| {
                format!("failed to read TLS client key {}: {e}", self.tls_key_path)
            })?;
            config = config.identity(tonic::transport::Identity::from_pem(cert, key));
        }
        Ok(config)
    }

    /// Applies these settings to a tonic endpoint (connect timeout, keepalive, HTTP/2
    /// windows and TLS). Callers may add a per-RPC timeout on top.
    pub fn apply_to_endpoint(
        &self,
        endpoint: tonic::transport::Endpoint,
    ) -> Result<tonic::transport::Endpoint, String> {
        let mut endpoint = endpoint
            .connect_timeout(self.connect_timeout)
            .tcp_keepalive(Some(self.keepalive_time))
            .http2_keep_alive_interval(self.keepalive_time)
            .keep_alive_timeout(self.keepalive_timeout)
            .keep_alive_while_idle(true)
            .initial_stream_window_size(Some(self.initial_stream_window_size))
            .initial_connection_window_size(Some(self.initial_connection_window_size));
        if self.tls_enabled {
            endpoint = endpoint
                .tls_config(self.tls_client_config()?)
                .map_err(|e| e.to_string())?;
        }
        Ok(endpoint)
    }

    pub fn connect(&self, address: &str) -> Result<tonic::transport::Endpoint, String> {
        let url = if address.starts_with("http://") || address.starts_with("https://") {
            address.to_string()
        } else if self.tls_enabled {
            format!("https://{address}")
        } else {
            format!("http://{address}")
        };
        let endpoint = tonic::transport::Endpoint::from_shared(url)
            .map_err(|e| format!("invalid gRPC endpoint {address}: {e}"))?;
        self.apply_to_endpoint(endpoint)
    }

    /// Wraps `inner` so calls use `grpc_compression` and the message size limits like
    /// dskit `grpcclient.Config.CallOptions`.
    pub fn compression_channel<S>(
        &self,
        inner: S,
    ) -> crate::grpc_compression::GrpcCompressionChannel<S> {
        crate::grpc_compression::GrpcCompressionChannel::new(
            inner,
            &self.grpc_compression,
            self.max_recv_msg_size,
            self.max_send_msg_size,
        )
    }
}
