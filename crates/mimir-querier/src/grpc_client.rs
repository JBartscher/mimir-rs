//! gRPC channel construction for querier clients.
//!
//! Ported from github.com/grafana/dskit/grpcclient/grpcclient.go (DialOption).

use std::time::Duration;

use mimir_proto::grpcclient::{Config, DEFAULT_INITIAL_WINDOW_SIZE};
use tonic::transport::{Channel, Endpoint};

/// Builds an endpoint carrying the keepalive, window-size and connect-timeout settings.
/// TLS is not configured here: the connector from [`channel`] terminates it.
pub fn endpoint(address: &str, cfg: &Config) -> Result<Endpoint, String> {
    let keepalive = cfg.keepalive_params();
    let mut endpoint = Endpoint::from_shared(format!("http://{address}"))
        .map_err(|err| format!("invalid gRPC address {address}: {err}"))?
        .tcp_keepalive(Some(keepalive.time))
        .http2_keep_alive_interval(keepalive.time)
        .keep_alive_timeout(keepalive.timeout)
        .keep_alive_while_idle(true);
    if cfg.connect_timeout > Duration::ZERO {
        endpoint = endpoint.connect_timeout(cfg.connect_timeout);
    }
    // Go only sets a window size when it is larger than the default (setting it always
    // disables the BDP estimator).
    if cfg.initial_stream_window_size > DEFAULT_INITIAL_WINDOW_SIZE {
        endpoint = endpoint.initial_stream_window_size(Some(
            cfg.initial_stream_window_size.min(u32::MAX as u64) as u32,
        ));
    }
    if cfg.initial_connection_window_size > DEFAULT_INITIAL_WINDOW_SIZE {
        endpoint = endpoint.initial_connection_window_size(Some(
            cfg.initial_connection_window_size.min(u32::MAX as u64) as u32,
        ));
    }
    Ok(endpoint)
}

/// TLS-aware lazy channel honoring the full dskit client TLS settings.
pub fn channel(address: &str, cfg: &Config) -> Result<Channel, String> {
    let endpoint = endpoint(address, cfg)?;
    let tls = mimir_common::tls::ClientConfig {
        cert_path: cfg.tls_cert_path.clone(),
        key_path: cfg.tls_key_path.clone(),
        ca_path: cfg.tls_ca_path.clone(),
        server_name: cfg.tls_server_name.clone(),
        insecure_skip_verify: cfg.tls_insecure_skip_verify,
        cipher_suites: cfg.tls_cipher_suites.clone(),
        min_version: cfg.tls_min_version.clone(),
    };
    let connector = mimir_scheduler::grpc_client::connector_for(
        tls,
        cfg.tls_enabled,
        cfg.connect_timeout,
    )
    .map_err(|err| format!("invalid TLS configuration for {address}: {err}"))?;
    Ok(endpoint.connect_with_connector_lazy(connector))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tls_options_build_a_channel() {
        let cfg = Config {
            tls_enabled: true,
            tls_insecure_skip_verify: true,
            tls_server_name: "example.com".to_string(),
            tls_min_version: "VersionTLS12".to_string(),
            keepalive_time: Duration::from_secs(30),
            keepalive_timeout: Duration::from_secs(7),
            initial_stream_window_size: 1 << 20,
            initial_connection_window_size: 1 << 21,
            connect_timeout: Duration::from_secs(3),
            ..Config::default()
        };
        channel("127.0.0.1:1", &cfg).expect("channel");
    }

    #[tokio::test]
    async fn bad_tls_config_is_an_error() {
        let cfg = Config {
            tls_enabled: true,
            tls_ca_path: "/nonexistent/ca.pem".to_string(),
            ..Config::default()
        };
        let err = channel("127.0.0.1:1", &cfg).unwrap_err();
        assert!(err.contains("invalid TLS configuration"), "{err}");
    }

    #[test]
    fn zero_keepalive_falls_back_to_go_defaults() {
        let cfg = Config {
            keepalive_time: Duration::ZERO,
            keepalive_timeout: Duration::ZERO,
            ..Config::default()
        };
        let keepalive = cfg.keepalive_params();
        assert_eq!(keepalive.time, Duration::from_secs(20));
        assert_eq!(keepalive.timeout, Duration::from_secs(10));
        endpoint("127.0.0.1:1", &cfg).expect("endpoint with zero keepalive");
    }

    #[test]
    fn endpoint_rejects_bad_address() {
        assert!(endpoint("bad host", &Config::default()).is_err());
    }
}
