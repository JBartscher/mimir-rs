//! gRPC endpoint construction for querier clients.
//!
//! Ported from github.com/grafana/dskit/grpcclient/grpcclient.go.

use mimir_proto::grpcclient::Config;
use tonic::transport::{ClientTlsConfig, Endpoint};

/// Builds an endpoint honoring the configured TLS mode.
pub fn endpoint(address: &str, cfg: &Config) -> Result<Endpoint, String> {
    let scheme = if cfg.tls_enabled { "https" } else { "http" };
    let mut endpoint = Endpoint::from_shared(format!("{scheme}://{address}"))
        .map_err(|err| format!("invalid gRPC address {address}: {err}"));
    if cfg.tls_enabled {
        endpoint = endpoint?
            .tls_config(ClientTlsConfig::new().with_enabled_roots())
            .map_err(|err| format!("invalid TLS configuration for {address}: {err}"));
    }
    endpoint
}
