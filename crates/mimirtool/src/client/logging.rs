//! Ported from github.com/grafana/mimir/pkg/mimirtool/client/client.go (logging).

use crate::log::{Level, Logger};

pub fn log_new_client(logger: &Logger, address: &str, id: &str) {
    logger.log(
        Level::Debug,
        "New Mimir client created",
        &[("address", address.to_string()), ("id", id.to_string())],
    );
}

pub fn log_tls_files_error(
    logger: &Logger,
    ca_path: &str,
    cert_path: &str,
    key_path: &str,
    err: &str,
) {
    logger.error(
        "error loading TLS files",
        &[
            ("tls-ca", ca_path.to_string()),
            ("tls-cert", cert_path.to_string()),
            ("tls-key", key_path.to_string()),
            ("err", err.to_string()),
        ],
    );
}

/// Go `*url.Error` text of a failed `http.Client.Do`: `Get "<url>": <net error>`.
pub fn go_transport_error(method: &str, url: &str, err: &reqwest::Error) -> String {
    let op = {
        let mut m = method.to_ascii_lowercase();
        if let Some(first) = m.get_mut(0..1) {
            first.make_ascii_uppercase();
        }
        m
    };
    let parsed = reqwest::Url::parse(url).ok();
    let host = parsed
        .as_ref()
        .and_then(|u| u.host_str())
        .unwrap_or_default()
        .to_string();
    let port = parsed
        .as_ref()
        .and_then(|u| u.port_or_known_default())
        .unwrap_or(80);
    let mut source: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(err);
    let mut io_kind = None;
    let mut chain = Vec::new();
    while let Some(s) = source {
        chain.push(s.to_string());
        if let Some(io) = s.downcast_ref::<std::io::Error>() {
            io_kind = Some(io.kind());
        }
        source = s.source();
    }
    let chain_text = chain.join(": ");
    let detail = if err.is_timeout() {
        "context deadline exceeded (Client.Timeout exceeded while awaiting headers)".to_string()
    } else if io_kind == Some(std::io::ErrorKind::ConnectionRefused) {
        let addr = std::net::ToSocketAddrs::to_socket_addrs(&(host.trim_matches(['[', ']']), port))
            .ok()
            .and_then(|mut a| a.next())
            .map(|a| a.to_string())
            .unwrap_or_else(|| format!("{host}:{port}"));
        format!("dial tcp {addr}: connect: connection refused")
    } else if chain_text.contains("failed to lookup address")
        || chain_text.contains("Name or service not known")
    {
        format!("dial tcp: lookup {host}: no such host")
    } else if !chain.is_empty() {
        chain.last().cloned().unwrap_or_default()
    } else {
        err.to_string()
    };
    format!("{op} \"{url}\": {detail}")
}

pub fn log_send_error(logger: &Logger, url: &str, method: &str, err: &str) {
    logger.error(
        "error during request to Grafana Mimir API",
        &[
            ("url", url.to_string()),
            ("method", method.to_string()),
            ("err", err.to_string()),
        ],
    );
}
