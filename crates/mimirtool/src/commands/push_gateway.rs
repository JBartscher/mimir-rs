//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/push_gateway.go.

use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use anyhow::{anyhow, Result};

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;
use crate::log::Logger;

struct Pusher {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    done: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

fn state() -> &'static Mutex<Option<Pusher>> {
    static STATE: OnceLock<Mutex<Option<Pusher>>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(None))
}

pub fn start(ctx: &Context) -> Result<()> {
    let logger = logger(ctx);
    if !ctx.has("push-gateway.endpoint") || ctx.flag("push-gateway.endpoint").is_empty() {
        logger.debug("push-gateway not configured", &[]);
        return Ok(());
    }
    let endpoint = ctx.flag("push-gateway.endpoint").to_string();
    let job = ctx.flag("push-gateway.job").to_string();
    let interval = if ctx.duration("push-gateway.interval").is_zero() {
        Duration::from_secs(60)
    } else {
        ctx.duration("push-gateway.interval")
    };
    if job.is_empty() {
        logger.debug("push-gateway not configured", &[]);
        return Ok(());
    }
    logger.debug(
        "push-gateway enabled",
        &[
            ("endpoint", endpoint.clone()),
            ("job_name", job.clone()),
            ("interval", format_go_duration(interval)),
        ],
    );
    if let Err(err) = push(&logger, &endpoint, &job, "PUT", gather_metrics()) {
        logger.error(
            "unable to forward metrics to pushgateway",
            &[("err", err.to_string())],
        );
    }
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let thread = Pusher {
        stop: std::sync::Arc::clone(&stop),
        done: std::sync::Arc::clone(&done),
    };
    *state().lock().unwrap_or_else(|e| e.into_inner()) = Some(thread);
    let logger = logger.clone();
    std::thread::spawn(move || {
        let mut next = std::time::Instant::now() + interval;
        loop {
            if stop.load(std::sync::atomic::Ordering::SeqCst) {
                if let Err(err) = push(&logger, &endpoint, &job, "POST", gather_metrics()) {
                    logger.error(
                        "unable to forward metrics to pushgateway",
                        &[("err", err.to_string())],
                    );
                }
                done.store(true, std::sync::atomic::Ordering::SeqCst);
                return;
            }
            if std::time::Instant::now() >= next {
                if let Err(err) = push(&logger, &endpoint, &job, "POST", gather_metrics()) {
                    logger.error(
                        "unable to forward metrics to pushgateway",
                        &[("err", err.to_string())],
                    );
                }
                next = std::time::Instant::now() + interval;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    });
    Ok(())
}

pub fn stop(_ctx: &Context) {
    let Some(pusher) = state().lock().unwrap_or_else(|e| e.into_inner()).take() else {
        return;
    };
    pusher.stop.store(true, std::sync::atomic::Ordering::SeqCst);
    while !pusher.done.load(std::sync::atomic::Ordering::SeqCst) {
        std::thread::yield_now();
    }
}

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    start(ctx)
}

fn logger(ctx: &Context) -> Logger {
    let level = match ctx.flag("log.level") {
        "" => "info",
        level => level,
    };
    Logger::new(level).unwrap_or_default()
}

fn push(logger: &Logger, endpoint: &str, job: &str, method: &str, body: Vec<u8>) -> Result<()> {
    let url = push_url(endpoint, job)?;
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let response = client
        .request(method.parse().map_err(|err| anyhow!("{err}"))?, url.clone())
        .header(
            "Content-Type",
            "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited",
        )
        .body(body)
        .send()
        .map_err(|err| anyhow!(crate::client::logging::go_transport_error(method, &url, &err)))?;
    if response.status() != reqwest::StatusCode::OK
        && response.status() != reqwest::StatusCode::ACCEPTED
    {
        let status = response.status();
        let body = response.text().unwrap_or_default();
        return Err(anyhow!(
            "unexpected status code {} while pushing to {}: {}",
            status.as_u16(),
            url,
            body
        ));
    }
    let _ = logger;
    Ok(())
}

/// Delimited protobuf exposition of the default registry, byte for byte.
pub fn gather_metrics() -> Vec<u8> {
    use prometheus::Encoder;
    let mut buffer = Vec::new();
    let encoder = prometheus::ProtobufEncoder::new();
    let _ = encoder.encode(&prometheus::gather(), &mut buffer);
    buffer
}

/// client_golang push.New(...).fullURL() for a job-only grouping.
pub fn push_url(endpoint: &str, job: &str) -> Result<String> {
    let endpoint = if endpoint.contains("://") {
        endpoint.to_string()
    } else {
        format!("http://{endpoint}")
    };
    let endpoint = endpoint.trim_end_matches('/');
    let (job, suffix) = if job.is_empty() {
        ("=".to_string(), "@base64")
    } else if job.contains('/') {
        (base64_url(job), "@base64")
    } else {
        (job.to_string(), "")
    };
    let job = if suffix.is_empty() {
        crate::client::client::path_escape(&job)
    } else {
        job
    };
    Ok(format!("{endpoint}/metrics/job{suffix}/{job}"))
}

fn format_go_duration(duration: Duration) -> String {
    mimir_config::format_go_duration(duration.as_nanos() as i64)
}

fn base64_url(value: &str) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn push_sends_binary_protobuf_unchanged() {
        let gauge = prometheus::Gauge::new(
            "mimirtool_push_gateway_binary_test",
            "binary payload regression",
        )
        .unwrap();
        gauge.set(1.234_567_890_123e-7);
        prometheus::register(Box::new(gauge.clone())).unwrap();
        let body = gather_metrics();
        assert!(std::str::from_utf8(&body).is_err(), "payload must contain non-UTF-8 bytes");

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 4096];
            loop {
                let read = stream.read(&mut buffer).unwrap();
                request.extend_from_slice(&buffer[..read]);
                if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&request[..end]).to_lowercase();
                    let length: usize = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .map(|value| value.trim().parse().unwrap())
                        .unwrap_or(0);
                    if request.len() >= end + 4 + length {
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                            .unwrap();
                        return (head, request[end + 4..end + 4 + length].to_vec());
                    }
                }
            }
        });
        push(&Logger::default(), &address.to_string(), "ci", "PUT", body.clone()).unwrap();
        let (head, received) = server.join().unwrap();
        assert!(head.starts_with("put /metrics/job/ci http/1.1"), "{head}");
        assert_eq!(received, body);
    }

    #[test]
    fn push_url_escapes_like_client_golang() {
        assert_eq!(
            push_url("pgw:9091/", "ci:main").unwrap(),
            "http://pgw:9091/metrics/job/ci:main"
        );
        assert_eq!(
            push_url("http://pgw", "a b").unwrap(),
            "http://pgw/metrics/job/a%20b"
        );
        assert_eq!(
            push_url("http://pgw", "a/b").unwrap(),
            "http://pgw/metrics/job@base64/YS9i"
        );
        assert_eq!(push_url("http://pgw", "").unwrap(), "http://pgw/metrics/job@base64/=");
    }
}
