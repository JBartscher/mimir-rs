//! Shared helpers for the W5 core-stack mixed Go <-> Rust conformance suite: memberlist-joined
//! process boot with Go-strict merged YAML, Prometheus exposition scraping, remote-write pushes
//! and tenant-scoped HTTP reads against real target/go-mimir and target/release/mimir processes.

use std::path::Path;
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME;
use mimir_conformance::free_test_port;
use mimir_conformance::twin::{start_mimir, wait_ready, Impl, Proc};
use mimir_proto::cortexpb;
use mimir_proto::prost::Message as _;
use serde_yaml::Value as Yaml;

pub struct Permits {
    used: Mutex<usize>,
    cv: Condvar,
}

pub struct PermitGuard(&'static Permits);

impl Drop for PermitGuard {
    fn drop(&mut self) {
        *self.0.used.lock().unwrap() -= 1;
        self.0.cv.notify_one();
    }
}

static PERMITS: Permits = Permits {
    used: Mutex::new(0),
    cv: Condvar::new(),
};

/// Caps how many multi-process clusters of this binary run at once on the shared VM.
pub fn heavy_permit() -> PermitGuard {
    let max = std::env::var("W5_CORE_STACK_PARALLEL")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2usize);
    let mut used = PERMITS.used.lock().unwrap();
    while *used >= max {
        used = PERMITS.cv.wait(used).unwrap();
    }
    *used += 1;
    PermitGuard(&PERMITS)
}

#[derive(Clone, Copy, Debug)]
pub struct Ports {
    pub http: u16,
    pub grpc: u16,
    pub memberlist: u16,
}

pub fn ports() -> Ports {
    Ports {
        http: free_test_port(),
        grpc: free_test_port(),
        memberlist: free_test_port(),
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap()
}

/// Deep-merges `overlay` into `base` (mappings recursively, everything else replaced).
pub fn merge_yaml(base: &mut Yaml, overlay: Yaml) {
    match (base, overlay) {
        (Yaml::Mapping(b), Yaml::Mapping(o)) => {
            for (k, v) in o {
                match b.get_mut(&k) {
                    Some(existing) => merge_yaml(existing, v),
                    None => {
                        b.insert(k, v);
                    }
                }
            }
        }
        (b, o) => *b = o,
    }
}

pub fn merged(layers: &[&str]) -> String {
    let mut out = Yaml::Mapping(Default::default());
    for layer in layers {
        if layer.trim().is_empty() {
            continue;
        }
        let v: Yaml = serde_yaml::from_str(layer)
            .unwrap_or_else(|e| panic!("invalid yaml layer: {e}\n{layer}"));
        merge_yaml(&mut out, v);
    }
    serde_yaml::to_string(&out).unwrap()
}

/// Server, memberlist (joined to `seed`) and instance-address settings every process shares.
pub fn base_layer(target: &str, name: &str, p: &Ports, seed: u16) -> String {
    format!(
        r#"target: {target}
multitenancy_enabled: true
server:
  http_listen_address: 127.0.0.1
  http_listen_port: {http}
  grpc_listen_address: 127.0.0.1
  grpc_listen_port: {grpc}
  log_level: warn
usage_stats:
  enabled: false
activity_tracker:
  filepath: ""
memberlist:
  node_name: {name}
  bind_addr: [127.0.0.1]
  bind_port: {ml}
  advertise_addr: 127.0.0.1
  advertise_port: {ml}
  join_members: [127.0.0.1:{seed}]
  gossip_interval: 100ms
  pull_push_interval: 1s
  left_ingesters_timeout: 1s
distributor:
  ring:
    instance_addr: 127.0.0.1
    heartbeat_period: 1s
querier:
  ring:
    instance_addr: 127.0.0.1
    heartbeat_period: 1s
store_gateway:
  sharding_ring:
    instance_addr: 127.0.0.1
    heartbeat_period: 1s
    replication_factor: 1
compactor:
  sharding_ring:
    instance_addr: 127.0.0.1
    heartbeat_period: 1s
"#,
        http = p.http,
        grpc = p.grpc,
        ml = p.memberlist,
    )
}

pub struct Node {
    pub name: String,
    pub proc: Proc,
    pub p: Ports,
}

impl Node {
    pub async fn metrics(&self, client: &reqwest::Client) -> String {
        let resp = client
            .get(format!("http://127.0.0.1:{}/metrics", self.p.http))
            .send()
            .await
            .unwrap_or_else(|e| panic!("{} /metrics: {e}\n{}", self.name, self.log_tail()));
        resp.text().await.unwrap()
    }

    pub fn log_tail(&self) -> String {
        let log = self.proc.log();
        let start = log.len().saturating_sub(16 * 1024);
        let mut idx = start;
        while !log.is_char_boundary(idx) {
            idx += 1;
        }
        log[idx..].to_string()
    }

    pub fn stop(mut self) {
        self.proc.sigterm();
        if self.proc.wait_exit(Duration::from_secs(30)).is_none() {
            self.proc.signal("KILL");
        }
    }
}

pub async fn boot(which: Impl, name: &str, root: &Path, yaml: &str, p: Ports, ready: bool) -> Node {
    boot_args(which, name, root, yaml, p, ready, &[]).await
}

pub async fn boot_args(
    which: Impl,
    name: &str,
    root: &Path,
    yaml: &str,
    p: Ports,
    ready: bool,
    extra: &[String],
) -> Node {
    let dir = root.join(format!("{}-{name}", which.name()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut proc = start_mimir(which, name, &dir, yaml, extra);
    if ready {
        wait_ready(&client(), &mut proc, p.http, Duration::from_secs(120)).await;
    }
    Node {
        name: format!("{}-{name}", which.name()),
        proc,
        p,
    }
}

pub type Sample = (String, Vec<(String, String)>, f64);

/// Splits one exposition sample line into `(name, labels, value)`.
pub fn parse_sample(line: &str) -> Option<Sample> {
    if line.starts_with('#') || line.trim().is_empty() {
        return None;
    }
    let (series, value) = line.rsplit_once(' ')?;
    let value: f64 = match value {
        "+Inf" => f64::INFINITY,
        "-Inf" => f64::NEG_INFINITY,
        "NaN" => f64::NAN,
        v => v.parse().ok()?,
    };
    let Some((name, rest)) = series.split_once('{') else {
        return Some((series.to_string(), Vec::new(), value));
    };
    let body = rest.strip_suffix('}')?;
    let mut labels = Vec::new();
    let bytes = body.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let eq = body[i..].find('=')? + i;
        let key = body[i..eq].trim_start_matches(',').to_string();
        let mut j = eq + 2;
        let mut val = String::new();
        while j < bytes.len() && bytes[j] != b'"' {
            if bytes[j] == b'\\' && j + 1 < bytes.len() {
                match bytes[j + 1] {
                    b'n' => val.push('\n'),
                    c => val.push(c as char),
                }
                j += 2;
                continue;
            }
            let ch = body[j..].chars().next()?;
            val.push(ch);
            j += ch.len_utf8();
        }
        labels.push((key, val));
        i = j + 1;
        if i < bytes.len() && bytes[i] == b',' {
            i += 1;
        }
    }
    Some((name.to_string(), labels, value))
}

/// Sum of every sample of `name` whose labels contain all of `want`.
pub fn metric_sum(expo: &str, name: &str, want: &[(&str, &str)]) -> f64 {
    expo.lines()
        .filter_map(parse_sample)
        .filter(|(n, labels, _)| {
            n == name
                && want
                    .iter()
                    .all(|(k, v)| labels.iter().any(|(lk, lv)| lk == k && lv == v))
        })
        .map(|(_, _, v)| v)
        .sum()
}

pub fn series(
    metric: &str,
    labels: &[(&str, &str)],
    samples: &[(i64, f64)],
) -> cortexpb::TimeSeries {
    let mut all = vec![cortexpb::LabelPair::from_strs("__name__", metric)];
    all.extend(
        labels
            .iter()
            .map(|(n, v)| cortexpb::LabelPair::from_strs(n, v)),
    );
    all.sort_by(|a, b| a.name.cmp(&b.name));
    cortexpb::TimeSeries {
        labels: all,
        samples: samples
            .iter()
            .map(|&(timestamp_ms, value)| cortexpb::Sample {
                value,
                timestamp_ms,
            })
            .collect(),
        ..Default::default()
    }
}

pub async fn push(
    client: &reqwest::Client,
    port: u16,
    tenant: &str,
    timeseries: Vec<cortexpb::TimeSeries>,
) -> (u16, String) {
    let req = cortexpb::WriteRequest {
        timeseries,
        ..Default::default()
    };
    let body = snap::raw::Encoder::new()
        .compress_vec(&req.encode_to_vec())
        .unwrap();
    let resp = client
        .post(format!("http://127.0.0.1:{port}/api/v1/push"))
        .header(LOWER_ORG_ID_HEADER_NAME, tenant)
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .header("X-Prometheus-Remote-Write-Version", "0.1.0")
        .body(body)
        .send()
        .await
        .unwrap();
    (resp.status().as_u16(), resp.text().await.unwrap())
}

pub async fn get(
    client: &reqwest::Client,
    port: u16,
    path: &str,
    tenant: &str,
    headers: &[(&str, &str)],
) -> (u16, String) {
    let mut req = client
        .get(format!("http://127.0.0.1:{port}{path}"))
        .header(LOWER_ORG_ID_HEADER_NAME, tenant);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    match req.send().await {
        Ok(resp) => {
            let code = resp.status().as_u16();
            (code, resp.text().await.unwrap_or_default())
        }
        Err(e) => (0, format!("request error: {e}")),
    }
}

pub fn enc(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Polls `probe` until it yields `Some`; panics with `context()` after `timeout`.
pub async fn eventually<T, F, Fut>(
    what: &str,
    timeout: Duration,
    mut probe: F,
    context: impl Fn() -> String,
) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    let deadline = Instant::now() + timeout;
    loop {
        match probe().await {
            Ok(v) => return v,
            Err(last) => {
                if Instant::now() >= deadline {
                    panic!("timed out waiting for {what}: {last}\n{}", context());
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}
