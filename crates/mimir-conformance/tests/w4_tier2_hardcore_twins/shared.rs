use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME;
use mimir_conformance::free_test_port;
use mimir_conformance::twin::{start_mimir, wait_ready, Impl, Proc};
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;

#[derive(Clone, Copy)]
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

pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap()
}

pub fn base(target: &str, p: &Ports) -> String {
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
  node_name: {target}
  bind_addr: [127.0.0.1]
  bind_port: {memberlist}
  advertise_addr: 127.0.0.1
  advertise_port: {memberlist}
"#,
        http = p.http,
        grpc = p.grpc,
        memberlist = p.memberlist,
    )
}

pub async fn stop(mut proc: Proc) {
    proc.sigterm();
    let status = proc.wait_exit(Duration::from_secs(30)).unwrap_or_else(|| {
        panic!(
            "{} did not stop:
{}",
            proc.name,
            proc.log()
        )
    });
    assert!(
        status.success(),
        "{} exit {status}:
{}",
        proc.name,
        proc.log()
    );
}

pub async fn boot(
    which: Impl,
    name: &str,
    dir: &Path,
    yaml: &str,
    http: u16,
    ready_timeout: Duration,
) -> (Proc, reqwest::Client) {
    let client = client();
    let mut proc = start_mimir(which, name, dir, yaml, &[]);
    wait_ready(&client, &mut proc, http, ready_timeout).await;
    (proc, client)
}

pub async fn channel(port: u16) -> Channel {
    Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

pub fn tenant_request<T>(tenant: &str, msg: T) -> tonic::Request<T> {
    let mut req = tonic::Request::new(msg);
    req.metadata_mut().insert(
        LOWER_ORG_ID_HEADER_NAME,
        MetadataValue::try_from(tenant).unwrap(),
    );
    req
}

pub async fn http_get_json(
    client: &reqwest::Client,
    port: u16,
    path: &str,
    tenant: Option<&str>,
) -> (u16, String) {
    let mut req = client
        .get(format!("http://127.0.0.1:{port}{path}"))
        .timeout(Duration::from_secs(20));
    if let Some(tenant) = tenant {
        req = req.header(LOWER_ORG_ID_HEADER_NAME, tenant);
    }
    let resp = req.send().await.unwrap();
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap();
    (status, body)
}

pub async fn http_post_bytes(
    client: &reqwest::Client,
    port: u16,
    path: &str,
    tenant: &str,
    body: Vec<u8>,
    headers: &[(&str, &str)],
) -> (u16, reqwest::header::HeaderMap, String) {
    let mut req = client
        .post(format!("http://127.0.0.1:{port}{path}"))
        .timeout(Duration::from_secs(20))
        .header(LOWER_ORG_ID_HEADER_NAME, tenant);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = req.body(body).send().await.unwrap();
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let body = resp.text().await.unwrap();
    (status, headers, body)
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

pub fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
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

pub async fn poll_until<F, Fut>(timeout: Duration, mut f: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if f().await {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
