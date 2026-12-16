use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

use mimirtool::env_var::EnvVarNames;
use mimirtool::kingpin::Context;
use mimirtool::rules::parser::{parse_bytes, RuleNamespace};

fn env() -> EnvVarNames {
    EnvVarNames::new("MIMIR")
}

fn rule_file(namespace: &str, group: &str, record: &str) -> String {
    format!(
        "namespace: {namespace}\ngroups:\n  - name: {group}\n    rules:\n      - record: {record}\n        expr: up\n"
    )
}

#[derive(Clone, Debug, Default)]
struct Request {
    method: String,
    path: String,
}

struct Server {
    url: String,
    requests: Arc<Mutex<Vec<Request>>>,
}

impl Server {
    fn start(body: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let thread_requests = Arc::clone(&requests);
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut request = String::new();
                let mut stream = stream;
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                request.push_str(&String::from_utf8_lossy(&buf));
                let line = request.lines().next().unwrap_or_default();
                let mut parts = line.split_whitespace();
                let method = parts.next().unwrap_or_default().to_string();
                let path = parts.next().unwrap_or_default().to_string();
                thread_requests
                    .lock()
                    .unwrap()
                    .push(Request { method, path });
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/yaml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });
        Self { url, requests }
    }

    fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }
}

fn sync_ctx(address: &str, file: &str, namespaces: &str, ignored_namespaces: &str) -> Context {
    let mut ctx = Context::new(vec!["rules".to_string(), "sync".to_string()]);
    ctx.set_flag("address", address, true);
    ctx.set_flag("id", "tenant", true);
    ctx.set_flag("mimir-http-prefix", "/prometheus", false);
    ctx.set_flag("concurrency", "8", false);
    if !namespaces.is_empty() {
        ctx.set_flag("namespaces", namespaces, true);
    }
    if !ignored_namespaces.is_empty() {
        ctx.set_flag("ignored-namespaces", ignored_namespaces, true);
    }
    ctx.push_arg("rule-files", file);
    ctx
}

#[test]
fn scoped_sync_does_not_delete_unrelated_live_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("rules.yaml");
    std::fs::write(&file, rule_file("allowed", "g", "job:up:sum")).unwrap();
    let file = file.to_string_lossy().into_owned();

    let server = Server::start(
        "allowed:\n- name: g\n  rules:\n  - record: job:up:sum\n    expr: up\nunrelated:\n- name: untouched\n  rules:\n  - record: other:up:sum\n    expr: up\n"
            .to_string(),
    );
    let ctx = sync_ctx(&server.url, &file, "allowed", "");
    mimirtool::commands::rules::run(&ctx, &env()).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(
        !server
            .requests()
            .iter()
            .any(|request| request.method == "DELETE" && request.path.contains("unrelated")),
        "scoped sync deleted an unrelated namespace: {:?}",
        server.requests()
    );

    let server = Server::start(
        "allowed:\n- name: g\n  rules:\n  - record: job:up:sum\n    expr: up\nunrelated:\n- name: untouched\n  rules:\n  - record: other:up:sum\n    expr: up\n"
            .to_string(),
    );
    let ctx = sync_ctx(&server.url, &file, "", "unrelated");
    mimirtool::commands::rules::run(&ctx, &env()).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(
        !server
            .requests()
            .iter()
            .any(|request| request.method == "DELETE" && request.path.contains("unrelated")),
        "ignored namespace was deleted: {:?}",
        server.requests()
    );
}

#[test]
fn namespace_filter_rejects_multiple_options() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("rules.yaml");
    std::fs::write(&file, rule_file("ns", "g", "job:up:sum")).unwrap();
    let mut ctx = sync_ctx("http://127.0.0.1:1", &file.to_string_lossy(), "a", "b");
    ctx.set_flag("ignored-namespaces", "b", true);
    let err = mimirtool::commands::rules::run(&ctx, &env()).unwrap_err();
    assert_eq!(
        err.to_string(),
        "sync operation unsuccessful, invalid arguments: only one namespace option can be specified"
    );
}

#[test]
fn sync_treats_list_404_as_empty() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("rules.yaml");
    std::fs::write(&file, rule_file("ns", "g", "job:up:sum")).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let thread_requests = Arc::clone(&requests);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut stream = stream;
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            thread_requests.lock().unwrap().push(());
            let body = "nope";
            let _ = write!(
                stream,
                "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
        }
    });
    let ctx = sync_ctx(&address, &file.to_string_lossy(), "", "");
    let err = mimirtool::commands::rules::run(&ctx, &env()).unwrap_err();
    assert!(err
        .to_string()
        .contains("unable to complete executing changes"));
    assert!(!requests.lock().unwrap().is_empty());
}

#[test]
fn parser_rejects_unknown_fields_like_go() {
    let err = parse_bytes(b"namespace: ns\ngroups:\n  - name: g\n    gruops: []\n").unwrap_err();
    assert_eq!(
        err,
        "yaml: unmarshal errors:\n  line 4: field gruops not found in type rwrulefmt.RuleGroup"
    );

    let err = parse_bytes(b"gruops: []\n").unwrap_err();
    assert_eq!(
        err,
        "yaml: unmarshal errors:\n  line 1: field gruops not found in type rules.RuleNamespace"
    );

    let parsed: Vec<RuleNamespace> = parse_bytes(
        b"namespace: ns\ngroups:\n  - name: g\n    rules:\n      - record: job:up:sum\n        expr: up\n",
    )
    .unwrap();
    assert_eq!(parsed[0].namespace, "ns");
}
