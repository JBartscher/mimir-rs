use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;

use mimirtool::client::client::{
    path_escape, user_agent, ClientError, Config, MimirClient, ERR_RESOURCE_NOT_FOUND,
};
use mimirtool::commands::alerts::{
    apply_verify_result, metrics_http_response, new_non_duplicate_alerts_gauge, write_private_file,
    AlertmanagerCommand,
};

fn serve_once(status_line: &'static str, body: &'static [u8]) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = [0u8; 4096];
        let _ = stream.read(&mut buf);
        let head = format!(
            "HTTP/1.1 {status_line}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(head.as_bytes());
        let _ = stream.write_all(body);
    });
    format!("http://{addr}")
}

fn client(address: String) -> MimirClient {
    MimirClient::new(Config {
        address,
        id: "tenant".into(),
        ..Default::default()
    })
    .unwrap()
}

#[test]
fn path_escape_matches_go_path_escape() {
    assert_eq!(path_escape("a,b(c)"), "a%2Cb%28c%29");
    assert_eq!(path_escape("a!b'c*d;e/f?g"), "a%21b%27c%2Ad%3Be%2Ff%3Fg");
    assert_eq!(path_escape("a$&+=:@-._~Z9"), "a$&+=:@-._~Z9");
    assert_eq!(path_escape("a b%\u{e9}"), "a%20b%25%C3%A9");
}

#[test]
fn not_found_keeps_request_wrap() {
    let address = serve_once("404 Not Found", b"nope");
    let err = client(address.clone())
        .get_alertmanager_config()
        .unwrap_err();
    assert!(err.is_not_found());
    assert_eq!(
        err.to_string(),
        format!("GET request to {address}/api/v1/alerts failed: {ERR_RESOURCE_NOT_FOUND}")
    );
}

#[test]
fn server_error_is_wrapped_with_quoted_body() {
    let address = serve_once("500 Internal Server Error", b"bo\"om\xff\n");
    let err = client(address.clone())
        .delete_alertmanager_config()
        .unwrap_err();
    assert!(!err.is_not_found());
    assert_eq!(
        err.to_string(),
        format!(
            "DELETE request to {address}/api/v1/alerts failed: server returned HTTP status: 500 Internal Server Error, body: \"bo\\\"om\\xff\\n\""
        )
    );
}

#[test]
fn client_error_equality_follows_sentinels() {
    let err = ClientError::new("x").wrap("y");
    assert_eq!(err.to_string(), "y: x");
    assert!(!err.is_not_found());
}

#[test]
fn user_agent_uses_build_identity() {
    assert_eq!(
        user_agent(),
        format!(
            "mimirtool/{} {}",
            mimirtool::version::version(),
            mimirtool::version::info()
        )
    );
    assert!(!mimirtool::version::print().contains("go1.27.4"));
    assert!(mimirtool::version::print().contains("go version:       rustc"));
}

#[test]
fn latest_release_decodes_missing_fields_to_empty() {
    let release = mimirtool::version::parse_latest_release(b"{}").unwrap();
    assert_eq!(release.tag_name, "");
    assert_eq!(release.html_url, "");
    assert_eq!(
        mimirtool::version::latest_version_message("mimir-3.0.0", &release),
        "You are on the latest version"
    );
    assert!(mimirtool::version::parse_latest_release(b"").is_err());
    assert!(mimirtool::version::parse_latest_release(b"{\"tag_name\":1}").is_err());
    let release = mimirtool::version::parse_latest_release(
        b"{\"tag_name\":\"mimir-3.1.0\",\"html_url\":\"u\"} trailing",
    )
    .unwrap();
    assert_eq!(release.tag_name, "mimir-3.1.0");
}

#[test]
fn alertmanager_output_files_are_private() {
    let dir = tempfile::tempdir().unwrap();
    let cmd = AlertmanagerCommand {
        output_dir: dir.path().to_string_lossy().into_owned(),
        ..Default::default()
    };
    let templates = std::collections::BTreeMap::from([("t.tmpl".to_string(), "x".to_string())]);
    cmd.output_alertmanager_config_templates("secret: 1", &templates)
        .unwrap();
    for name in ["config.yaml", "t.tmpl"] {
        let mode = std::fs::metadata(dir.path().join(name))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "{name}");
    }
    let path = dir.path().join("config.yaml");
    write_private_file(&path, "new").unwrap();
    assert_eq!(std::fs::read_to_string(path).unwrap(), "new");
}

#[test]
fn verify_loop_resets_state_every_run() {
    let gauge = new_non_duplicate_alerts_gauge();
    assert!(apply_verify_result(&gauge, Err(anyhow::anyhow!("boom"))).is_err());
    assert_eq!(gauge.get(), 0.0);
    assert!(apply_verify_result(&gauge, Ok(3)).is_ok());
    assert_eq!(gauge.get(), 3.0);
    assert!(apply_verify_result(&gauge, Err(anyhow::anyhow!("boom"))).is_err());
    assert_eq!(gauge.get(), 0.0);
    assert!(apply_verify_result(&gauge, Ok(0)).is_ok());
}

#[test]
fn metrics_server_serves_only_metrics_path() {
    let gauge = new_non_duplicate_alerts_gauge();
    gauge.set(2.0);
    let registry = prometheus::Registry::new();
    registry.register(Box::new(gauge)).unwrap();
    let other = String::from_utf8(metrics_http_response(
        "GET /foo HTTP/1.1\r\n\r\n",
        &registry,
    ))
    .unwrap();
    assert!(other.starts_with("HTTP/1.1 404 Not Found"));
    assert!(other.ends_with("404 page not found\n"));
    let ok = String::from_utf8(metrics_http_response(
        "GET /metrics?x=1 HTTP/1.1\r\n\r\n",
        &registry,
    ))
    .unwrap();
    assert!(ok.starts_with("HTTP/1.1 200 OK"));
    assert!(ok.contains("mimirtool_alerts_single_source 2\n"));
}
