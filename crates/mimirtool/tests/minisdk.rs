#![allow(clippy::unwrap_used)]
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::Duration;

use base64::Engine;
use mimirtool::minisdk::panel::Panel;
use mimirtool::minisdk::Client;
use serde_json::{json, Value};

#[derive(Clone, Debug, Default)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
}

impl RecordedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    fn path(&self) -> &str {
        self.target.split('?').next().unwrap_or(&self.target)
    }

    fn query(&self) -> &str {
        self.target
            .split_once('?')
            .map(|(_, query)| query)
            .unwrap_or("")
    }
}

struct TestServer {
    url: String,
    request: Receiver<RecordedRequest>,
}

impl TestServer {
    fn start(status: u16, body: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (sender, request) = mpsc::channel();
        let body = body.as_bytes().to_vec();
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let request = read_request(&mut stream);
                write_response(&mut stream, status, &body);
                let _ = sender.send(request);
            }
        });
        Self { url, request }
    }

    fn request(&self) -> RecordedRequest {
        self.request
            .recv_timeout(Duration::from_secs(10))
            .expect("test server did not receive a request")
    }
}

fn read_request(stream: &mut TcpStream) -> RecordedRequest {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let read = stream.read(&mut chunk).unwrap_or(0);
        if read == 0 {
            return RecordedRequest::default();
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position + 4;
        }
    };

    let head = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut request_parts = request_line.split_whitespace();
    let method = request_parts.next().unwrap_or_default().to_string();
    let target = request_parts.next().unwrap_or_default().to_string();
    let mut headers = Vec::new();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let value = value.trim().to_string();
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.parse().unwrap_or(0);
            }
            headers.push((name.to_string(), value));
        }
    }
    while buffer.len() < header_end + content_length {
        let read = stream.read(&mut chunk).unwrap_or(0);
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    RecordedRequest {
        method,
        target,
        headers,
    }
}

fn write_response(stream: &mut TcpStream, status: u16, body: &[u8]) {
    let reason = match status {
        200 => "OK",
        404 => "Not Found",
        500 => "Internal Server Error",
        _ => "Status",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
}

fn new_client(url: &str) -> Client {
    Client::new(url.to_string(), String::new(), String::new(), String::new()).unwrap()
}

// Upstream: pkg/mimirtool/minisdk/client_test.go::TestClient_Search
#[allow(non_snake_case)]
#[test]
fn TestClient_Search() {
    let server = TestServer::start(200, r#"[{"uid":"u","title":"T","folderTitle":"F"}]"#);
    let got = new_client(&server.url).search().unwrap();
    let request = server.request();

    assert_eq!(request.method, "GET");
    assert_eq!(request.path(), "/api/search");
    assert_eq!(request.query(), "type=dash-db");
    assert_eq!(
        got,
        vec![json!({"uid": "u", "title": "T", "folderTitle": "F"})]
    );
}

// Upstream: pkg/mimirtool/minisdk/client_test.go::TestClient_Search_NonOKStatus
#[allow(non_snake_case)]
#[test]
fn TestClient_Search_NonOKStatus() {
    let server = TestServer::start(500, "nope\n");
    let err = new_client(&server.url).search().unwrap_err();
    let request = server.request();

    assert_eq!(request.method, "GET");
    assert_eq!(request.path(), "/api/search");
    assert!(err.contains("500"), "unexpected error: {err}");
}

// Upstream: pkg/mimirtool/minisdk/client_test.go::TestClient_GetRawDashboardByUID
#[allow(non_snake_case)]
#[test]
fn TestClient_GetRawDashboardByUID() {
    let board = json!({"uid": "abc", "title": "My Board"});
    let server = TestServer::start(
        200,
        r#"{"meta":{"isStarred":true},"dashboard":{"uid":"abc","title":"My Board"}}"#,
    );
    let got = new_client(&server.url)
        .get_raw_dashboard_by_uid("abc")
        .unwrap();
    let request = server.request();

    assert_eq!(request.method, "GET");
    assert_eq!(request.path(), "/api/dashboards/uid/abc");

    let value: Value = serde_json::from_slice(&got).unwrap();
    let dashboard = value.get("dashboard").cloned().unwrap_or(value);
    assert_eq!(dashboard, board);
}

// Upstream: pkg/mimirtool/minisdk/client_test.go::TestClient_GetRawDashboardByUID_NonOKStatus
#[allow(non_snake_case)]
#[test]
fn TestClient_GetRawDashboardByUID_NonOKStatus() {
    let server = TestServer::start(404, "not found\n");
    let err = new_client(&server.url)
        .get_raw_dashboard_by_uid("missing")
        .unwrap_err();
    let request = server.request();

    assert_eq!(request.method, "GET");
    assert_eq!(request.path(), "/api/dashboards/uid/missing");
    assert!(err.contains("404"), "unexpected error: {err}");
}

// Upstream: pkg/mimirtool/minisdk/client_test.go::TestNewClient_Auth
#[allow(non_snake_case)]
#[test]
fn TestNewClient_Auth() {
    enum ExpectedAuth {
        None,
        Bearer(&'static str),
        Basic {
            user: &'static str,
            password: &'static str,
        },
    }

    let cases = [
        ("no credentials", "", "", "", ExpectedAuth::None),
        (
            "API key produces bearer header",
            "my-api-key",
            "",
            "",
            ExpectedAuth::Bearer("my-api-key"),
        ),
        (
            "user and password produce basic auth",
            "",
            "alice",
            "s3cret",
            ExpectedAuth::Basic {
                user: "alice",
                password: "s3cret",
            },
        ),
    ];

    for (name, api_key, user, password, expected) in cases {
        let server = TestServer::start(200, "[]");
        let client = Client::new(
            server.url.clone(),
            api_key.to_string(),
            user.to_string(),
            password.to_string(),
        )
        .unwrap();
        let got = client.search().unwrap();
        let request = server.request();

        assert!(got.is_empty(), "{name}");
        let authorization = request.header("authorization");
        match expected {
            ExpectedAuth::None => assert_eq!(authorization, None, "{name}"),
            ExpectedAuth::Bearer(token) => {
                assert_eq!(
                    authorization,
                    Some(format!("Bearer {token}").as_str()),
                    "{name}"
                );
            }
            ExpectedAuth::Basic { user, password } => {
                let header = authorization.unwrap_or_else(|| panic!("{name}: missing auth header"));
                let encoded = header
                    .strip_prefix("Basic ")
                    .unwrap_or_else(|| panic!("{name}: unexpected auth header {header}"));
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .unwrap();
                assert_eq!(
                    String::from_utf8(decoded).unwrap(),
                    format!("{user}:{password}"),
                    "{name}"
                );
                assert_eq!(request.header("Authorization-Bearer"), None, "{name}");
            }
        }
    }
}

// Upstream: pkg/mimirtool/minisdk/panel_test.go::TestPanel_SupportsTargets
#[allow(non_snake_case)]
#[test]
fn TestPanel_SupportsTargets() {
    let cases = [
        ("graph", true),
        ("table", true),
        ("text", false),
        ("singlestat", true),
        ("stat", true),
        ("dashlist", false),
        ("bargauge", true),
        ("heatmap", true),
        ("timeseries", true),
        ("row", false),
        ("gauge", true),
        ("grafana-polystat-panel", true),
        ("barchart", true),
        ("piechart", true),
        ("state-timeline", true),
        ("status-history", true),
        ("histogram", true),
        ("candlestick", true),
        ("canvas", true),
        ("flamegraph", true),
        ("geomap", true),
        ("nodeGraph", true),
        ("trend", true),
        ("xychart", true),
    ];

    for (panel_type, expected) in cases {
        let panel = Panel {
            panel_type: panel_type.to_string(),
            ..Default::default()
        };
        assert_eq!(expected, panel.supports_targets(), "{panel_type}");
    }
}
