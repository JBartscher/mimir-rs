#![allow(clippy::unwrap_used)]
use base64::Engine;

mod support {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::{Arc, Mutex};
    use std::thread;

    #[allow(dead_code)]
    #[derive(Clone, Debug, Default)]
    pub struct RecordedRequest {
        pub method: String,
        pub target: String,
        pub path: String,
        pub query: String,
        pub headers: Vec<(String, String)>,
        pub body: Vec<u8>,
    }

    impl RecordedRequest {
        pub fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.as_str())
        }

        pub fn header_values(&self, name: &str) -> Vec<&str> {
            self.headers
                .iter()
                .filter(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.as_str())
                .collect()
        }
    }

    #[allow(dead_code)]
    pub struct TestServer {
        pub url: String,
        requests: Arc<Mutex<Vec<RecordedRequest>>>,
        #[allow(clippy::type_complexity)]
        responses: Arc<Mutex<Vec<(u16, String, Vec<u8>)>>>,
    }

    impl TestServer {
        pub fn start(responses: Vec<(u16, String, Vec<u8>)>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let requests = Arc::new(Mutex::new(Vec::new()));
            let responses = Arc::new(Mutex::new(responses));
            let thread_requests = Arc::clone(&requests);
            let thread_responses = Arc::clone(&responses);
            thread::spawn(move || {
                for stream in listener.incoming() {
                    match stream {
                        Ok(mut stream) => {
                            let request = read_request(&mut stream);
                            thread_requests.lock().unwrap().push(request);
                            let response = {
                                let mut responses = thread_responses.lock().unwrap();
                                if responses.is_empty() {
                                    (200, "text/plain".to_string(), b"hello\n".to_vec())
                                } else {
                                    responses.remove(0)
                                }
                            };
                            write_response(&mut stream, response.0, &response.1, &response.2);
                        }
                        Err(_) => return,
                    }
                }
            });
            Self {
                url,
                requests,
                responses,
            }
        }

        pub fn requests(&self) -> Vec<RecordedRequest> {
            self.requests.lock().unwrap().clone()
        }

        pub fn wait_for_requests(&self, count: usize) -> Vec<RecordedRequest> {
            loop {
                let requests = self.requests();
                if requests.len() >= count {
                    return requests;
                }
                std::thread::yield_now();
            }
        }

        #[allow(dead_code)]
        pub fn push_response(&self, status: u16, content_type: &str, body: Vec<u8>) {
            self.responses
                .lock()
                .unwrap()
                .push((status, content_type.to_string(), body));
        }
    }

    fn read_request(stream: &mut TcpStream) -> RecordedRequest {
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 4096];
        let header_end;
        loop {
            let read = stream.read(&mut chunk).unwrap_or(0);
            if read == 0 {
                return RecordedRequest::default();
            }
            buffer.extend_from_slice(&chunk[..read]);
            if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                header_end = position + 4;
                break;
            }
        }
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
        let body = buffer[header_end..header_end + content_length].to_vec();
        let (path, query) = target
            .split_once('?')
            .map(|(path, query)| (path.to_string(), query.to_string()))
            .unwrap_or((target.clone(), String::new()));
        RecordedRequest {
            method,
            target,
            path,
            query,
            headers,
            body,
        }
    }

    fn write_response(stream: &mut TcpStream, status: u16, content_type: &str, body: &[u8]) {
        let reason = match status {
            200 => "OK",
            404 => "Not Found",
            500 => "Internal Server Error",
            _ => "Status",
        };
        let response = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.write_all(body);
        let _ = stream.flush();
    }
}

use mimirtool::client::backfill::{get_block_meta, BlockMeta, InMemoryBucket, TSDB_VERSION_1};
use mimirtool::client::client::{build_request_url, Config, MimirClient};
use mimirtool::client::sigv4::SigV4Config;
use std::collections::BTreeMap;
use std::time::Duration;
use support::{RecordedRequest, TestServer};
use ulid::Ulid;

// Upstream: pkg/mimirtool/client/client_test.go::TestBuildURL
#[allow(non_snake_case)]
#[test]
fn TestBuildURL() {
    let cases = [
        (
            "http://mimirurl.com/",
            "http://mimirurl.com/prometheus/config/v1/rules",
        ),
        (
            "http://mimirurl.com",
            "http://mimirurl.com/prometheus/config/v1/rules",
        ),
        (
            "http://mimirurl.com/apathto",
            "http://mimirurl.com/apathto/prometheus/config/v1/rules",
        ),
        (
            "http://mimirurl.com/apathto/",
            "http://mimirurl.com/apathto/prometheus/config/v1/rules",
        ),
        (
            "http://mimirurl.com/",
            "http://mimirurl.com/prometheus/config/v1/rules/%20%2Fspace%F0%9F%8D%BB",
        ),
        (
            "http://mimirurl.com",
            "http://mimirurl.com/prometheus/config/v1/rules/%20%2Fspace%F0%9F%8D%BB",
        ),
        (
            "http://mimirurl.com/apathto",
            "http://mimirurl.com/apathto/prometheus/config/v1/rules/%20%2Fspace%F0%9F%8D%BB",
        ),
        (
            "http://mimirurl.com/apathto",
            "http://mimirurl.com/apathto/prometheus/config/v1/rules/%2F-first-char-slash",
        ),
        (
            "http://mimirurl.com/apathto",
            "http://mimirurl.com/apathto/prometheus/config/v1/rules/last-char-slash%2F",
        ),
    ];
    let paths = [
        "/prometheus/config/v1/rules",
        "/prometheus/config/v1/rules",
        "/prometheus/config/v1/rules",
        "/prometheus/config/v1/rules",
        "/prometheus/config/v1/rules/%20%2Fspace%F0%9F%8D%BB",
        "/prometheus/config/v1/rules/%20%2Fspace%F0%9F%8D%BB",
        "/prometheus/config/v1/rules/%20%2Fspace%F0%9F%8D%BB",
        "/prometheus/config/v1/rules/%2F-first-char-slash",
        "/prometheus/config/v1/rules/last-char-slash%2F",
    ];
    for ((base, expected), path) in cases.iter().zip(paths) {
        let client = MimirClient::new(Config {
            address: (*base).to_string(),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(*expected, client.build_url(path).unwrap().as_str());
        let direct = build_request_url(base, path).unwrap();
        assert_eq!(*expected, direct.as_str());
    }
}

// Upstream: pkg/mimirtool/client/client_test.go::TestDoRequest
#[allow(non_snake_case)]
#[test]
fn TestDoRequest() {
    struct Case {
        name: &'static str,
        user: &'static str,
        key: &'static str,
        id: &'static str,
        auth_token: &'static str,
        sigv4: SigV4Config,
        extra_headers: BTreeMap<String, String>,
        expected_err: &'static str,
        validate: fn(&RecordedRequest),
    }
    fn basic_user(req: &RecordedRequest) {
        let auth = req.header("authorization").unwrap();
        assert!(auth.starts_with("Basic "));
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(auth.trim_start_matches("Basic "))
            .unwrap();
        assert_eq!(
            "my-ba-user:my-ba-password",
            String::from_utf8(decoded).unwrap()
        );
        assert_eq!(Some("my-tenant-id"), req.header("X-Scope-OrgID"));
    }
    fn basic_id(req: &RecordedRequest) {
        let auth = req.header("authorization").unwrap();
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(auth.trim_start_matches("Basic "))
            .unwrap();
        assert_eq!(
            "my-tenant-id:my-ba-password",
            String::from_utf8(decoded).unwrap()
        );
        assert_eq!(Some("my-tenant-id"), req.header("X-Scope-OrgID"));
    }
    fn bearer(req: &RecordedRequest) {
        assert_eq!(Some("Bearer RandomJwt"), req.header("authorization"));
        assert_eq!(Some("my-tenant-id"), req.header("X-Scope-OrgID"));
    }
    fn sigv4(req: &RecordedRequest) {
        let auth = req.header("authorization").unwrap();
        assert!(auth.contains("AWS4-HMAC-SHA256 Credential=test-access-key/"));
        assert!(req.header("x-amz-date").is_some());
        assert_eq!(Some("my-tenant-id"), req.header("X-Scope-OrgID"));
    }
    fn no_auth(req: &RecordedRequest) {
        assert!(req.header("authorization").is_none());
        assert!(req.header("X-Scope-OrgID").unwrap_or_default().is_empty());
    }
    fn extra_headers(req: &RecordedRequest) {
        assert_eq!(Some("value1"), req.header("key1"));
        assert_eq!(Some("value2"), req.header("key2"));
        assert_eq!(
            vec!["first-tenant-id", "my-tenant-id"],
            req.header_values("X-Scope-OrgID")
        );
    }
    let sigv4_cfg = SigV4Config {
        region: "ap-northeast-1".to_string(),
        access_key: "test-access-key".to_string(),
        secret_key: "test-secret-key".to_string(),
        service_name: "execute-api".to_string(),
        ..Default::default()
    };
    let cases = vec![
        Case {
            name: "errors because user, key and authToken are provided",
            user: "my-ba-user",
            key: "my-ba-password",
            id: "",
            auth_token: "RandomJwt",
            sigv4: SigV4Config::default(),
            extra_headers: BTreeMap::new(),
            expected_err: "at most one of basic_auth, auth_token or sigv4 must be configured",
            validate: no_auth,
        },
        Case {
            name: "errors because basic auth and sigv4 are provided",
            user: "my-ba-user",
            key: "my-ba-password",
            id: "",
            auth_token: "",
            sigv4: sigv4_cfg.clone(),
            extra_headers: BTreeMap::new(),
            expected_err: "at most one of basic_auth, auth_token or sigv4 must be configured",
            validate: no_auth,
        },
        Case {
            name: "errors because auth token and sigv4 are provided",
            user: "",
            key: "",
            id: "",
            auth_token: "RandomJwt",
            sigv4: sigv4_cfg.clone(),
            extra_headers: BTreeMap::new(),
            expected_err: "at most one of basic_auth, auth_token or sigv4 must be configured",
            validate: no_auth,
        },
        Case {
            name: "user provided so uses key as password",
            user: "my-ba-user",
            key: "my-ba-password",
            id: "my-tenant-id",
            auth_token: "",
            sigv4: SigV4Config::default(),
            extra_headers: BTreeMap::new(),
            expected_err: "",
            validate: basic_user,
        },
        Case {
            name: "user not provided so uses id as username and key as password",
            user: "",
            key: "my-ba-password",
            id: "my-tenant-id",
            auth_token: "",
            sigv4: SigV4Config::default(),
            extra_headers: BTreeMap::new(),
            expected_err: "",
            validate: basic_id,
        },
        Case {
            name: "authToken is provided",
            user: "",
            key: "",
            id: "my-tenant-id",
            auth_token: "RandomJwt",
            sigv4: SigV4Config::default(),
            extra_headers: BTreeMap::new(),
            expected_err: "",
            validate: bearer,
        },
        Case {
            name: "sigv4 signs the request",
            user: "",
            key: "",
            id: "my-tenant-id",
            auth_token: "",
            sigv4: sigv4_cfg,
            extra_headers: BTreeMap::new(),
            expected_err: "",
            validate: sigv4,
        },
        Case {
            name: "no auth options and tenant are provided",
            user: "",
            key: "",
            id: "",
            auth_token: "",
            sigv4: SigV4Config::default(),
            extra_headers: BTreeMap::new(),
            expected_err: "",
            validate: no_auth,
        },
        Case {
            name: "extraHeaders are added",
            user: "",
            key: "",
            id: "my-tenant-id",
            auth_token: "",
            sigv4: SigV4Config::default(),
            extra_headers: BTreeMap::from([
                ("key1".to_string(), "value1".to_string()),
                ("key2".to_string(), "value2".to_string()),
                ("X-Scope-OrgID".to_string(), "first-tenant-id".to_string()),
            ]),
            expected_err: "",
            validate: extra_headers,
        },
    ];
    for case in cases {
        let server = TestServer::start(vec![]);
        let client = MimirClient::new(Config {
            address: server.url.clone(),
            user: case.user.to_string(),
            key: case.key.to_string(),
            id: case.id.to_string(),
            auth_token: case.auth_token.to_string(),
            sigv4: case.sigv4,
            extra_headers: case.extra_headers,
            ..Default::default()
        });
        if !case.expected_err.is_empty() {
            let err = match client {
                Ok(_) => panic!("{}: expected error", case.name),
                Err(err) => err,
            };
            assert!(err.contains(case.expected_err), "{}: {err}", case.name);
            continue;
        }
        let client = client.unwrap();
        let response = client.request(reqwest::Method::GET, "/test", None).unwrap();
        assert_eq!(200, response.status().as_u16(), "{}", case.name);
        let requests = server.wait_for_requests(1);
        (case.validate)(&requests[0]);
    }
}

// Upstream: pkg/mimirtool/client/client_test.go::TestNewErrorsOnInvalidSigV4Config
#[allow(non_snake_case)]
#[test]
fn TestNewErrorsOnInvalidSigV4Config() {
    let err = match MimirClient::new(Config {
        address: "http://example.com".to_string(),
        sigv4: SigV4Config {
            service_name: "execute-api".to_string(),
            ..Default::default()
        },
        ..Default::default()
    }) {
        Ok(_) => panic!("expected error"),
        Err(err) => err,
    };
    assert!(err.contains("sigv4 region must be configured"));
}

// Upstream: pkg/mimirtool/client/client_test.go::TestSigV4ConfigValidate
#[allow(non_snake_case)]
#[test]
fn TestSigV4ConfigValidate() {
    let cases = [
        ("zero value is valid", SigV4Config::default(), ""),
        (
            "configured settings are valid",
            SigV4Config {
                region: "ap-northeast-1".to_string(),
                access_key: "test-access-key".to_string(),
                secret_key: "test-secret-key".to_string(),
                service_name: "execute-api".to_string(),
                ..Default::default()
            },
            "",
        ),
        (
            "configured settings without region are invalid",
            SigV4Config {
                service_name: "execute-api".to_string(),
                ..Default::default()
            },
            "sigv4 region must be configured",
        ),
    ];
    for (name, config, expected_err) in cases {
        let result = config.validate();
        if expected_err.is_empty() {
            assert!(result.is_ok(), "{name}: {result:?}");
        } else {
            let err = result.unwrap_err();
            assert!(err.contains(expected_err), "{name}: {err}");
        }
    }
}

// Upstream: pkg/mimirtool/client/rules_test.go::TestMimirClient_X
#[allow(non_snake_case)]
#[test]
fn TestMimirClient_X() {
    let cases = [
        (
            "regular-characters",
            "my-namespace",
            "my-name",
            "/prometheus/config/v1/rules/my-namespace/my-name",
            false,
            "",
        ),
        (
            "special-characters-spaces",
            "My: Namespace",
            "My: Name",
            "/prometheus/config/v1/rules/My:%20Namespace/My:%20Name",
            false,
            "",
        ),
        (
            "special-characters-slashes",
            "My/Namespace",
            "My/Name",
            "/prometheus/config/v1/rules/My%2FNamespace/My%2FName",
            false,
            "",
        ),
        (
            "special-characters-slash-first",
            "My/Namespace",
            "/first-char-slash",
            "/prometheus/config/v1/rules/My%2FNamespace/%2Ffirst-char-slash",
            false,
            "",
        ),
        (
            "special-characters-slash-last",
            "My/Namespace",
            "last-char-slash/",
            "/prometheus/config/v1/rules/My%2FNamespace/last-char-slash%2F",
            false,
            "",
        ),
        (
            "use legacy routes with mimir-http-prefix",
            "my-namespace",
            "my-name",
            "/foo/api/v1/rules/my-namespace/my-name",
            true,
            "/foo",
        ),
        (
            "use non legacy routes with mimir-http-prefix ignored",
            "my-namespace",
            "my-name",
            "/prometheus/config/v1/rules/my-namespace/my-name",
            false,
            "/foo",
        ),
    ];
    for (name, namespace, group, expected_path, legacy, prefix) in cases {
        let server = TestServer::start(vec![]);
        let client = MimirClient::new(Config {
            address: server.url.clone(),
            id: "my-id".to_string(),
            key: "my-key".to_string(),
            use_legacy_routes: legacy,
            mimir_http_prefix: prefix.to_string(),
            ..Default::default()
        })
        .unwrap();
        client.delete_rule_group(namespace, group).unwrap();
        let requests = server.wait_for_requests(1);
        let req = &requests[0];
        assert_eq!(expected_path, req.path, "{name}");
        let auth = req.header("authorization").unwrap();
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(auth.trim_start_matches("Basic "))
            .unwrap();
        assert_eq!(
            "my-id:my-key",
            String::from_utf8(decoded).unwrap(),
            "{name}"
        );
    }
}

fn test_block_id() -> Ulid {
    Ulid::from_parts(1000, 0)
}

fn meta_bytes(block_id: Ulid) -> Vec<u8> {
    serde_json::to_vec(&BlockMeta {
        ulid: block_id,
        version: TSDB_VERSION_1,
        min_time: 100,
        max_time: 200,
        thanos: Default::default(),
    })
    .unwrap()
}

// Upstream: pkg/mimirtool/client/backfill_test.go::TestGetBlockMeta
#[allow(non_snake_case)]
#[test]
fn TestGetBlockMeta() {
    let block_id = test_block_id();
    let prefix = block_id.to_string();
    let mut bucket = InMemoryBucket::new();
    bucket.upload(&format!("{prefix}/meta.json"), meta_bytes(block_id));
    bucket.upload(&format!("{prefix}/index"), vec![0; 1]);
    bucket.upload(&format!("{prefix}/chunks/000001"), vec![0; 2]);
    bucket.upload(&format!("{prefix}/chunks/000002"), vec![0; 3]);

    let result = get_block_meta(&bucket, block_id).unwrap();
    assert_eq!(block_id, result.ulid);
    assert_eq!(100, result.min_time);
    assert_eq!(200, result.max_time);
    let file_sizes = result
        .thanos
        .files
        .iter()
        .map(|file| (file.rel_path.as_str(), file.size_bytes))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(4, file_sizes.len());
    assert!(file_sizes.contains_key("meta.json"));
    assert_eq!(Some(&1), file_sizes.get("index"));
    assert_eq!(Some(&2), file_sizes.get("chunks/000001"));
    assert_eq!(Some(&3), file_sizes.get("chunks/000002"));
}

// Upstream: pkg/mimirtool/client/backfill_test.go::TestGetBlockMeta_RejectsUnsupportedVersion
#[allow(non_snake_case)]
#[test]
fn TestGetBlockMeta_RejectsUnsupportedVersion() {
    let block_id = test_block_id();
    let prefix = block_id.to_string();
    let mut bucket = InMemoryBucket::new();
    let meta = BlockMeta {
        ulid: block_id,
        version: 99,
        ..Default::default()
    };
    bucket.upload(
        &format!("{prefix}/meta.json"),
        serde_json::to_vec(&meta).unwrap(),
    );
    assert!(get_block_meta(&bucket, block_id).is_err());
}

// Upstream: pkg/mimirtool/client/backfill_test.go::TestBackfillBlock
#[allow(non_snake_case)]
#[test]
fn TestBackfillBlock() {
    let block_id = test_block_id();
    let prefix = block_id.to_string();
    let index_data = b"index-content".to_vec();
    let chunk_data = b"chunk-content".to_vec();
    let mut bucket = InMemoryBucket::new();
    bucket.upload(&format!("{prefix}/meta.json"), meta_bytes(block_id));
    bucket.upload(&format!("{prefix}/index"), index_data.clone());
    bucket.upload(&format!("{prefix}/chunks/000001"), chunk_data.clone());

    let server = TestServer::start(vec![
        (200, "text/plain".to_string(), Vec::new()),
        (200, "text/plain".to_string(), Vec::new()),
        (200, "text/plain".to_string(), Vec::new()),
        (200, "text/plain".to_string(), Vec::new()),
        (
            200,
            "application/json".to_string(),
            br#"{"result":"complete"}"#.to_vec(),
        ),
    ]);
    let client = MimirClient::new(Config {
        address: server.url.clone(),
        id: "test".to_string(),
        ..Default::default()
    })
    .unwrap();
    client
        .backfill_block(&bucket, block_id, Duration::from_millis(0))
        .unwrap();
    let requests = server.wait_for_requests(5);
    assert_eq!(5, requests.len());
    let block_path = format!("/api/v1/upload/block/{prefix}");
    assert_eq!("POST", requests[0].method);
    assert_eq!(format!("{block_path}/start"), requests[0].path);
    let sent_meta: BlockMeta = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(block_id, sent_meta.ulid);
    let mut uploaded = std::collections::BTreeMap::new();
    for request in &requests[1..3] {
        assert_eq!("POST", request.method);
        assert_eq!(format!("{block_path}/files"), request.path);
        let path = url::form_urlencoded::parse(request.query.as_bytes())
            .find(|(key, _)| key == "path")
            .map(|(_, value)| value.into_owned())
            .unwrap();
        uploaded.insert(path, request.body.clone());
    }
    assert_eq!(Some(&index_data), uploaded.get("index"));
    assert_eq!(Some(&chunk_data), uploaded.get("chunks/000001"));
    assert_eq!("POST", requests[3].method);
    assert_eq!(format!("{block_path}/finish"), requests[3].path);
    assert_eq!("GET", requests[4].method);
    assert_eq!(format!("{block_path}/check"), requests[4].path);
}
