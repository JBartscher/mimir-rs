use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use mimirtool::client::backfill::{BlockMeta, ThanosMeta, TSDB_VERSION_1};
use mimirtool::commands::backfill::BackfillCommand;
use ulid::Ulid;

struct TestServer {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
}

impl TestServer {
    fn start(expected_requests: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let thread_requests = Arc::clone(&requests);
        thread::spawn(move || {
            for stream in listener.incoming().take(expected_requests) {
                match stream {
                    Ok(mut stream) => handle_request(&mut stream, &thread_requests),
                    Err(_) => return,
                }
            }
        });
        Self { url, requests }
    }

    fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }
}

fn handle_request(stream: &mut TcpStream, requests: &Arc<Mutex<Vec<String>>>) {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end;
    loop {
        let read = stream.read(&mut chunk).unwrap_or(0);
        if read == 0 {
            return;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            header_end = position + 4;
            break;
        }
    }

    let head = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let mut request_line = lines.next().unwrap_or_default().split_whitespace();
    request_line.next();
    let target = request_line.next().unwrap_or_default();
    let path = target.split('?').next().unwrap_or_default().to_string();
    let content_length = lines
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    while buffer.len() < header_end + content_length {
        let read = stream.read(&mut chunk).unwrap_or(0);
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }

    let body: &[u8] = if path.ends_with("/check") {
        br#"{"result":"complete"}"#
    } else {
        b""
    };
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    requests.lock().unwrap().push(path);
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
}

fn write_block(block_dir: &Path, block_id: Ulid) {
    std::fs::create_dir_all(block_dir.join("chunks")).unwrap();
    let meta = BlockMeta {
        ulid: block_id,
        version: TSDB_VERSION_1,
        thanos: ThanosMeta {
            labels: Some(Default::default()),
            ..Default::default()
        },
        ..Default::default()
    };
    std::fs::write(
        block_dir.join("meta.json"),
        serde_json::to_vec(&meta).unwrap(),
    )
    .unwrap();
    std::fs::write(block_dir.join("index"), b"index").unwrap();
}

// Upstream: pkg/mimirtool/commands/backfill_test.go::TestBackfill_BlockDirWithTrailingSlash
#[allow(non_snake_case)]
#[test]
fn TestBackfill_BlockDirWithTrailingSlash() {
    let block_id = Ulid::from_parts(1000, 0);
    let temp = tempfile::tempdir().unwrap();
    let block_dir = temp.path().join(block_id.to_string());
    write_block(&block_dir, block_id);

    let server = TestServer::start(4);
    let command = BackfillCommand {
        address: server.url.clone(),
        id: "test".to_string(),
        sleep_time: Duration::from_millis(0),
        ..Default::default()
    };
    let block_dir_with_trailing_slash = format!("{}/", block_dir.display());

    command.run(&[block_dir_with_trailing_slash]).unwrap();

    let block_path = format!("/api/v1/upload/block/{block_id}");
    assert_eq!(
        vec![
            format!("{block_path}/start"),
            format!("{block_path}/files"),
            format!("{block_path}/finish"),
            format!("{block_path}/check"),
        ],
        server.requests()
    );
}
