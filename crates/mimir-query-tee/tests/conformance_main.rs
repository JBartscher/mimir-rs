#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/cmd/query-tee/main.go (util_log.InitLogger(log.LogfmtFormat, ...))

use std::process::Command;

// Go: the application logger is hard-coded to logfmt; -log.format only reaches the dskit server config.
#[test]
fn application_logger_is_logfmt_even_with_log_format_json() {
    let output = Command::new(env!("CARGO_BIN_EXE_query-tee"))
        .args(["-log.format=json", "-server.metrics-port=0"])
        .output()
        .unwrap_or_else(|e| panic!("run query-tee: {e}"));
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.trim_start().starts_with('{'), "{stderr}");
    assert!(stderr.contains("level=error"), "{stderr}");
    assert!(
        stderr.contains(
            "msg=\"Unable to initialize the proxy\" err=\"at least 1 backend is required\""
        ),
        "{stderr}"
    );
}

// Regression: /debug/pprof/cmdline on the metrics listener echoed raw os.Args, leaking the
// basic-auth passwords that -backend.endpoints URLs may carry.
#[test]
fn pprof_cmdline_redacts_backend_endpoint_passwords() {
    use std::io::{Read, Write};
    use std::time::{Duration, Instant};

    const SECRET: &str = "Top5ecretBackendPw";
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut child = Command::new(env!("CARGO_BIN_EXE_query-tee"))
        .args([
            format!("-server.metrics-port={port}"),
            "-server.http-listen-port=0".into(),
            "-server.grpc-listen-port=0".into(),
            format!("-backend.endpoints=http://alice:{SECRET}@127.0.0.1:1,http://bob:{SECRET}2@127.0.0.1:2"),
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("run query-tee: {e}"));
    let deadline = Instant::now() + Duration::from_secs(30);
    let body = loop {
        let attempt = (|| -> std::io::Result<String> {
            let mut conn = std::net::TcpStream::connect(("127.0.0.1", port))?;
            conn.set_read_timeout(Some(Duration::from_secs(5)))?;
            conn.write_all(
                b"GET /debug/pprof/cmdline HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )?;
            let mut resp = String::new();
            conn.read_to_string(&mut resp)?;
            Ok(resp)
        })();
        match attempt {
            Ok(resp) if resp.starts_with("HTTP/1.1 200") => break resp,
            _ if Instant::now() > deadline => {
                let _ = child.kill();
                panic!("metrics listener never served cmdline: {attempt:?}");
            }
            _ => {
                if let Ok(Some(status)) = child.try_wait() {
                    panic!("query-tee exited early: {status}");
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    };
    let _ = child.kill();
    let _ = child.wait();
    assert!(!body.contains(SECRET), "{body}");
    assert!(body.contains("http://alice:xxxxx@127.0.0.1:1"), "{body}");
    assert!(body.contains("http://bob:xxxxx@127.0.0.1:2"), "{body}");
}
