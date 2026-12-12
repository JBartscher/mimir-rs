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
