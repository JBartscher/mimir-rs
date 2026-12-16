#![allow(clippy::unwrap_used)]
use std::time::Duration;

use mimirtool::analyze::grafana_queries::replace_variables;
use mimirtool::commands::remote_read::effective_timeout;

#[test]
fn zero_read_timeout_means_no_timeout() {
    assert_eq!(effective_timeout(Duration::ZERO), None);
    assert_eq!(
        effective_timeout(Duration::from_secs(30)),
        Some(Duration::from_secs(30))
    );
}

#[test]
fn range_variable_regexes_are_ascii_word_only() {
    assert_eq!(replace_variables("rate(x[$interval2])"), "rate(x[5m])");
    assert_eq!(replace_variables("rate(x[$ünï])"), "rate(x[$ünï])");
    assert_eq!(replace_variables("x[$a:$b]"), "x[5m:1m]");
    assert_eq!(replace_variables("x[$ä:$b]"), "x[$ä:$b]");
}
