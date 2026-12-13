//! Ported from github.com/grafana/mimir/pkg/streamingpromql/upstreamtestdata.
//!
//! Helpers shared by the tooling that keeps testdata/upstream in sync with
//! Prometheus' PromQL test cases.

use std::sync::OnceLock;

use regex::Regex;

pub mod classify;
pub mod commands;

pub use classify::{classify_eval, BuildResult, CloseQuery};
pub use commands::comment_out_evals;

pub const UNSUPPORTED_MARKER: &str = "# Unsupported by streaming engine.";

const PAT_EVAL_INSTANT: &str =
    r"^eval(?:_(fail|warn|ordered|info))?\s+instant\s+(?:at\s+(.+?))?\s+(.+)$";
const PAT_EVAL_RANGE: &str =
    r"^eval(?:_(fail|warn|info))?\s+range\s+from\s+(.+)\s+to\s+(.+)\s+step\s+(.+?)\s+(.+)$";

static EVAL_INSTANT_RE: OnceLock<Option<Regex>> = OnceLock::new();
static EVAL_RANGE_RE: OnceLock<Option<Regex>> = OnceLock::new();

/// Returns the header every copied upstream test file must start with.
///
/// name is the test file name without any ".disabled" suffix.
pub fn license_header(name: &str) -> String {
    [
        "# SPDX-License-Identifier: AGPL-3.0-only",
        &format!(
            "# Provenance-includes-location: https://github.com/prometheus/prometheus/tree/main/promql/testdata/{name}"
        ),
        "# Provenance-includes-license: Apache-2.0",
        "# Provenance-includes-copyright: The Prometheus Authors",
        "",
        "",
    ]
    .join("\n")
}

/// Re-enables the cases we disabled with UNSUPPORTED_MARKER, so the result
/// should equal the corresponding upstream file (apart from the license header).
pub fn restore_unsupported_test_cases(s: &str) -> String {
    let mut lines: Vec<&str> = s.split('\n').collect();
    let mut in_unsupported_test_case = false;
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        if line == UNSUPPORTED_MARKER {
            lines.remove(i);
            in_unsupported_test_case = true;
            continue;
        }

        if in_unsupported_test_case {
            if let Some(uncommented) = line.strip_prefix("# ") {
                lines[i] = uncommented;
            } else if line.starts_with("#\t") {
                if let Some(uncommented) = line.strip_prefix('#') {
                    lines[i] = uncommented;
                } else {
                    in_unsupported_test_case = false;
                }
            } else {
                in_unsupported_test_case = false;
            }
        }
        i += 1;
    }

    lines.join("\n")
}

/// Removes trailing spaces and tabs from each line.
pub fn strip_line_trailing_whitespace(s: &str) -> String {
    s.split('\n')
        .map(|line| line.trim_end_matches([' ', '\t']))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Extracts the query from an eval command line, reporting whether it is an
/// instant query and whether the line was a recognizable eval command at all.
pub fn parse_eval(eval_line: &str) -> (String, bool, bool) {
    if let Some(captures) = eval_instant_regex().and_then(|re| re.captures(eval_line)) {
        if let Some(expr) = captures.get(3) {
            return (expr.as_str().to_string(), true, true);
        }
    }

    if let Some(captures) = eval_range_regex().and_then(|re| re.captures(eval_line)) {
        if let Some(expr) = captures.get(5) {
            return (expr.as_str().to_string(), false, true);
        }
    }

    (String::new(), false, false)
}

/// Reports whether eval_line is a recognizable eval command.
pub fn is_eval(eval_line: &str) -> bool {
    parse_eval(eval_line).2
}

fn eval_instant_regex() -> Option<&'static Regex> {
    EVAL_INSTANT_RE
        .get_or_init(|| Regex::new(PAT_EVAL_INSTANT).ok())
        .as_ref()
}

fn eval_range_regex() -> Option<&'static Regex> {
    EVAL_RANGE_RE
        .get_or_init(|| Regex::new(PAT_EVAL_RANGE).ok())
        .as_ref()
}

#[cfg(test)]
mod tests;
