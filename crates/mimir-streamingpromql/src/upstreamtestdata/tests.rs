use std::cell::RefCell;
use std::rc::Rc;

use crate::compat::{
    CompatContext, EngineError, NotSupportedError, QueryEngine, NOT_SUPPORTED_BY_STREAMING_ENGINE,
};
use crate::upstreamtestdata::{
    classify_eval, comment_out_evals, is_eval, license_header, parse_eval,
    restore_unsupported_test_cases, strip_line_trailing_whitespace, BuildResult, CloseQuery,
    UNSUPPORTED_MARKER,
};

#[test]
// Upstream: pkg/streamingpromql/upstreamtestdata/upstreamtestdata_test.go::TestCommentOutEvals
fn test_comment_out_evals() {
    const LOAD_AND_TWO_EVALS: &str = "load 1m\n  metric 1 2 3\n\neval instant at 0m metric\n  metric 1\n\neval instant at 0m metric * 2\n  {} 2\n";

    struct Case {
        name: &'static str,
        content: &'static str,
        eval_lines: Vec<usize>,
        expected: &'static str,
        expected_lines: Vec<usize>,
    }

    let cases = [
        Case {
            name: "space-indented block, other blocks untouched",
            content: LOAD_AND_TWO_EVALS,
            eval_lines: vec![7],
            expected: "load 1m\n  metric 1 2 3\n\neval instant at 0m metric\n  metric 1\n\n# Unsupported by streaming engine.\n# eval instant at 0m metric * 2\n#   {} 2\n",
            expected_lines: vec![],
        },
        Case {
            name: "tab-indented block uses the '#\t' form our copies use",
            content: "eval instant at 0m metric\n\tmetric 1\n",
            eval_lines: vec![1],
            expected: "# Unsupported by streaming engine.\n# eval instant at 0m metric\n#\tmetric 1\n",
            expected_lines: vec![],
        },
        Case {
            name: "expect lines are part of the block",
            content: "eval instant at 0m foo\n  expect fail msg: bad\n",
            eval_lines: vec![1],
            expected: "# Unsupported by streaming engine.\n# eval instant at 0m foo\n#   expect fail msg: bad\n",
            expected_lines: vec![],
        },
        Case {
            name: "comment lines directly after the block are commented again",
            content: "eval instant at 0m foo\n  {} 1\n# empty\n#\tnote\neval instant at 0m bar\n  {} 2\n",
            eval_lines: vec![1],
            expected: "# Unsupported by streaming engine.\n# eval instant at 0m foo\n#   {} 1\n# # empty\n# #\tnote\neval instant at 0m bar\n  {} 2\n",
            expected_lines: vec![],
        },
        Case {
            name: "a disabled case directly after the block is left alone",
            content: "eval instant at 0m foo\n  {} 1\n# Unsupported by streaming engine.\n# eval instant at 0m bar\n#   {} 2\n",
            eval_lines: vec![1],
            expected: "# Unsupported by streaming engine.\n# eval instant at 0m foo\n#   {} 1\n# Unsupported by streaming engine.\n# eval instant at 0m bar\n#   {} 2\n",
            expected_lines: vec![],
        },
        Case {
            name: "lines that don't start an eval block are reported and left alone",
            content: LOAD_AND_TWO_EVALS,
            eval_lines: vec![1, 5],
            expected: LOAD_AND_TWO_EVALS,
            expected_lines: vec![1, 5],
        },
    ];

    for case in cases {
        let (actual, unmatched) = comment_out_evals(case.content, case.eval_lines.clone());
        assert_eq!(case.expected, actual, "case: {}", case.name);
        assert_eq!(case.expected_lines, unmatched, "case: {}", case.name);
        assert_eq!(
            restore_unsupported_test_cases(case.content),
            restore_unsupported_test_cases(&actual),
            "case: {}",
            case.name
        );
    }
}

#[test]
// Upstream: pkg/streamingpromql/upstreamtestdata/upstreamtestdata_test.go::TestParseEval
fn test_parse_eval() {
    struct Case {
        name: &'static str,
        line: &'static str,
        expected_expr: &'static str,
        expected_is_instant: bool,
        expected_ok: bool,
    }

    let cases = [
        Case {
            name: "instant",
            line: "eval instant at 50m sum(x)",
            expected_expr: "sum(x)",
            expected_is_instant: true,
            expected_ok: true,
        },
        Case {
            name: "instant with fail",
            line: "eval_fail instant at 0m foo",
            expected_expr: "foo",
            expected_is_instant: true,
            expected_ok: true,
        },
        Case {
            name: "instant ordered",
            line: "eval_ordered instant at 0m sort(x)",
            expected_expr: "sort(x)",
            expected_is_instant: true,
            expected_ok: true,
        },
        Case {
            name: "range",
            line: "eval range from 0 to 2m step 1m rate(x[1m])",
            expected_expr: "rate(x[1m])",
            expected_is_instant: false,
            expected_ok: true,
        },
        Case {
            name: "not an eval",
            line: "load 1m",
            expected_expr: "",
            expected_is_instant: false,
            expected_ok: false,
        },
    ];

    for case in cases {
        let (expr, is_instant, ok) = parse_eval(case.line);
        assert_eq!(case.expected_expr, expr, "case: {}", case.name);
        assert_eq!(case.expected_is_instant, is_instant, "case: {}", case.name);
        assert_eq!(case.expected_ok, ok, "case: {}", case.name);
        assert_eq!(case.expected_ok, is_eval(case.line), "case: {}", case.name);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FakeQuery(Rc<RefCell<bool>>);

impl CloseQuery for FakeQuery {
    fn close(&mut self) {
        *self.0.borrow_mut() = true;
    }
}

struct FakeEngine {
    err: Option<EngineError>,
    expr: String,
    is_range: bool,
    closed: Rc<RefCell<bool>>,
}

impl FakeEngine {
    fn new(err: Option<EngineError>) -> Self {
        Self {
            err,
            expr: String::new(),
            is_range: false,
            closed: Rc::new(RefCell::new(false)),
        }
    }

    fn query(&self) -> Result<FakeQuery, EngineError> {
        match &self.err {
            Some(err) => Err(err.clone()),
            None => Ok(FakeQuery(self.closed.clone())),
        }
    }
}

impl QueryEngine for FakeEngine {
    type Query = FakeQuery;

    fn new_instant_query(
        &mut self,
        _ctx: &CompatContext,
        expr: &str,
    ) -> Result<FakeQuery, EngineError> {
        self.expr = expr.to_string();
        self.query()
    }

    fn new_range_query(
        &mut self,
        _ctx: &CompatContext,
        expr: &str,
        _start_ms: i64,
        _end_ms: i64,
        _interval_ms: i64,
    ) -> Result<FakeQuery, EngineError> {
        self.expr = expr.to_string();
        self.is_range = true;
        self.query()
    }
}

#[test]
// Upstream: pkg/streamingpromql/upstreamtestdata/upstreamtestdata_test.go::TestClassifyEval
fn test_classify_eval() {
    let not_supported = EngineError::from(NotSupportedError::new("some feature"));
    let other_err = EngineError::Other("boom".to_string());

    struct Case {
        name: &'static str,
        line: &'static str,
        engine_err: Option<EngineError>,
        expected_result: BuildResult,
        expected_err: Option<EngineError>,
        expected_expr: &'static str,
        expected_range: bool,
    }

    let cases = [
        Case {
            name: "instant query builds",
            line: "eval instant at 0m sum(x)",
            engine_err: None,
            expected_result: BuildResult::Ok,
            expected_err: None,
            expected_expr: "sum(x)",
            expected_range: false,
        },
        Case {
            name: "range query builds",
            line: "eval range from 0 to 1m step 1m sum(x)",
            engine_err: None,
            expected_result: BuildResult::Ok,
            expected_err: None,
            expected_expr: "sum(x)",
            expected_range: true,
        },
        Case {
            name: "not supported",
            line: "eval instant at 0m sum(x)",
            engine_err: Some(not_supported.clone()),
            expected_result: BuildResult::Unsupported,
            expected_err: Some(not_supported.clone()),
            expected_expr: "sum(x)",
            expected_range: false,
        },
        Case {
            name: "wrapped not supported",
            line: "eval instant at 0m sum(x)",
            engine_err: Some(EngineError::Other(format!("planning: {not_supported}"))),
            expected_result: BuildResult::Unsupported,
            expected_err: Some(EngineError::Other(format!("planning: {not_supported}"))),
            expected_expr: "sum(x)",
            expected_range: false,
        },
        Case {
            name: "other error",
            line: "eval instant at 0m sum(x)",
            engine_err: Some(other_err.clone()),
            expected_result: BuildResult::Error,
            expected_err: Some(other_err),
            expected_expr: "sum(x)",
            expected_range: false,
        },
        Case {
            name: "not an eval, engine not used",
            line: "load 1m",
            engine_err: None,
            expected_result: BuildResult::NotEval,
            expected_err: None,
            expected_expr: "",
            expected_range: false,
        },
    ];

    for case in cases {
        let mut engine = FakeEngine::new(case.engine_err.clone());
        let (result, err) = classify_eval(&mut engine, case.line);
        assert_eq!(case.expected_result, result, "case: {}", case.name);
        assert_eq!(case.expected_err, err, "case: {}", case.name);
        assert_eq!(case.expected_expr, engine.expr, "case: {}", case.name);
        assert_eq!(case.expected_range, engine.is_range, "case: {}", case.name);
        assert_eq!(
            case.expected_result == BuildResult::Ok,
            *engine.closed.borrow(),
            "case: {}",
            case.name
        );
        if let Some(EngineError::Other(message)) = &case.expected_err {
            assert!(
                message.contains(NOT_SUPPORTED_BY_STREAMING_ENGINE) || case.name == "other error"
            );
        }
    }
}

#[test]
fn test_license_header_matches_existing_upstream_copies() {
    assert_eq!(
        "# SPDX-License-Identifier: AGPL-3.0-only\n# Provenance-includes-location: https://github.com/prometheus/prometheus/tree/main/promql/testdata/aggregators.test\n# Provenance-includes-license: Apache-2.0\n# Provenance-includes-copyright: The Prometheus Authors\n\n",
        license_header("aggregators.test")
    );
}

#[test]
fn test_strip_line_trailing_whitespace() {
    assert_eq!(
        "foo\nbar\nbaz\n",
        strip_line_trailing_whitespace("foo \nbar\t\nbaz   \n")
    );
}

#[test]
fn test_restore_unsupported_test_cases_with_marker() {
    assert_eq!(
        "eval instant at 0m foo\n  {} 1\n",
        restore_unsupported_test_cases(&format!(
            "{UNSUPPORTED_MARKER}\n# eval instant at 0m foo\n#   {{}} 1\n"
        ))
    );
}
