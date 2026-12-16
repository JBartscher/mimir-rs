#![allow(clippy::unwrap_used)]
//! Upstream vendored PromQL acceptance tests.
//!
//! Ported from github.com/prometheus/prometheus/promql/promqltest/test.go

mod engine_test_support;

use engine_test_support::run_file;

macro_rules! test_file {
    ($name:ident, $file:literal) => {
        #[test]
        fn $name() {
            let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/testdata/", $file);
            run_file(path).unwrap_or_else(|e| panic!("{e}"));
        }
    };
}

test_file!(aggregators, "aggregators.test");
test_file!(at_modifier, "at_modifier.test");
test_file!(bitwise, "bitwise.test");
test_file!(collision, "collision.test");
test_file!(duration_expression, "duration_expression.test");
test_file!(extended_vectors, "extended_vectors.test");
test_file!(fill_modifier, "fill-modifier.test");
test_file!(functions, "functions.test");
test_file!(histograms, "histograms.test");
test_file!(info, "info.test");
test_file!(limit, "limit.test");
test_file!(literals, "literals.test");
test_file!(name_label_dropping, "name_label_dropping.test");
test_file!(native_histograms, "native_histograms.test");
test_file!(operators, "operators.test");
test_file!(range_queries, "range_queries.test");
test_file!(selectors, "selectors.test");
test_file!(staleness, "staleness.test");
test_file!(start_timestamps, "start_timestamps.test");
test_file!(subquery, "subquery.test");
test_file!(trig_functions, "trig_functions.test");
test_file!(type_and_unit, "type_and_unit.test");
test_file!(unquoted_utf8_names, "unquoted_utf8_names.test");
