#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/functions_test.go.

use std::sync::Arc;

use mimir_streamingpromql::operators::functions::registered_functions;

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

fn function_expression(name: &str) -> Option<&'static str> {
    Some(match name {
        "abs" => "abs({__name__=~\"float.*\"})",
        "absent" | "absent_over_time" => return None,
        "acos" => "acos({__name__=~\"float.*\"})",
        "acosh" => "acosh({__name__=~\"float.*\"})",
        "asin" => "asin({__name__=~\"float.*\"})",
        "asinh" => "asinh({__name__=~\"float.*\"})",
        "atan" => "atan({__name__=~\"float.*\"})",
        "atanh" => "atanh({__name__=~\"float.*\"})",
        "avg_over_time" => "avg_over_time({__name__=~\"float.*\"}[1m])",
        "ceil" => "ceil({__name__=~\"float.*\"})",
        "changes" => "changes({__name__=~\"float.*\"}[1m])",
        "clamp" => "clamp({__name__=~\"float.*\"}, -Inf, Inf)",
        "clamp_max" => "clamp_max({__name__=~\"float.*\"}, -Inf)",
        "clamp_min" => "clamp_min({__name__=~\"float.*\"}, Inf)",
        "cos" => "cos({__name__=~\"float.*\"})",
        "cosh" => "cosh({__name__=~\"float.*\"})",
        "count_over_time" => "count_over_time({__name__=~\"float.*\"}[1m])",
        "day_of_month" => "day_of_month({__name__=~\"float.*\"})",
        "day_of_week" => "day_of_week({__name__=~\"float.*\"})",
        "day_of_year" => "day_of_year({__name__=~\"float.*\"})",
        "days_in_month" => "days_in_month({__name__=~\"float.*\"})",
        "deg" => "deg({__name__=~\"float.*\"})",
        "delta" => "delta({__name__=~\"float.*\"}[1m])",
        "deriv" => "deriv({__name__=~\"float.*\"}[1m])",
        "double_exponential_smoothing" => {
            "double_exponential_smoothing({__name__=~\"float.*\"}[1m], 0.01, 0.1)"
        }
        "exp" => "exp({__name__=~\"float.*\"})",
        "first_over_time" | "info" | "last_over_time" | "sort" | "sort_by_label"
        | "sort_by_label_desc" | "sort_desc" | "vector" => return None,
        "floor" => "floor({__name__=~\"float.*\"})",
        "histogram_avg" => "histogram_avg({__name__=~\"histogram.*\"})",
        "histogram_count" => "histogram_count({__name__=~\"histogram.*\"})",
        "histogram_fraction" => "histogram_fraction(0, 0.1, {__name__=~\"histogram.*\"})",
        "histogram_quantile" => "histogram_quantile(0.1, {__name__=~\"histogram.*\"})",
        "histogram_quantiles" => "histogram_quantiles({__name__=~\"histogram.*\"}, \"q\", 0.1)",
        "histogram_stddev" => "histogram_stddev({__name__=~\"histogram.*\"})",
        "histogram_stdvar" => "histogram_stdvar({__name__=~\"histogram.*\"})",
        "histogram_sum" => "histogram_sum({__name__=~\"histogram.*\"})",
        "hour" => "hour({__name__=~\"float.*\"})",
        "idelta" => "idelta({__name__=~\"float.*\"}[1m])",
        "increase" => "increase({__name__=~\"float.*\"}[1m])",
        "irate" => "irate({__name__=~\"float.*\"}[1m])",
        "label_join" => "label_join({__name__=~\"float.*\"}, \"__name__\", \"\", \"env\")",
        "label_replace" => {
            "label_replace({__name__=~\"float.*\"}, \"__name__\", \"$1\", \"env\", \"(.*)\")"
        }
        "ln" => "ln({__name__=~\"float.*\"})",
        "log10" => "log10({__name__=~\"float.*\"})",
        "log2" => "log2({__name__=~\"float.*\"})",
        "mad_over_time" => "mad_over_time({__name__=~\"float.*\"}[1m])",
        "max_over_time" => "max_over_time({__name__=~\"float.*\"}[1m])",
        "min_over_time" => "min_over_time({__name__=~\"float.*\"}[1m])",
        "minute" => "minute({__name__=~\"float.*\"})",
        "month" => "month({__name__=~\"float.*\"})",
        "predict_linear" => "predict_linear({__name__=~\"float.*\"}[1m], 30)",
        "present_over_time" => "present_over_time({__name__=~\"float.*\"}[1m])",
        "quantile_over_time" => "quantile_over_time(0.5, {__name__=~\"float.*\"}[1m])",
        "rad" => "rad({__name__=~\"float.*\"})",
        "rate" => "rate({__name__=~\"float.*\"}[1m])",
        "resets" => "resets({__name__=~\"float.*\"}[1m])",
        "round" => "round({__name__=~\"float.*\"})",
        "sgn" => "sgn({__name__=~\"float.*\"})",
        "sin" => "sin({__name__=~\"float.*\"})",
        "sinh" => "sinh({__name__=~\"float.*\"})",
        "sqrt" => "sqrt({__name__=~\"float.*\"})",
        "stddev_over_time" => "stddev_over_time({__name__=~\"float.*\"}[1m])",
        "stdvar_over_time" => "stdvar_over_time({__name__=~\"float.*\"}[1m])",
        "sum_over_time" => "sum_over_time({__name__=~\"float.*\"}[1m])",
        "tan" => "tan({__name__=~\"float.*\"})",
        "tanh" => "tanh({__name__=~\"float.*\"})",
        "timestamp" => "timestamp({__name__=~\"float.*\"})",
        "ts_of_first_over_time" => "ts_of_first_over_time({__name__=~\"float.*\"}[1m])",
        "ts_of_last_over_time" => "ts_of_last_over_time({__name__=~\"float.*\"}[1m])",
        "ts_of_max_over_time" => "ts_of_max_over_time({__name__=~\"float.*\"}[1m])",
        "ts_of_min_over_time" => "ts_of_min_over_time({__name__=~\"float.*\"}[1m])",
        "year" => "year({__name__=~\"float.*\"})",
        _ => return None,
    })
}

// Upstream: pkg/streamingpromql/functions_test.go::TestFunctionDeduplicateAndMerge
#[test]
fn test_function_deduplicate_and_merge() {
    let data = r#"
load 30s
  float_a{env="prod"} _ 0 1 _ _ _ _ _ _ _ _ _ _
  float_b{env="prod"} _ _ _ _ _ _ _ _ _ _ _ 8 9
  histogram_a{env="prod"} _ {{count:0}} {{count:1}} _ _ _ _ _ _ _ _ _ _ _
  histogram_b{env="prod"} _ _ _ _ _ _ _ _ _ _ _ {{count:8}} {{count:9}}
"#;
    let test_engine = test_engine(data);
    let engine = test_engine.engine();
    let storage = test_engine.storage();
    let start = MINUTE;
    let end = 7 * MINUTE;
    let step = MINUTE;

    let mut tested = 0;
    for metadata in registered_functions().values() {
        let name = metadata.name.as_str();
        let Some(expr) = function_expression(name) else {
            continue;
        };
        if metadata.return_type == mimir_promql::ValueType::Scalar {
            continue;
        }
        let mut query = engine
            .new_range_query(storage.clone(), expr, start, end, step)
            .unwrap_or_else(|err| panic!("failed to create query for {name} ({expr}): {err}"));
        let result = query.exec();
        query.close();
        require_success(&result);
        assert_eq!(
            require_matrix(&result).len(),
            1,
            "{name} ({expr}) should merge to a single series"
        );
        tested += 1;
    }
    assert!(
        tested > 40,
        "expected broad function coverage, tested {tested}"
    );
    let _ = Arc::new(());
}
