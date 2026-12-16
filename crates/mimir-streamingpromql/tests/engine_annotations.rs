#![allow(clippy::unwrap_used)]
//! Ported annotation coverage from engine_test.go.

use std::sync::Arc;

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

fn run_annotation_case(
    data: &str,
    expr: &str,
    expected_warnings: &[&str],
    expected_infos: &[&str],
) {
    let test_engine = test_engine(&format!("load 1m\n{data}"));
    let engine = test_engine.engine();
    let storage = test_engine.storage();
    let result = eval_range(engine, storage.clone(), expr, MINUTE, 3 * MINUTE, MINUTE);
    require_warnings(&result, expected_warnings);
    require_infos(&result, expected_infos);

    let result = eval_instant(engine, storage, expr, MINUTE);
    require_warnings(&result, expected_warnings);
    require_infos(&result, expected_infos);
}

const MIXED_FLOAT_HISTOGRAM_DATA: &str = r#"
  metric{type="float", series="1"} 0+1x3
  metric{type="float", series="2"} 1+1x3
  metric{type="histogram", series="1"} {{schema:0 sum:0 count:0}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
  metric{type="histogram", series="2"} {{schema:0 sum:1 count:1 buckets:[1]}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
"#;

// Upstream: pkg/streamingpromql/engine_test.go::TestAnnotations
#[test]
fn test_annotations() {
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "sum by (series) (metric)",
        &["PromQL warning: encountered a mix of histograms and floats for aggregation (1:18)"],
        &[],
    );
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "sum by (type) (metric)",
        &[],
        &[],
    );
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "sum(metric{type=\"float\"})",
        &[],
        &[],
    );
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "stdvar(metric{type=\"histogram\"})",
        &[],
        &["PromQL info: ignored histogram in stdvar aggregation (1:8)"],
    );
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "stddev(metric{type=\"histogram\"})",
        &[],
        &["PromQL info: ignored histogram in stddev aggregation (1:8)"],
    );
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "min(metric{type=\"histogram\"})",
        &[],
        &["PromQL info: ignored histogram in min aggregation (1:5)"],
    );
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "max(metric{type=\"histogram\"})",
        &[],
        &["PromQL info: ignored histogram in max aggregation (1:5)"],
    );
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "avg by (series) (metric)",
        &["PromQL warning: encountered a mix of histograms and floats for aggregation (1:18)"],
        &[],
    );
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "avg by (type) (metric)",
        &[],
        &[],
    );
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "quantile(0.9, metric)",
        &[],
        &["PromQL info: ignored histogram in quantile aggregation (1:15)"],
    );
    run_annotation_case(
        "metric{type=\"float\"} 0+1x3",
        "quantile(1.5, metric{type=\"float\"})",
        &["PromQL warning: quantile value should be between 0 and 1, got 1.5 (1:10)"],
        &[],
    );
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "topk(1, metric{type=\"histogram\"})",
        &[],
        &["PromQL info: ignored histogram in topk aggregation (1:1)"],
    );
    run_annotation_case(
        MIXED_FLOAT_HISTOGRAM_DATA,
        "bottomk(1, metric{type=\"histogram\"})",
        &[],
        &["PromQL info: ignored histogram in bottomk aggregation (1:1)"],
    );
    run_annotation_case(
        "metric 0 1 2 3",
        "quantile_over_time(-1, metric[1m1s])",
        &["PromQL warning: quantile value should be between 0 and 1, got -1 (1:20)"],
        &[],
    );
    run_annotation_case(
        "some_metric 1 {{count:2}}",
        "quantile_over_time(0.2, some_metric[1m1s])",
        &[],
        &["PromQL info: ignored histograms in a range containing both floats and histograms for metric name \"some_metric\" (1:20)"],
    );
    run_annotation_case(
        "some_metric 10 {{schema:0 sum:1 count:1 buckets:[1]}}",
        "sum_over_time(some_metric[1m1s])",
        &["PromQL warning: encountered a mix of histograms and floats for metric name \"some_metric\" (1:15)"],
        &[],
    );
    run_annotation_case(
        "some_metric 10 {{schema:0 sum:1 count:1 buckets:[1]}}",
        "avg_over_time(some_metric[1m1s])",
        &["PromQL warning: encountered a mix of histograms and floats for metric name \"some_metric\" (1:15)"],
        &[],
    );
    for function in [
        "min_over_time",
        "max_over_time",
        "stddev_over_time",
        "stdvar_over_time",
    ] {
        run_annotation_case(
            "some_metric 1 2",
            &format!("{function}(some_metric[1m1s])"),
            &[],
            &[],
        );
        run_annotation_case(
            "some_metric 1 {{count:2}}",
            &format!("{function}(some_metric[1m1s])"),
            &[],
            &[&format!(
                "PromQL info: ignored histograms in a range containing both floats and histograms for metric name \"some_metric\" (1:{})",
                function.len() + 2
            )],
        );
    }
}

// Upstream: pkg/streamingpromql/engine_test.go::TestRateIncreaseAnnotations
#[test]
fn test_rate_increase_annotations() {
    for function in ["rate", "increase"] {
        let position = function.len() + 2;
        run_annotation_case(
            MIXED_FLOAT_HISTOGRAM_DATA,
            &format!("{function}(metric{{type=\"float\"}}[1m1s])"),
            &[],
            &[&format!(
                "PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: \"metric\" (1:{position})"
            )],
        );
        run_annotation_case(
            MIXED_FLOAT_HISTOGRAM_DATA,
            &format!("{function}(metric{{type=\"histogram\"}}[1m1s])"),
            &[],
            &[],
        );
        for suffix in ["total", "sum", "count", "bucket"] {
            run_annotation_case(
                &format!("some_metric_{suffix} 0+1x3"),
                &format!("{function}(some_metric_{suffix}[1m1s])"),
                &[],
                &[],
            );
        }
        run_annotation_case(
            "some_metric_count 10 {{schema:0 sum:1 count:1 buckets:[1]}}",
            &format!("{function}(some_metric_count[1m1s])"),
            &[&format!(
                "PromQL warning: encountered a mix of histograms and floats for metric name \"some_metric_count\" (1:{position})"
            )],
            &[],
        );
        run_annotation_case(
            "some_metric {{schema:0 sum:1 count:1 buckets:[1] counter_reset_hint:gauge}} {{schema:0 sum:2 count:2 buckets:[2]}}",
            &format!("{function}(some_metric[1m1s])"),
            &[&format!(
                "PromQL warning: this native histogram metric is not a counter: \"some_metric\" (1:{position})"
            )],
            &[],
        );
    }

    let custom = r#"
  metric{series="mixed-exponential-custom-buckets"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:0 sum:5 count:4 buckets:[1 2 1]}}
  metric{series="mismatched-custom-buckets"} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[2 3] buckets:[1]}} {{schema:-53 sum:5 count:4 custom_values:[2 10] buckets:[1 2 1]}}
  metric{series="mismatched-custom-buckets-with-resets"} {{schema:-53 sum:10 count:1 custom_values:[5 10] buckets:[10]}} {{schema:-53 sum:1 count:1 custom_values:[2 3] buckets:[1]}}
"#;
    run_annotation_case(
        custom,
        "rate(metric{series=\"mixed-exponential-custom-buckets\"}[2m1s] @ 2m)",
        &["PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name \"metric\" (1:6)"],
        &[],
    );
    run_annotation_case(
        custom,
        "rate(metric{series=\"mismatched-custom-buckets\"}[2m1s] @ 2m)",
        &[],
        &["PromQL info: mismatched custom buckets were reconciled during subtraction (1:6)"],
    );
    run_annotation_case(
        custom,
        "rate(metric{series=\"mismatched-custom-buckets-with-resets\"}[2m1s] @ 2m)",
        &[],
        &[],
    );
}

// Upstream: pkg/streamingpromql/engine_test.go::TestDeltaAnnotations
#[test]
fn test_delta_annotations() {
    let data = r#"
  metric{series="mix-float-nh"} 10 {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}} {{schema:-53 sum:5 count:4 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}}
  metric{series="mixed-exponential-custom-buckets"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:0 sum:5 count:4 buckets:[1 2 1]}}
"#;
    run_annotation_case(
        data,
        "delta(metric{series=\"mix-float-nh\"}[1m1s])",
        &["PromQL warning: encountered a mix of histograms and floats for metric name \"metric\" (1:7)"],
        &[],
    );
    run_annotation_case(
        data,
        "delta(metric{series=\"mixed-exponential-custom-buckets\"}[1m1s])",
        &["PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name \"metric\" (1:7)"],
        &[],
    );
}

// Upstream: pkg/streamingpromql/engine_test.go::TestIrateIdeltaAnnotations
#[test]
fn test_irate_idelta_annotations() {
    let irate_data = r#"
  metric{series="floats"} 1 2
  metric{series="nh"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:2 count:2 buckets:[2]}}
  metric{series="mixed-float-nh"} 10 {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:-53 sum:5 count:4 custom_values:[5 10] buckets:[1]}}
  metric{series="mixed-exponential-custom-buckets"} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:5 count:4 buckets:[1 2 1]}}
  metric{series="mismatched-custom-buckets"} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[2 3] buckets:[1]}} {{schema:-53 sum:5 count:4 custom_values:[2 10] buckets:[1 2 1]}}
  metric{series="nh-first-gauge"} {{schema:0 sum:1 count:1 buckets:[1] counter_reset_hint:gauge}} {{schema:0 sum:2 count:2 buckets:[2]}}
  metric{series="nh-second-gauge"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:2 count:2 buckets:[2] counter_reset_hint:gauge}}
"#;
    run_annotation_case(
        irate_data,
        "irate(metric{series=\"mixed-float-nh\"}[1m1s])",
        &["PromQL warning: encountered a mix of histograms and floats for metric name \"metric\" (1:7)"],
        &[],
    );
    run_annotation_case(
        irate_data,
        "irate(metric{series=\"mixed-exponential-custom-buckets\"}[1m1s])",
        &[],
        &[],
    );
    run_annotation_case(
        irate_data,
        "irate(metric{series=\"mismatched-custom-buckets\"}[1m1s])",
        &[],
        &["PromQL info: mismatched custom buckets were reconciled during subtraction (1:7)"],
    );
    run_annotation_case(
        irate_data,
        "irate(metric{series=\"nh-first-gauge\"}[1m1s])",
        &["PromQL warning: this native histogram metric is not a counter: \"metric\" (1:7)"],
        &[],
    );
    run_annotation_case(
        irate_data,
        "irate(metric{series=\"nh-second-gauge\"}[1m1s])",
        &["PromQL warning: this native histogram metric is not a counter: \"metric\" (1:7)"],
        &[],
    );

    let idelta_data = r#"
  metric{series="floats"} 1 2
  metric{series="nh"} {{schema:0 sum:1 count:1 buckets:[1] counter_reset_hint:gauge}} {{schema:0 sum:2 count:2 buckets:[2] counter_reset_hint:gauge}}
  metric{series="mixed-float-nh"} 10 {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}} {{schema:-53 sum:5 count:4 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}}
  metric{series="mixed-exponential-custom-buckets"} {{schema:0 sum:1 count:1 buckets:[1] counter_reset_hint:gauge}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}} {{schema:0 sum:5 count:4 buckets:[1 2 1] counter_reset_hint:gauge}}
  metric{series="nh-first-not-gauge"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:2 count:2 buckets:[2] counter_reset_hint:gauge}}
  metric{series="nh-second-not-gauge"} {{schema:0 sum:1 count:1 buckets:[1] counter_reset_hint:gauge}} {{schema:0 sum:2 count:2 buckets:[2]}}
"#;
    run_annotation_case(
        idelta_data,
        "idelta(metric{series=\"mixed-float-nh\"}[1m1s])",
        &["PromQL warning: encountered a mix of histograms and floats for metric name \"metric\" (1:8)"],
        &[],
    );
    run_annotation_case(
        idelta_data,
        "idelta(metric{series=\"mixed-exponential-custom-buckets\"}[1m1s])",
        &["PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name \"metric\" (1:8)"],
        &[],
    );
    run_annotation_case(
        idelta_data,
        "idelta(metric{series=\"nh-first-not-gauge\"}[1m1s])",
        &["PromQL warning: this native histogram metric is not a gauge: \"metric\" (1:8)"],
        &[],
    );
    run_annotation_case(
        idelta_data,
        "idelta(metric{series=\"nh-second-not-gauge\"}[1m1s])",
        &["PromQL warning: this native histogram metric is not a gauge: \"metric\" (1:8)"],
        &[],
    );
}

// Upstream: pkg/streamingpromql/engine_test.go::TestDerivPredictLinearAnnotations
#[test]
fn test_deriv_predict_linear_annotations() {
    let data = r#"
  only_floats 0 1
  only_histograms {{count:0}} {{count:0}}
  mixed 0 {{count:0}}
"#;
    run_annotation_case(data, "deriv(only_floats[1m1s])", &[], &[]);
    run_annotation_case(data, "deriv(only_histograms[1m1s])", &[], &[]);
    run_annotation_case(
        data,
        "deriv(mixed[1m1s])",
        &[],
        &["PromQL info: ignored histograms in a range containing both floats and histograms for metric name \"mixed\" (1:7)"],
    );
    run_annotation_case(data, "predict_linear(only_floats[1m1s], 5)", &[], &[]);
    run_annotation_case(data, "predict_linear(only_histograms[1m1s], 5)", &[], &[]);
    run_annotation_case(
        data,
        "predict_linear(mixed[1m1s], 5)",
        &[],
        &["PromQL info: ignored histograms in a range containing both floats and histograms for metric name \"mixed\" (1:16)"],
    );
}

// Upstream: pkg/streamingpromql/engine_test.go::TestBinaryOperationAnnotations
#[test]
fn test_binary_operation_annotations() {
    let data = r#"
load 1m
  metric{series="floats"} 1 2
  metric{series="histograms"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:2 count:2 buckets:[2]}}
  metric{series="custom"} {{schema:-53 sum:1 count:1 custom_values:[1 2] buckets:[1]}} {{schema:-53 sum:2 count:2 custom_values:[1 2] buckets:[2]}}
  metric{series="mismatched"} {{schema:-53 sum:1 count:1 custom_values:[1 2] buckets:[1]}} {{schema:-53 sum:2 count:2 custom_values:[1 3] buckets:[2]}}
"#;
    for (expr, expected) in [
        (
            "metric{series=\"floats\"} + ignoring(series) metric{series=\"histograms\"}",
            "PromQL info: incompatible sample types encountered for binary operator \"+\": float + histogram (1:1)",
        ),
        (
            "metric{series=\"histograms\"} + ignoring(series) metric{series=\"custom\"}",
            "PromQL warning: incompatible bucket layout encountered for binary operator + (1:1)",
        ),
    ] {
        let result = eval_instant(
            test_engine(data).engine(),
            test_engine(data).storage(),
            expr,
            MINUTE,
        );
        require_success(&result);
        let all = [result.warnings.clone(), result.infos.clone()].concat();
        assert!(
            all.iter().any(|annotation| annotation == expected),
            "{expr}: expected {expected:?}, got {all:?}"
        );
    }
}

// Upstream: pkg/streamingpromql/engine_test.go::TestHistogramAnnotations
#[test]
fn test_histogram_annotations() {
    let mixed = r#"
  series{host="a", le="0.1"} 2
  series{host="a", le="1"} 1
  series{host="a", le="10"} 5
  series{host="a", le="100"} 4
  series{host="a", le="1000"} 9
  series{host="a", le="+Inf"} 8
  series{host="a"} {{schema:0 sum:5 count:4 buckets:[9 2 1]}}
  series{host="b"} 1
  series{host="c", le="abc"} 1
  series{host="d", le="0.1"} 2
  series{host="d", le="1"} 1
  series{host="d", le="10"} 5
  series{host="d", le="100"} 4
  series{host="d", le="1000"} 9
  series{host="d", le="+Inf"} 8
"#;
    let test_engine = test_engine(&format!("load 1m\n{mixed}"));
    let engine = test_engine.engine();
    let storage = test_engine.storage();

    let result = eval_instant(
        engine,
        storage.clone(),
        "histogram_quantile(0.5, series{host=\"c\"})",
        MINUTE,
    );
    require_warnings(
        &result,
        &["PromQL warning: bucket label \"le\" is missing or has a malformed value of \"abc\" (1:25)"],
    );

    let result = eval_instant(
        engine,
        storage.clone(),
        "histogram_quantile(2, series{host=\"d\"})",
        MINUTE,
    );
    require_warnings(
        &result,
        &["PromQL warning: quantile value should be between 0 and 1, got 2 (1:20)"],
    );

    let result = eval_instant(
        engine,
        storage.clone(),
        "histogram_quantile(0.5, series{host=\"a\"})",
        MINUTE,
    );
    require_warnings(
        &result,
        &["PromQL warning: vector contains a mix of classic and native histograms (1:25)"],
    );

    let result = eval_instant(
        engine,
        storage.clone(),
        "histogram_quantile(0.5, series{host=\"d\"})",
        MINUTE,
    );
    require_success(&result);
    assert!(
        result.infos.iter().any(|info| info.starts_with(
            "PromQL info: input to histogram_quantile needed to be fixed for monotonicity"
        )),
        "{:?}",
        result.infos
    );

    let result = eval_instant(
        engine,
        storage,
        "histogram_quantile(9, series{host=\"a\"})",
        MINUTE,
    );
    require_success(&result);
    assert!(result
        .warnings
        .iter()
        .any(|w| w.contains("vector contains a mix of classic and native histograms")));
    assert!(result
        .warnings
        .iter()
        .any(|w| w.contains("quantile value should be between 0 and 1, got 9")));
}

// Upstream: pkg/streamingpromql/engine_test.go::TestQuery_ExecFailsOnInvalidHistogramBucketLayout
#[test]
fn test_query_exec_fails_on_invalid_histogram_bucket_layout() {
    let invalid = FloatHistogram {
        counter_reset_hint: CounterResetHint::GaugeType,
        schema: 1,
        count: 5.0,
        sum: 10.0,
        positive_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 1,
            },
            HistogramSpan {
                offset: -2,
                length: 1,
            },
        ],
        positive_buckets: vec![2.0, 3.0],
        ..FloatHistogram::default()
    };
    let valid = FloatHistogram {
        counter_reset_hint: CounterResetHint::GaugeType,
        schema: 0,
        count: 5.0,
        sum: 10.0,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![2.0, 3.0],
        ..FloatHistogram::default()
    };
    let mut invalid_counter = invalid.clone();
    invalid_counter.counter_reset_hint = CounterResetHint::UnknownCounterReset;
    let mut valid_counter = valid.clone();
    valid_counter.counter_reset_hint = CounterResetHint::UnknownCounterReset;

    let storage = Arc::new(MemoryStorage::new(vec![
        Arc::new(MemorySeries::new(
            metric("invalid_higher_schema"),
            vec![StorageSample::Histogram(HPoint::new(
                60_000,
                Some(Arc::new(invalid.clone())),
            ))],
        )),
        Arc::new(MemorySeries::new(
            metric("valid_lower_schema"),
            vec![StorageSample::Histogram(HPoint::new(
                60_000,
                Some(Arc::new(valid.clone())),
            ))],
        )),
        Arc::new(MemorySeries::new(
            metric("schema_increase"),
            vec![
                StorageSample::Histogram(HPoint::new(0, Some(Arc::new(valid.clone())))),
                StorageSample::Histogram(HPoint::new(60_000, Some(Arc::new(invalid.clone())))),
            ],
        )),
        Arc::new(MemorySeries::new(
            metric("counter_schema_increase"),
            vec![
                StorageSample::Histogram(HPoint::new(0, Some(Arc::new(valid_counter.clone())))),
                StorageSample::Histogram(HPoint::new(
                    30_000,
                    Some(Arc::new(valid_counter.clone())),
                )),
                StorageSample::Histogram(HPoint::new(
                    60_000,
                    Some(Arc::new(invalid_counter.clone())),
                )),
            ],
        )),
        Arc::new(MemorySeries::new(
            metric("schema_decrease"),
            vec![
                StorageSample::Histogram(HPoint::new(30_000, Some(Arc::new(invalid.clone())))),
                StorageSample::Histogram(HPoint::new(60_000, Some(Arc::new(valid.clone())))),
            ],
        )),
    ]));
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();

    for expr in [
        "invalid_higher_schema + valid_lower_schema",
        "valid_lower_schema + invalid_higher_schema",
        "invalid_higher_schema - valid_lower_schema",
        "valid_lower_schema - invalid_higher_schema",
        "rate(counter_schema_increase[2m])",
        "increase(counter_schema_increase[2m])",
        "delta(schema_increase[2m])",
        "idelta(schema_increase[2m])",
        "delta(schema_decrease[2m])",
        "idelta(schema_decrease[2m])",
    ] {
        let result = eval_instant(&engine, storage.clone(), expr, 60_000);
        assert!(
            result.error.is_some()
                && result
                    .error
                    .as_deref()
                    .unwrap()
                    .contains("histogram has a span whose offset is negative"),
            "{expr}: {:?}",
            result.error
        );
    }
}
