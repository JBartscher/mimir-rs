#![allow(clippy::unwrap_used)]
use std::collections::BTreeSet;

use mimirtool::minisdk::board::{TemplateVariable, Templating};

fn templating(query: &str) -> Templating {
    Templating {
        list: vec![TemplateVariable {
            name: "variable".to_string(),
            variable_type: "query".to_string(),
            datasource: None,
            query: serde_json::Value::String(query.to_string()),
            definition: serde_json::Value::Null,
        }],
    }
}

fn metrics_from(query: &str) -> (BTreeSet<String>, Vec<String>) {
    let mut metrics = BTreeSet::new();
    let parser = mimirtool::util::create_promql_parser(false);
    let errors = mimirtool::analyze::grafana::metrics_from_templating(
        &templating(query),
        &mut metrics,
        &parser,
    );
    (metrics, errors)
}

// Upstream: pkg/mimirtool/analyze/grafana_test.go::TestMetricsFromTemplating
#[test]
#[allow(non_snake_case)]
fn TestMetricsFromTemplating() {
    let cases = [
        (
            "multiline query_result",
            "query_result(
  quantile_over_time(0.95, foo{lbl=\"$var\"}[$__range])
)",
            vec!["foo"],
        ),
        (
            "query is a metric containing query_result",
            "foo_bar_query_result_total{}",
            vec!["foo_bar_query_result_total"],
        ),
        (
            "query is a metric containing label_values",
            "foo_bar_label_values_total{}",
            vec!["foo_bar_label_values_total"],
        ),
        (
            "label_values query with invalid metric name in __name__",
            "label_values({__name__=~\"$prefix\\\\_?last_updated_time_seconds\", job=~\"$job\", instance=~\"$instance\"}, entity)",
            vec![],
        ),
        (
            "label_values query with metric name in __name__ label",
            "label_values({__name__=~\"metric\", job=~\"$job\", instance=~\"$instance\"}, entity)",
            vec!["metric"],
        ),
        (
            "label_values query with multiline metric",
            "label_values(
metric,
label
)",
            vec!["metric"],
        ),
        (
            "label_values query with no metric selector single line",
            "label_values(entity)",
            vec![],
        ),
        (
            "label_values query with no metric selector multiline",
            "label_values(
entity
)",
            vec![],
        ),
        (
            "query contains a subquery with the $__interval variable",
            "increase(varnish_main_threads_failed{job=~\"$job\",instance=~\"$instance\"}[$__interval:])",
            vec!["varnish_main_threads_failed"],
        ),
        (
            "query uses offset with $__interval variable",
            "increase(tomcat_session_processingtime_total{job=~\"$job\", instance=~\"$instance\", host=~\"$host\", context=~\"$context\"}[$__interval:] offset -$__interval)",
            vec!["tomcat_session_processingtime_total"],
        ),
        (
            "query uses $latency_metrics variable",
            "request_duration_second{} and on() (vector($latency_metrics) == -1)",
            vec!["request_duration_second"],
        ),
        (
            "query contains range with other variables",
            "myapp_metric_foo[$__from:$__to]",
            vec!["myapp_metric_foo"],
        ),
    ];
    for (name, query, expected) in cases {
        let (metrics, errors) = metrics_from(query);
        assert!(errors.is_empty(), "{name}: {errors:?}");
        let expected = expected
            .into_iter()
            .map(str::to_string)
            .collect::<BTreeSet<_>>();
        assert_eq!(metrics, expected, "{name}");
    }
}
