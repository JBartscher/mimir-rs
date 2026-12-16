#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/evaluator_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_streamingpromql::evaluator::{EvaluationObserver, Evaluator, NodeEvaluationRequest};
use mimir_streamingpromql::materialize::{
    materialize_node, MaterializeContext, MaterializedOperator,
};
use mimir_streamingpromql::planning::Node;
use mimir_streamingpromql::types::{
    Error, InstantVectorSeriesData, RangeVectorStepData, ScalarData, SeriesMetadata,
};

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

#[derive(Default)]
struct RecordingObserver {
    events: Vec<String>,
}

impl EvaluationObserver for RecordingObserver {
    fn series_metadata_evaluated(
        &mut self,
        _node: &dyn Node,
        series: Vec<SeriesMetadata>,
    ) -> Result<(), Error> {
        let rendered = series
            .iter()
            .map(|series| format!("{{{:?} {}}}", series.labels, series.drop_name))
            .collect::<Vec<_>>()
            .join(" ");
        self.events
            .push(format!("SeriesMetadataEvaluated: [{rendered}]"));
        Ok(())
    }

    fn instant_vector_series_data_evaluated(
        &mut self,
        _node: &dyn Node,
        series_index: usize,
        _series_count: usize,
        data: InstantVectorSeriesData,
    ) -> Result<(), Error> {
        self.events.push(format!(
            "InstantVectorSeriesDataEvaluated: series: {series_index}, floats: {:?}, histograms: {:?}",
            data.floats, data.histograms
        ));
        Ok(())
    }

    fn range_vector_step_samples_evaluated(
        &mut self,
        _node: &dyn Node,
        series_index: usize,
        _step_index: usize,
        step: &RangeVectorStepData,
    ) -> Result<(), Error> {
        let floats = step
            .floats
            .as_ref()
            .map(|points| points.copy_points_untracked().unwrap())
            .unwrap_or_default();
        let histograms = step
            .histograms
            .as_ref()
            .map(|points| points.copy_points_untracked().unwrap())
            .unwrap_or_default();
        self.events.push(format!(
            "RangeVectorStepSamplesEvaluated: series: {series_index}, floats: {floats:?}, histograms: {histograms:?}"
        ));
        Ok(())
    }

    fn scalar_evaluated(&mut self, _node: &dyn Node, data: ScalarData) -> Result<(), Error> {
        self.events
            .push(format!("ScalarEvaluated: {:?}", data.samples));
        Ok(())
    }

    fn string_evaluated(&mut self, _node: &dyn Node, value: &str) -> Result<(), Error> {
        self.events.push(format!("StringEvaluated: {value}"));
        Ok(())
    }

    fn evaluation_completed(&mut self, summary: &mut EvaluationSummary) -> Result<(), Error> {
        self.events.push(format!(
            "EvaluationCompleted: {} nodes",
            summary.completed_nodes.len()
        ));
        Ok(())
    }
}

fn query_params(time_range: QueryTimeRange) -> QueryParameters {
    QueryParameters {
        original_expression: String::new(),
        time_range,
        enable_delayed_name_removal: false,
        lookback_delta: Duration::from_millis(5 * MINUTE as u64),
        explain: Vec::new(),
        cache_disabled: false,
    }
}

fn label_matcher(name: &str, value: &str) -> mimir_proto::streamingpromqlpb::core::LabelMatcher {
    mimir_proto::streamingpromqlpb::core::LabelMatcher {
        r#type: 0,
        name: name.to_string(),
        value: value.to_string(),
    }
}

// Upstream: pkg/streamingpromql/evaluator_test.go::TestEvaluator
#[test]
fn test_evaluator() {
    let data = r#"
load 10s
  some_metric{group="group-1", idx="0"} 1+1x20
  some_metric{group="group-1", idx="1"} 1+2x20
  some_metric{group="group-1", idx="2"} 1+3x20
  some_metric{group="group-1", idx="3"} 1+4x20
  some_metric{group="group-2", idx="0"} 2+1x20
  some_metric{group="group-2", idx="1"} 3+2x20
"#;
    let storage = Arc::new(load(data).unwrap());
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let time_range = QueryTimeRange::new_range(0, 120_000, 60_000);

    let scalar_node = mimir_streamingpromql::planning::core::NumberLiteral {
        node_id: 0,
        details: Default::default(),
    };
    let scalar_operator = mimir_streamingpromql::operators::scalars::ScalarConstant::new(
        12.0,
        time_range,
        Arc::clone(&tracker),
        Default::default(),
    );
    let scalar_request = NodeEvaluationRequest::new(
        Box::new(scalar_node),
        time_range,
        MaterializedOperator::Scalar(Box::new(scalar_operator)),
        Arc::clone(&tracker),
    );

    let string_node = mimir_streamingpromql::planning::core::StringLiteral {
        node_id: 0,
        details: Default::default(),
    };
    let string_operator = StringLiteral::new(
        "foo".to_string(),
        time_range,
        Arc::clone(&tracker),
        Default::default(),
    );
    let string_request = NodeEvaluationRequest::new(
        Box::new(string_node),
        time_range,
        MaterializedOperator::String(Box::new(string_operator)),
        Arc::clone(&tracker),
    );

    let mut vector_node = mimir_streamingpromql::planning::core::VectorSelector {
        node_id: 0,
        details: Default::default(),
    };
    vector_node.details.matchers = vec![
        label_matcher("__name__", "some_metric"),
        label_matcher("group", "group-1"),
    ];
    let vector_request = NodeEvaluationRequest::new(
        Box::new(vector_node.clone()),
        time_range,
        materialize_node(
            &vector_node,
            time_range,
            &MaterializeContext::new(
                storage.clone(),
                query_params(time_range),
                Arc::clone(&tracker),
                false,
            ),
        )
        .unwrap(),
        Arc::clone(&tracker),
    );

    let mut matrix_node = mimir_streamingpromql::planning::core::MatrixSelector {
        node_id: 0,
        details: Default::default(),
    };
    matrix_node.details.matchers = vec![
        label_matcher("__name__", "some_metric"),
        label_matcher("group", "group-2"),
    ];
    matrix_node.details.range = mimir_proto::well_known::GoDuration(30_000_000_000);
    let matrix_request = NodeEvaluationRequest::new(
        Box::new(matrix_node.clone()),
        time_range,
        materialize_node(
            &matrix_node,
            time_range,
            &MaterializeContext::new(
                storage,
                query_params(time_range),
                Arc::clone(&tracker),
                false,
            ),
        )
        .unwrap(),
        Arc::clone(&tracker),
    );

    let mut evaluator = Evaluator::new(
        vec![
            scalar_request,
            string_request,
            vector_request,
            matrix_request,
        ],
        "this expression is not used",
    )
    .unwrap();
    let mut observer = RecordingObserver::default();
    evaluator.evaluate(&mut observer).unwrap();

    assert!(observer.events[0].starts_with("ScalarEvaluated: "));
    assert_eq!(observer.events[1], "StringEvaluated: foo");
    assert!(observer
        .events
        .iter()
        .any(|event| event.starts_with("SeriesMetadataEvaluated: ")));
    assert_eq!(
        observer
            .events
            .iter()
            .filter(|event| event.starts_with("InstantVectorSeriesDataEvaluated:"))
            .count(),
        4
    );
    assert_eq!(
        observer
            .events
            .iter()
            .filter(|event| event.starts_with("RangeVectorStepSamplesEvaluated:"))
            .count(),
        6
    );
    assert_eq!(
        observer.events.last().unwrap(),
        "EvaluationCompleted: 4 nodes"
    );
}
