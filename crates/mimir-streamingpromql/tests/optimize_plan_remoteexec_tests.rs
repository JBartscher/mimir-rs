#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec/{instant_vector_operator,range_vector_operator,scalar_operator,operators}_test.go,
//! plus node encoding checks for node.go / node.proto.

use std::sync::Arc;

use mimir_proto::statspb::{SafeStats, Stats};
use mimir_streamingpromql::optimize::plan::remoteexec::{
    finished_reading, GroupEvaluator, InstantVectorRemoteExec, InstantVectorRemoteExecutionResponse,
    RangeVectorRemoteExec, RangeVectorRemoteExecutionResponse, RemoteExecutionConsumer,
    RemoteExecutionGroup, RemoteExecutionResponse, ScalarRemoteExec,
    ScalarRemoteExecutionResponse,
};
use mimir_streamingpromql::planning::core::{NumberLiteral, VectorSelector};
use mimir_streamingpromql::planning::{
    decode_nodes, default_query_plan_encoding_options, Node, NodeType, QueryParameters, QueryPlan,
    QUERY_PLAN_V3, QUERY_PLAN_VERSION_ZERO,
};
use mimir_streamingpromql::types::{
    Annotations, Error, InstantVectorSeriesData, Operator, OperatorEvaluationStats, PrepareParams,
    QueryTimeRange, RangeVectorStepData, ScalarData, SeriesMetadata,
};
use mimir_streamingpromql::MemoryConsumptionTracker;
use parking_lot::Mutex;

#[derive(Default)]
struct ResponseState {
    closed: bool,
    finished_reading_called: bool,
}

struct MockResponse {
    state: Arc<Mutex<ResponseState>>,
    stats: Stats,
}

impl RemoteExecutionResponse for MockResponse {
    fn start(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<Stats, Error> {
        self.state.lock().finished_reading_called = true;
        Ok(self.stats.clone())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Err(Error::Message("not supported".into()))
    }

    fn close(&mut self) {
        self.state.lock().closed = true;
    }
}

impl ScalarRemoteExecutionResponse for MockResponse {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        Err(Error::Message("not supported".into()))
    }
}

impl InstantVectorRemoteExecutionResponse for MockResponse {
    fn get_series_metadata(&mut self) -> Result<Vec<SeriesMetadata>, Error> {
        Err(Error::Message("not supported".into()))
    }

    fn get_next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        Err(Error::Message("not supported".into()))
    }
}

impl RangeVectorRemoteExecutionResponse for MockResponse {
    fn get_series_metadata(&mut self) -> Result<Vec<SeriesMetadata>, Error> {
        Err(Error::Message("not supported".into()))
    }

    fn advance_to_next_series(&mut self) -> Result<(), Error> {
        Err(Error::Message("not supported".into()))
    }

    fn get_next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        Err(Error::Message("not supported".into()))
    }
}

struct MockEvaluator {
    state: Arc<Mutex<ResponseState>>,
}

impl MockEvaluator {
    fn response(&self) -> MockResponse {
        MockResponse {
            state: Arc::clone(&self.state),
            stats: Stats::default(),
        }
    }
}

impl GroupEvaluator for MockEvaluator {
    fn create_scalar_execution(
        &self,
        _node: Box<dyn Node>,
        _time_range: QueryTimeRange,
    ) -> Result<Box<dyn ScalarRemoteExecutionResponse>, Error> {
        Ok(Box::new(self.response()))
    }

    fn create_instant_vector_execution(
        &self,
        _node: Box<dyn Node>,
        _time_range: QueryTimeRange,
    ) -> Result<Box<dyn InstantVectorRemoteExecutionResponse>, Error> {
        Ok(Box::new(self.response()))
    }

    fn create_range_vector_execution(
        &self,
        _node: Box<dyn Node>,
        _time_range: QueryTimeRange,
    ) -> Result<Box<dyn RangeVectorRemoteExecutionResponse>, Error> {
        Ok(Box::new(self.response()))
    }

    fn local_stats(&self) -> Option<SafeStats> {
        None
    }
}

fn prepared(operator: &mut dyn Operator) {
    operator
        .prepare(
            &PrepareParams::default(),
            Arc::new(MemoryConsumptionTracker::unlimited()),
        )
        .unwrap();
}

fn mock_evaluator() -> (Arc<dyn GroupEvaluator>, Arc<Mutex<ResponseState>>) {
    let state = Arc::new(Mutex::new(ResponseState::default()));
    (
        Arc::new(MockEvaluator {
            state: Arc::clone(&state),
        }),
        state,
    )
}

fn dummy_node() -> Box<dyn Node> {
    Box::new(NumberLiteral::default())
}

fn assert_finished_reading_after_close(operator: &mut dyn Operator, state: &Mutex<ResponseState>) {
    operator.close();
    assert!(state.lock().closed, "the response should have been closed");
    operator.finished_reading().unwrap();
    assert!(
        !state.lock().finished_reading_called,
        "calling FinishedReading after Close should not try to read from the response stream"
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/remoteexec/instant_vector_operator_test.go::TestInstantVectorRemoteExec_FinishedReadingCalledAfterClosed
#[test]
fn test_instant_vector_remote_exec_finished_reading_called_after_closed() {
    let (evaluator, state) = mock_evaluator();
    let mut operator = InstantVectorRemoteExec::new(
        dummy_node(),
        QueryTimeRange::new_instant(0),
        evaluator,
        Default::default(),
    );
    prepared(&mut operator);
    assert_finished_reading_after_close(&mut operator, &state);
}

// Upstream: pkg/streamingpromql/optimize/plan/remoteexec/range_vector_operator_test.go::TestRangeVectorRemoteExec_FinishedReadingCalledAfterClosed
#[test]
fn test_range_vector_remote_exec_finished_reading_called_after_closed() {
    let (evaluator, state) = mock_evaluator();
    let mut operator = RangeVectorRemoteExec::new(
        dummy_node(),
        QueryTimeRange::new_instant(0),
        evaluator,
        Default::default(),
    );
    prepared(&mut operator);
    assert_finished_reading_after_close(&mut operator, &state);
}

// Upstream: pkg/streamingpromql/optimize/plan/remoteexec/scalar_operator_test.go::TestScalarRemoteExec_FinishedReadingCalledAfterClosed
#[test]
fn test_scalar_remote_exec_finished_reading_called_after_closed() {
    let (evaluator, state) = mock_evaluator();
    let mut operator = ScalarRemoteExec::new(
        dummy_node(),
        QueryTimeRange::new_instant(0),
        evaluator,
        Default::default(),
    );
    prepared(&mut operator);
    assert_finished_reading_after_close(&mut operator, &state);
}

// Upstream: pkg/streamingpromql/optimize/plan/remoteexec/operators_test.go::TestFinishedReading
#[test]
fn test_finished_reading() {
    let querier_stats = SafeStats::new();
    let mut resp = MockResponse {
        state: Arc::new(Mutex::new(ResponseState::default())),
        stats: Stats {
            samples_processed: 456,
            fetched_chunk_bytes: 9000,
            ..Stats::default()
        },
    };
    finished_reading(&mut resp, Some(querier_stats.clone())).unwrap();
    assert_eq!(
        querier_stats.load_samples_processed(),
        0,
        "should not directly update number of samples processed on querier stats as this will be captured by the frontend when the query is complete"
    );
    assert_eq!(querier_stats.load_fetched_chunk_bytes(), 9000);
}

#[test]
fn range_vector_remote_exec_stops_after_step_count() {
    struct Steps(usize);
    impl RemoteExecutionResponse for Steps {
        fn start(&mut self) -> Result<(), Error> {
            Ok(())
        }
        fn finished_reading(&mut self) -> Result<Stats, Error> {
            Ok(Stats::default())
        }
        fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
            Err(Error::Message("not supported".into()))
        }
        fn close(&mut self) {}
    }
    impl RangeVectorRemoteExecutionResponse for Steps {
        fn get_series_metadata(&mut self) -> Result<Vec<SeriesMetadata>, Error> {
            Ok(Vec::new())
        }
        fn advance_to_next_series(&mut self) -> Result<(), Error> {
            Ok(())
        }
        fn get_next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
            self.0 += 1;
            Ok(RangeVectorStepData {
                floats: None,
                histograms: None,
                mixed_in_extended_range: false,
                step_t: self.0 as i64,
                range_start: 0,
                range_end: 0,
                anchored: false,
                smoothed: false,
            })
        }
    }
    struct StepsEvaluator;
    impl GroupEvaluator for StepsEvaluator {
        fn create_scalar_execution(
            &self,
            _node: Box<dyn Node>,
            _time_range: QueryTimeRange,
        ) -> Result<Box<dyn ScalarRemoteExecutionResponse>, Error> {
            Err(Error::Message("unexpected".into()))
        }
        fn create_instant_vector_execution(
            &self,
            _node: Box<dyn Node>,
            _time_range: QueryTimeRange,
        ) -> Result<Box<dyn InstantVectorRemoteExecutionResponse>, Error> {
            Err(Error::Message("unexpected".into()))
        }
        fn create_range_vector_execution(
            &self,
            _node: Box<dyn Node>,
            _time_range: QueryTimeRange,
        ) -> Result<Box<dyn RangeVectorRemoteExecutionResponse>, Error> {
            Ok(Box::new(Steps(0)))
        }
        fn local_stats(&self) -> Option<SafeStats> {
            None
        }
    }
    use mimir_streamingpromql::types::RangeVectorOperator;
    let mut operator = RangeVectorRemoteExec::new(
        dummy_node(),
        QueryTimeRange::new_range(0, 20_000, 10_000),
        Arc::new(StepsEvaluator),
        Default::default(),
    );
    prepared(&mut operator);
    operator.after_prepare().unwrap();
    for _ in 0..2 {
        operator.next_series().unwrap();
        for _ in 0..3 {
            operator.next_step_samples().unwrap();
        }
        assert!(operator.next_step_samples().unwrap_err().is_eos());
    }
}

fn selector(name: &str) -> Box<dyn Node> {
    let mut selector = VectorSelector::default();
    selector.details.matchers = vec![mimir_proto::streamingpromqlpb::core::LabelMatcher {
        r#type: 0,
        name: "__name__".into(),
        value: name.into(),
    }];
    Box::new(selector)
}

#[test]
fn remote_execution_nodes_round_trip_through_encoded_plan() {
    let mut group = RemoteExecutionGroup::new(true);
    group.nodes.push(selector("foo"));
    let consumer = RemoteExecutionConsumer::new(0, group);
    let plan = QueryPlan {
        root: Some(Box::new(consumer)),
        parameters: Some(QueryParameters {
            original_expression: "foo".into(),
            time_range: QueryTimeRange::new_instant(1000),
            ..QueryParameters::default()
        }),
        version: QUERY_PLAN_VERSION_ZERO,
    };
    let (encoded, indices) = plan
        .to_encoded_plan(default_query_plan_encoding_options(), &[])
        .unwrap();
    assert_eq!(encoded.nodes.len(), 3);
    assert_eq!(
        encoded.nodes[1].node_type,
        NodeType::RemoteExecGroup.as_i32()
    );
    // gogo marshals bool field 1 = true as 0x08 0x01.
    assert_eq!(encoded.nodes[1].details, vec![0x08, 0x01]);
    assert_eq!(
        encoded.nodes[2].node_type,
        NodeType::RemoteExecConsumer.as_i32()
    );
    // A zero node index is omitted by proto3, like gogo.
    assert!(encoded.nodes[2].details.is_empty());

    let decoded = decode_nodes(&encoded, &indices).unwrap();
    let consumer = decoded[0]
        .as_any()
        .downcast_ref::<RemoteExecutionConsumer>()
        .unwrap();
    assert_eq!(consumer.node_index(), 0);
    let group = consumer.group().unwrap();
    assert!(group.eager_load());
    assert_eq!(group.nodes.len(), 1);
    assert_eq!(consumer.describe(), "node 0");
    assert_eq!(group.describe(), "eager load");
    assert_eq!(
        consumer.result_type().unwrap(),
        mimir_streamingpromql::ValueType::Vector
    );
}

#[test]
fn remote_execution_group_minimum_plan_version_depends_on_node_count() {
    let mut group = RemoteExecutionGroup::new(false);
    group.nodes.push(selector("foo"));
    assert_eq!(
        group
            .minimum_required_plan_version(QueryTimeRange::new_instant(0))
            .unwrap(),
        QUERY_PLAN_VERSION_ZERO
    );
    group.nodes.push(selector("bar"));
    assert_eq!(
        group
            .minimum_required_plan_version(QueryTimeRange::new_instant(0))
            .unwrap(),
        QUERY_PLAN_V3
    );
    assert_eq!(
        group.result_type().unwrap_err(),
        "cannot call ResultType on RemoteExecutionGroup node directly, call ResultType on consumer node instead"
    );
    let mut consumer = RemoteExecutionConsumer::new(5, group);
    assert_eq!(
        consumer.result_type().unwrap_err(),
        "remote execution group has 2 nodes, but attempted to get node at index 5"
    );
    assert_eq!(
        consumer.replace_child(0, selector("foo")).unwrap_err(),
        "node of type RemoteExecutionConsumer expects child Group to be of type *RemoteExecutionGroup, but got *core.VectorSelector"
    );
}
