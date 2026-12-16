#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning_test.go.

use std::time::Duration;

use mimir_promql::{PositionRange, ValueType};
use mimir_proto::streamingpromqlpb::core::NumberLiteralDetails;
use mimir_streamingpromql::planning::{
    decode_nodes, decode_parameters, default_query_plan_encoding_options, register_node_factory,
    set_maximum_supported_query_plan_version_for_testing, Node, NodeType, QueriedTimeRange,
    QueryParameters, QueryPlan, QueryPlanVersion,
};
use mimir_streamingpromql::types::QueryTimeRange;
use prost::Message;

struct VersioningTestNode {
    node_id: i64,
    minimum_version: u64,
}

impl Node for VersioningTestNode {
    fn node_type(&self) -> NodeType {
        NodeType::Test
    }
    fn child(&self, _idx: usize) -> Option<&dyn Node> {
        None
    }
    fn child_count(&self) -> usize {
        0
    }
    fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String> {
        if children.is_empty() {
            Ok(())
        } else {
            Err("unsupported".into())
        }
    }
    fn replace_child(&mut self, _idx: usize, _child: Box<dyn Node>) -> Result<(), String> {
        Err("unsupported".into())
    }
    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other.as_any().downcast_ref::<Self>().is_some()
            && other
                .minimum_required_plan_version(QueryTimeRange::new_instant(0))
                .unwrap()
                == QueryPlanVersion(self.minimum_version)
    }
    fn merge_hints(&mut self, _other: &dyn Node) -> Result<(), String> {
        Ok(())
    }
    fn describe(&self) -> String {
        String::new()
    }
    fn children_labels(&self) -> Vec<String> {
        Vec::new()
    }
    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
        time_range
    }
    fn result_type(&self) -> Result<ValueType, String> {
        Ok(ValueType::Scalar)
    }
    fn queried_time_range(
        &self,
        _query_time_range: QueryTimeRange,
        _lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        Ok(QueriedTimeRange::no_data())
    }
    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(PositionRange::default())
    }
    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(QueryPlanVersion(self.minimum_version))
    }
    fn get_node_id(&self) -> i64 {
        self.node_id
    }
    fn set_node_id(&mut self, id: i64) {
        self.node_id = id;
    }
    fn type_name(&self) -> &'static str {
        "testNode"
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        Ok(NumberLiteralDetails {
            value: self.minimum_version as f64,
            expression_position: Default::default(),
        }
        .encode_to_vec())
    }
    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.minimum_version = NumberLiteralDetails::decode(details)
            .map_err(|e| e.to_string())?
            .value as u64;
        Ok(())
    }
    fn clone_box(&self) -> Box<dyn Node> {
        Box::new(Self {
            node_id: self.node_id,
            minimum_version: self.minimum_version,
        })
    }
}

// Upstream: pkg/streamingpromql/planning_test.go::TestPlanVersioning
#[test]
fn test_plan_versioning() {
    let _ = register_node_factory(|| {
        Box::new(VersioningTestNode {
            node_id: 0,
            minimum_version: 9000,
        })
    });
    let previous = set_maximum_supported_query_plan_version_for_testing(9001);

    let mut plan = QueryPlan {
        root: Some(Box::new(VersioningTestNode {
            node_id: 0,
            minimum_version: 9000,
        })),
        parameters: Some(QueryParameters {
            time_range: QueryTimeRange::new_instant(1_000),
            original_expression: "123".into(),
            ..Default::default()
        }),
        version: QueryPlanVersion(0),
    };
    plan.determine_plan_version().unwrap();
    assert_eq!(QueryPlanVersion(9000), plan.version);

    let (encoded, _) = plan
        .to_encoded_plan(default_query_plan_encoding_options(), &[])
        .unwrap();
    assert_eq!(9000, encoded.version);

    let decoded = decode_nodes(&encoded, &[encoded.root_node]).unwrap();
    assert_eq!(1, decoded.len());
    assert!(decoded[0].equivalent_to_ignoring_hints_and_children(plan.root.as_deref().unwrap()));

    let parameters = decode_parameters(&encoded);
    assert_eq!(plan.parameters.as_ref().unwrap(), &parameters);

    set_maximum_supported_query_plan_version_for_testing(previous);
}
