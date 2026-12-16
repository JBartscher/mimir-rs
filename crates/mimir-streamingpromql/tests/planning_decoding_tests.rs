#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning_test.go.

use std::sync::Once;

use mimir_proto::streamingpromqlpb::core::NumberLiteralDetails;
use mimir_proto::streamingpromqlpb::planning as planpb;
use mimir_streamingpromql::expression::build_plan;
use mimir_streamingpromql::planning::core::{register_core_nodes, AggregateExpression};
use mimir_streamingpromql::planning::{
    decode_nodes, default_query_plan_encoding_options, NodeType,
};
use mimir_streamingpromql::types::QueryTimeRange;
use prost::Message;

fn init() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let _ = register_core_nodes();
    });
}

// Upstream: pkg/streamingpromql/planning_test.go::TestToEncodedPlan_SpecificNodesRequested
#[test]
fn test_to_encoded_plan_specific_nodes_requested() {
    let plan = build_plan(
        "topk(5, foo)",
        QueryTimeRange::new_instant(1_000),
        300_000,
        false,
        Vec::new(),
    )
    .unwrap();
    let aggregate = plan
        .root
        .as_deref()
        .unwrap()
        .as_any()
        .downcast_ref::<AggregateExpression>()
        .unwrap();
    let param = aggregate.param.as_deref().unwrap();
    let inner = aggregate.inner.as_deref().unwrap();

    let (encoded, indices) = plan
        .to_encoded_plan(default_query_plan_encoding_options(), &[param, inner])
        .unwrap();
    assert_eq!(2, indices.len());
    assert_eq!(2, encoded.nodes.len());
    assert_eq!(
        NodeType::NumberLiteral as i32,
        encoded.nodes[indices[0] as usize].node_type
    );
    assert_eq!(
        NodeType::VectorSelector as i32,
        encoded.nodes[indices[1] as usize].node_type
    );
}

// Upstream: pkg/streamingpromql/planning_test.go::TestToEncodedPlan_SameNodeProvidedMultipleTimes
#[test]
fn test_to_encoded_plan_same_node_provided_multiple_times() {
    let plan = build_plan(
        "sum(foo)",
        QueryTimeRange::new_instant(1_000),
        300_000,
        false,
        Vec::new(),
    )
    .unwrap();
    let root = plan.root.as_deref().unwrap();
    let (encoded, indices) = plan
        .to_encoded_plan(default_query_plan_encoding_options(), &[root, root])
        .unwrap();
    assert_eq!(vec![1, 1], indices);
    assert_eq!(2, encoded.nodes.len());
    assert_eq!(NodeType::VectorSelector as i32, encoded.nodes[0].node_type);
    assert_eq!(
        NodeType::AggregateExpression as i32,
        encoded.nodes[1].node_type
    );
}

fn encoded_number_plan(root_node: i64, node_type: i32) -> planpb::EncodedQueryPlan {
    planpb::EncodedQueryPlan {
        original_expression: "foo".to_string(),
        root_node,
        nodes: vec![planpb::EncodedNode {
            node_type,
            details: NumberLiteralDetails {
                value: 5.0,
                expression_position: Default::default(),
            }
            .encode_to_vec(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

// Upstream: pkg/streamingpromql/planning_test.go::TestDecodingInvalidPlan
#[test]
fn test_decoding_invalid_plan() {
    init();
    let unknown = encoded_number_plan(0, 12345);
    assert_eq!(
        "unknown node type: 12345",
        decode_nodes(&unknown, &[0]).err().unwrap()
    );

    let out_of_range = encoded_number_plan(1, NodeType::NumberLiteral as i32);
    assert_eq!(
        "node index 1 out of range with 1 nodes in plan",
        decode_nodes(&out_of_range, &[1]).err().unwrap()
    );

    let negative = encoded_number_plan(-1, NodeType::NumberLiteral as i32);
    assert_eq!(
        "node index -1 out of range with 1 nodes in plan",
        decode_nodes(&negative, &[-1]).err().unwrap()
    );
}
