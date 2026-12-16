#![allow(clippy::unwrap_used)]
//! Ports of upstream planning plan tests.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/plan_test.go

use std::sync::Arc;
use std::time::Duration;

use mimir_promql::{PositionRange, ValueType};
use mimir_proto::streamingpromqlpb::core::NumberLiteralDetails;
use mimir_streamingpromql::planning::core::NumberLiteral;
use mimir_streamingpromql::planning::Node;
use mimir_streamingpromql::planning::{
    self, QueriedTimeRange, QueryParameters, QueryPlan, QueryPlanVersion,
};

struct TestNode {
    node_id: i64,
    children: Vec<Box<dyn planning::Node>>,
    description: String,
    minimum_version: QueryPlanVersion,
    identity: Arc<usize>,
}

impl TestNode {
    fn new(
        description: &str,
        children: Vec<Box<dyn planning::Node>>,
        minimum_version: u64,
    ) -> Self {
        Self {
            node_id: 0,
            children,
            description: description.to_string(),
            minimum_version: QueryPlanVersion(minimum_version),
            identity: Arc::new(0),
        }
    }
}

impl planning::Node for TestNode {
    fn node_type(&self) -> planning::NodeType {
        planning::NodeType::Test
    }

    fn graph_id(&self) -> usize {
        Arc::as_ptr(&self.identity) as usize
    }

    fn child(&self, idx: usize) -> Option<&dyn planning::Node> {
        self.children.get(idx).map(|c| c.as_ref())
    }

    fn child_count(&self) -> usize {
        self.children.len()
    }

    fn set_children(&mut self, children: Vec<Box<dyn planning::Node>>) -> Result<(), String> {
        self.children = children;
        Ok(())
    }

    fn replace_child(&mut self, idx: usize, child: Box<dyn planning::Node>) -> Result<(), String> {
        let slot = self
            .children
            .get_mut(idx)
            .ok_or_else(|| format!("child index {idx} out of range"))?;
        *slot = child;
        Ok(())
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn planning::Node) -> bool {
        other.as_any().is::<Self>()
    }

    fn merge_hints(&mut self, _other: &dyn planning::Node) -> Result<(), String> {
        Ok(())
    }

    fn describe(&self) -> String {
        self.description.clone()
    }

    fn children_labels(&self) -> Vec<String> {
        match self.children.len() {
            0 => Vec::new(),
            1 => vec![String::new()],
            n => (1..=n).map(|i| format!("child {i}")).collect(),
        }
    }

    fn children_time_range(
        &self,
        time_range: mimir_streamingpromql::types::QueryTimeRange,
    ) -> mimir_streamingpromql::types::QueryTimeRange {
        time_range
    }

    fn result_type(&self) -> Result<ValueType, String> {
        Ok(ValueType::Vector)
    }

    fn queried_time_range(
        &self,
        _query_time_range: mimir_streamingpromql::types::QueryTimeRange,
        _lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        Ok(QueriedTimeRange::no_data())
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Ok(PositionRange::default())
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: mimir_streamingpromql::types::QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(self.minimum_version)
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
        Ok(Vec::new())
    }

    fn decode_proto_details(&mut self, _details: &[u8]) -> Result<(), String> {
        Ok(())
    }

    fn clone_box(&self) -> Box<dyn planning::Node> {
        Box::new(Self {
            node_id: self.node_id,
            children: self.children.iter().map(|c| c.clone_box()).collect(),
            description: self.description.clone(),
            minimum_version: self.minimum_version,
            identity: Arc::clone(&self.identity),
        })
    }
}

fn number_literal(value: f64) -> Box<dyn planning::Node> {
    Box::new(NumberLiteral {
        node_id: 0,
        details: NumberLiteralDetails {
            value,
            expression_position: Default::default(),
        },
    })
}

// Upstream: pkg/streamingpromql/planning/plan_test.go::TestQueryPlan_String
#[test]
fn upstream_planning_test_query_plan_string() {
    let shared_node1 = TestNode::new("first shared node", vec![], 0).clone_box();
    let shared_node2 = TestNode::new(
        "second shared node",
        vec![shared_node1.clone_box(), shared_node1.clone_box()],
        0,
    )
    .clone_box();
    let plan = QueryPlan {
        root: Some(Box::new(TestNode::new(
            "node with many children",
            vec![
                shared_node2.clone_box(),
                Box::new(TestNode::new("node with no children", vec![], 0)),
                Box::new(TestNode::new(
                    "node with a child",
                    vec![Box::new(TestNode::new("", vec![], 0))],
                    0,
                )),
                shared_node2.clone_box(),
            ],
            0,
        ))),
        parameters: None,
        version: QueryPlanVersion(0),
    };

    let expected = "\
- testNode: node with many children
\t- child 1: ref#2 testNode: second shared node
\t\t- child 1: ref#1 testNode: first shared node
\t\t- child 2: ref#1 testNode ...
\t- child 2: testNode: node with no children
\t- child 3: testNode: node with a child
\t\t- testNode
\t- child 4: ref#2 testNode ...";
    assert_eq!(expected, plan.to_string());
}

// Upstream: pkg/streamingpromql/planning/plan_test.go::TestQueryPlanVersion
#[test]
fn upstream_planning_test_query_plan_version() {
    let v0 = QueryPlanVersion(0);
    let v1 = QueryPlanVersion(1);
    let v2 = QueryPlanVersion(2);
    let time_range = mimir_streamingpromql::types::QueryTimeRange::new_instant(1_000);

    let mut no_root = QueryPlan::default();
    assert_eq!(
        "query plan version can not be determined without a root node",
        no_root.determine_plan_version().unwrap_err()
    );
    assert_eq!(v0, no_root.version);

    let mut single = QueryPlan {
        root: Some(Box::new(TestNode::new("", vec![], v1.0))),
        parameters: Some(QueryParameters {
            time_range,
            ..Default::default()
        }),
        version: v0,
    };
    single.determine_plan_version().unwrap();
    assert_eq!(v1, single.version);

    let mut nested = QueryPlan {
        root: Some(Box::new(TestNode::new(
            "",
            vec![Box::new(TestNode::new(
                "",
                vec![Box::new(TestNode::new("", vec![], v2.0))],
                v1.0,
            ))],
            v0.0,
        ))),
        parameters: Some(QueryParameters {
            time_range,
            ..Default::default()
        }),
        version: v0,
    };
    nested.determine_plan_version().unwrap();
    assert_eq!(v2, nested.version);
    let _ = number_literal(1.0);
}

// Upstream: pkg/streamingpromql/planning/plan_test.go::TestQueriedTimeRange_Union
#[test]
fn upstream_planning_test_queried_time_range_union() {
    let cases = [
        (QueriedTimeRange::no_data(), QueriedTimeRange::no_data()),
        (
            QueriedTimeRange::no_data(),
            QueriedTimeRange::new(1_000, 3_000),
        ),
        (
            QueriedTimeRange::new(1_000, 3_000),
            QueriedTimeRange::new(1_000, 3_000),
        ),
        (
            QueriedTimeRange::new(1_000, 3_000),
            QueriedTimeRange::new(4_000, 5_000),
        ),
        (
            QueriedTimeRange::new(1_000, 3_000),
            QueriedTimeRange::new(3_000, 5_000),
        ),
        (
            QueriedTimeRange::new(1_000, 3_000),
            QueriedTimeRange::new(2_000, 2_500),
        ),
        (
            QueriedTimeRange::new(1_000, 3_000),
            QueriedTimeRange::new(2_000, 5_000),
        ),
    ];
    let expected = [
        QueriedTimeRange::no_data(),
        QueriedTimeRange::new(1_000, 3_000),
        QueriedTimeRange::new(1_000, 3_000),
        QueriedTimeRange::new(1_000, 5_000),
        QueriedTimeRange::new(1_000, 5_000),
        QueriedTimeRange::new(1_000, 3_000),
        QueriedTimeRange::new(1_000, 5_000),
    ];
    for ((first, second), expected) in cases.into_iter().zip(expected) {
        assert_eq!(expected, first.union(second));
        assert_eq!(expected, second.union(first));
    }
}
