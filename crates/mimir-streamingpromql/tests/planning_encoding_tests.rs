#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning_test.go.

use std::sync::Once;

use mimir_proto::streamingpromqlpb::planning as planpb;
use mimir_streamingpromql::expression::build_plan;
use mimir_streamingpromql::planning::core::register_core_nodes;
use mimir_streamingpromql::planning::{
    decode_nodes, decode_parameters, default_query_plan_encoding_options,
};
use mimir_streamingpromql::types::QueryTimeRange;

fn init() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let _ = register_core_nodes();
    });
}

fn round_trip(expr: &str, time_range: QueryTimeRange) {
    init();
    let plan = build_plan(expr, time_range, 180_000, false, Vec::new()).unwrap();
    let expected = plan.root.as_deref().unwrap();
    let expected_type = expected.type_name();
    let expected_description = expected.describe();
    let expected_id = expected.get_node_id();
    let expected_children = expected.child_count();

    let (encoded, indices) = plan
        .to_encoded_plan(default_query_plan_encoding_options(), &[])
        .unwrap();
    assert_eq!(1, indices.len(), "{expr}");
    assert_eq!(encoded.root_node, indices[0], "{expr}");

    let decoded = decode_nodes(&encoded, &[encoded.root_node]).unwrap();
    assert_eq!(1, decoded.len(), "{expr}");
    let actual = decoded[0].as_ref();
    assert_eq!(expected_type, actual.type_name(), "{expr}");
    assert_eq!(expected_description, actual.describe(), "{expr}");
    assert_eq!(expected_id, actual.get_node_id(), "{expr}");
    assert_eq!(expected_children, actual.child_count(), "{expr}");
}

// Upstream: pkg/streamingpromql/planning_test.go::TestPlanCreationEncodingAndDecoding
#[test]
fn test_plan_creation_encoding_and_decoding() {
    let instant = QueryTimeRange::new_instant(1_000);
    let range = QueryTimeRange::new_range(3_000, 5_000, 1_000);
    let empty_range = QueryTimeRange::new_range(5_000, 3_000, 1_000);
    for (expr, time_range) in [
        (
            "some_metric{env=\"prod\", cluster!=\"cluster-2\", name=~\"foo.*\"}",
            instant,
        ),
        ("some_metric{env=\"prod\"}", range),
        ("some_metric @ 0", instant),
        ("some_metric @ 0", range),
        ("some_metric @ start()", range),
        ("some_metric @ end()", range),
        ("some_metric[5m]", instant),
        ("some_metric[5m:1m]", instant),
        ("rate(some_metric[5m])", range),
        ("sum(some_metric)", instant),
        ("some_metric + other_metric", instant),
        ("some_metric + other_metric", empty_range),
        ("1", instant),
        ("\"foo\"", instant),
    ] {
        round_trip(expr, time_range);
    }

    for expr in [
        "-some_metric",
        "sum(rate(some_metric[5m]))",
        "label_replace(some_metric, \"dst\", \"$1\", \"src\", \"(.+)\")",
    ] {
        round_trip(expr, instant);
    }
}

// Upstream: pkg/streamingpromql/planning_test.go::TestPlanEncoding_CacheDisabledPropagatesToQuerier
#[test]
fn test_plan_encoding_cache_disabled_propagates_to_querier() {
    use prost::Message;

    let mut plan = build_plan(
        "some_metric",
        QueryTimeRange::new_instant(1_000),
        300_000,
        false,
        Vec::new(),
    )
    .unwrap();
    plan.parameters.as_mut().unwrap().cache_disabled = true;

    let (encoded, _) = plan
        .to_encoded_plan(default_query_plan_encoding_options(), &[])
        .unwrap();
    assert!(encoded.cache_disabled);

    let bytes = encoded.encode_to_vec();
    let decoded = planpb::EncodedQueryPlan::decode(bytes.as_slice()).unwrap();
    assert!(decoded.cache_disabled);
    assert!(decode_parameters(&decoded).cache_disabled);
}
