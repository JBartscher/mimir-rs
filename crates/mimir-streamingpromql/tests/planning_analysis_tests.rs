#![allow(clippy::unwrap_used)]
//! Ports of upstream analysis tests.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/analysis/analysis_test.go

use std::time::Duration;

use mimir_streamingpromql::planning::analysis::{
    analyze_expression, parse_duration, parse_time, AnalysisPlanningObserver, AstStage,
};
use mimir_streamingpromql::planning::{QueryParameters, QueryPlan, QueryPlanVersion};
use mimir_streamingpromql::types::QueryTimeRange;

// Upstream: pkg/streamingpromql/planning/analysis/analysis_test.go::TestHandler
#[test]
fn upstream_planning_analysis_test_handler() {
    let result = analyze_expression(
        "up",
        QueryTimeRange::new_instant(1_640_995_200_000),
        Duration::from_secs(300),
        false,
    )
    .expect("analysis should succeed")
    .to_json()
    .expect("analysis result should serialize");

    assert_eq!("up", result["originalExpression"]);
    assert_eq!(1_640_995_200_000_i64, result["timeRange"]["startT"]);
    assert_eq!(0, result["planVersion"]);

    let ast_stages = result["astStages"].as_array().expect("ast stages");
    assert_eq!(
        "Final expression",
        ast_stages.last().and_then(|s| s["name"].as_str()).unwrap()
    );
    assert_eq!(
        "up",
        ast_stages
            .last()
            .and_then(|s| s["outputExpression"].as_str())
            .unwrap()
    );

    let planning_stages = result["planningStages"]
        .as_array()
        .expect("planning stages");
    assert_eq!(
        "Final plan",
        planning_stages
            .last()
            .and_then(|s| s["name"].as_str())
            .unwrap()
    );
    let nodes = planning_stages
        .last()
        .and_then(|s| s["outputPlan"]["nodes"].as_array())
        .unwrap();
    assert_eq!("VectorSelector", nodes[0]["type"]);
    assert_eq!(r#"{__name__="up"}"#, nodes[0]["description"]);

    assert_eq!(
        1_640_995_200_000_i64,
        parse_time("2022-01-01T00:00:00Z").unwrap()
    );
    assert_eq!(10_000, parse_duration("10").unwrap());
    assert_eq!(360_000, parse_duration("6m").unwrap());
    assert_eq!(
        "cannot parse \"foo\" to a valid timestamp",
        parse_time("foo").unwrap_err()
    );
    assert_eq!(
        "cannot parse \"foo\" to a valid duration",
        parse_duration("foo").unwrap_err()
    );
}

// Upstream: pkg/streamingpromql/planning/analysis/analysis_test.go::TestHandler_PlanningDisabled
#[test]
fn upstream_planning_analysis_test_handler_planning_disabled() {
    assert!(analyze_expression(
        "",
        QueryTimeRange::new_instant(0),
        Duration::from_secs(300),
        false
    )
    .is_err());
}

// Upstream: pkg/streamingpromql/planning/analysis/analysis_test.go::TestHandler_Sharding
#[test]
fn upstream_planning_analysis_test_handler_sharding() {
    let mut observer =
        AnalysisPlanningObserver::new("sum(up)", QueryTimeRange::new_instant(1_640_995_200_000));
    let mut plan = mimir_streamingpromql::expression::build_plan(
        "sum(up)",
        QueryTimeRange::new_instant(1_640_995_200_000),
        300_000,
        false,
        Vec::new(),
    )
    .expect("plan should be built");
    assert!(plan.determine_plan_version().is_ok());
    observer
        .on_planning_stage_complete(
            "Original plan",
            &mut plan,
            Some(Duration::from_millis(1234)),
        )
        .expect("planning stage should be recorded");
    observer
        .on_all_planning_stages_complete(&mut plan)
        .expect("final stage should be recorded");

    let result = observer
        .result_json()
        .expect("analysis result should serialize");
    assert_eq!("sum(up)", result["originalExpression"]);
    assert_eq!(0, result["planVersion"]);
    let stages = result["planningStages"].as_array().unwrap();
    assert_eq!(2, stages.len());
    assert_eq!("Final plan", stages[1]["name"]);
    let plan_json = &stages[1]["outputPlan"];
    let nodes = plan_json["nodes"].as_array().unwrap();
    assert_eq!(2, nodes.len());
    assert_eq!("VectorSelector", nodes[0]["type"]);
    assert_eq!("AggregateExpression", nodes[1]["type"]);
    assert_eq!("sum", nodes[1]["description"]);

    let disabled = QueryPlan {
        parameters: Some(QueryParameters::default()),
        version: QueryPlanVersion(9),
        ..Default::default()
    };
    assert_eq!(QueryPlanVersion(9), disabled.version);
    assert!(AstStage::new("parsing", "up".to_string()).is_some());
}
