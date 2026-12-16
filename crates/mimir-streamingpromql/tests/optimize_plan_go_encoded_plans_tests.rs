//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/node.go
//! and optimize/plan/multiaggregation/node.go: decodes plans encoded by Mimir's Go planner
//! (testdata/ours/go_encoded_plans, see generate.go) and evaluates their Duplicate,
//! DuplicateFilter and MultiAggregation nodes: values against the same expressions planned in
//! Rust, annotations against Go's engine.

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use mimir_proto::streamingpromqlpb::planning::EncodedQueryPlan;
use mimir_streamingpromql::planning::{
    decode_nodes, decode_parameters, QueryContext, QueryPlanOptimizationPass, QueryPlanVersion,
};
use prost::Message;
use support::*;

struct GoEncodedPlan {
    expr: String,
    instant: bool,
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
    version: u64,
    plan_hex: String,
    description: String,
    warnings: Vec<String>,
    infos: Vec<String>,
}

fn strings(value: &serde_json::Value) -> Vec<String> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item.as_str().unwrap().to_string())
        .collect()
}

fn go_encoded_plans() -> (String, Vec<GoEncodedPlan>) {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/testdata/ours/go_encoded_plans/go_encoded_plans.json"
    );
    let fixture: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let plans = fixture["plans"]
        .as_array()
        .unwrap()
        .iter()
        .map(|plan| GoEncodedPlan {
            expr: plan["expr"].as_str().unwrap().to_string(),
            instant: plan["instant"].as_bool().unwrap(),
            start_ms: plan["start_ms"].as_i64().unwrap(),
            end_ms: plan["end_ms"].as_i64().unwrap(),
            step_ms: plan["step_ms"].as_i64().unwrap(),
            version: plan["version"].as_u64().unwrap(),
            plan_hex: plan["plan_hex"].as_str().unwrap().to_string(),
            description: plan["description"].as_str().unwrap().to_string(),
            warnings: strings(&plan["warnings"]),
            infos: strings(&plan["infos"]),
        })
        .collect();
    (fixture["data"].as_str().unwrap().to_string(), plans)
}

struct CountingStorage {
    inner: Arc<dyn Storage>,
    queriers: AtomicUsize,
}

impl Storage for CountingStorage {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn StorageQuerier>, Error> {
        self.queriers.fetch_add(1, Ordering::SeqCst);
        self.inner.querier(mint, maxt)
    }
}

fn decode_hex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

fn decode_plan(plan: &GoEncodedPlan) -> QueryPlan {
    let encoded = EncodedQueryPlan::decode(decode_hex(&plan.plan_hex).as_slice()).unwrap();
    let mut root = decode_nodes(&encoded, &[encoded.root_node]).unwrap_or_else(|err| {
        panic!(
            "{} (instant={}): could not decode plan: {err}",
            plan.expr, plan.instant
        )
    });
    QueryPlan {
        root: Some(root.remove(0)),
        parameters: Some(decode_parameters(&encoded)),
        version: QueryPlanVersion(encoded.version),
    }
}

struct ReplaceRootPass {
    root: Mutex<Option<Box<dyn Node>>>,
}

impl QueryPlanOptimizationPass for ReplaceRootPass {
    fn name(&self) -> &str {
        "Replace root with the plan encoded by Go"
    }

    fn apply(
        &self,
        _ctx: Option<&QueryContext>,
        mut plan: QueryPlan,
        _maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        plan.root = Some(
            self.root
                .lock()
                .unwrap()
                .take()
                .ok_or("Go-encoded root already used")?,
        );
        Ok(plan)
    }
}

fn run(engine: &Engine, storage: &Arc<dyn Storage>, plan: &GoEncodedPlan) -> QueryResult {
    let mut query = if plan.instant {
        engine.new_instant_query(Arc::clone(storage), &plan.expr, plan.start_ms)
    } else {
        engine.new_range_query(
            Arc::clone(storage),
            &plan.expr,
            plan.start_ms,
            plan.end_ms,
            plan.step_ms,
        )
    }
    .unwrap_or_else(|err| panic!("{} (instant={}): {err}", plan.expr, plan.instant));
    let result = query.exec();
    query.close();
    result
}

#[test]
fn go_encoded_plans_decode_and_print_like_go() {
    for plan in go_encoded_plans().1 {
        let decoded = decode_plan(&plan);
        assert_eq!(decoded.version.0, plan.version, "{}", plan.expr);
        assert_eq!(
            decoded.to_string(),
            plan.description,
            "{} (instant={})",
            plan.expr,
            plan.instant
        );
    }
}

#[test]
fn go_encoded_plans_reencode_shared_nodes_once() {
    for plan in go_encoded_plans().1 {
        let decoded = decode_plan(&plan);
        let encoded = EncodedQueryPlan::decode(decode_hex(&plan.plan_hex).as_slice()).unwrap();
        let (reencoded, _) = decoded
            .to_encoded_plan(
                mimir_streamingpromql::planning::default_query_plan_encoding_options(),
                &[],
            )
            .unwrap();
        assert_eq!(reencoded.nodes, encoded.nodes, "{}", plan.expr);
        assert_eq!(reencoded.root_node, encoded.root_node, "{}", plan.expr);
    }
}

#[test]
fn go_encoded_plans_evaluate_like_rust_plans() {
    let (data, plans) = go_encoded_plans();
    let storage = storage_from(&data);
    let baseline = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    for plan in plans {
        let encoded = EncodedQueryPlan::decode(decode_hex(&plan.plan_hex).as_slice()).unwrap();
        let selectors = encoded
            .nodes
            .iter()
            .filter(|node| {
                node.node_type == NodeType::VectorSelector.as_i32()
                    || node.node_type == NodeType::MatrixSelector.as_i32()
            })
            .count();
        let pass = Arc::new(ReplaceRootPass {
            root: Mutex::new(decode_plan(&plan).root),
        });
        let mut planner = QueryPlanner::new(EngineOptions::default());
        planner.register_query_plan_optimization_pass(pass.clone());
        let engine =
            Engine::new_with_planner(EngineOptions::default(), QueryLimits::default(), planner)
                .unwrap();
        let counting = Arc::new(CountingStorage {
            inner: Arc::clone(&storage),
            queriers: AtomicUsize::new(0),
        });
        let counting_storage: Arc<dyn Storage> = counting.clone();

        let expected = run(&baseline, &storage, &plan);
        let actual = run(&engine, &counting_storage, &plan);
        assert!(
            pass.root.lock().unwrap().is_none(),
            "{}: Go-encoded root was not used",
            plan.expr
        );
        assert!(
            actual.error.is_none(),
            "{} (instant={}): {:?}",
            plan.expr,
            plan.instant,
            actual.error
        );
        let context = format!("{} (instant={})", plan.expr, plan.instant);
        assert_eq!(
            format!("{:?}", expected.value),
            format!("{:?}", actual.value),
            "{context}"
        );
        let mut warnings = actual.warnings.clone();
        warnings.sort();
        let mut infos = actual.infos.clone();
        infos.sort();
        assert_eq!(warnings, plan.warnings, "{context}");
        assert_eq!(infos, plan.infos, "{context}");
        assert_eq!(
            counting.queriers.load(Ordering::SeqCst),
            selectors,
            "{} (instant={}): shared selectors must be queried once",
            plan.expr,
            plan.instant
        );
    }
}
