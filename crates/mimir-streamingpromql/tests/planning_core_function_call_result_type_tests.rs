#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/core/function_call.go:
//! `FunctionCall.ResultType` reads the return type registered with the function's operator, so
//! the sharding functions the query-frontend plans resolve like any other function.

use mimir_proto::streamingpromqlpb::core::FunctionCallDetails;
use mimir_proto::streamingpromqlpb::functions::Function;
use mimir_streamingpromql::operators::functions::registered_functions;
use mimir_streamingpromql::planning::core::FunctionCall;
use mimir_streamingpromql::planning::Node;
use mimir_streamingpromql::ValueType;

fn call(function: i32) -> FunctionCall {
    FunctionCall {
        node_id: 0,
        details: FunctionCallDetails {
            function,
            ..Default::default()
        },
        args: Vec::new(),
    }
}

#[test]
fn sharding_functions_return_instant_vectors() {
    for function in [Function::FUNCTION_SHARDING_CONCAT, Function::FUNCTION_SHARDING_AVG] {
        assert_eq!(
            ValueType::Vector,
            call(function as i32).result_type().unwrap(),
            "{function:?}"
        );
    }
}

#[test]
fn registered_functions_keep_their_promql_return_type() {
    for (function, metadata) in registered_functions() {
        let expected = mimir_promql::FUNCTIONS
            .get(metadata.name.as_str())
            .map(|f| f.return_type)
            .unwrap_or(metadata.return_type);
        assert_eq!(
            expected,
            call(*function as i32).result_type().unwrap(),
            "{}",
            metadata.name
        );
    }
}

#[test]
fn unregistered_functions_are_not_supported() {
    assert_eq!(
        "not supported by streaming engine: 'unknown' function",
        call(9999).result_type().unwrap_err()
    );
}
