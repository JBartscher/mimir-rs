//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions.

pub mod absent;
pub mod absent_over_time;
pub mod common;
pub mod extended_histogram_rate;
pub mod function_over_instant_vector;
pub mod function_over_range_vector;
pub mod histogram_function;
pub mod histogram_group;
pub mod info;
pub mod info_combine;
pub mod info_group;
pub mod label;
pub mod math;
pub mod min_of_max_of;
pub mod native_histograms;
pub mod quantile;
pub mod range_vectors;
pub mod rate_increase;
pub mod registry;
pub mod sort;
pub mod sort_by_label;
pub mod sort_in_range_query_warning;
pub mod times;
pub mod timestamp;

pub use common::{
    drop_histograms, float_transformation_drop_histograms_func, float_transformation_func,
    passthrough_data, FunctionOverInstantVectorDefinition, FunctionOverRangeVectorDefinition,
    InstantVectorSeriesFunction, RangeVectorStepFunction, RangeVectorStepResult,
    SeriesMetadataFunction, SeriesMetadataFunctionDefinition,
};
pub use function_over_instant_vector::FunctionOverInstantVector;
pub use function_over_range_vector::FunctionOverRangeVector;
pub use registry::{
    function_from_promql_name, register_function, registered_functions, FactoryContext, Function,
    FunctionMetadata, FunctionOperator, FunctionOperatorFactory,
};
