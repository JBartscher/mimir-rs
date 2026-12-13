//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination.

pub mod duplication_buffer;
pub mod instant_vector_operator;
pub mod node;
pub mod operators;
pub mod optimization_pass;
pub mod plan_pass;
pub mod planning_nodes;
pub mod range_vector_operator;
pub mod scalar_operator;
pub mod series_data_ring_buffer;

pub use instant_vector_operator::{
    InstantVectorDuplicationBuffer, InstantVectorDuplicationConsumer,
};
pub use range_vector_operator::{
    BufferedRangeVectorStepData, RangeVectorDuplicationBuffer, RangeVectorDuplicationConsumer,
};
pub use scalar_operator::{ScalarDuplicationBuffer, ScalarDuplicationConsumer};
pub use series_data_ring_buffer::SeriesDataRingBuffer;
