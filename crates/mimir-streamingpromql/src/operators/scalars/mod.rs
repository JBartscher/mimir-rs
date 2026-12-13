//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/scalars.

pub mod instant_vector_to_scalar;
pub mod scalar_constant;
pub mod scalar_to_instant_vector;
pub mod unary_negation_scalar;

pub use instant_vector_to_scalar::InstantVectorToScalar;
pub use scalar_constant::ScalarConstant;
pub use scalar_to_instant_vector::ScalarToInstantVector;
pub use unary_negation_scalar::UnaryNegationOfScalar;
