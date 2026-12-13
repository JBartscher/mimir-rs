//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/subqueryspinoff/.

pub mod metrics;
pub mod spinoff;

pub use spinoff::{map, MapOutcome, Options};
