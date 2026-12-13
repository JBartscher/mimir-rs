//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/querydetails/.

pub mod details;

pub use details::{
    context_with_empty_details, details_lock, details_read, query_details_from_extension,
    QueryDetails, QueryDetailsContext, SharedQueryDetails,
};

/// Key of the request's `SharedQueryDetails` in the middleware context.
pub const QUERY_DETAILS_CONTEXT_KEY: &str = "querydetails.query_details";
