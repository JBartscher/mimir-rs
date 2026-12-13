//! Store-gateway error types.
//!
//! Ported from github.com/grafana/mimir/pkg/storegateway/error.go.

use std::fmt;

use mimir_proto::cortexpb::ErrorCause;

/// Go: storeGatewayError.
pub trait StoreGatewayError: std::error::Error + Send + Sync {
    fn error_cause(&self) -> ErrorCause;
}

/// Go: staticError.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StaticError {
    pub cause: ErrorCause,
    pub msg: String,
}

impl StaticError {
    pub fn new(cause: ErrorCause, msg: impl Into<String>) -> Self {
        Self {
            cause,
            msg: msg.into(),
        }
    }
}

impl fmt::Display for StaticError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for StaticError {}

impl StoreGatewayError for StaticError {
    fn error_cause(&self) -> ErrorCause {
        self.cause
    }
}
