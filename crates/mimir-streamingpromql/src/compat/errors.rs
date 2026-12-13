//! Ported from github.com/grafana/mimir/pkg/streamingpromql/compat/errors.go.

use std::fmt;

pub const NOT_SUPPORTED_BY_STREAMING_ENGINE: &str = "not supported by streaming engine";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotSupportedError {
    pub reason: String,
}

impl NotSupportedError {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

impl fmt::Display for NotSupportedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{NOT_SUPPORTED_BY_STREAMING_ENGINE}: {}", self.reason)
    }
}

impl std::error::Error for NotSupportedError {}
