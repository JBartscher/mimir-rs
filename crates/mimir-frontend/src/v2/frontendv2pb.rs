//! Ported from github.com/grafana/mimir/pkg/frontend/v2/frontendv2pb/writer.go.

use mimir_common::propagation::Context;
use mimir_proto::frontendv2pb::QueryResultStreamRequest;

/// Writes query result messages to a querier-facing stream.
pub trait QueryResultStream: Send + Sync {
    fn write(
        &self,
        ctx: &Context,
        request: &QueryResultStreamRequest,
    ) -> Result<(), QueryResultStreamError>;

    fn context(&self) -> Context;

    fn send_and_close(&self) -> Result<(), QueryResultStreamError>;
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum QueryResultStreamError {
    #[error("stream closed")]
    Closed,
    #[error("transport error: {0}")]
    Transport(String),
}

impl QueryResultStreamError {
    pub fn transport(message: impl Into<String>) -> Self {
        Self::Transport(message.into())
    }
}
