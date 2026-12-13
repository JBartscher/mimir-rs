//! gRPC wire-byte accounting.
//!
//! Ported from github.com/grafana/mimir/pkg/util/grpcstats/bytes_tracker.go

use prometheus::Counter;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcStats {
    Begin,
    End,
    InHeader { wire_length: usize },
    InPayload { wire_length: usize },
    InTrailer { wire_length: usize },
    OutHeader,
    OutPayload { wire_length: usize },
    OutTrailer { wire_length: usize },
    Other,
}

/// Adds payload wire lengths to the byte counter.
#[derive(Clone)]
pub struct DataTransferStatsHandler {
    bytes_transferred: Counter,
}

impl DataTransferStatsHandler {
    pub fn new(bytes_transferred: Counter) -> Self {
        Self { bytes_transferred }
    }

    pub fn handle_rpc(&self, stats: RpcStats) {
        let wire_length = match stats {
            RpcStats::InHeader { wire_length }
            | RpcStats::InPayload { wire_length }
            | RpcStats::InTrailer { wire_length }
            | RpcStats::OutPayload { wire_length } => wire_length,
            _ => 0,
        };
        self.bytes_transferred.inc_by(wire_length as f64);
    }
}
