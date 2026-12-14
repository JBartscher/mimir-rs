//! TLS-aware connector for the scheduler's internal gRPC client.
//!
//! The implementation lives in `mimir_common::grpc_connector` so every internal gRPC client
//! enforces the same resolved TLS policy.

pub use mimir_common::grpc_connector::{
    connector_for, AsyncReadWrite, BoxedStream, GrpcConnector,
};
