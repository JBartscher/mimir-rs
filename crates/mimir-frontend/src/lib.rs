//! Query frontend: request routing, query middleware, caching and sharding.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/.

pub mod config;
pub mod inflight;
pub mod labelaccess;
pub mod querymiddleware;
pub mod transport;
pub mod v2;

pub use config::*;
pub use querymiddleware::*;

/// Re-exported cache crate so query-frontend wiring does not need its own dependency.
pub use mimir_cache;
