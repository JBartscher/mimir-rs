//! Querier worker: query-frontend / query-scheduler streaming workers.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/worker/.

pub mod config;
pub mod context;
pub mod processor;
pub mod scheduler_processor;
pub mod stream_writer;
pub mod util;
#[allow(clippy::module_inception)]
pub mod worker;

pub use config::{Config, QueryFrontendClientConfig};
pub use processor::{Processor, ProcessorManager, ProtobufRequestHandler, RequestHandler};
pub use stream_writer::{FrontendClient, GrpcStreamWriter};
