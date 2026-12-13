//! Query scheduler: queues query requests from frontends and dispatches them to queriers.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/scheduler/scheduler.go
//! - github.com/grafana/mimir/pkg/scheduler/scheduler_queue.go
//! - github.com/grafana/mimir/pkg/scheduler/scheduler_request.go
//! - github.com/grafana/mimir/pkg/scheduler/query_component_utilization.go
//! - github.com/grafana/mimir/pkg/scheduler/schedulerdiscovery/*.go

pub mod active_users;
pub mod grpc;
pub mod grpc_client;
pub mod http;
pub mod metrics;
pub mod query_component_utilization;
pub mod scheduler;
pub mod scheduler_helpers;
pub mod scheduler_queue;
pub mod scheduler_request;
pub mod schedulerdiscovery;
pub use mimir_common::summary;

pub use grpc::{frontend_server, querier_server};
pub use query_component_utilization::{
    query_component_flags, Ingester, QueryComponent, QueryComponentUtilization, StoreGateway,
    INGESTER, STORE_GATEWAY,
};
pub use scheduler::{Config, Scheduler, SchedulerError};
pub use scheduler_queue::{new_scheduler_queue, Limits, SchedulerQueue};
pub use scheduler_request::{
    new_request_key, request_log_fields, NewSchedulerRequestKey, RequestContext, RequestKey,
    SchedulerRequest,
};
