//! Query-path helpers used by the ruler.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler.

pub mod context;
pub mod namespace_protection;
pub mod remote_querier;
pub mod remote_querier_decoder;
pub mod rule_concurrency;
pub mod rule_detail_headers;
pub mod rule_query_consistency;
pub mod ruler_sync_queue;
pub mod tenant_federation;

pub use context::{QueryContext, ReadConsistencyLevel, RuleDetail, RuleGroupOrigin};
pub use namespace_protection::{
    allow_protection_override, is_namespace_protected, protected_namespaces_header_from_set,
    protected_namespaces_header_from_string, NamespaceProtectionError, OVERRIDE_PROTECTION_HEADER,
    PROTECTED_NAMESPACES_HEADER,
};
pub use remote_querier::{QueryFrontendConfig, RemoteQuerier, FORMAT_JSON, FORMAT_PROTOBUF};
pub use remote_querier_decoder::{
    decoder_for_content_type, JsonDecoder, ProtobufDecoder, QueryDecoder,
};
pub use rule_concurrency::{
    split_group_into_batches, DynamicSemaphore, MultiTenantConcurrencyController,
    NoopMultiTenantConcurrencyController, NoopTenantConcurrencyController,
    RuleConcurrencyController, RuleGroupInfo, RuleNode, TenantConcurrencyController,
};
pub use rule_detail_headers::{
    set_rule_detail_header, with_rule_detail_middleware, RULE_DETAIL_HEADERS,
};
pub use rule_query_consistency::{
    force_strong_read_consistency_if_querying_alerts_for_state_metric,
    wrap_query_func_with_read_consistency,
};
pub use ruler_sync_queue::{RulerSyncQueue, RulerSyncQueueProcessor};
