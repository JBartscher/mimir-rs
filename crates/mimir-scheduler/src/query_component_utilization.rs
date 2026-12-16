//! Query-component utilization tracking.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/query_component_utilization.go

use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock};

use hashbrown::Equivalent;
use parking_lot::RwLock;

use crate::scheduler_request::SchedulerRequest;
use crate::summary::{Summary, SummaryVec};

pub type QueryComponent = String;

pub const INGESTER: &str = "ingester";
pub const STORE_GATEWAY: &str = "store-gateway";

/// Upstream Go name for INGESTER, kept for compatibility.
#[allow(non_upper_case_globals)]
pub const Ingester: &str = INGESTER;
/// Upstream Go name for STORE_GATEWAY, kept for compatibility.
#[allow(non_upper_case_globals)]
pub const StoreGateway: &str = STORE_GATEWAY;

pub const INGESTER_QUEUE_DIMENSION: &str = "ingester";
pub const STORE_GATEWAY_QUEUE_DIMENSION: &str = "store-gateway";
pub const INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION: &str = "ingester-and-store-gateway";

#[allow(non_upper_case_globals)]
pub const ingesterQueueDimension: &str = INGESTER_QUEUE_DIMENSION;
#[allow(non_upper_case_globals)]
pub const storeGatewayQueueDimension: &str = STORE_GATEWAY_QUEUE_DIMENSION;
#[allow(non_upper_case_globals)]
pub const ingesterAndStoreGatewayQueueDimension: &str = INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION;

/// Interprets the frontend annotation for the expected query component.
pub fn query_component_flags(query_component_name: &str) -> (bool, bool) {
    let mut is_ingester = true;
    let mut is_store_gateway = true;
    match query_component_name {
        INGESTER_QUEUE_DIMENSION => is_store_gateway = false,
        STORE_GATEWAY_QUEUE_DIMENSION => is_ingester = false,
        _ => {}
    }
    (is_ingester, is_store_gateway)
}

const INGESTER_BIT: u8 = 1;
const STORE_GATEWAY_BIT: u8 = 2;

fn component_bits(expected_query_component: &str) -> u8 {
    let (is_ingester, is_store_gateway) = query_component_flags(expected_query_component);
    (u8::from(is_ingester) * INGESTER_BIT) | (u8::from(is_store_gateway) * STORE_GATEWAY_BIT)
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct InflightKey(pub(crate) Arc<str>, pub(crate) u64);

impl Hash for InflightKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
        self.1.hash(state);
    }
}

pub(crate) struct KeyRef<'a>(pub(crate) &'a str, pub(crate) u64);

impl Hash for KeyRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
        self.1.hash(state);
    }
}

impl Equivalent<InflightKey> for KeyRef<'_> {
    fn equivalent(&self, key: &InflightKey) -> bool {
        self.1 == key.1 && self.0 == &*key.0
    }
}

#[derive(Default)]
struct InflightState {
    inflight_requests: hashbrown::HashMap<InflightKey, u8>,
    ingester_inflight_requests: i64,
    store_gateway_inflight_requests: i64,
    querier_inflight_requests_total: i64,
}

pub struct QueryComponentUtilization {
    inflight_requests: RwLock<InflightState>,
    querier_inflight_requests_metric: Arc<SummaryVec>,
    cached_metrics: OnceLock<(Summary, Summary)>,
}

impl QueryComponentUtilization {
    pub fn new(querier_inflight_requests_metric: Arc<SummaryVec>) -> Result<Self, String> {
        Ok(Self {
            inflight_requests: RwLock::new(InflightState::default()),
            querier_inflight_requests_metric,
            cached_metrics: OnceLock::new(),
        })
    }

    pub fn mark_request_sent(&self, req: Option<&SchedulerRequest>) {
        let Some(req) = req else {
            return;
        };
        let frontend_addr: Arc<str> = Arc::from(req.frontend_addr.as_str());
        self.mark_request_sent_fast(
            &frontend_addr,
            req.query_id,
            req.expected_query_component_str(),
        );
    }

    pub fn mark_request_completed(&self, req: Option<&SchedulerRequest>) {
        let Some(req) = req else {
            return;
        };
        self.mark_request_completed_fast(&req.frontend_addr, req.query_id);
    }

    pub(crate) fn mark_request_sent_fast(
        &self,
        frontend_addr: &Arc<str>,
        query_id: u64,
        expected_component: &str,
    ) {
        let bits = component_bits(expected_component);
        let mut state = self.inflight_requests.write();
        state
            .inflight_requests
            .insert(InflightKey(Arc::clone(frontend_addr), query_id), bits);
        Self::update_for_bits(&mut state, bits, 1);
    }

    pub(crate) fn mark_request_completed_fast(&self, frontend_addr: &str, query_id: u64) {
        let mut state = self.inflight_requests.write();
        if let Some(bits) = state
            .inflight_requests
            .remove(&KeyRef(frontend_addr, query_id))
        {
            Self::update_for_bits(&mut state, bits, -1);
        }
    }

    fn update_for_bits(state: &mut InflightState, bits: u8, increment: i64) {
        if bits & INGESTER_BIT != 0 {
            state.ingester_inflight_requests += increment;
        }
        if bits & STORE_GATEWAY_BIT != 0 {
            state.store_gateway_inflight_requests += increment;
        }
        state.querier_inflight_requests_total += increment;
    }

    pub fn observe_inflight_requests(&self) {
        let state = self.inflight_requests.read();
        let (ingester, store_gateway) = self.cached_metrics.get_or_init(|| {
            (
                self.querier_inflight_requests_metric
                    .with_label_values(&[INGESTER]),
                self.querier_inflight_requests_metric
                    .with_label_values(&[STORE_GATEWAY]),
            )
        });
        ingester.observe(state.ingester_inflight_requests as f64);
        store_gateway.observe(state.store_gateway_inflight_requests as f64);
    }

    pub fn get_for_component(&self, component: QueryComponent) -> i64 {
        let state = self.inflight_requests.read();
        match component.as_str() {
            INGESTER => state.ingester_inflight_requests,
            STORE_GATEWAY => state.store_gateway_inflight_requests,
            _ => 0,
        }
    }

    pub fn total(&self) -> i64 {
        self.inflight_requests
            .read()
            .querier_inflight_requests_total
    }
}

pub fn new_query_component_utilization(
    querier_inflight_requests_metric: Arc<SummaryVec>,
) -> Result<QueryComponentUtilization, String> {
    QueryComponentUtilization::new(querier_inflight_requests_metric)
}

/// Upstream Go name, kept for compatibility.
#[allow(non_snake_case)]
pub fn NewQueryComponentUtilization(
    querier_inflight_requests_metric: Arc<SummaryVec>,
) -> Result<QueryComponentUtilization, String> {
    new_query_component_utilization(querier_inflight_requests_metric)
}

#[allow(non_snake_case)]
pub fn QueryComponentUtilization_MarkRequestSent(
    qcu: &QueryComponentUtilization,
    req: Option<&SchedulerRequest>,
) {
    qcu.mark_request_sent(req);
}
