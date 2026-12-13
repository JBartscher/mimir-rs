//! Query-component utilization tracking.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/query_component_utilization.go

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;

use crate::scheduler_request::{RequestKey, SchedulerRequest};
use crate::summary::SummaryVec;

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
pub const ingesterAndStoreGatewayQueueDimension: &str =
    INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION;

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

#[derive(Default)]
struct InflightState {
    inflight_requests: HashMap<RequestKey, SchedulerRequest>,
    ingester_inflight_requests: i64,
    store_gateway_inflight_requests: i64,
    querier_inflight_requests_total: i64,
}

pub struct QueryComponentUtilization {
    inflight_requests: RwLock<InflightState>,
    querier_inflight_requests_metric: Arc<SummaryVec>,
}

impl QueryComponentUtilization {
    pub fn new(querier_inflight_requests_metric: Arc<SummaryVec>) -> Result<Self, String> {
        Ok(Self {
            inflight_requests: RwLock::new(InflightState::default()),
            querier_inflight_requests_metric,
        })
    }

    pub fn mark_request_sent(&self, req: Option<&SchedulerRequest>) {
        let Some(req) = req else {
            return;
        };
        let mut state = self.inflight_requests.write();
        state.inflight_requests.insert(req.key(), req.clone());
        Self::update_for_component_name(&mut state, &req.expected_query_component_name(), 1);
    }

    pub fn mark_request_completed(&self, req: Option<&SchedulerRequest>) {
        let Some(req) = req else {
            return;
        };
        let mut state = self.inflight_requests.write();
        let key = req.key();
        if let Some(tracked) = state.inflight_requests.get(&key).cloned() {
            Self::update_for_component_name(
                &mut state,
                &tracked.expected_query_component_name(),
                -1,
            );
        }
        state.inflight_requests.remove(&key);
    }

    fn update_for_component_name(
        state: &mut InflightState,
        expected_query_component: &str,
        increment: i64,
    ) {
        let (is_ingester, is_store_gateway) = query_component_flags(expected_query_component);
        if is_ingester {
            state.ingester_inflight_requests += increment;
        }
        if is_store_gateway {
            state.store_gateway_inflight_requests += increment;
        }
        state.querier_inflight_requests_total += increment;
    }

    pub fn observe_inflight_requests(&self) {
        let state = self.inflight_requests.read();
        self.querier_inflight_requests_metric
            .with_label_values(&[INGESTER])
            .observe(state.ingester_inflight_requests as f64);
        self.querier_inflight_requests_metric
            .with_label_values(&[STORE_GATEWAY])
            .observe(state.store_gateway_inflight_requests as f64);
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
