//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/split_and_cache.go.

use std::sync::Arc;

use mimir_proto::client::streaming::{
    InflightMemoryConsumptionTracker, MemoryConsumptionSource, MemoryConsumptionTracker,
};

use crate::querymiddleware::{
    limits::Limits,
    roundtrip::{APIError, APIErrorType, Context, MiddlewareError},
};

const TRACKER_KEY: &str = "split-and-cache-memory-tracker";

pub fn split_memory_tracker(ctx: &Context) -> Option<Arc<MemoryConsumptionTracker>> {
    ctx.value::<Arc<MemoryConsumptionTracker>>(TRACKER_KEY)
        .map(|t| Arc::clone(t.as_ref()))
}

pub(super) struct SplitMemory<'a> {
    factory: &'a Arc<InflightMemoryConsumptionTracker>,
    tracker: Arc<MemoryConsumptionTracker>,
    charged: u64,
}

impl<'a> SplitMemory<'a> {
    pub(super) fn new(
        factory: &'a Arc<InflightMemoryConsumptionTracker>,
        limits: &dyn Limits,
        tenants: &[String],
        query: String,
    ) -> Self {
        let limit = tenants
            .iter()
            .try_fold(0u64, |sum, tenant| {
                let limit = limits.max_estimated_memory_consumption_per_query(tenant);
                (limit != 0).then(|| sum.wrapping_add(limit))
            })
            .unwrap_or(0);
        Self {
            factory,
            tracker: factory.new_memory_consumption_tracker(limit, query, None),
            charged: 0,
        }
    }

    pub(super) fn charge_cached(&mut self, bytes: u64) -> Result<(), MiddlewareError> {
        self.tracker
            .increase_memory_consumption_by_source(bytes, MemoryConsumptionSource::CachedResponses)
            .map_err(|err| APIError::new(APIErrorType::Exec, err.to_string()))?;
        self.charged += bytes;
        Ok(())
    }

    pub(super) fn child_context(&self, ctx: &Context, query: String) -> Context {
        ctx.clone().with_value(
            TRACKER_KEY,
            self.tracker
                .new_nested_memory_consumption_tracker(query, None),
        )
    }
}

impl Drop for SplitMemory<'_> {
    fn drop(&mut self) {
        self.tracker.decrease_memory_consumption_by_source(
            self.charged,
            MemoryConsumptionSource::CachedResponses,
        );
        self.factory.deregister(&self.tracker);
    }
}
