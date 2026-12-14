//! Test-visible tracing hooks for tenant-federation span creation.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/tenantfederation/merge_queryable.go
//! (spanlogger.New usage).

use std::cell::{Cell, RefCell};

use super::{MultiTenantResolver, TenantContext, TenantResolver};

pub const TENANT_IDS_TAG_NAME: &str = "tenant_ids";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TenantSpanRecord {
    pub name: String,
    pub tenant_ids: Vec<String>,
}

thread_local! {
    static CAPTURING: Cell<bool> = const { Cell::new(false) };
    static SPANS: RefCell<Vec<TenantSpanRecord>> = const { RefCell::new(Vec::new()) };
}

/// Enables span capture for the current thread and clears previously captured spans.
pub struct TenantSpanCapture;

impl TenantSpanCapture {
    pub fn start() -> Self {
        SPANS.with(|spans| spans.borrow_mut().clear());
        CAPTURING.with(|capturing| capturing.set(true));
        Self
    }
}

impl Drop for TenantSpanCapture {
    fn drop(&mut self) {
        CAPTURING.with(|capturing| capturing.set(false));
    }
}

/// True while a [`TenantSpanCapture`] is active on the current thread. Capture is thread-local,
/// so callers must stay on this thread to be observed.
pub fn is_capturing() -> bool {
    CAPTURING.with(Cell::get)
}

/// Records a span with the same tenant_ids attribute as spanlogger.New.
pub fn record_tenant_span(name: &str, ctx: &TenantContext) {
    if !CAPTURING.with(Cell::get) {
        return;
    }
    let tenant_ids = MultiTenantResolver::new()
        .tenant_ids(ctx)
        .unwrap_or_default();
    SPANS.with(|spans| {
        spans.borrow_mut().push(TenantSpanRecord {
            name: name.to_string(),
            tenant_ids,
        });
    });
}

pub fn take_recorded_spans() -> Vec<TenantSpanRecord> {
    SPANS.with(|spans| std::mem::take(&mut *spans.borrow_mut()))
}
