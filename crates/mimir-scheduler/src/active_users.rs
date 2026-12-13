//! Active-user tracking and periodic inactive-user cleanup.
//!
//! Ported from github.com/grafana/mimir/pkg/util/active_user.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::RwLock;

use mimir_common::services::{
    basic_service, ManagedBasicService, Service, ServiceContext, ServiceError, State,
};

pub const DEFAULT_CLEANUP_INTERVAL: Duration = Duration::from_secs(3 * 60);
pub const DEFAULT_INACTIVE_TIMEOUT: Duration = Duration::from_secs(15 * 60);

#[derive(Default)]
struct ActiveUsers {
    timestamps: RwLock<HashMap<String, Arc<std::sync::atomic::AtomicI64>>>,
}

impl ActiveUsers {
    fn update_user_timestamp(&self, user_id: &str, ts: i64) {
        if let Some(existing) = self.timestamps.read().get(user_id).cloned() {
            existing.store(ts, std::sync::atomic::Ordering::Release);
            return;
        }
        let mut timestamps = self.timestamps.write();
        if let Some(existing) = timestamps.get(user_id).cloned() {
            existing.store(ts, std::sync::atomic::Ordering::Release);
            return;
        }
        timestamps.insert(
            user_id.to_string(),
            Arc::new(std::sync::atomic::AtomicI64::new(ts)),
        );
    }

    fn purge_inactive_users(&self, deadline: i64) -> Vec<String> {
        let inactive: Vec<String> = self
            .timestamps
            .read()
            .iter()
            .filter(|&(_user, ts)| ts.load(std::sync::atomic::Ordering::Acquire) <= deadline)
            .map(|(user, _ts)| user.clone())
            .collect();
        let mut removed = Vec::new();
        for user_id in inactive {
            let mut timestamps = self.timestamps.write();
            let Some(ts) = timestamps.get(&user_id).cloned() else {
                continue;
            };
            if ts.load(std::sync::atomic::Ordering::Acquire) <= deadline {
                timestamps.remove(&user_id);
                removed.push(user_id);
            }
        }
        removed
    }
}

pub struct ActiveUsersCleanupService {
    active_users: ActiveUsers,
    cleanup_func: Arc<dyn Fn(String) + Send + Sync>,
    inactive_timeout: Duration,
    service: Arc<ManagedBasicService>,
}

impl ActiveUsersCleanupService {
    pub fn new_with_default_values(cleanup_func: Arc<dyn Fn(String) + Send + Sync>) -> Arc<Self> {
        Self::new(
            DEFAULT_CLEANUP_INTERVAL,
            DEFAULT_INACTIVE_TIMEOUT,
            cleanup_func,
        )
    }

    pub fn new(
        cleanup_interval: Duration,
        inactive_timeout: Duration,
        cleanup_func: Arc<dyn Fn(String) + Send + Sync>,
    ) -> Arc<Self> {
        let svc = Arc::new_cyclic(|weak: &std::sync::Weak<Self>| {
            let weak = weak.clone();
            let service = basic_service(
                None,
                Some(Box::new(move |ctx| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        let mut ticker = tokio::time::interval(cleanup_interval);
                        ticker.tick().await;
                        loop {
                            tokio::select! {
                                _ = ctx.canceled() => return Ok(()),
                                _ = ticker.tick() => {
                                    if let Some(this) = weak.upgrade() {
                                        this.iteration();
                                    }
                                }
                            }
                        }
                    })
                })),
                None,
            )
            .with_name("active users cleanup");
            Self {
                active_users: ActiveUsers::default(),
                cleanup_func,
                inactive_timeout,
                service,
            }
        });
        svc
    }

    pub fn update_user_timestamp(&self, user: &str, now: SystemTime) {
        let nanos = now
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(i64::MIN);
        self.active_users.update_user_timestamp(user, nanos);
    }

    fn iteration(&self) {
        let deadline = SystemTime::now()
            .checked_sub(self.inactive_timeout)
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(i64::MIN);
        for user in self.active_users.purge_inactive_users(deadline) {
            (self.cleanup_func)(user);
        }
    }
}

impl Service for ActiveUsersCleanupService {
    fn service_name(&self) -> String {
        self.service.service_name()
    }

    fn start_async(
        &self,
        parent_ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.start_async(parent_ctx)
    }

    fn await_running(&self) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running()
    }

    fn await_running_ctx(
        &self,
        ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running_ctx(ctx)
    }

    fn stop_async(&self) {
        self.service.stop_async();
    }

    fn await_terminated(&self) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated()
    }

    fn await_terminated_ctx(
        &self,
        ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated_ctx(ctx)
    }

    fn failure_case(&self) -> Option<ServiceError> {
        self.service.failure_case()
    }

    fn state(&self) -> State {
        self.service.state()
    }

    fn add_listener(
        &self,
        listener: Arc<dyn mimir_common::services::Listener>,
    ) -> mimir_common::services::ListenerHandle {
        self.service.add_listener(listener)
    }
}
