//! Latest-activity tracking per user with periodic cleanup.
//!
//! Ported from github.com/grafana/mimir/pkg/util/active_user.go

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::{Mutex, RwLock};

fn unix_nanos(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i64,
        Err(e) => -(e.duration().as_nanos() as i64),
    }
}

/// Tracks the latest activity timestamp per user.
#[derive(Debug, Default)]
pub struct ActiveUsers {
    timestamps: RwLock<HashMap<String, Arc<AtomicI64>>>,
}

impl ActiveUsers {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update_user_timestamp(&self, user_id: &str, ts: i64) {
        if let Some(existing) = self.timestamps.read().get(user_id) {
            existing.store(ts, Ordering::Relaxed);
            return;
        }
        let new_atomic = Arc::new(AtomicI64::new(ts));
        let mut w = self.timestamps.write();
        match w.get(user_id) {
            Some(existing) => existing.store(ts, Ordering::Relaxed),
            None => {
                w.insert(user_id.to_string(), new_atomic);
            }
        }
    }

    /// Removes and returns users whose timestamp is at or before deadline.
    pub fn purge_inactive_users(&self, deadline: i64) -> Vec<String> {
        let inactive: Vec<String> = {
            let r = self.timestamps.read();
            r.iter()
                .filter(|(_, ts)| ts.load(Ordering::Relaxed) <= deadline)
                .map(|(user, _)| user.clone())
                .collect()
        };
        if inactive.is_empty() {
            return Vec::new();
        }
        let mut removed = Vec::new();
        for user in inactive {
            let mut w = self.timestamps.write();
            if w.get(&user)
                .is_some_and(|ts| ts.load(Ordering::Relaxed) <= deadline)
            {
                w.remove(&user);
                removed.push(user);
            }
        }
        removed
    }
}

type CleanupFn = Box<dyn Fn(&str) + Send + Sync>;

/// ActiveUsers with an optional periodic cleanup function.
pub struct ActiveUsersCleanupService {
    active_users: Arc<ActiveUsers>,
    cleanup_fn: Mutex<Option<CleanupFn>>,
    inactive_timeout: Duration,
}

impl ActiveUsersCleanupService {
    pub fn new(inactive_timeout: Duration, cleanup_fn: Option<CleanupFn>) -> Self {
        Self {
            active_users: Arc::new(ActiveUsers::new()),
            cleanup_fn: Mutex::new(cleanup_fn),
            inactive_timeout,
        }
    }

    pub fn with_default_values(cleanup_fn: CleanupFn) -> Self {
        Self::new(Duration::from_secs(15 * 60), Some(cleanup_fn))
    }

    pub fn active_users(&self) -> &Arc<ActiveUsers> {
        &self.active_users
    }

    pub fn update_user_timestamp(&self, user: &str, now: SystemTime) {
        self.active_users
            .update_user_timestamp(user, unix_nanos(now));
    }

    pub fn iteration(&self, now: SystemTime) {
        let deadline = unix_nanos(now) - self.inactive_timeout.as_nanos() as i64;
        let inactive = self.active_users.purge_inactive_users(deadline);
        let guard = self.cleanup_fn.lock();
        if let Some(f) = guard.as_ref() {
            for user in inactive {
                f(&user);
            }
        }
    }
}
