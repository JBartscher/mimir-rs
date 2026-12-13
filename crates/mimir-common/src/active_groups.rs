//! Active metric-group tracking with per-user group limits.
//!
//! Ported from github.com/grafana/mimir/pkg/util/active_groups.go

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

#[derive(Debug)]
pub struct ActiveGroups {
    timestamps_per_user: RwLock<HashMap<String, HashMap<String, Arc<AtomicI64>>>>,
    max_groups_per_user: usize,
}

impl ActiveGroups {
    pub fn new(max_groups_per_user: usize) -> Self {
        Self {
            timestamps_per_user: RwLock::new(HashMap::new()),
            max_groups_per_user,
        }
    }

    /// Updates the group timestamp even if it is smaller than the existing value.
    pub fn update_group_timestamp_for_user(&self, user_id: &str, group: &str, now: SystemTime) {
        let ts = unix_nanos(now);
        if let Some(g) = self
            .timestamps_per_user
            .read()
            .get(user_id)
            .and_then(|m| m.get(group))
        {
            g.store(ts, Ordering::Relaxed);
            return;
        }
        let mut w = self.timestamps_per_user.write();
        let groups = w.entry(user_id.to_string()).or_default();
        match groups.get(group) {
            Some(g) => g.store(ts, Ordering::Relaxed),
            None => {
                groups.insert(group.to_string(), Arc::new(AtomicI64::new(ts)));
            }
        }
    }

    /// Removes groups with timestamp at or before deadline and returns them.
    pub fn purge_inactive_groups_for_user(&self, user_id: &str, deadline: i64) -> Vec<String> {
        let inactive: Vec<String> = match self.timestamps_per_user.read().get(user_id) {
            Some(groups) => groups
                .iter()
                .filter(|(_, ts)| ts.load(Ordering::Relaxed) <= deadline)
                .map(|(g, _)| g.clone())
                .collect(),
            None => return Vec::new(),
        };
        if inactive.is_empty() {
            return Vec::new();
        }
        let mut w = self.timestamps_per_user.write();
        let Some(groups) = w.get_mut(user_id) else {
            return Vec::new();
        };
        let mut removed = Vec::with_capacity(inactive.len());
        for g in inactive {
            if groups
                .get(&g)
                .is_some_and(|ts| ts.load(Ordering::Relaxed) <= deadline)
            {
                groups.remove(&g);
                removed.push(g);
            }
        }
        removed
    }

    pub fn purge_inactive_groups(&self, inactive_timeout: Duration, cleanup: impl Fn(&str, &str)) {
        let users: Vec<String> = self.timestamps_per_user.read().keys().cloned().collect();
        let deadline = unix_nanos(SystemTime::now()) - inactive_timeout.as_nanos() as i64;
        for user in users {
            for group in self.purge_inactive_groups_for_user(&user, deadline) {
                cleanup(&user, &group);
            }
        }
    }

    pub fn active_group_limit_exceeded(&self, user_id: &str, group: &str) -> bool {
        let r = self.timestamps_per_user.read();
        let groups = r.get(user_id);
        let contains = groups.is_some_and(|g| g.contains_key(group));
        !contains && groups.map_or(0, HashMap::len) >= self.max_groups_per_user
    }
}

type CleanupFn = Box<dyn Fn(&str, &str) + Send + Sync>;

/// ActiveGroups plus periodic cleanup and metric-group mapping.
pub struct ActiveGroupsCleanupService {
    active_groups: Arc<ActiveGroups>,
    cleanup_fns: Mutex<Vec<CleanupFn>>,
    inactive_timeout: Duration,
}

impl ActiveGroupsCleanupService {
    pub fn new(inactive_timeout: Duration, max_groups_per_user: usize) -> Self {
        Self {
            active_groups: Arc::new(ActiveGroups::new(max_groups_per_user)),
            cleanup_fns: Mutex::new(Vec::new()),
            inactive_timeout,
        }
    }

    pub fn active_groups(&self) -> &Arc<ActiveGroups> {
        &self.active_groups
    }

    pub fn register(&self, f: CleanupFn) {
        self.cleanup_fns.lock().push(f);
    }

    pub fn update_active_group_timestamp(
        &self,
        user: &str,
        group: &str,
        now: SystemTime,
    ) -> String {
        if group.is_empty() {
            return group.to_string();
        }
        let group = if self.active_groups.active_group_limit_exceeded(user, group) {
            "other".to_string()
        } else {
            group.to_string()
        };
        self.active_groups
            .update_group_timestamp_for_user(user, &group, now);
        group
    }

    pub fn iteration(&self) {
        let fns = self.cleanup_fns.lock();
        self.active_groups
            .purge_inactive_groups(self.inactive_timeout, |user, group| {
                for f in fns.iter() {
                    f(user, group);
                }
            });
    }
}
