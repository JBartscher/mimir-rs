//! Per-group evaluation scheduling.
//!
//! Ported from github.com/prometheus/prometheus/rules/group.go (Group.run)
//! and rules/manager.go (Update, markStale). Every rule group runs in its own
//! task on its own interval, at consistently slotted timestamps
//! (EvalTimestamp), concurrently with every other group.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::{watch, Notify};
use tokio::task::{AbortHandle, JoinHandle};

use crate::engine::stale_nan;
use crate::manager::{current_unix_millis, DefaultMultiTenantManager};
use crate::notifier::AlertNotifier;
use crate::query::{RuleSample, RuleWrite, TenantRulePusher, TenantRuleQueryable};

struct ScheduledGroup {
    generation: u64,
    cancel: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

#[derive(Default)]
pub struct Scheduler {
    tasks: Mutex<HashMap<(String, String), ScheduledGroup>>,
    supervisor: Mutex<Option<JoinHandle<()>>>,
    wake: Notify,
}

fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// Sleeps until `target_ns` or returns `false` immediately if cancelled.
async fn sleep_until_ns_or_cancel(target_ns: i64, cancel_rx: &mut watch::Receiver<bool>) -> bool {
    if *cancel_rx.borrow() {
        return false;
    }
    let wait = target_ns - now_ns();
    if wait <= 0 {
        return true;
    }
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_nanos(wait as u64)) => !*cancel_rx.borrow(),
        _ = cancel_rx.changed() => !*cancel_rx.borrow(),
    }
}

impl Scheduler {
    /// Starts the supervisor that keeps exactly one evaluation task per
    /// loaded rule group and flushes stale markers of removed groups.
    pub fn start(
        self: &Arc<Self>,
        manager: Arc<DefaultMultiTenantManager>,
        notifier: Option<Arc<dyn AlertNotifier>>,
    ) {
        let mut sup = self.supervisor.lock();
        if sup.is_some() {
            return;
        }
        let this = Arc::clone(self);
        *sup = Some(tokio::spawn(async move {
            loop {
                this.reconcile(&manager, notifier.clone());
                flush_due_stale_series(&manager, current_unix_millis()).await;
                tokio::select! {
                    _ = this.wake.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
        }));
    }

    /// Wakes the supervisor, e.g. right after a rule sync.
    pub fn notify_sync(&self) {
        self.wake.notify_one();
    }

    pub fn stop(&self) {
        if let Some(sup) = self.supervisor.lock().take() {
            sup.abort();
        }
        for (_, task) in self.tasks.lock().drain() {
            let _ = task.cancel.send(true);
            task.handle.abort();
        }
    }

    /// Gracefully stops the scheduler: cancels sleeping group tasks immediately
    /// while giving any in-flight evaluation (and its notification enqueue) up
    /// to `timeout` to finish before aborting remaining tasks.
    pub async fn shutdown(&self, timeout: Duration) {
        let sup = self.supervisor.lock().take();
        if let Some(sup) = sup {
            sup.abort();
            let _ = sup.await;
        }
        let drained: Vec<ScheduledGroup> = self.tasks.lock().drain().map(|(_, t)| t).collect();
        let mut handles = Vec::with_capacity(drained.len());
        let mut abort_handles: Vec<AbortHandle> = Vec::with_capacity(drained.len());
        for task in drained {
            let _ = task.cancel.send(true);
            abort_handles.push(task.handle.abort_handle());
            handles.push(task.handle);
        }
        if handles.is_empty() {
            return;
        }
        if tokio::time::timeout(timeout, futures::future::join_all(handles))
            .await
            .is_err()
        {
            for abort_handle in abort_handles {
                abort_handle.abort();
            }
        }
    }

    pub fn running_groups(&self) -> usize {
        self.tasks
            .lock()
            .values()
            .filter(|t| !t.handle.is_finished())
            .count()
    }

    fn reconcile(&self, manager: &Arc<DefaultMultiTenantManager>, notifier: Option<Arc<dyn AlertNotifier>>) {
        let wanted: HashMap<(String, String), u64> = manager
            .user_managers
            .read()
            .iter()
            .flat_map(|(user, m)| {
                m.groups
                    .iter()
                    .map(move |g| ((user.clone(), g.key()), g.generation))
            })
            .collect();
        let mut tasks = self.tasks.lock();
        let to_remove: Vec<(String, String)> = tasks
            .iter()
            .filter_map(|(key, scheduled)| {
                let keep = !scheduled.handle.is_finished()
                    && wanted
                        .get(key)
                        .is_some_and(|&gen| gen == scheduled.generation);
                (!keep).then(|| key.clone())
            })
            .collect();
        for key in to_remove {
            if let Some(scheduled) = tasks.remove(&key) {
                let _ = scheduled.cancel.send(true);
            }
        }
        for (key, generation) in wanted {
            if tasks.contains_key(&key) {
                continue;
            }
            let m = Arc::clone(manager);
            let n = notifier.clone();
            let (user, group_key) = key.clone();
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let handle = tokio::spawn(run_group(m, n, user, group_key, generation, cancel_rx));
            tasks.insert(
                key,
                ScheduledGroup {
                    generation,
                    cancel: cancel_tx,
                    handle,
                },
            );
        }
    }
}

/// The group's effective interval and its first slotted evaluation time
/// (Group.run: EvalTimestamp(now) + interval).
fn group_schedule(
    manager: &DefaultMultiTenantManager,
    user: &str,
    key: &str,
    expected_generation: u64,
    start_ns: i64,
) -> Option<(Duration, i64)> {
    let managers = manager.user_managers.read();
    let group = managers
        .get(user)?
        .groups
        .iter()
        .find(|g| g.key() == key && g.generation == expected_generation)?;
    let interval = group.effective_interval(manager.evaluation_interval);
    let first = group.eval_timestamp_ns(start_ns, interval) + interval.as_nanos() as i64;
    Some((interval, first))
}

/// Group.run for one group, identified by tenant and GroupKey(file, name).
async fn run_group(
    manager: Arc<DefaultMultiTenantManager>,
    notifier: Option<Arc<dyn AlertNotifier>>,
    user: String,
    key: String,
    expected_generation: u64,
    mut cancel_rx: watch::Receiver<bool>,
) {
    let Some((_, mut eval_ts_ns)) =
        group_schedule(&manager, &user, &key, expected_generation, now_ns())
    else {
        return;
    };
    if !sleep_until_ns_or_cancel(eval_ts_ns, &mut cancel_rx).await {
        return;
    }
    let mut first = true;
    loop {
        if !first {
            let Some((interval, _)) =
                group_schedule(&manager, &user, &key, expected_generation, eval_ts_ns)
            else {
                return;
            };
            let interval_ns = (interval.as_nanos() as i64).max(1);
            if !sleep_until_ns_or_cancel(eval_ts_ns + interval_ns, &mut cancel_rx).await {
                return;
            }
            let missed = (now_ns() - eval_ts_ns) / interval_ns - 1;
            if missed > 0 {
                let mut managers = manager.user_managers.write();
                if let Some(g) = managers
                    .get_mut(&user)
                    .and_then(|m| {
                        m.groups
                            .iter_mut()
                            .find(|g| g.key() == key && g.generation == expected_generation)
                    })
                {
                    g.stats.iterations_missed += missed as u64;
                    g.stats.iterations_scheduled += missed as u64;
                }
            }
            eval_ts_ns += (missed.max(0) + 1) * interval_ns;
        }
        first = false;
        if !evaluate_group(
            &manager,
            notifier.as_deref(),
            &user,
            &key,
            expected_generation,
            eval_ts_ns,
        )
        .await
        {
            return;
        }
        if *cancel_rx.borrow() {
            return;
        }
    }
}

/// Checks the group out (leaving a snapshot visible to the API), evaluates
/// it without holding the manager lock, and checks it back in. Returns false
/// once the group no longer exists or has been replaced by a newer generation.
async fn evaluate_group(
    manager: &Arc<DefaultMultiTenantManager>,
    notifier: Option<&dyn AlertNotifier>,
    user: &str,
    key: &str,
    expected_generation: u64,
    eval_ts_ns: i64,
) -> bool {
    let mut group = {
        let mut managers = manager.user_managers.write();
        let Some(slot) = managers.get_mut(user).and_then(|m| {
            m.groups
                .iter_mut()
                .find(|g| g.key() == key && g.generation == expected_generation)
        }) else {
            return false;
        };
        let snapshot = slot.snapshot();
        std::mem::replace(slot, snapshot)
    };
    let queryable = TenantRuleQueryable {
        inner: Arc::clone(&manager.queryable),
        tenant: user.to_string(),
        source_tenants: group.source_tenants.clone(),
        metrics: manager.eval_metrics.clone(),
    };
    let pusher = if manager.cfg.rule_evaluation_write_enabled {
        manager.pusher.as_ref().map(|p| TenantRulePusher {
            inner: Arc::clone(p),
            tenant: user.to_string(),
            metrics: manager.eval_metrics.clone(),
        })
    } else {
        None
    };
    group
        .eval(
            &queryable,
            pusher.as_ref().map(|p| p as &dyn crate::query::RulePusher),
            eval_ts_ns.div_euclid(1_000_000),
            manager.evaluation_interval,
            manager.resend_delay,
            &manager.external_url,
        )
        .await;
    let notifications = std::mem::take(&mut group.notifications);
    group.alerts_to_send.clear();
    let exists = {
        let mut managers = manager.user_managers.write();
        match managers
            .get_mut(user)
            .and_then(|m| m.groups.iter_mut().find(|g| g.key() == key))
        {
            Some(slot) if slot.generation == group.generation => {
                *slot = group;
                true
            }
            Some(slot) => {
                slot.copy_state(&group);
                true
            }
            None => false,
        }
    };
    if let Some(notifier) = notifier {
        for (expr, alerts) in notifications {
            if !alerts.is_empty() {
                notifier.send(user, &expr, &alerts).await;
            }
        }
    }
    exists
}

/// cleanupStaleSeries for groups removed by a reload (markStale), once their
/// two-interval grace period has passed.
pub async fn flush_due_stale_series(manager: &DefaultMultiTenantManager, now_ms: i64) {
    let due: Vec<(String, crate::manager::PendingStaleSeries)> = {
        let mut managers = manager.user_managers.write();
        let mut due = Vec::new();
        for (user, m) in managers.iter_mut() {
            let (ready, keep): (Vec<_>, Vec<_>) =
                m.pending_stale.drain(..).partition(|p| p.due_ms <= now_ms);
            m.pending_stale = keep;
            due.extend(ready.into_iter().map(|p| (user.clone(), p)));
        }
        due
    };
    let Some(pusher) = manager.pusher.as_ref() else {
        return;
    };
    if !manager.cfg.rule_evaluation_write_enabled {
        return;
    }
    for (user, pending) in due {
        let ts = now_ms - pending.query_offset.as_millis() as i64;
        let samples = pending
            .series
            .into_iter()
            .map(|l| RuleSample::float(l, stale_nan(), ts))
            .collect();
        if let Err(err) = pusher.push_for_tenant(&user, RuleWrite { samples }).await {
            tracing::warn!(user, %err, "Stale sample appending for previous configuration failed");
        }
    }
}
