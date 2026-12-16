#![allow(clippy::unwrap_used)]
//! Upstream tests for pkg/util/workerpool/pool_test.go.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use mimir_common::workerpool::{Pool, SubmitError};
use prometheus::Registry;

fn start_pool(size: i64) -> Arc<Pool> {
    let p = Pool::new(size, "test", None).unwrap();
    p.start().unwrap();
    p
}

fn eventually(mut f: impl FnMut() -> bool, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if f() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    f()
}

fn metric_count(reg: &Registry, name: &str) -> usize {
    reg.gather()
        .iter()
        .find(|mf| mf.get_name() == name)
        .map_or(0, |mf| mf.get_metric().len())
}

// Upstream: pkg/util/workerpool/pool_test.go::TestPool_RunsTasksConcurrently
#[test]
fn test_pool_runs_tasks_concurrently() {
    const WORKERS: usize = 4;
    let p = start_pool(WORKERS as i64);
    let inflight = Arc::new(AtomicI64::new(0));
    let max_inflight = Arc::new(AtomicI64::new(0));
    let release = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let (tx, rx) = mpsc::channel();
    for _ in 0..WORKERS {
        let inflight = Arc::clone(&inflight);
        let max_inflight = Arc::clone(&max_inflight);
        let release = Arc::clone(&release);
        let tx = tx.clone();
        p.submit("test", "tenant-1", move || {
            let cur = inflight.fetch_add(1, Ordering::SeqCst) + 1;
            max_inflight.fetch_max(cur, Ordering::SeqCst);
            let (lock, cv) = &*release;
            let mut open = lock.lock().unwrap();
            while !*open {
                open = cv.wait(open).unwrap();
            }
            drop(open);
            inflight.fetch_sub(1, Ordering::SeqCst);
            let _ = tx.send(());
        })
        .unwrap();
    }
    assert!(eventually(
        || inflight.load(Ordering::SeqCst) == WORKERS as i64,
        Duration::from_secs(1)
    ));
    assert_eq!(max_inflight.load(Ordering::SeqCst), WORKERS as i64);
    *release.0.lock().unwrap() = true;
    release.1.notify_all();
    for _ in 0..WORKERS {
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
    }
    p.stop();
}

// Upstream: pkg/util/workerpool/pool_test.go::TestPool_TenantFairness
#[test]
fn test_pool_tenant_fairness() {
    let p = start_pool(1);
    let (hog_tx, hog_rx) = mpsc::channel::<()>();
    let hog_rx = Arc::new(std::sync::Mutex::new(hog_rx));
    let hog_starts = Arc::new(AtomicI64::new(0));
    for _ in 0..8 {
        let hog_rx = Arc::clone(&hog_rx);
        let hog_starts = Arc::clone(&hog_starts);
        p.submit("test", "hog", move || {
            hog_starts.fetch_add(1, Ordering::SeqCst);
            let _ = hog_rx.lock().unwrap().recv();
        })
        .unwrap();
    }
    assert!(eventually(
        || hog_starts.load(Ordering::SeqCst) >= 1,
        Duration::from_secs(1)
    ));
    let (light_tx, light_rx) = mpsc::channel::<()>();
    p.submit("test", "light", move || {
        let _ = light_tx.send(());
    })
    .unwrap();
    hog_tx.send(()).unwrap();
    assert!(
        light_rx.recv_timeout(Duration::from_secs(1)).is_ok(),
        "light tenant's task was starved (hogStarts={})",
        hog_starts.load(Ordering::SeqCst)
    );
    drop(hog_tx);
    p.stop();
}

// Upstream: pkg/util/workerpool/pool_test.go::TestPool_StopDrainsInflightWork
#[test]
fn test_pool_stop_drains_inflight_work() {
    let p = Pool::new(2, "drain", None).unwrap();
    p.start().unwrap();
    let ran = Arc::new(AtomicI64::new(0));
    for _ in 0..4 {
        let ran = Arc::clone(&ran);
        p.submit("test", "tenant", move || {
            std::thread::sleep(Duration::from_millis(50));
            ran.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    }
    p.stop();
    assert_eq!(ran.load(Ordering::SeqCst), 4);
}

// Upstream: pkg/util/workerpool/pool_test.go::TestPool_SubmitAfterStopReturnsErrPoolStopped
#[test]
fn test_pool_submit_after_stop_returns_err_pool_stopped() {
    let p = start_pool(1);
    p.stop();
    assert_eq!(
        p.submit("test", "tenant", || {}),
        Err(SubmitError::PoolStopped)
    );
    assert_eq!(
        SubmitError::PoolStopped.to_string(),
        "worker pool is stopped"
    );
}

// Upstream: pkg/util/workerpool/pool_test.go::TestPool_FailedStartCleansUp
#[test]
fn test_pool_failed_start_cleans_up() {
    let p = Pool::new(4, "test", None).unwrap();
    assert!(p.start_with_cancelled_context(true).is_err());
    assert!(p.is_stopped());
    assert_eq!(p.worker_count(), 0);
}

// Upstream: pkg/util/workerpool/pool_test.go::TestPool_StartingBlocksUntilWorkersAreRegistered
#[test]
fn test_pool_starting_blocks_until_workers_are_registered() {
    let p = start_pool(4);
    assert_eq!(p.worker_count(), 4);
    p.stop();
}

// Upstream: pkg/util/workerpool/pool_test.go::TestPool_RecordsTaskDuration
#[test]
fn test_pool_records_task_duration() {
    let reg = Registry::new();
    let p = Pool::new(2, "test", Some(&reg)).unwrap();
    p.start().unwrap();
    let (tx, rx) = mpsc::channel();
    for _ in 0..3 {
        let tx = tx.clone();
        p.submit("mydim", "tenant", move || {
            let _ = tx.send(());
        })
        .unwrap();
    }
    for _ in 0..3 {
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
    }
    let count = || {
        reg.gather()
            .into_iter()
            .filter(|mf| mf.get_name() == "mimir_workerpool_task_duration_seconds")
            .flat_map(|mf| mf.get_metric().to_vec())
            .find(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.get_name() == "dimension" && l.get_value() == "mydim")
            })
            .map_or(0, |m| m.get_histogram().get_sample_count())
    };
    assert!(eventually(|| count() == 3, Duration::from_secs(1)));
    p.stop();
}

// Upstream: pkg/util/workerpool/pool_test.go::TestPool_RemoveTenant
#[test]
fn test_pool_remove_tenant() {
    let reg = Registry::new();
    let p = Pool::new(1, "test", Some(&reg)).unwrap();
    p.init_tenant_metrics_for_test("tenant-a");
    p.init_tenant_metrics_for_test("tenant-b");
    assert_eq!(metric_count(&reg, "mimir_workerpool_queue_length"), 2);
    assert_eq!(
        metric_count(&reg, "mimir_workerpool_discarded_requests_total"),
        2
    );
    p.remove_tenant("tenant-a");
    assert_eq!(metric_count(&reg, "mimir_workerpool_queue_length"), 1);
    assert_eq!(
        metric_count(&reg, "mimir_workerpool_discarded_requests_total"),
        1
    );
    p.stop();
}

// Upstream: pkg/util/workerpool/pool_test.go::TestConfig_Validate
#[test]
fn test_config_validate() {
    assert!(Pool::new(0, "test", None).is_ok());
    assert!(Pool::new(4, "test", None).is_ok());
    assert_eq!(
        Pool::new(-1, "test", None).err().unwrap(),
        "worker pool size must be >= 0"
    );
    assert!(Pool::new(0, "test", None).unwrap().workers() >= 2);
}
