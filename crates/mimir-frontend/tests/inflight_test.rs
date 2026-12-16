#![allow(clippy::unwrap_used)]
//! Ports github.com/grafana/mimir/pkg/frontend/inflight/inflight_test.go.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mimir_frontend::inflight::{age_help, count_help, MaxInflightCollector, AGE_NAME, COUNT_NAME};
use prometheus::core::Collector;

fn expected(series: &str) -> String {
    format!(
        "# HELP {COUNT_NAME} {}\n# TYPE {COUNT_NAME} gauge\n{series}",
        count_help()
    )
}

fn age_expected(series: &str) -> String {
    format!(
        "# HELP {AGE_NAME} {}\n# TYPE {AGE_NAME} gauge\n{series}",
        age_help()
    )
}

fn gather(c: &MaxInflightCollector, names: &[&str]) -> String {
    let registry = prometheus::Registry::new();
    c.register(&registry).ok();
    let mut out = String::new();
    for family in registry.gather() {
        if names.contains(&family.get_name()) {
            out.push_str(&format!(
                "# HELP {} {}",
                family.get_name(),
                family.get_help()
            ));
            out.push('\n');
            out.push_str(&format!("# TYPE {} gauge", family.get_name()));
            out.push('\n');
            for metric in family.get_metric() {
                out.push_str(family.get_name());
                out.push('{');
                let mut first = true;
                for label in metric.get_label() {
                    if !first {
                        out.push(',');
                    }
                    first = false;
                    out.push_str(&format!("{}=\"{}\"", label.get_name(), label.get_value()));
                }
                out.push_str(&format!("}} {}", metric.get_gauge().get_value()));
                out.push('\n');
            }
        }
    }
    out
}

fn test_clock(now: &Arc<Mutex<Instant>>) -> impl Fn() -> Instant + Send + Sync + 'static {
    let now = now.clone();
    move || *now.lock().unwrap_or_else(|err| err.into_inner())
}

fn count_line(tenant: &str, value: u64) -> String {
    format!("{COUNT_NAME}{{type=\"test\",user=\"{tenant}\"}} {value}\n")
}

fn age_line(tenant: &str, value: u64) -> String {
    format!("{AGE_NAME}{{type=\"test\",user=\"{tenant}\"}} {value}\n")
}

#[test]
fn concurrent_scrapes_emit_every_final_peak_exactly_once() {
    let c = MaxInflightCollector::new("test");
    for tenant in 0..256 {
        c.remove(c.add(&tenant.to_string()));
    }
    let start = std::sync::Barrier::new(12);
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..12)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    Collector::collect(&c)
                })
            })
            .collect();
        let snapshots: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        for name in [COUNT_NAME, AGE_NAME] {
            let nonempty: Vec<_> = snapshots
                .iter()
                .flatten()
                .filter(|f| f.get_name() == name && !f.get_metric().is_empty())
                .collect();
            assert_eq!(nonempty.len(), 1, "{name}");
            assert_eq!(nonempty[0].get_metric().len(), 256);
        }
    });
}

// Upstream: pkg/frontend/inflight/inflight_test.go::TestMaxInflightCollector_ReportsPeakNotInstantaneousCount
#[test]
fn reports_peak_not_instantaneous_count() {
    let c = MaxInflightCollector::new("test");
    let a = c.add("tenant-1");
    let b = c.add("tenant-1");
    c.add("tenant-1");
    c.remove(a);
    c.remove(b);
    assert_eq!(
        gather(&c, &[COUNT_NAME]),
        expected(&count_line("tenant-1", 3))
    );
}

// Upstream: pkg/frontend/inflight/inflight_test.go::TestMaxInflightCollector_ResetsToCurrentNotZero
#[test]
fn resets_to_current_not_zero() {
    let c = MaxInflightCollector::new("test");
    c.add("tenant-1");
    let id = c.add("tenant-1");
    assert_eq!(
        gather(&c, &[COUNT_NAME]),
        expected(&count_line("tenant-1", 2))
    );
    assert_eq!(
        gather(&c, &[COUNT_NAME]),
        expected(&count_line("tenant-1", 2))
    );
    c.remove(id);
    assert_eq!(
        gather(&c, &[COUNT_NAME]),
        expected(&count_line("tenant-1", 2))
    );
    assert_eq!(
        gather(&c, &[COUNT_NAME]),
        expected(&count_line("tenant-1", 1))
    );
}

// Upstream: pkg/frontend/inflight/inflight_test.go::TestMaxInflightCollector_AgeOfQueryThatFinishedInWindow
#[test]
fn age_of_query_that_finished_in_window() {
    let now = Arc::new(Mutex::new(Instant::now()));
    let c = MaxInflightCollector::with_clock("test", test_clock(&now));
    let id = c.add("tenant-1");
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(7);
    c.remove(id);
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(3);
    assert_eq!(
        gather(&c, &[AGE_NAME]),
        age_expected(&age_line("tenant-1", 7))
    );
}

// Upstream: pkg/frontend/inflight/inflight_test.go::TestMaxInflightCollector_AgeOfQueryStillRunningKeepsRising
#[test]
fn age_of_query_still_running_keeps_rising() {
    let now = Arc::new(Mutex::new(Instant::now()));
    let c = MaxInflightCollector::with_clock("test", test_clock(&now));
    c.add("tenant-1");
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(5);
    assert_eq!(
        gather(&c, &[AGE_NAME]),
        age_expected(&age_line("tenant-1", 5))
    );
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(11);
    assert_eq!(
        gather(&c, &[AGE_NAME]),
        age_expected(&age_line("tenant-1", 16))
    );
}

// Upstream: pkg/frontend/inflight/inflight_test.go::TestMaxInflightCollector_LongestOfFinishedAndRunningWins
#[test]
fn longest_of_finished_and_running_wins() {
    let now = Arc::new(Mutex::new(Instant::now()));
    let c = MaxInflightCollector::with_clock("test", test_clock(&now));
    let slow = c.add("tenant-1");
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(20);
    c.remove(slow);
    c.add("tenant-1");
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(2);
    assert_eq!(
        gather(&c, &[AGE_NAME]),
        age_expected(&age_line("tenant-1", 20))
    );
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(1);
    assert_eq!(
        gather(&c, &[AGE_NAME]),
        age_expected(&age_line("tenant-1", 3))
    );
}

// Upstream: pkg/frontend/inflight/inflight_test.go::TestMaxInflightCollector_RemoveIsIdempotent
#[test]
fn remove_is_idempotent() {
    let now = Arc::new(Mutex::new(Instant::now()));
    let c = MaxInflightCollector::with_clock("test", test_clock(&now));
    let id = c.add("tenant-1");
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(4);
    c.remove(id);
    c.remove(id);
    c.remove(99999);
    assert_eq!(
        gather(&c, &[COUNT_NAME]),
        expected(&count_line("tenant-1", 1))
    );
    assert_eq!(gather(&c, &[COUNT_NAME, AGE_NAME]), "");
}

// Upstream: pkg/frontend/inflight/inflight_test.go::TestMaxInflightCollector_PrunesTenantWithNothingInFlight
#[test]
fn prunes_tenant_with_nothing_in_flight() {
    let c = MaxInflightCollector::new("test");
    let id = c.add("tenant-1");
    c.remove(id);
    assert_eq!(
        gather(&c, &[COUNT_NAME]),
        expected(&count_line("tenant-1", 1))
    );
    assert_eq!(c.tenant_count(), 0, "tenant should be dropped");
    assert_eq!(gather(&c, &[COUNT_NAME, AGE_NAME]), "");
    c.add("tenant-1");
    assert_eq!(
        gather(&c, &[COUNT_NAME]),
        expected(&count_line("tenant-1", 1))
    );
}

// Upstream: pkg/frontend/inflight/inflight_test.go::TestMaxInflightCollector_TenantsAreIndependent
#[test]
fn tenants_are_independent() {
    let now = Arc::new(Mutex::new(Instant::now()));
    let c = MaxInflightCollector::with_clock("test", test_clock(&now));
    c.add("tenant-1");
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(9);
    c.add("tenant-2");
    c.add("tenant-2");
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(1);
    assert_eq!(
        gather(&c, &[COUNT_NAME]),
        expected(&(count_line("tenant-1", 1) + &count_line("tenant-2", 2)))
    );
    assert_eq!(
        gather(&c, &[AGE_NAME]),
        age_expected(&(age_line("tenant-1", 10) + &age_line("tenant-2", 1)))
    );
    c.remove(c.add("tenant-2"));
    assert_eq!(c.tenant_count(), 2);
}

// Upstream: pkg/frontend/inflight/inflight_test.go::TestMaxInflightCollector_NoQueriesReportsNothing
#[test]
fn no_queries_reports_nothing() {
    let c = MaxInflightCollector::new("test");
    assert_eq!(gather(&c, &[COUNT_NAME, AGE_NAME]), "");
    assert_eq!(gather(&c, &[COUNT_NAME, AGE_NAME]), "");
}

// Upstream: pkg/frontend/inflight/inflight_test.go::TestMaxInflightCollector_RequestTypesShareOneMetricName
#[test]
fn request_types_share_one_metric_name() {
    let http = MaxInflightCollector::new("http");
    let dispatched = MaxInflightCollector::new("dispatched");
    let registry = prometheus::Registry::new();
    http.register(&registry).ok();
    dispatched.register(&registry).ok();
    assert_eq!(http.desc()[0].fq_name, COUNT_NAME);
    assert_eq!(dispatched.desc()[0].fq_name, COUNT_NAME);
}

// Upstream: pkg/frontend/inflight/inflight_test.go::TestMaxInflightCollector_RecycledTenantStartsClean
#[test]
fn recycled_tenant_starts_clean() {
    let now = Arc::new(Mutex::new(Instant::now()));
    let c = MaxInflightCollector::with_clock("test", test_clock(&now));

    // tenant-1 runs two queries, the longer for 50s, then goes idle.
    let a = c.add("tenant-1");
    let b = c.add("tenant-1");
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(50);
    c.remove(a);
    c.remove(b);

    assert_eq!(
        gather(&c, &[COUNT_NAME]),
        expected(&count_line("tenant-1", 2))
    );

    // That collection pruned tenant-1 and pooled its counters.
    assert_eq!(c.tenant_count(), 0);

    // tenant-2 now takes the recycled object.
    c.add("tenant-2");
    *now.lock().unwrap_or_else(|err| err.into_inner()) += Duration::from_secs(1);

    assert_eq!(
        gather(&c, &[COUNT_NAME]),
        expected(&count_line("tenant-2", 1))
    );
    assert_eq!(
        gather(&c, &[AGE_NAME]),
        age_expected(&age_line("tenant-2", 1))
    );
}
