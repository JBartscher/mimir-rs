//! Instrumented concurrency gates used by the store-gateway.
//!
//! Ported from github.com/grafana/dskit/gate and the gate wiring in
//! pkg/storegateway/bucket_stores.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use prometheus::{Gauge, HistogramOpts, HistogramVec, Opts, Registry};

use crate::bucket_stores::{Gate, NopGate, TimeoutGate, ERR_GATE_TIMEOUT};

const GATE_DURATION_BUCKETS: &[f64] = &[
    0.01, 0.1, 0.3, 0.6, 1.0, 3.0, 6.0, 9.0, 20.0, 30.0, 60.0, 90.0, 120.0, 240.0, 360.0, 720.0,
];

pub struct GateMetrics {
    pub max: Gauge,
    pub in_flight: Gauge,
    pub duration: HistogramVec,
}

impl GateMetrics {
    fn new(registry: &Registry, gate: &str, max: usize) -> Self {
        let labels: HashMap<String, String> = [("gate".to_string(), gate.to_string())]
            .into_iter()
            .collect();
        let max_metric = Gauge::with_opts(
            Opts::new(
                "gate_queries_concurrent_max",
                "Number of maximum concurrent queries allowed.",
            )
            .const_labels(labels.clone()),
        )
        .unwrap_or_else(|_| panic!("invalid gate max metric"));
        let in_flight = Gauge::with_opts(
            Opts::new(
                "gate_queries_in_flight",
                "Number of queries that are currently in flight.",
            )
            .const_labels(labels.clone()),
        )
        .unwrap_or_else(|_| panic!("invalid gate in-flight metric"));
        let duration = HistogramVec::new(
            HistogramOpts::new(
                "gate_duration_seconds",
                "How many seconds it took for queries to wait at the gate.",
            )
            .buckets(GATE_DURATION_BUCKETS.to_vec())
            .const_labels(labels),
            &["outcome"],
        )
        .unwrap_or_else(|_| panic!("invalid gate duration metric"));
        max_metric.set(max as f64);
        let gate_reg = mimir_ring::kv::Registerer::new(registry)
            .wrap_with([("component", "store-gateway")])
            .wrap_with_prefix("cortex_bucket_stores_");
        let _ = gate_reg.register(Box::new(max_metric.clone()));
        let _ = gate_reg.register(Box::new(in_flight.clone()));
        let _ = gate_reg.register(Box::new(duration.clone()));
        Self {
            max: max_metric,
            in_flight,
            duration,
        }
    }
}

pub struct InstrumentedGate<G: Gate> {
    delegate: G,
    metrics: Arc<GateMetrics>,
}

impl<G: Gate> InstrumentedGate<G> {
    pub fn new(registry: &Registry, gate: &str, max: usize, delegate: G) -> Self {
        Self {
            delegate,
            metrics: Arc::new(GateMetrics::new(registry, gate, max)),
        }
    }
}

impl<G: Gate> Gate for InstrumentedGate<G> {
    fn start(&self) -> Result<(), String> {
        self.start_until(None)
    }

    fn start_until(&self, deadline: Option<Instant>) -> Result<(), String> {
        let start = Instant::now();
        let result = self.delegate.start_until(deadline);
        self.record(start, result)
    }

    fn start_with_cancel(
        &self,
        deadline: Option<Instant>,
        is_canceled: &dyn Fn() -> bool,
    ) -> Result<(), String> {
        let start = Instant::now();
        let result = self.delegate.start_with_cancel(deadline, is_canceled);
        self.record(start, result)
    }

    fn done(&self) {
        self.metrics.in_flight.dec();
        self.delegate.done();
    }
}

impl<G: Gate> InstrumentedGate<G> {
    fn record(&self, start: Instant, result: Result<(), String>) -> Result<(), String> {
        let reason = match &result {
            Ok(()) => "permitted",
            Err(e) if e == ERR_CONTEXT_DEADLINE_EXCEEDED || e == ERR_GATE_TIMEOUT => {
                "rejected_deadline_exceeded"
            }
            Err(e) if e == crate::bucket_stores::ERR_CONTEXT_CANCELED => "rejected_canceled",
            Err(_) => "rejected_other",
        };
        self.metrics
            .duration
            .with_label_values(&[reason])
            .observe(start.elapsed().as_secs_f64());
        if result.is_ok() {
            self.metrics.in_flight.inc();
        }
        result
    }
}

/// Go `context.DeadlineExceeded.Error()`.
pub const ERR_CONTEXT_DEADLINE_EXCEEDED: &str = "context deadline exceeded";

/// Bounded concurrency gate matching dskit's blocking gate.
pub struct BlockingGate {
    max: usize,
    in_flight: parking_lot::Mutex<usize>,
    released: parking_lot::Condvar,
}

impl BlockingGate {
    pub fn new(max: usize) -> Self {
        Self {
            max,
            in_flight: parking_lot::Mutex::new(0),
            released: parking_lot::Condvar::new(),
        }
    }

    fn wait_for_slot(&self, deadline: Option<Instant>) -> Result<(), String> {
        let mut in_flight = self.in_flight.lock();
        while *in_flight >= self.max {
            match deadline {
                Some(deadline) => {
                    if self
                        .released
                        .wait_until(&mut in_flight, deadline)
                        .timed_out()
                        && *in_flight >= self.max
                    {
                        return Err(ERR_CONTEXT_DEADLINE_EXCEEDED.to_string());
                    }
                }
                None => self.released.wait(&mut in_flight),
            }
        }
        *in_flight += 1;
        Ok(())
    }
}

impl Gate for BlockingGate {
    fn start(&self) -> Result<(), String> {
        self.start_until(None)
    }

    fn start_until(&self, deadline: Option<Instant>) -> Result<(), String> {
        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| self.wait_for_slot(deadline))
            }
            _ => self.wait_for_slot(deadline),
        }
    }

    fn done(&self) {
        let mut in_flight = self.in_flight.lock();
        *in_flight = in_flight.saturating_sub(1);
        drop(in_flight);
        self.released.notify_one();
    }
}

/// Go NewBucketStores gate wiring: `timeoutGate{NewInstrumented(gate.NewBlocking(max))}`,
/// registered as `cortex_bucket_stores_gate_*{gate="<name>"}` on `registry`. Without a
/// registry the gate still limits concurrency, it is just not instrumented.
pub fn instrumented_gate(
    registry: Option<&Registry>,
    gate: &str,
    max: usize,
    timeout: Duration,
) -> Arc<dyn Gate> {
    fn with_timeout<G: Gate + 'static>(gate: G, timeout: Duration) -> Arc<dyn Gate> {
        if timeout.is_zero() {
            Arc::new(gate)
        } else {
            Arc::new(TimeoutGate {
                delegate: gate,
                timeout,
            })
        }
    }
    match registry {
        Some(registry) => with_timeout(
            InstrumentedGate::new(registry, gate, max, BlockingGate::new(max)),
            timeout,
        ),
        None => with_timeout(BlockingGate::new(max), timeout),
    }
}

/// Go lazy-loading gate wiring: a concurrency of 0 is a noop gate.
pub fn lazy_loading_gate(
    registry: Option<&Registry>,
    max: usize,
    timeout: Duration,
) -> Arc<dyn Gate> {
    if max == 0 {
        return Arc::new(NopGate);
    }
    instrumented_gate(registry, "index_header", max, timeout)
}

#[allow(dead_code)]
fn _max_metric_is_held(gate: &GateMetrics) -> &Gauge {
    &gate.max
}
