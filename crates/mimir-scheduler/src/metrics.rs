//! Prometheus metrics owned by the query scheduler.
//!
//! Ported from the metric declarations in
//! github.com/grafana/mimir/pkg/scheduler/scheduler.go.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_common::native_histogram::{
    HistogramOpts as NativeHistogramOpts, HistogramVec as NativeHistogramVec,
};
use mimir_common::queue::{IdleSlotsGauge, MaxQueueLengthGauge, ReservationMetrics};
use prometheus::core::{Collector, Desc};
use prometheus::proto::{Gauge, LabelPair, Metric, MetricFamily, MetricType};
use prometheus::{CounterVec, GaugeVec, Histogram, Opts, Registry};

use crate::summary::{Summary, SummaryOpts, SummaryVec};

pub const SUMMARY_OBJECTIVES: &[(f64, f64)] = &[
    (0.5, 0.05),
    (0.75, 0.02),
    (0.8, 0.02),
    (0.9, 0.01),
    (0.95, 0.01),
    (0.99, 0.001),
];

#[derive(Clone)]
pub struct GaugeFunc {
    desc: Desc,
    value: Arc<dyn Fn() -> f64 + Send + Sync>,
}

impl GaugeFunc {
    pub fn new(
        name: &str,
        help: &str,
        value: impl Fn() -> f64 + Send + Sync + 'static,
    ) -> Result<Self, String> {
        let desc = Desc::new(
            name.to_string(),
            help.to_string(),
            Vec::new(),
            HashMap::new(),
        )
        .map_err(|e| e.to_string())?;
        Ok(Self {
            desc,
            value: Arc::new(value),
        })
    }

    pub fn get(&self) -> f64 {
        (self.value)()
    }
}

impl Collector for GaugeFunc {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut gauge = Gauge::default();
        gauge.set_value(self.get());
        let mut metric = Metric::default();
        metric.set_gauge(gauge);
        let mut family = MetricFamily::default();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(MetricType::GAUGE);
        family.set_metric(vec![metric].into());
        vec![family]
    }
}

#[derive(Clone)]
pub struct SchedulerMetrics {
    pub queue_length: GaugeVec,
    pub max_queue_length: Option<MaxQueueLengthGauge>,
    pub discarded_requests: CounterVec,
    pub cancelled_requests: CounterVec,
    pub querier_request_failures: CounterVec,
    pub frontend_error_forwards: CounterVec,
    pub queue_duration: NativeHistogramVec,
    pub inflight_requests: Summary,
    pub queue_max_wait: Option<prometheus::Gauge>,
    pub invalid_cluster_validation: CounterVec,
    pub reservations_closed: CounterVec,
    pub rejected_reservations: CounterVec,
    pub queue_reservation_enabled: prometheus::Gauge,
    pub max_outstanding_requests_per_tenant: prometheus::Gauge,
    pub reservation_slots: Histogram,
    pub idle_slots: IdleSlotsGauge,
    pub enqueue_duration: Histogram,
    pub querier_inflight_requests: Arc<SummaryVec>,
    pub connected_querier_clients: GaugeFunc,
    pub connected_frontend_clients: GaugeFunc,
    pub connected_querier_value: Arc<AtomicU64>,
    pub connected_frontend_value: Arc<AtomicU64>,
    pub queue_rejected_reservations: CounterVec,
}

impl SchedulerMetrics {
    pub fn new(
        max_outstanding_per_tenant: usize,
        queue_max_wait_metric_enabled: bool,
        max_queue_length_metric_enabled: bool,
        queue_reservation_enabled: bool,
    ) -> Result<Self, String> {
        let queue_length = GaugeVec::new(
            Opts::new(
                "cortex_query_scheduler_queue_length",
                "Number of queries in the queue.",
            ),
            &["user"],
        )
        .map_err(|e| e.to_string())?;
        let max_queue_length = max_queue_length_metric_enabled.then(|| {
            MaxQueueLengthGauge::new(
                "cortex_query_scheduler_max_queue_length",
                "Maximum number of queries observed in a tenant's queue since the last metric collection (reset on each scrape). Captures the true peak queue depth between scrapes.",
                HashMap::new(),
            )
        });
        let discarded_requests = CounterVec::new(
            Opts::new(
                "cortex_query_scheduler_discarded_requests_total",
                "Total number of query requests discarded.",
            ),
            &["user"],
        )
        .map_err(|e| e.to_string())?;
        let cancelled_requests = CounterVec::new(
            Opts::new(
                "cortex_query_scheduler_cancelled_requests_total",
                "Total number of query requests that were cancelled after enqueuing, by stage and reason.",
            ),
            &["user", "stage", "reason"],
        )
        .map_err(|e| e.to_string())?;
        let querier_request_failures = CounterVec::new(
            Opts::new(
                "cortex_query_scheduler_querier_request_failures_total",
                "Total number of requests that failed because the query-scheduler could not send them to a querier or receive the querier's reply.",
            ),
            &["user"],
        )
        .map_err(|e| e.to_string())?;
        let frontend_error_forwards = CounterVec::new(
            Opts::new(
                "cortex_query_scheduler_frontend_error_forwards_total",
                "Total number of times the query-scheduler tried to send a request error to the query-frontend, by outcome.",
            ),
            &["outcome"],
        )
        .map_err(|e| e.to_string())?;
        for outcome in [
            "success",
            "frontend_not_waiting",
            "frontend_disconnected",
            "unavailable",
            "other",
        ] {
            frontend_error_forwards
                .with_label_values(&[outcome])
                .inc_by(0.0);
        }
        let enqueue_duration = Histogram::with_opts(prometheus::HistogramOpts::new(
            "cortex_query_scheduler_enqueue_duration_seconds",
            "Time spent by requests waiting to join the queue or be rejected.",
        ))
        .map_err(|e| e.to_string())?;
        let queue_max_wait = queue_max_wait_metric_enabled.then(|| {
            prometheus::Gauge::new(
                "cortex_query_scheduler_queue_max_wait_seconds",
                "Time the oldest request still waiting in the queue has spent waiting since it was enqueued. Requests already dispatched to a querier for execution are excluded. 0 if no requests are waiting in the queue.",
            )
            .unwrap_or_else(|_| unreachable!("static metric options are valid"))
        });
        let querier_inflight_requests = Arc::new(
            SummaryVec::new(
                SummaryOpts {
                    objectives: SUMMARY_OBJECTIVES.to_vec(),
                    max_age: Duration::from_secs(60),
                    age_buckets: 6,
                    ..SummaryOpts::new(
                        "cortex_query_scheduler_querier_inflight_requests",
                        "Number of inflight requests being processed on all querier-scheduler connections. Quantile buckets keep track of inflight requests over the last 60s.",
                    )
                },
                &["query_component"],
            )
            .map_err(|e| e.to_string())?,
        );
        let mut invalid_labels = HashMap::new();
        invalid_labels.insert("client".to_string(), "query-scheduler".to_string());
        invalid_labels.insert("protocol".to_string(), "grpc".to_string());
        let invalid_cluster_validation = CounterVec::new(
            Opts::new(
                "cortex_client_invalid_cluster_validation_label_requests_total",
                "Number of requests with invalid cluster validation label.",
            )
            .const_labels(invalid_labels),
            &["method"],
        )
        .map_err(|e| e.to_string())?;
        let reservations_closed = CounterVec::new(
            Opts::new(
                "cortex_query_scheduler_reservations_closed_total",
                "Total number of queue reservations that closed, by outcome: completed, aborted, timed_out or frontend_disconnected.",
            ),
            &["user", "outcome"],
        )
        .map_err(|e| e.to_string())?;
        let rejected_reservations = CounterVec::new(
            Opts::new(
                "cortex_query_scheduler_reservations_rejected_total",
                "Total number of queue reservations that the query-scheduler rejected, by reason: disabled, invalid, slots_above_limit, duplicate or per_tenant_limit. Only per_tenant_limit replies with the retryable 429. The user label is empty for a tenant ID that is not valid.",
            ),
            &["user", "reason"],
        )
        .map_err(|e| e.to_string())?;
        let queue_reservation_enabled_gauge = prometheus::Gauge::new(
            "cortex_query_scheduler_queue_reservation_enabled",
            "1 when queue reservation is enabled on this query-scheduler, 0 otherwise.",
        )
        .map_err(|e| e.to_string())?;
        if queue_reservation_enabled {
            queue_reservation_enabled_gauge.set(1.0);
        }
        let max_outstanding_gauge = prometheus::Gauge::new(
            "cortex_query_scheduler_max_outstanding_requests_per_tenant",
            "Maximum number of outstanding requests per tenant on this query-scheduler, set by -query-scheduler.max-outstanding-requests-per-tenant.",
        )
        .map_err(|e| e.to_string())?;
        max_outstanding_gauge.set(max_outstanding_per_tenant as f64);
        let reservation_slots = Histogram::with_opts(
            prometheus::HistogramOpts::new(
                "cortex_query_scheduler_reservation_slots",
                "Number of queue slots that each accepted queue reservation holds, observed when the reservation opens.",
            )
            .buckets(mimir_common::native_histogram::exponential_buckets(
                1.0, 2.0, 11,
            )),
        )
        .map_err(|e| e.to_string())?;
        let idle_slots = IdleSlotsGauge::new(
            "cortex_query_scheduler_reservation_idle_slots",
            "Number of queue slots that open reservations hold and no queued sub-request uses. These slots count towards the per-tenant queue cap.",
        );
        let queue_duration = NativeHistogramVec::new(
            NativeHistogramOpts::new(
                "cortex_query_scheduler_queue_duration_seconds",
                "Time spent by requests in queue before getting picked up by a querier.",
            )
            .buckets(vec![
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0,
            ])
            .native(1.1, 100, Duration::from_secs(3600)),
            &["user", "additional_queue_dimensions"],
        )
        .map_err(|e| e.to_string())?;
        let connected_querier_value = Arc::new(AtomicU64::new(0));
        let connected_frontend_value = Arc::new(AtomicU64::new(0));
        let querier_value_for_gauge = connected_querier_value.clone();
        let frontend_value_for_gauge = connected_frontend_value.clone();
        let connected_querier_clients = GaugeFunc::new(
            "cortex_query_scheduler_connected_querier_clients",
            "Number of querier worker clients currently connected to the query-scheduler.",
            move || f64::from_bits(querier_value_for_gauge.load(Ordering::Acquire)),
        )?;
        let connected_frontend_clients = GaugeFunc::new(
            "cortex_query_scheduler_connected_frontend_clients",
            "Number of query-frontend worker clients currently connected to the query-scheduler.",
            move || f64::from_bits(frontend_value_for_gauge.load(Ordering::Acquire)),
        )?;
        let queue_rejected_reservations = CounterVec::new(
            Opts::new(
                "cortex_query_scheduler_reservations_rejected_total",
                "Total number of queue reservations that the query-scheduler rejected, by reason: disabled, invalid, slots_above_limit, duplicate or per_tenant_limit. Only per_tenant_limit replies with the retryable 429. The user label is empty for a tenant ID that is not valid.",
            )
            .const_labels(HashMap::from([(
                "reason".to_string(),
                "per_tenant_limit".to_string(),
            )])),
            &["user"],
        )
        .map_err(|e| e.to_string())?;
        let inflight_requests = Summary::with_opts(SummaryOpts {
            objectives: SUMMARY_OBJECTIVES.to_vec(),
            max_age: Duration::from_secs(60),
            age_buckets: 6,
            ..SummaryOpts::new(
                "cortex_query_scheduler_inflight_requests",
                "Number of inflight requests (either queued or processing) sampled at a regular interval. Quantile buckets keep track of inflight requests over the last 60s.",
            )
        })
        .map_err(|e| e.to_string())?;
        Ok(Self {
            queue_length,
            max_queue_length,
            discarded_requests,
            cancelled_requests,
            querier_request_failures,
            frontend_error_forwards,
            queue_duration,
            inflight_requests,
            queue_max_wait,
            invalid_cluster_validation,
            reservations_closed,
            rejected_reservations,
            queue_reservation_enabled: queue_reservation_enabled_gauge,
            max_outstanding_requests_per_tenant: max_outstanding_gauge,
            reservation_slots,
            idle_slots,
            enqueue_duration,
            querier_inflight_requests,
            connected_querier_clients,
            connected_frontend_clients,
            connected_querier_value,
            connected_frontend_value,
            queue_rejected_reservations,
        })
    }

    pub fn reservation_metrics(&self) -> ReservationMetrics {
        ReservationMetrics {
            slots: self.reservation_slots.clone(),
            rejected: self.queue_rejected_reservations.clone(),
            idle_slots: self.idle_slots.clone(),
        }
    }

    pub fn reservation_rejected_counter(&self) -> &CounterVec {
        &self.queue_rejected_reservations
    }

    pub fn register(&self, reg: Option<&Registry>) -> Result<(), String> {
        let Some(reg) = reg else {
            return Ok(());
        };
        let mut collectors: Vec<Box<dyn Collector>> = vec![
            Box::new(self.queue_length.clone()),
            Box::new(self.discarded_requests.clone()),
            Box::new(self.cancelled_requests.clone()),
            Box::new(self.querier_request_failures.clone()),
            Box::new(self.frontend_error_forwards.clone()),
            Box::new(self.enqueue_duration.clone()),
            Box::new(self.querier_inflight_requests.as_ref().clone()),
            Box::new(self.invalid_cluster_validation.clone()),
            Box::new(self.reservations_closed.clone()),
            Box::new(self.rejected_reservations.clone()),
            Box::new(self.queue_reservation_enabled.clone()),
            Box::new(self.max_outstanding_requests_per_tenant.clone()),
            Box::new(self.reservation_slots.clone()),
            Box::new(self.idle_slots.clone()),
            Box::new(self.queue_duration.clone()),
            Box::new(self.inflight_requests.clone()),
            Box::new(self.connected_querier_clients.clone()),
            Box::new(self.connected_frontend_clients.clone()),
        ];
        if let Some(max_queue_length) = &self.max_queue_length {
            collectors.push(Box::new(max_queue_length.clone()));
        }
        if let Some(queue_max_wait) = &self.queue_max_wait {
            collectors.push(Box::new(queue_max_wait.clone()));
        }
        for collector in collectors {
            reg.register(collector).map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    pub fn set_connection_gauges(&self, querier: f64, frontend: f64) {
        self.connected_querier_value
            .store(querier.to_bits(), Ordering::Release);
        self.connected_frontend_value
            .store(frontend.to_bits(), Ordering::Release);
    }

    pub fn cleanup_for_inactive_user(&self, user: &str) {
        let _ = self.queue_length.remove_label_values(&[user]);
        if let Some(max_queue_length) = &self.max_queue_length {
            max_queue_length.delete_tenant(user);
        }
        let _ = self.discarded_requests.remove_label_values(&[user]);
        for stage in ["queued", "dispatched"] {
            for reason in ["frontend_cancelled", "frontend_disconnected"] {
                let _ = self
                    .cancelled_requests
                    .remove_label_values(&[user, stage, reason]);
            }
        }
        let _ = self.querier_request_failures.remove_label_values(&[user]);
        let _ = self
            .queue_rejected_reservations
            .remove_label_values(&[user]);
        for reason in [
            "disabled",
            "invalid",
            "slots_above_limit",
            "duplicate",
            "per_tenant_limit",
        ] {
            let _ = self
                .rejected_reservations
                .remove_label_values(&[user, reason]);
        }
        for outcome in ["completed", "aborted", "timed_out", "frontend_disconnected"] {
            let _ = self
                .reservations_closed
                .remove_label_values(&[user, outcome]);
        }
    }
}

#[allow(dead_code)]
fn label_pairs(labels: &[(&str, &str)]) -> Vec<LabelPair> {
    labels
        .iter()
        .map(|(name, value)| {
            let mut pair = LabelPair::default();
            pair.set_name((*name).to_string());
            pair.set_value((*value).to_string());
            pair
        })
        .collect()
}
