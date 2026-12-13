//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/metrics, plus the
//! optimization pass metrics registered by github.com/grafana/mimir/pkg/streamingpromql/planning.go
//! NewQueryPlanner (optimize/ast/reduce_matchers.go, optimize/plan/eliminate_deduplicate_and_merge.go,
//! optimize/plan/remove_statically_empty_expressions.go,
//! optimize/plan/commonsubexpressionelimination/optimization_pass.go,
//! optimize/plan/multiaggregation/optimization_pass.go).

use std::collections::HashMap;

use prometheus::{Counter, CounterVec, Opts, Registry};

#[derive(Clone)]
pub struct MetricsTracker {
    pub step_invariant_tracker: StepInvariantExpressionMetricsTracker,
    pub optimization_passes: OptimizationPassMetrics,
}

/// The attempted/modified counter pair of a single optimization pass.
#[derive(Clone)]
pub struct PassCounters {
    pub attempts: Counter,
    pub modified: Counter,
}

impl PassCounters {
    fn new(
        registry: &Registry,
        const_labels: &HashMap<String, String>,
        attempts: (&str, &str),
        modified: (&str, &str),
    ) -> Self {
        Self {
            attempts: register_counter(registry, const_labels, attempts.0, attempts.1),
            modified: register_counter(registry, const_labels, modified.0, modified.1),
        }
    }

    pub fn record(&self, modified: bool) {
        self.attempts.inc();
        if modified {
            self.modified.inc();
        }
    }
}

#[derive(Clone)]
pub struct CommonSubexpressionEliminationMetrics {
    pub duplication_nodes_introduced: Counter,
    pub duplicate_selectors_eliminated: Counter,
    pub subset_selectors_eliminated: Counter,
    pub selectors_inspected: Counter,
}

#[derive(Clone)]
pub struct MultiAggregationMetrics {
    pub aggregation_nodes_replaced: Counter,
    pub duplicate_nodes_examined: Counter,
    pub duplicate_nodes_replaced: Counter,
}

/// Which optimization passes NewQueryPlanner registers (and so which metrics exist).
#[derive(Clone, Copy, Debug, Default)]
pub struct EnabledOptimizationPasses {
    pub reduce_matchers: bool,
    pub eliminate_deduplicate_and_merge: bool,
    pub remove_statically_empty_expressions: bool,
    pub common_subexpression_elimination: bool,
    pub multi_aggregation: bool,
}

#[derive(Clone, Default)]
pub struct OptimizationPassMetrics {
    pub reduce_matchers: Option<PassCounters>,
    pub eliminate_dedupe: Option<PassCounters>,
    pub remove_statically_empty_expressions: Option<PassCounters>,
    pub common_subexpression_elimination: Option<CommonSubexpressionEliminationMetrics>,
    pub multi_aggregation: Option<MultiAggregationMetrics>,
}

impl OptimizationPassMetrics {
    pub fn new(
        registry: &Registry,
        const_labels: &HashMap<String, String>,
        enabled: EnabledOptimizationPasses,
    ) -> Self {
        let reduce_matchers = enabled.reduce_matchers.then(|| {
            PassCounters::new(
                registry,
                const_labels,
                (
                    "cortex_mimir_query_engine_reduce_matchers_attempted_total",
                    "Total number of queries that the optimization pass has attempted to reduce matchers for.",
                ),
                (
                    "cortex_mimir_query_engine_reduce_matchers_modified_total",
                    "Total number of queries where the optimization pass has been able to reduce matchers for.",
                ),
            )
        });
        let eliminate_dedupe = enabled.eliminate_deduplicate_and_merge.then(|| {
            PassCounters::new(
                registry,
                const_labels,
                (
                    "cortex_mimir_query_engine_eliminate_dedupe_attempted_total",
                    "Total number of queries that the optimization pass has attempted to eliminate DeduplicateAndMerge nodes for.",
                ),
                (
                    "cortex_mimir_query_engine_eliminate_dedupe_modified_total",
                    "Total number of queries where the optimization pass has been able to eliminate DeduplicateAndMerge nodes for.",
                ),
            )
        });
        let remove_statically_empty_expressions = enabled.remove_statically_empty_expressions.then(|| {
            PassCounters::new(
                registry,
                const_labels,
                (
                    "cortex_mimir_query_engine_remove_statically_empty_expressions_attempted_total",
                    "Total number of queries that the optimization pass has attempted to skip statically empty expressions for.",
                ),
                (
                    "cortex_mimir_query_engine_remove_statically_empty_expressions_modified_total",
                    "Total number of queries where the optimization pass has replaced one or more statically empty expressions with a no-op.",
                ),
            )
        });
        let common_subexpression_elimination = enabled.common_subexpression_elimination.then(|| {
            let eliminated = CounterVec::new(
                Opts::new(
                    "cortex_mimir_query_engine_common_subexpression_elimination_selectors_eliminated_total",
                    "Number of selectors eliminated by the common subexpression elimination optimization pass.",
                )
                .const_labels(const_labels.clone()),
                &["reason"],
            )
            .expect("valid counter vec options");
            let _ = registry.register(Box::new(eliminated.clone()));
            CommonSubexpressionEliminationMetrics {
                duplication_nodes_introduced: register_counter(
                    registry,
                    const_labels,
                    "cortex_mimir_query_engine_common_subexpression_elimination_duplication_nodes_introduced_total",
                    "Number of duplication nodes introduced by the common subexpression elimination optimization pass.",
                ),
                duplicate_selectors_eliminated: eliminated.with_label_values(&["duplicate"]),
                subset_selectors_eliminated: eliminated.with_label_values(&["subset"]),
                selectors_inspected: register_counter(
                    registry,
                    const_labels,
                    "cortex_mimir_query_engine_common_subexpression_elimination_selectors_inspected_total",
                    "Number of selectors inspected by the common subexpression elimination optimization pass, before elimination.",
                ),
            }
        });
        let multi_aggregation = enabled.multi_aggregation.then(|| MultiAggregationMetrics {
            aggregation_nodes_replaced: register_counter(
                registry,
                const_labels,
                "cortex_mimir_query_engine_multiaggregation_aggregation_nodes_replaced_total",
                "Number of aggregation nodes replaced by multi-aggregation consumer nodes by the multi-aggregation optimization pass.",
            ),
            duplicate_nodes_examined: register_counter(
                registry,
                const_labels,
                "cortex_mimir_query_engine_multiaggregation_duplicate_nodes_examined_total",
                "Number of duplicate nodes examined by the multi-aggregation optimization pass.",
            ),
            duplicate_nodes_replaced: register_counter(
                registry,
                const_labels,
                "cortex_mimir_query_engine_multiaggregation_duplicate_nodes_replaced_total",
                "Number of duplicate nodes replaced by multi-aggregation group nodes by the multi-aggregation optimization pass.",
            ),
        });
        Self {
            reduce_matchers,
            eliminate_dedupe,
            remove_statically_empty_expressions,
            common_subexpression_elimination,
            multi_aggregation,
        }
    }
}

fn register_counter(
    registry: &Registry,
    const_labels: &HashMap<String, String>,
    name: &str,
    help: &str,
) -> Counter {
    let counter = Counter::with_opts(Opts::new(name, help).const_labels(const_labels.clone()))
        .expect("valid counter options");
    let _ = registry.register(Box::new(counter.clone()));
    counter
}

#[derive(Clone)]
pub struct StepInvariantExpressionMetricsTracker {
    nodes: Counter,
    steps: Counter,
}

impl MetricsTracker {
    pub fn new(registry: &Registry) -> Self {
        Self::new_with_const_labels(registry, HashMap::new())
    }

    pub fn new_with_const_labels(
        registry: &Registry,
        const_labels: HashMap<String, String>,
    ) -> Self {
        let nodes = Counter::with_opts(
            prometheus::Opts::new(
                "cortex_mimir_query_engine_step_invariant_nodes_total",
                "Total number of step invariant nodes.",
            )
            .const_labels(const_labels.clone()),
        )
        .unwrap_or_else(|_| {
            Counter::with_opts(prometheus::Opts::new("step_invariant_nodes_total", ""))
                .unwrap_or_else(|_| unreachable!())
        });
        let steps = Counter::with_opts(
            prometheus::Opts::new(
                "cortex_mimir_query_engine_step_invariant_steps_saved_total",
                "Total number of steps which were saved from being evaluated due to step invariant handling.",
            )
            .const_labels(const_labels),
        )
        .unwrap_or_else(|_| {
            Counter::with_opts(prometheus::Opts::new("step_invariant_steps_saved_total", ""))
                .unwrap_or_else(|_| unreachable!())
        });
        let _ = registry.register(Box::new(nodes.clone()));
        let _ = registry.register(Box::new(steps.clone()));
        Self {
            step_invariant_tracker: StepInvariantExpressionMetricsTracker { nodes, steps },
            optimization_passes: OptimizationPassMetrics::default(),
        }
    }

    pub fn with_optimization_passes(mut self, passes: OptimizationPassMetrics) -> Self {
        self.optimization_passes = passes;
        self
    }
}

/// Runs `f` with the optimization pass metrics of the planner currently building a plan, if any.
pub fn with_optimization_pass_metrics(f: impl FnOnce(&OptimizationPassMetrics)) {
    STEP_INVARIANT_TRACKER.with(|slot| {
        if let Some(tracker) = slot.borrow().as_ref() {
            f(&tracker.optimization_passes);
        }
    });
}

pub fn new_metrics_tracker(registry: &Registry) -> MetricsTracker {
    MetricsTracker::new(registry)
}

pub fn new_metrics_tracker_with_const_labels(
    registry: &Registry,
    const_labels: HashMap<String, String>,
) -> MetricsTracker {
    MetricsTracker::new_with_const_labels(registry, const_labels)
}

thread_local! {
    static STEP_INVARIANT_TRACKER: std::cell::RefCell<Option<MetricsTracker>> = const { std::cell::RefCell::new(None) };
}

pub fn with_metrics_tracker<T>(tracker: Option<MetricsTracker>, f: impl FnOnce() -> T) -> T {
    STEP_INVARIANT_TRACKER.with(|slot| {
        let previous = slot.replace(tracker);
        let result = f();
        slot.replace(previous);
        result
    })
}

pub fn record_step_invariant_expression(step_count: usize) {
    STEP_INVARIANT_TRACKER.with(|slot| {
        if let Some(tracker) = slot.borrow().as_ref() {
            tracker
                .step_invariant_tracker
                .on_step_invariant_expression_added(step_count);
        }
    });
}

impl StepInvariantExpressionMetricsTracker {
    pub fn on_step_invariant_expression_added(&self, step_count: usize) {
        self.nodes.inc();
        self.steps.inc_by(step_count.saturating_sub(1) as f64);
    }

    pub fn nodes(&self) -> f64 {
        self.nodes.get()
    }

    pub fn steps(&self) -> f64 {
        self.steps.get()
    }
}
