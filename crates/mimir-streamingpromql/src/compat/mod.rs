//! Compatibility helpers for falling back to another PromQL engine.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/compat.

pub mod errors;

pub use errors::{NotSupportedError, NOT_SUPPORTED_BY_STREAMING_ENGINE};

use prometheus::{Counter, CounterVec, Opts, Registry};

pub const FORCE_FALLBACK_HEADER_NAME: &str = "X-Mimir-Force-Prometheus-Engine";
pub const FALLBACK_FORCED_BY_HTTP_HEADER: &str = "fallback forced by HTTP header";

#[derive(Clone, Debug, Default)]
pub struct CompatContext {
    force_fallback: bool,
}

impl CompatContext {
    pub fn background() -> Self {
        Self::default()
    }

    pub fn with_force_fallback_enabled(&self) -> Self {
        let mut ctx = self.clone();
        ctx.force_fallback = true;
        ctx
    }

    pub fn is_force_fallback_enabled(&self) -> bool {
        self.force_fallback
    }
}

#[derive(Clone, Debug, Default)]
pub struct HttpHeaderCarrier {
    values: std::collections::BTreeMap<String, Vec<String>>,
}

impl HttpHeaderCarrier {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.values.insert(name.into(), vec![value.into()]);
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.values
            .get(name)
            .and_then(|values| values.first())
            .map(String::as_str)
    }

    pub fn as_map(&self) -> &std::collections::BTreeMap<String, Vec<String>> {
        &self.values
    }
}

pub trait EngineFallbackExtractor {
    fn extract_from_carrier(
        &self,
        ctx: CompatContext,
        carrier: &std::collections::BTreeMap<String, Vec<String>>,
    ) -> Result<CompatContext, String>;
}

#[derive(Clone, Debug, Default)]
pub struct MimirEngineFallbackExtractor;

impl EngineFallbackExtractor for MimirEngineFallbackExtractor {
    fn extract_from_carrier(
        &self,
        mut ctx: CompatContext,
        carrier: &std::collections::BTreeMap<String, Vec<String>>,
    ) -> Result<CompatContext, String> {
        if let Some(value) = carrier
            .get(FORCE_FALLBACK_HEADER_NAME)
            .and_then(|values| values.first())
        {
            if value != "true" {
                return Err(format!(
                    "invalid value '{value}' for '{FORCE_FALLBACK_HEADER_NAME}' header, must be exactly 'true' or not set"
                ));
            }
            ctx = ctx.with_force_fallback_enabled();
        }
        Ok(ctx)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EngineError {
    NotSupported(String),
    Other(String),
}

impl From<NotSupportedError> for EngineError {
    fn from(value: NotSupportedError) -> Self {
        Self::NotSupported(value.reason)
    }
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotSupported(reason) => {
                write!(f, "{NOT_SUPPORTED_BY_STREAMING_ENGINE}: {reason}")
            }
            Self::Other(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for EngineError {}

pub trait QueryEngine {
    type Query;

    fn new_instant_query(
        &mut self,
        ctx: &CompatContext,
        expr: &str,
    ) -> Result<Self::Query, EngineError>;

    fn new_range_query(
        &mut self,
        ctx: &CompatContext,
        expr: &str,
        start_ms: i64,
        end_ms: i64,
        interval_ms: i64,
    ) -> Result<Self::Query, EngineError>;
}

pub struct EngineWithFallback<P, F>
where
    P: QueryEngine,
    F: QueryEngine<Query = P::Query>,
{
    preferred: P,
    fallback: F,
    supported_queries: Option<Counter>,
    unsupported_queries: Option<CounterVec>,
}

impl<P, F> EngineWithFallback<P, F>
where
    P: QueryEngine,
    F: QueryEngine<Query = P::Query>,
{
    pub fn new(preferred: P, fallback: F, registry: Option<&Registry>) -> Self {
        let supported_queries = Counter::with_opts(Opts::new(
            "cortex_mimir_query_engine_supported_queries_total",
            "Total number of queries that were supported by the Mimir query engine.",
        ))
        .ok();
        let unsupported_queries = CounterVec::new(
            Opts::new(
                "cortex_mimir_query_engine_unsupported_queries_total",
                "Total number of queries that were not supported by the Mimir query engine and so fell back to Prometheus' engine.",
            ),
            &["reason"],
        )
        .ok();

        if let Some(registry) = registry {
            if let Some(counter) = &supported_queries {
                let _ = registry.register(Box::new(counter.clone()));
            }
            if let Some(counter) = &unsupported_queries {
                let _ = registry.register(Box::new(counter.clone()));
            }
        }

        Self {
            preferred,
            fallback,
            supported_queries,
            unsupported_queries,
        }
    }

    pub fn supported_queries(&self) -> Option<&Counter> {
        self.supported_queries.as_ref()
    }

    pub fn unsupported_queries(&self) -> Option<&CounterVec> {
        self.unsupported_queries.as_ref()
    }

    fn record_supported(&self) {
        if let Some(counter) = &self.supported_queries {
            counter.inc();
        }
    }

    fn record_unsupported(&self, reason: &str) {
        if let Some(counter) = &self.unsupported_queries {
            counter.with_label_values(&[reason]).inc();
        }
    }

    pub fn new_instant_query(
        &mut self,
        ctx: &CompatContext,
        expr: &str,
    ) -> Result<P::Query, EngineError> {
        if ctx.is_force_fallback_enabled() {
            self.record_unsupported(FALLBACK_FORCED_BY_HTTP_HEADER);
            return self.fallback.new_instant_query(ctx, expr);
        }

        match self.preferred.new_instant_query(ctx, expr) {
            Ok(query) => {
                self.record_supported();
                Ok(query)
            }
            Err(EngineError::NotSupported(reason)) => {
                self.record_unsupported(&reason);
                self.fallback.new_instant_query(ctx, expr)
            }
            Err(err) => Err(err),
        }
    }

    pub fn new_range_query(
        &mut self,
        ctx: &CompatContext,
        expr: &str,
        start_ms: i64,
        end_ms: i64,
        interval_ms: i64,
    ) -> Result<P::Query, EngineError> {
        if ctx.is_force_fallback_enabled() {
            self.record_unsupported(FALLBACK_FORCED_BY_HTTP_HEADER);
            return self
                .fallback
                .new_range_query(ctx, expr, start_ms, end_ms, interval_ms);
        }

        match self
            .preferred
            .new_range_query(ctx, expr, start_ms, end_ms, interval_ms)
        {
            Ok(query) => {
                self.record_supported();
                Ok(query)
            }
            Err(EngineError::NotSupported(reason)) => {
                self.record_unsupported(&reason);
                self.fallback
                    .new_range_query(ctx, expr, start_ms, end_ms, interval_ms)
            }
            Err(err) => Err(err),
        }
    }
}
