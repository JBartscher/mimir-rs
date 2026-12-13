//! Test helpers for executing queries against in-memory storage.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/test.go and the
//! Prometheus promqltest loaded-storage helpers.

use std::sync::Arc;

use mimir_promql::{new_parser, FloatHistogram as ParsedHistogram, Parser};
use mimir_proto::client::streaming::{
    InflightMemoryConsumptionTracker, MemoryConsumptionTracker, QueryMetrics,
};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::Labels;

use crate::engine::{Engine, QueryTracker};
use crate::expression::{EngineOptions, QueryLimits};
use crate::operators::selectors::{MemorySeries, MemoryStorage, Storage, StorageSample};
use crate::query::Query;
use crate::result::QueryResult;

pub fn parse_series(series_description: &str) -> Result<(Labels, Vec<StorageSample>), String> {
    let (labels, samples) = parse_series_with_positions(series_description)?;
    Ok((labels, samples.into_iter().flatten().collect()))
}

fn parse_series_with_positions(
    series_description: &str,
) -> Result<(Labels, Vec<Option<StorageSample>>), String> {
    let mut options = mimir_promql::promqlext::new_promql_parser_options();
    options.enable_unquoted_utf8_names = true;
    let parser = new_parser(options);
    let (labels, values, result) = parser.parse_series_desc(series_description);
    result.map_err(|error| format!("{error:?}"))?;
    let labels = labels.ok_or_else(|| "series description has no labels".to_string())?;
    let values = values.ok_or_else(|| "series description has no values".to_string())?;
    let samples = values
        .into_iter()
        .map(|value| {
            if value.omitted {
                None
            } else if let Some(histogram) = value.histogram {
                Some(StorageSample::Histogram(crate::types::HPoint::new(
                    0,
                    Some(Arc::new(convert_histogram(histogram))),
                )))
            } else {
                Some(StorageSample::Float(crate::types::FPoint::new(
                    0,
                    value.value,
                )))
            }
        })
        .collect();
    Ok((labels, samples))
}

fn convert_histogram(histogram: ParsedHistogram) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: match histogram.counter_reset_hint {
            mimir_promql::parse::CounterResetHint::Unknown => CounterResetHint::UnknownCounterReset,
            mimir_promql::parse::CounterResetHint::CounterReset => CounterResetHint::CounterReset,
            mimir_promql::parse::CounterResetHint::NotCounterReset => {
                CounterResetHint::NotCounterReset
            }
            mimir_promql::parse::CounterResetHint::GaugeType => CounterResetHint::GaugeType,
        },
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count: histogram.zero_count,
        count: histogram.count,
        sum: histogram.sum,
        positive_spans: histogram
            .positive_spans
            .into_iter()
            .map(convert_span)
            .collect(),
        negative_spans: histogram
            .negative_spans
            .into_iter()
            .map(convert_span)
            .collect(),
        positive_buckets: histogram.positive_buckets,
        negative_buckets: histogram.negative_buckets,
        custom_values: histogram.custom_values,
    }
}

fn convert_span(span: mimir_promql::Span) -> HistogramSpan {
    HistogramSpan {
        offset: span.offset,
        length: span.length,
    }
}

/// Parses a Prometheus promqltest "load" block into a memory-backed storage.
pub fn load(data: &str) -> Result<MemoryStorage, String> {
    let mut interval_ms = None;
    let mut series = Vec::new();
    for raw_line in data.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("load") {
            interval_ms = Some(parse_duration_ms(rest.trim())?);
            continue;
        }
        let interval_ms =
            interval_ms.ok_or_else(|| "series encountered before load interval".to_string())?;
        let (labels, samples) = parse_series_with_positions(line)?;
        let samples = samples
            .into_iter()
            .enumerate()
            .filter_map(|(index, sample)| {
                let mut sample = sample?;
                match &mut sample {
                    StorageSample::Float(point) => point.t = index as i64 * interval_ms,
                    StorageSample::Histogram(point) => point.t = index as i64 * interval_ms,
                }
                Some(sample)
            })
            .collect();
        series.push(Arc::new(MemorySeries::new(labels, samples))
            as Arc<dyn crate::operators::selectors::StorageSeries>);
    }
    Ok(MemoryStorage::new(series))
}

pub fn loaded_storage(data: &str) -> Result<MemoryStorage, String> {
    load(data)
}

pub fn memory_storage_from_load(data: &str) -> Result<Arc<dyn Storage>, String> {
    Ok(Arc::new(load(data)?))
}

pub fn parse_duration_ms(value: &str) -> Result<i64, String> {
    if let Some(milliseconds) = value.strip_suffix("ms") {
        return milliseconds
            .parse::<i64>()
            .map_err(|_| format!("invalid duration {value:?}"));
    }
    if let Some(seconds) = value.strip_suffix('s') {
        let seconds = seconds
            .parse::<i64>()
            .map_err(|_| format!("invalid duration {value:?}"))?;
        return Ok(seconds.saturating_mul(1000));
    }
    if let Some(minutes) = value.strip_suffix('m') {
        let minutes = minutes
            .parse::<i64>()
            .map_err(|_| format!("invalid duration {value:?}"))?;
        return Ok(minutes.saturating_mul(60_000));
    }
    if let Some(hours) = value.strip_suffix('h') {
        let hours = hours
            .parse::<i64>()
            .map_err(|_| format!("invalid duration {value:?}"))?;
        return Ok(hours.saturating_mul(3_600_000));
    }
    Err(format!("unsupported duration {value:?}"))
}

pub struct TestEngine {
    engine: Engine,
    storage: Arc<dyn Storage>,
    options: EngineOptions,
    limits: QueryLimits,
}

impl TestEngine {
    pub fn new(data: &str) -> Result<Self, String> {
        Self::from_storage(Arc::new(load(data)?))
    }

    pub fn from_storage(storage: Arc<dyn Storage>) -> Result<Self, String> {
        let options = EngineOptions::default();
        let limits = QueryLimits::default();
        let engine = Engine::new(options.clone(), limits.clone())?;
        Ok(Self {
            engine,
            storage,
            options,
            limits,
        })
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    pub fn engine_mut(&mut self) -> &mut Engine {
        &mut self.engine
    }

    pub fn storage(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.storage)
    }

    pub fn options(&self) -> &EngineOptions {
        &self.options
    }

    pub fn limits(&self) -> &QueryLimits {
        &self.limits
    }

    pub fn set_options(&mut self, options: EngineOptions) -> Result<(), String> {
        self.options = options;
        self.rebuild_engine()
    }

    pub fn set_limits(&mut self, limits: QueryLimits) -> Result<(), String> {
        self.limits = limits;
        self.rebuild_engine()
    }

    pub fn rebuild_engine(&mut self) -> Result<(), String> {
        self.engine = Engine::new(self.options.clone(), self.limits.clone())?;
        Ok(())
    }

    pub fn with_options(mut self, options: EngineOptions) -> Self {
        self.options = options;
        if let Ok(engine) = Engine::new(self.options.clone(), self.limits.clone()) {
            self.engine = engine;
        }
        self
    }

    pub fn with_limits(mut self, limits: QueryLimits) -> Self {
        self.limits = limits;
        if let Ok(engine) = Engine::new(self.options.clone(), self.limits.clone()) {
            self.engine = engine;
        }
        self
    }

    pub fn with_query_metrics(mut self, metrics: Arc<QueryMetrics>) -> Self {
        self.engine = self.engine.clone().with_query_metrics(metrics);
        self
    }

    pub fn with_memory_tracker_factory(
        mut self,
        factory: Arc<InflightMemoryConsumptionTracker>,
    ) -> Self {
        self.engine = self.engine.clone().with_memory_tracker_factory(factory);
        self
    }

    pub fn with_active_query_tracker(mut self, tracker: Arc<dyn QueryTracker>) -> Self {
        self.engine = self.engine.clone().with_active_query_tracker(tracker);
        self
    }

    pub fn eval_instant(&self, expression: &str, time_ms: i64) -> QueryResult {
        eval_instant(&self.engine, Arc::clone(&self.storage), expression, time_ms)
    }

    pub fn eval_range(
        &self,
        expression: &str,
        start_ms: i64,
        end_ms: i64,
        interval_ms: i64,
    ) -> QueryResult {
        eval_range(
            &self.engine,
            Arc::clone(&self.storage),
            expression,
            start_ms,
            end_ms,
            interval_ms,
        )
    }

    pub fn instant_query(&self, expression: &str, time_ms: i64) -> Result<Query, String> {
        self.engine
            .new_instant_query(Arc::clone(&self.storage), expression, time_ms)
    }

    pub fn range_query(
        &self,
        expression: &str,
        start_ms: i64,
        end_ms: i64,
        interval_ms: i64,
    ) -> Result<Query, String> {
        self.engine.new_range_query(
            Arc::clone(&self.storage),
            expression,
            start_ms,
            end_ms,
            interval_ms,
        )
    }

    pub fn new_memory_tracker(&self) -> Arc<MemoryConsumptionTracker> {
        Arc::new(MemoryConsumptionTracker::unlimited())
    }
}

pub fn eval_instant(
    engine: &Engine,
    storage: Arc<dyn Storage>,
    expression: &str,
    time_ms: i64,
) -> QueryResult {
    match engine.new_instant_query(storage, expression, time_ms) {
        Ok(mut query) => {
            let result = query.exec();
            query.close();
            result
        }
        Err(error) => QueryResult {
            error: Some(error),
            ..QueryResult::default()
        },
    }
}

pub fn eval_range(
    engine: &Engine,
    storage: Arc<dyn Storage>,
    expression: &str,
    start_ms: i64,
    end_ms: i64,
    interval_ms: i64,
) -> QueryResult {
    match engine.new_range_query(storage, expression, start_ms, end_ms, interval_ms) {
        Ok(mut query) => {
            let result = query.exec();
            query.close();
            result
        }
        Err(error) => QueryResult {
            error: Some(error),
            ..QueryResult::default()
        },
    }
}
