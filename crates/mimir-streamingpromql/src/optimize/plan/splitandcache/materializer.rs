//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/node.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::optimize::plan::node::PlanNode;
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange};
use crate::types::operator::{
    Error, InstantVectorOperator, Matcher, Operator, OperatorEvaluationStats, PrepareParams,
    SeriesOperator,
};
use crate::types::Annotations;

use super::split_operator::{SplitRange, TimeRangeSplitOperator};

pub const FIVE_MINUTES_MS: i64 = 5 * 60 * 1000;

#[derive(Clone, Debug)]
pub struct MaterializedSplit {
    pub ranges: Vec<QueryTimeRange>,
    pub operator: MaterializedSplitOperator,
}

#[derive(Clone)]
pub enum MaterializedSplitOperator {
    Single(Arc<std::sync::Mutex<Box<dyn InstantVectorOperator>>>),
    Split(Arc<std::sync::Mutex<TimeRangeSplitOperator>>),
}

impl std::fmt::Debug for MaterializedSplitOperator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Single(_) => f.write_str("single operator"),
            Self::Split(_) => f.write_str("time range split operator"),
        }
    }
}

pub trait SplitNodeMaterializer {
    fn materialize(
        &mut self,
        inner: &PlanNode,
        time_range: QueryTimeRange,
    ) -> Result<Box<dyn InstantVectorOperator>, Error>;
}

pub struct TimeRangeSplitMaterializer {
    pub splitting_enabled: bool,
    pub split_queries_count: u64,
    pub split_requests_count: u64,
}

impl Default for TimeRangeSplitMaterializer {
    fn default() -> Self {
        Self {
            splitting_enabled: true,
            split_queries_count: 0,
            split_requests_count: 0,
        }
    }
}

impl TimeRangeSplitMaterializer {
    pub fn new(splitting_enabled: bool) -> Self {
        Self {
            splitting_enabled,
            ..Self::default()
        }
    }

    pub fn materialize(
        &mut self,
        inner: &PlanNode,
        time_range: QueryTimeRange,
        split_interval_ms: i64,
        tracker: Arc<MemoryConsumptionTracker>,
        materializer: &mut dyn SplitNodeMaterializer,
    ) -> Result<MaterializedSplit, Error> {
        if !self.splitting_enabled {
            return Err(
                "attempted to materialize a TimeRangeSplit node, but splitting is disabled".into(),
            );
        }
        let ranges = materialize_split_ranges(time_range, split_interval_ms)?;
        self.split_queries_count += ranges.len() as u64;
        self.split_requests_count += 1;

        let mut split_ranges = Vec::with_capacity(ranges.len());
        for range in &ranges {
            let operator = materializer.materialize(inner, *range)?;
            split_ranges.push(SplitRange::new(operator, Arc::clone(&tracker)));
        }

        let operator = if split_ranges.len() == 1 {
            let range = split_ranges.pop().ok_or_else(|| {
                Error::from("split materializer produced no ranges for a single-range plan")
            })?;
            MaterializedSplitOperator::Single(Arc::new(std::sync::Mutex::new(
                range.into_operator(),
            )))
        } else {
            MaterializedSplitOperator::Split(Arc::new(std::sync::Mutex::new(
                TimeRangeSplitOperator::new(split_ranges, tracker, time_range),
            )))
        };

        Ok(MaterializedSplit { ranges, operator })
    }
}

pub fn next_interval_boundary(t: i64, step_ms: i64, interval_ms: i64) -> i64 {
    let start_of_next_interval = (t / interval_ms + 1) * interval_ms;
    let mut target = start_of_next_interval - (start_of_next_interval - t) % step_ms;
    if target == start_of_next_interval {
        target -= step_ms;
    }
    target
}

pub fn materialize_split_ranges(
    time_range: QueryTimeRange,
    split_interval_ms: i64,
) -> Result<Vec<QueryTimeRange>, Error> {
    if split_interval_ms <= 0 {
        return Err("split interval must be positive".into());
    }
    if time_range.interval_milliseconds <= 0 {
        return Err("query step must be positive".into());
    }
    if time_range.is_instant || time_range.start_t > time_range.end_t {
        return Ok(vec![time_range]);
    }

    let mut ranges = Vec::new();
    let mut start = time_range.start_t;
    while start <= time_range.end_t {
        let mut end =
            next_interval_boundary(start, time_range.interval_milliseconds, split_interval_ms)
                .min(time_range.end_t);
        if end + time_range.interval_milliseconds == time_range.end_t
            && time_range.interval_milliseconds <= FIVE_MINUTES_MS
        {
            end = time_range.end_t;
        }
        ranges.push(QueryTimeRange::new_range(
            start,
            end,
            time_range.interval_milliseconds,
        ));
        start = end + time_range.interval_milliseconds;
    }
    Ok(ranges)
}

pub struct TimeRangeSplitOperatorAdapter {
    inner: TimeRangeSplitOperator,
}

impl TimeRangeSplitOperatorAdapter {
    pub fn new(inner: TimeRangeSplitOperator) -> Self {
        Self { inner }
    }
}

impl Operator for TimeRangeSplitOperatorAdapter {
    fn expression_position(&self) -> PositionRange {
        self.inner.expression_position()
    }

    fn close(&mut self) {
        self.inner.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.inner.finished_reading()
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.inner.finalize()
    }
}

impl SeriesOperator for TimeRangeSplitOperatorAdapter {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<crate::types::data::SeriesMetadata>, Error> {
        self.inner.series_metadata(matchers, tracker)
    }
}

impl InstantVectorOperator for TimeRangeSplitOperatorAdapter {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        self.inner.next_series()
    }
}
