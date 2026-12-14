//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/selectors/instant_vector_selector.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram};

use crate::types::{
    histogram::interpolate_histograms,
    pool::{get_fpoint_slice, get_hpoint_slice},
    Annotations, Error, InstantVectorOperator, InstantVectorSeriesData, Operator,
    OperatorEvaluationStats, PrepareParams, SeriesMetadata, SeriesOperator,
};

use super::iterator::{MemoizedSeriesIterator, SeriesIterator, ValueType};
use super::selector::Selector;

pub struct InstantVectorSelector {
    pub selector: Selector,
    pub return_sample_timestamps: bool,
    pub return_sample_timestamps_preserve_histograms: bool,
    memoized_iterator: Option<MemoizedSeriesIterator>,
    evaluation_stats: Option<OperatorEvaluationStats>,
    planning_node_id: i64,
    metric_names: Option<super::super::metric_names::MetricNames>,
    current_series_index: usize,
    annotations: Annotations,
    subset_matches: Vec<bool>,
}

impl InstantVectorSelector {
    pub fn new(
        selector: Selector,
        _tracker: Arc<MemoryConsumptionTracker>,
        return_sample_timestamps: bool,
        return_sample_timestamps_preserve_histograms: bool,
        planning_node_id: i64,
    ) -> Self {
        let metric_names = selector
            .smoothed
            .then(super::super::metric_names::MetricNames::new);
        Self {
            selector,
            return_sample_timestamps,
            return_sample_timestamps_preserve_histograms,
            memoized_iterator: None,
            evaluation_stats: None,
            planning_node_id,
            metric_names,
            current_series_index: 0,
            annotations: Annotations::new(),
            subset_matches: Vec::new(),
        }
    }
}

impl Operator for InstantVectorSelector {
    fn expression_position(&self) -> PositionRange {
        self.selector.expression_position
    }

    fn close(&mut self) {
        self.selector.close();
        if let Some(mut stats) = self.evaluation_stats.take() {
            stats.close();
        }
    }

    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.evaluation_stats = Some(OperatorEvaluationStats::new_with_tracker(
            self.selector.time_range,
            Arc::clone(&self.selector.tracker),
            self.selector.query_stats.clone().unwrap_or_default(),
            self.selector.subsets.len(),
        )?);
        self.selector.prepare()
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        if let Some(stats) = &mut self.evaluation_stats {
            stats.flush_query_stats();
        }
        self.memoized_iterator = None;
        self.selector.finished_reading();
        self.selector.close();
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let mut stats = self
            .evaluation_stats
            .take()
            .ok_or_else(|| Error::from("not prepared"))?;
        stats.flush_query_stats();
        Ok((stats, self.annotations.clone()))
    }
}

impl SeriesOperator for InstantVectorSelector {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let metadata = self.selector.series_metadata(matchers)?;
        if let Some(metric_names) = &mut self.metric_names {
            metric_names.capture_metric_names(&metadata);
        }
        Ok(metadata)
    }
}

impl InstantVectorSelector {
    fn interpolate_histogram(
        &mut self,
        h1: &FloatHistogram,
        t1: i64,
        h2: &FloatHistogram,
        t2: i64,
        t: i64,
        metric_name: &str,
    ) -> Result<Option<Arc<FloatHistogram>>, Error> {
        let is_counter = h1.counter_reset_hint != CounterResetHint::GaugeType
            || h2.counter_reset_hint != CounterResetHint::GaugeType;
        let mut emit = |operation| {
            self.annotations.add(
                crate::types::annotations::new_mismatched_custom_buckets_histograms_info(
                    self.selector.expression_position,
                    operation,
                ),
            );
        };
        match interpolate_histograms(h1, t1, h2, t2, t, is_counter, &mut emit) {
            Ok(histogram) => Ok(Some(Arc::new(histogram))),
            Err(error) => {
                if error.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema
                    || error.kind == mimir_tsdb::chunkenc::HistogramErrorKind::InvalidSchema
                {
                    self.annotations.add(
                        crate::types::annotations::new_mixed_exponential_custom_histograms_warning(
                            metric_name,
                            self.selector.expression_position,
                        ),
                    );
                    Ok(None)
                } else {
                    Err(Error::from(error.to_string()))
                }
            }
        }
    }
}

impl InstantVectorOperator for InstantVectorSelector {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let series_index = self.current_series_index;
        self.current_series_index += 1;
        let (series, matches_subsets) = match self.selector.next_series() {
            Ok(next) => next,
            Err(err) => {
                if err.is_eos() {
                    if let Some(stats) = &mut self.evaluation_stats {
                        stats.flush_query_stats();
                    }
                }
                return Err(err);
            }
        };
        self.subset_matches = matches_subsets;

        let iterator =
            SeriesIterator::new(Arc::clone(&series), self.selector.skip_histogram_buckets);
        let lookback_delta = self.selector.lookback_delta_ms;
        let mut memoized = MemoizedSeriesIterator::new(iterator, lookback_delta.saturating_sub(1));
        let mut data = InstantVectorSeriesData::default();
        let mut last_histogram_t = i64::MIN;
        let mut last_histogram: Option<Arc<FloatHistogram>> = None;

        let mut step_t = self.selector.time_range.start_t;
        while step_t <= self.selector.time_range.end_t {
            let ts = self.selector.timestamp.unwrap_or(step_t) - self.selector.offset_ms;
            let value_type = memoized.seek(ts);

            let mut t = i64::MIN;
            let mut f = 0.0;
            let mut histogram = None;
            let mut histogram_interpolated = false;

            match value_type {
                ValueType::None => {
                    if let Some(err) = memoized.err() {
                        return Err(err);
                    }
                }
                ValueType::Float => {
                    let (sample_t, sample_f) = memoized.at();
                    t = sample_t;
                    f = sample_f;
                }
                ValueType::FloatHistogram => {
                    let at_t = memoized.at_t();
                    if at_t == last_histogram_t && last_histogram.is_some() {
                        t = at_t;
                        histogram = last_histogram.clone();
                    } else {
                        let (sample_t, sample_h) = memoized.at_float_histogram();
                        t = sample_t;
                        histogram = sample_h;
                    }
                }
            }

            if value_type == ValueType::None || t > ts {
                let right_t = t;
                let right_f = f;
                let right_histogram = if value_type == ValueType::FloatHistogram {
                    histogram.clone()
                } else {
                    None
                };
                let Some(previous) = memoized.peek_prev() else {
                    step_t += self.selector.time_range.interval_milliseconds;
                    continue;
                };
                if previous.t <= ts - lookback_delta {
                    step_t += self.selector.time_range.interval_milliseconds;
                    continue;
                }
                t = previous.t;
                f = previous.f;
                histogram = previous.histogram;

                if self.selector.smoothed
                    && value_type != ValueType::None
                    && right_t <= ts + lookback_delta
                    && histogram.is_some() != right_histogram.is_some()
                {
                    if let Some(metric_names) = &self.metric_names {
                        let metric_name = metric_names
                            .get_metric_name_for_series(series_index)
                            .to_string();
                        self.annotations.add(
                            crate::types::annotations::new_mixed_floats_histograms_warning(
                                &metric_name,
                                self.selector.expression_position,
                            ),
                        );
                    }
                    step_t += self.selector.time_range.interval_milliseconds;
                    continue;
                }

                if f.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                    || histogram.as_ref().is_some_and(|histogram| {
                        histogram.sum.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                    })
                {
                    step_t += self.selector.time_range.interval_milliseconds;
                    continue;
                }

                if let Some(left_histogram) = &histogram {
                    if self.selector.smoothed
                        && right_histogram.as_ref().is_some_and(|rh| {
                            rh.sum.to_bits() != mimir_tsdb::chunkenc::STALE_NAN_BITS
                        })
                        && right_t <= ts + lookback_delta
                    {
                        let metric_name = self
                            .metric_names
                            .as_ref()
                            .map(|names| names.get_metric_name_for_series(series_index).to_string())
                            .unwrap_or_default();
                        let interpolated = self.interpolate_histogram(
                            left_histogram,
                            t,
                            right_histogram.as_deref().unwrap_or(left_histogram),
                            right_t,
                            ts,
                            &metric_name,
                        )?;
                        if interpolated.is_none() {
                            step_t += self.selector.time_range.interval_milliseconds;
                            continue;
                        }
                        histogram = interpolated;
                        histogram_interpolated = true;
                    }
                } else if self.selector.smoothed
                    && value_type == ValueType::Float
                    && right_f.to_bits() != mimir_tsdb::chunkenc::STALE_NAN_BITS
                    && right_t <= ts + lookback_delta
                {
                    f += (right_f - f) * (ts - t) as f64 / (right_t - t) as f64;
                }
            }

            if f.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                || histogram.as_ref().is_some_and(|histogram| {
                    histogram.sum.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                })
            {
                step_t += self.selector.time_range.interval_milliseconds;
                continue;
            }

            if self.return_sample_timestamps
                || (self.return_sample_timestamps_preserve_histograms && histogram.is_none())
            {
                f = t as f64 / 1000.0;
                histogram = None;
            }

            let sample_count = if let Some(histogram_ref) = &histogram {
                let sample_count =
                    crate::types::ring::equivalent_float_sample_count(Some(histogram_ref));
                if data.histograms.is_empty() {
                    let remaining_step_count = self.selector.time_range.step_count.saturating_sub(
                        self.selector.time_range.point_index(step_t).max(0) as usize,
                    );
                    data.histograms =
                        get_hpoint_slice(remaining_step_count, &self.selector.tracker)?;
                }
                let mut histogram = Some(Arc::clone(histogram_ref));
                if t == last_histogram_t {
                    histogram = Some(Arc::new(histogram_ref.as_ref().copy()));
                }
                data.histograms
                    .push(crate::types::HPoint::new(step_t, histogram.clone()));
                if histogram_interpolated {
                    last_histogram_t = i64::MIN;
                    last_histogram = None;
                } else {
                    last_histogram_t = t;
                    last_histogram = histogram;
                }
                sample_count
            } else {
                if data.floats.is_empty() {
                    let remaining_step_count = self.selector.time_range.step_count.saturating_sub(
                        self.selector.time_range.point_index(step_t).max(0) as usize,
                    );
                    data.floats = get_fpoint_slice(remaining_step_count, &self.selector.tracker)?;
                }
                data.floats.push(crate::types::FPoint::new(step_t, f));
                1
            };

            if let Some(stats) = &mut self.evaluation_stats {
                stats.track_sample_for_instant_vector_selector(
                    step_t,
                    sample_count,
                    &self.subset_matches,
                    self.planning_node_id,
                )?;
            }
            step_t += self.selector.time_range.interval_milliseconds;
        }

        Ok(data)
    }
}
