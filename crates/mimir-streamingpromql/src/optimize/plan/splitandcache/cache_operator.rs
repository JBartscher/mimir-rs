//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/cache_operator.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_proto::querierpb;
use mimir_proto::streamingpromqlpb::types::EncodedOperatorEvaluationStats;

use crate::types::data::{FPoint, HPoint, InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::operator::{
    Error, InstantVectorOperator, Matcher, Operator, OperatorEvaluationStats, PrepareParams,
    SeriesOperator, EOS,
};
use crate::types::pool::LabelsMemoryAccounting;
use crate::types::Annotations;

use super::buffer::InstantVectorBuffer;
use super::cache::{
    decode_annotations, encode_annotations, encode_series_data, CacheEntry, CacheStore,
    CachedExtent, MemoryCacheEntry,
};
use super::cache_key::compute_cache_key;
use super::limits::LimitsProvider;
use super::merge_series_metadata::{
    merge_series_metadata_from_metadata_sources_tracked, SplitOrCacheOutputSeries,
};
use super::metrics::ResultsCacheMetrics;

pub const DEFAULT_CACHE_ENTRY_INTERVAL_MS: i64 = 24 * 60 * 60 * 1000;
pub const WRITE_CACHE_BEFORE_FINISHED_READING_ERROR: &str =
    "CacheOperator.writeCacheEntry() called (via Finalize()) before FinishedReading(), this should never happen";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MaterializedTimeRange {
    Range(QueryTimeRange),
}

pub trait InstantVectorMaterializer {
    fn convert_node_to_instant_vector_operator(
        &mut self,
        inner: &crate::optimize::plan::node::PlanNode,
        time_range: QueryTimeRange,
    ) -> Result<Box<dyn InstantVectorOperator>, Error>;
}

pub struct CacheOperator {
    pub store: CacheStore,
    pub inner: crate::optimize::plan::node::PlanNode,
    pub desired_time_range: QueryTimeRange,
    pub tracker: Arc<MemoryConsumptionTracker>,
    pub expression_position: PositionRange,
    pub query_parameters: crate::optimize::plan::model::QueryParameters,
    pub limits: Arc<dyn LimitsProvider + Send + Sync>,
    pub cache_entry_interval_ms: i64,
    pub min_cache_extent_ms: i64,
    pub metrics: Arc<ResultsCacheMetrics>,
    pub cache_unconsumed_results: bool,
    pub evaluation_time_ms: i64,
    pub newest_evaluation_trace_id: String,

    key: Vec<u8>,
    hashed_key: String,
    extents: CacheExtents,
    prepared: bool,
    output_series: Vec<SplitOrCacheOutputSeries>,
    next_output_series_idx: usize,
    series_metadata: Vec<SeriesMetadata>,
    data: Vec<InstantVectorSeriesData>,
    have_read_series_metadata: bool,
    finished_reading: bool,
    ttl_for_non_ooo_extent_ms: i64,
    ttl_for_ooo_extent_ms: i64,
    ooo_window_ms: i64,
    materialized_ranges: Vec<QueryTimeRange>,
    materializer: Option<Box<dyn InstantVectorMaterializer + Send + Sync>>,
}

#[derive(Debug, Default)]
struct CacheExtents {
    cacheable_before: Vec<CachedExtent>,
    cacheable_after: Vec<CachedExtent>,
    in_desired: Vec<Extent>,
    cacheable_range_start_t: i64,
    cacheable_range_end_t: i64,
    should_write_cache_entry: bool,
}

enum Extent {
    Cached(CachedExtentReader),
    Evaluated(EvaluatedExtent),
}

impl std::fmt::Debug for Extent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cached(_) => f.write_str("cached extent"),
            Self::Evaluated(_) => f.write_str("evaluated extent"),
        }
    }
}

#[derive(Clone)]
struct CachedExtentReader {
    extent: CachedExtent,
    prepared: bool,
}

struct EvaluatedExtent {
    inner: Box<dyn InstantVectorOperator>,
    buffer: Option<InstantVectorBuffer>,
    start_t: i64,
    end_t: i64,
    evaluation_time_ms: i64,
}

impl std::fmt::Debug for EvaluatedExtent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EvaluatedExtent")
            .field("start_t", &self.start_t)
            .field("end_t", &self.end_t)
            .finish()
    }
}

impl EvaluatedExtent {
    fn prepare_inner(
        &mut self,
        params: &PrepareParams,
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, Arc::clone(tracker))
    }

    fn after_prepare_inner(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()
    }

    fn series_metadata_inner(
        &mut self,
        matchers: &[Matcher],
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.inner.series_metadata(matchers, Arc::clone(tracker))
    }

    fn finish_inner(&mut self) -> Result<(), Error> {
        if let Some(buffer) = &mut self.buffer {
            let result = buffer.source_mut().finished_reading();
            buffer.finished_reading();
            return result;
        }
        self.inner.finished_reading()
    }

    fn finalize_inner(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        if let Some(buffer) = &mut self.buffer {
            return buffer.source_mut().finalize();
        }
        self.inner.finalize()
    }

    fn close_inner(&mut self) {
        if let Some(buffer) = &mut self.buffer {
            buffer.finished_reading();
            buffer.source_mut().close();
            return;
        }
        self.inner.close();
    }
}

impl Extent {
    fn start_t(&self) -> i64 {
        match self {
            Self::Cached(extent) => extent.extent.start_t,
            Self::Evaluated(extent) => extent.start_t,
        }
    }

    fn end_t(&self) -> i64 {
        match self {
            Self::Cached(extent) => extent.extent.end_t,
            Self::Evaluated(extent) => extent.end_t,
        }
    }

    fn evaluation_timestamp(&self) -> i64 {
        match self {
            Self::Cached(extent) => extent.extent.oldest_evaluation_time,
            Self::Evaluated(extent) => extent.evaluation_time_ms,
        }
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        match self {
            Self::Cached(_) => Ok(()),
            Self::Evaluated(extent) => extent.prepare_inner(params, tracker),
        }
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        match self {
            Self::Cached(_) => Ok(()),
            Self::Evaluated(extent) => extent.after_prepare_inner(),
        }
    }

    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        match self {
            Self::Cached(extent) => extent.series_metadata(tracker),
            Self::Evaluated(extent) => {
                let series = extent.series_metadata_inner(matchers, tracker)?;
                let source =
                    std::mem::replace(&mut extent.inner, Box::new(EmptyInstantVectorOperator));
                extent.buffer = Some(InstantVectorBuffer::new(
                    source,
                    series.len().saturating_sub(1),
                    Arc::clone(tracker),
                ));
                Ok(series)
            }
        }
    }

    fn get_series(&mut self, series_idx: usize) -> Result<InstantVectorSeriesData, Error> {
        match self {
            Self::Cached(extent) => extent.get_series(series_idx),
            Self::Evaluated(extent) => extent
                .buffer
                .as_mut()
                .ok_or_else(|| Error::from("evaluated extent buffer not initialized"))?
                .get_series(&[series_idx])?
                .into_iter()
                .next()
                .ok_or_else(|| Error::from("missing series in evaluated extent")),
        }
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        match self {
            Self::Cached(extent) => {
                extent.extent.series_metadata.clear();
                extent.extent.data.clear();
                Ok(())
            }
            Self::Evaluated(extent) => extent.finish_inner(),
        }
    }

    fn finalize(
        &mut self,
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        match self {
            Self::Cached(extent) => Ok((
                OperatorEvaluationStats::decode(
                    &extent.extent.stats,
                    tracker,
                    mimir_proto::statspb::SafeStats::new(),
                )?,
                decode_annotations(&extent.extent.annotations),
            )),
            Self::Evaluated(extent) => extent.finalize_inner(),
        }
    }

    fn close(&mut self) {
        match self {
            Self::Cached(_) => {}
            Self::Evaluated(extent) => extent.close_inner(),
        }
    }

    fn is_cache_hit(&self) -> bool {
        matches!(self, Self::Cached(_))
    }
}

impl CachedExtentReader {
    fn series_metadata(
        &mut self,
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if !self.prepared {
            let mut result = Vec::with_capacity(self.extent.series_metadata.len());
            for series in &self.extent.series_metadata {
                tracker.increase_memory_consumption_for_labels_compat(&series.labels)?;
                result.push(series.clone());
            }
            self.prepared = true;
            Ok(result)
        } else {
            Ok(self.extent.series_metadata.clone())
        }
    }

    fn get_series(&mut self, series_idx: usize) -> Result<InstantVectorSeriesData, Error> {
        if series_idx >= self.extent.data.len() {
            return Err(EOS);
        }
        Ok(std::mem::take(&mut self.extent.data[series_idx]))
    }
}

impl CacheOperator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: CacheStore,
        inner: crate::optimize::plan::node::PlanNode,
        desired_time_range: QueryTimeRange,
        tracker: Arc<MemoryConsumptionTracker>,
        expression_position: PositionRange,
        query_parameters: crate::optimize::plan::model::QueryParameters,
        limits: Arc<dyn LimitsProvider + Send + Sync>,
        cache_entry_interval_ms: i64,
        min_cache_extent_ms: i64,
        metrics: Arc<ResultsCacheMetrics>,
        cache_unconsumed_results: bool,
    ) -> Self {
        Self {
            store,
            inner,
            desired_time_range,
            tracker,
            expression_position,
            query_parameters,
            limits,
            cache_entry_interval_ms,
            min_cache_extent_ms,
            metrics,
            cache_unconsumed_results,
            evaluation_time_ms: 0,
            newest_evaluation_trace_id: String::new(),
            key: Vec::new(),
            hashed_key: String::new(),
            extents: CacheExtents::default(),
            prepared: false,
            output_series: Vec::new(),
            next_output_series_idx: 0,
            series_metadata: Vec::new(),
            data: Vec::new(),
            have_read_series_metadata: false,
            finished_reading: false,
            ttl_for_non_ooo_extent_ms: 0,
            ttl_for_ooo_extent_ms: 0,
            ooo_window_ms: 0,
            materialized_ranges: Vec::new(),
            materializer: None,
        }
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub fn hashed_key(&self) -> &str {
        &self.hashed_key
    }

    pub fn should_write_cache_entry(&self) -> bool {
        self.extents.should_write_cache_entry
    }

    pub fn populate_cache_key(&mut self) -> Result<(), Error> {
        let key = compute_cache_key(
            self.store.tenant_prefix(),
            &self.inner,
            &self.desired_time_range,
            &self.query_parameters,
            self.cache_entry_interval_ms,
        )?;
        self.key = key.full;
        self.hashed_key = key.hashed;
        Ok(())
    }

    pub fn prepare_cache_operators(
        operators: &mut [&mut CacheOperator],
        params: &PrepareParams,
        now_ms: i64,
    ) -> Result<(), Error> {
        if operators.is_empty() {
            return Ok(());
        }
        let mut keys = Vec::with_capacity(operators.len());
        let mut key_set = std::collections::HashSet::new();
        for operator in operators.iter_mut() {
            if operator.prepared {
                return Err("one or more cache operators already prepared".into());
            }
            operator.populate_cache_key()?;
            if !key_set.insert(operator.hashed_key.clone()) {
                return Err(format!(
                    "cache operators prepared together must have unique cache keys, but have at least two with key {:?}",
                    operator.hashed_key
                )
                .into());
            }
            keys.push(operator.hashed_key.clone());
        }

        let ttl = operators[0].limits.get_min_results_cache_ttl()?;
        let ooo_ttl = operators[0]
            .limits
            .get_min_out_of_order_results_cache_ttl()?;
        let ooo_window = operators[0].limits.get_max_out_of_order_time_window()?;
        let max_freshness = operators[0].limits.get_max_cache_freshness()?;
        for operator in operators.iter_mut() {
            operator.ttl_for_non_ooo_extent_ms = ttl;
            operator.ttl_for_ooo_extent_ms = ooo_ttl;
            operator.ooo_window_ms = ooo_window;
            if now_ms != 0 {
                operator.evaluation_time_ms = now_ms;
            }
        }

        let metrics = Arc::clone(&operators[0].metrics);
        let backend = Arc::clone(operators[0].store.backend());
        metrics.record_cache_request(keys.len() as u64);
        let mut entries = backend.get_multi(&keys)?;
        let hit_count = keys.iter().filter(|key| entries.contains_key(*key)).count();
        metrics.record_cache_hits(hit_count as u64);

        for operator in operators.iter_mut() {
            let cache_hit = entries.remove(&operator.hashed_key);
            operator.prepare_from(cache_hit, params, max_freshness)?;
        }
        Ok(())
    }

    fn prepare_from(
        &mut self,
        cache_hit: Option<Vec<u8>>,
        params: &PrepareParams,
        max_freshness_ms: i64,
    ) -> Result<(), Error> {
        self.prepared = true;
        self.tracker
            .increase_memory_consumption_by_source(0, MemoryConsumptionSource::CachedResponses)?;
        let existing_extents = self.decode_and_filter_cache_entry(cache_hit)?;
        self.extents = self.calculate_extents(existing_extents, max_freshness_ms)?;
        for extent in &mut self.extents.in_desired {
            extent.prepare(params, &self.tracker)?;
        }
        Ok(())
    }

    fn decode_and_filter_cache_entry(
        &mut self,
        cache_hit: Option<Vec<u8>>,
    ) -> Result<Vec<CachedExtent>, Error> {
        let Some(cache_hit) = cache_hit else {
            return Ok(Vec::new());
        };
        let entry = CacheEntry::unmarshal(&cache_hit)?;
        if entry.cache_key != self.key {
            return Ok(Vec::new());
        }
        let evaluation_time = self.evaluation_time_ms;
        let mut retained = Vec::new();
        for extent in entry.extents {
            let ttl = self.ttl_for_extent(&extent);
            let expires_at = extent.oldest_evaluation_time.saturating_add(ttl);
            if evaluation_time > expires_at {
                continue;
            }
            self.tracker.increase_memory_consumption_by_source(
                super::cache::estimate_series_metadata_bytes(&extent.series_metadata),
                MemoryConsumptionSource::SeriesMetadataSlices,
            )?;
            self.tracker.increase_memory_consumption_by_source(
                super::cache::estimate_series_data_bytes(&extent.data),
                MemoryConsumptionSource::FPointSlices,
            )?;
            retained.push(extent);
        }
        Ok(retained)
    }

    fn calculate_extents(
        &mut self,
        existing_extents: Vec<CachedExtent>,
        max_freshness_ms: i64,
    ) -> Result<CacheExtents, Error> {
        let existing_extents = self.discard_small_extents(existing_extents)?;
        let step_aligned_end_t = calculate_last_step_aligned_point(
            self.desired_time_range.start_t,
            self.desired_time_range.end_t,
            self.desired_time_range.interval_milliseconds,
        );
        let max_freshness_threshold = if max_freshness_ms <= 0 {
            i64::MAX
        } else {
            self.evaluation_time_ms.saturating_sub(max_freshness_ms)
        };
        let mut result = CacheExtents {
            cacheable_range_end_t: calculate_last_step_aligned_point(
                self.desired_time_range.start_t,
                max_freshness_threshold.min(step_aligned_end_t),
                self.desired_time_range.interval_milliseconds,
            ),
            ..CacheExtents::default()
        };

        let mut next_start_t = self.desired_time_range.start_t;
        let mut next_existing_idx = 0;
        while next_start_t <= step_aligned_end_t {
            if next_existing_idx < existing_extents.len()
                && existing_extents[next_existing_idx].start_t <= next_start_t
            {
                let extent = existing_extents[next_existing_idx].clone();
                let in_desired = extent.end_t >= next_start_t;
                let ends_one_step_before =
                    extent.end_t >= next_start_t - self.desired_time_range.interval_milliseconds;
                let will_write = next_start_t < max_freshness_threshold;
                let should_merge = ends_one_step_before && will_write;
                if in_desired || should_merge {
                    result.append_extent(
                        Extent::Cached(CachedExtentReader {
                            extent: extent.clone(),
                            prepared: false,
                        }),
                        extent.start_t,
                        extent.end_t,
                        max_freshness_threshold,
                        true,
                    );
                    next_start_t = extent.end_t + self.desired_time_range.interval_milliseconds;
                } else {
                    result.cacheable_before.push(extent);
                }
                next_existing_idx += 1;
                continue;
            }

            let extent_start_t = next_start_t;
            let mut extent_end_t = step_aligned_end_t;
            if let Some(next_extent) = existing_extents.get(next_existing_idx) {
                if next_extent.start_t <= step_aligned_end_t {
                    extent_end_t =
                        next_extent.start_t - self.desired_time_range.interval_milliseconds;
                }
            }

            let time_range = QueryTimeRange::new_range(
                extent_start_t,
                extent_end_t,
                self.desired_time_range.interval_milliseconds,
            );
            let Self {
                materializer,
                inner,
                materialized_ranges,
                ..
            } = self;
            let materializer = materializer
                .as_mut()
                .ok_or_else(|| Error::from("cache operator materializer unavailable"))?;
            let inner = materializer.convert_node_to_instant_vector_operator(inner, time_range)?;
            materialized_ranges.push(time_range);
            result.append_extent(
                Extent::Evaluated(EvaluatedExtent {
                    inner,
                    buffer: None,
                    start_t: extent_start_t,
                    end_t: extent_end_t,
                    evaluation_time_ms: self.evaluation_time_ms,
                }),
                extent_start_t,
                extent_end_t,
                max_freshness_threshold,
                false,
            );
            if extent_start_t < max_freshness_threshold {
                result.should_write_cache_entry = true;
            }
            next_start_t = extent_end_t + self.desired_time_range.interval_milliseconds;
        }

        if existing_extents.len() > next_existing_idx && result.should_write_cache_entry {
            let extent = existing_extents[next_existing_idx].clone();
            let starts_one_step_after = extent.start_t
                <= self.desired_time_range.end_t + self.desired_time_range.interval_milliseconds;
            if starts_one_step_after {
                result.append_extent(
                    Extent::Cached(CachedExtentReader {
                        extent: extent.clone(),
                        prepared: false,
                    }),
                    extent.start_t,
                    extent.end_t,
                    max_freshness_threshold,
                    true,
                );
                next_existing_idx += 1;
            }
        }

        result.cacheable_after = existing_extents[next_existing_idx..].to_vec();
        Ok(result)
    }

    fn discard_small_extents(
        &mut self,
        extents: Vec<CachedExtent>,
    ) -> Result<Vec<CachedExtent>, Error> {
        if self.min_cache_extent_ms <= 0
            || self.desired_time_range.start_t == self.desired_time_range.end_t
            || self.desired_time_range.end_t - self.desired_time_range.start_t
                <= self.min_cache_extent_ms
        {
            return Ok(extents);
        }
        let step_aligned_end_t = calculate_last_step_aligned_point(
            self.desired_time_range.start_t,
            self.desired_time_range.end_t,
            self.desired_time_range.interval_milliseconds,
        );
        let mut kept = Vec::new();
        for extent in extents {
            let small = extent.end_t - extent.start_t < self.min_cache_extent_ms;
            let overlaps = extent.end_t >= self.desired_time_range.start_t
                && extent.start_t <= step_aligned_end_t;
            if small && overlaps {
                self.tracker.decrease_memory_consumption_by_source(
                    super::cache::estimate_series_metadata_bytes(&extent.series_metadata),
                    MemoryConsumptionSource::SeriesMetadataSlices,
                );
                self.tracker.decrease_memory_consumption_by_source(
                    super::cache::estimate_series_data_bytes(&extent.data),
                    MemoryConsumptionSource::FPointSlices,
                );
                continue;
            }
            kept.push(extent);
        }
        Ok(kept)
    }

    fn ttl_for_extent(&self, extent: &CachedExtent) -> i64 {
        let ooo_threshold = extent.oldest_evaluation_time - self.ooo_window_ms;
        if self.ooo_window_ms != 0 && extent.end_t > ooo_threshold {
            self.ttl_for_ooo_extent_ms
        } else {
            self.ttl_for_non_ooo_extent_ms
        }
    }

    fn ttl_for_extents(&self, extents: &[CachedExtent]) -> i64 {
        extents
            .iter()
            .map(|extent| self.ttl_for_extent(extent))
            .min()
            .unwrap_or(0)
    }

    fn determine_new_extent_evaluation_timestamp(&self) -> i64 {
        self.extents
            .in_desired
            .iter()
            .map(Extent::evaluation_timestamp)
            .min()
            .unwrap_or(self.evaluation_time_ms)
    }

    fn append_floats(
        dest: &mut Vec<FPoint>,
        source: &[FPoint],
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), Error> {
        if dest.capacity() >= dest.len() + source.len() {
            dest.extend_from_slice(source);
            return Ok(());
        }
        let mut new_dest =
            crate::types::pool::get_fpoint_slice(dest.len() + source.len(), tracker)?;
        new_dest.extend_from_slice(dest);
        crate::types::pool::put_fpoint_slice(dest, tracker);
        new_dest.extend_from_slice(source);
        *dest = new_dest;
        Ok(())
    }

    fn append_histograms(
        dest: &mut Vec<HPoint>,
        source: &[HPoint],
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), Error> {
        if dest.capacity() >= dest.len() + source.len() {
            dest.extend_from_slice(source);
            return Ok(());
        }
        let mut new_dest =
            crate::types::pool::get_hpoint_slice(dest.len() + source.len(), tracker)?;
        new_dest.extend_from_slice(dest);
        crate::types::pool::put_hpoint_slice(dest, tracker);
        new_dest.extend_from_slice(source);
        *dest = new_dest;
        Ok(())
    }

    fn accumulate_floats(
        source: &mut InstantVectorSeriesData,
        start_t: i64,
        end_t: i64,
        dest: &mut InstantVectorSeriesData,
        take_ownership: bool,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), Error> {
        let first = source.floats.iter().position(|point| point.t >= start_t);
        let last = source.floats.iter().rposition(|point| point.t <= end_t);
        let (Some(first), Some(last)) = (first, last) else {
            if take_ownership {
                crate::types::pool::put_fpoint_slice(&mut source.floats, tracker);
            }
            return Ok(());
        };
        if last < first {
            if take_ownership {
                crate::types::pool::put_fpoint_slice(&mut source.floats, tracker);
            }
            return Ok(());
        }
        if take_ownership && dest.floats.is_empty() {
            let point_count = last - first + 1;
            if first > 0 {
                source.floats.copy_within(first..=last, 0);
            }
            dest.floats = std::mem::take(&mut source.floats);
            dest.floats.truncate(point_count);
            return Ok(());
        }
        Self::append_floats(&mut dest.floats, &source.floats[first..=last], tracker)?;
        if take_ownership {
            crate::types::pool::put_fpoint_slice(&mut source.floats, tracker);
        }
        Ok(())
    }

    fn accumulate_histograms(
        source: &mut InstantVectorSeriesData,
        start_t: i64,
        end_t: i64,
        dest: &mut InstantVectorSeriesData,
        take_ownership: bool,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), Error> {
        let first = source
            .histograms
            .iter()
            .position(|point| point.t >= start_t);
        let last = source.histograms.iter().rposition(|point| point.t <= end_t);
        let (Some(first), Some(last)) = (first, last) else {
            if take_ownership {
                crate::types::pool::put_hpoint_slice(&mut source.histograms, tracker);
            }
            return Ok(());
        };
        if last < first {
            if take_ownership {
                crate::types::pool::put_hpoint_slice(&mut source.histograms, tracker);
            }
            return Ok(());
        }
        if take_ownership && dest.histograms.is_empty() {
            let point_count = last - first + 1;
            if first > 0 {
                for idx in first..=last {
                    source.histograms[idx - first] = source.histograms[idx].clone();
                }
            }
            dest.histograms = std::mem::take(&mut source.histograms);
            dest.histograms.truncate(point_count);
            return Ok(());
        }
        Self::append_histograms(
            &mut dest.histograms,
            &source.histograms[first..=last],
            tracker,
        )?;
        if take_ownership {
            for point in &mut source.histograms[first..=last] {
                point.h = None;
            }
            crate::types::pool::put_hpoint_slice(&mut source.histograms, tracker);
        }
        Ok(())
    }

    fn buffer_series_metadata_for_cache_entry(
        &mut self,
        series: &[SeriesMetadata],
    ) -> Result<(), Error> {
        self.series_metadata =
            crate::types::pool::get_series_metadata_slice(series.len(), &self.tracker)?;
        for item in series {
            self.tracker
                .increase_memory_consumption_for_labels_compat(&item.labels)?;
            self.series_metadata.push(item.clone());
        }
        Ok(())
    }

    fn get_data_for_next_series(
        &mut self,
        need_desired_time_range_data: bool,
    ) -> Result<(InstantVectorSeriesData, InstantVectorSeriesData, usize), Error> {
        let this_series_index = self.next_output_series_idx;
        self.next_output_series_idx += 1;

        let source_indices = if self.extents.in_desired.len() == 1 {
            vec![this_series_index as i64]
        } else {
            if this_series_index >= self.output_series.len() {
                self.next_output_series_idx -= 1;
                return Err(EOS);
            }
            std::mem::take(&mut self.output_series[this_series_index].source_series_indices)
        };

        let mut desired = InstantVectorSeriesData::default();
        let mut cacheable = InstantVectorSeriesData::default();
        for (extent_idx, source_series_idx) in source_indices.into_iter().enumerate() {
            if source_series_idx < 0 {
                continue;
            }
            let extent = self
                .extents
                .in_desired
                .get_mut(extent_idx)
                .ok_or_else(|| Error::from("cache output series references missing extent"))?;
            let mut data = extent.get_series(source_series_idx as usize)?;
            if self.extents.should_write_cache_entry {
                Self::accumulate_floats(
                    &mut data,
                    self.extents.cacheable_range_start_t,
                    self.extents.cacheable_range_end_t,
                    &mut cacheable,
                    !need_desired_time_range_data,
                    &self.tracker,
                )?;
                Self::accumulate_histograms(
                    &mut data,
                    self.extents.cacheable_range_start_t,
                    self.extents.cacheable_range_end_t,
                    &mut cacheable,
                    !need_desired_time_range_data,
                    &self.tracker,
                )?;
            }
            if need_desired_time_range_data {
                Self::accumulate_floats(
                    &mut data,
                    self.desired_time_range.start_t,
                    self.desired_time_range.end_t,
                    &mut desired,
                    true,
                    &self.tracker,
                )?;
                Self::accumulate_histograms(
                    &mut data,
                    self.desired_time_range.start_t,
                    self.desired_time_range.end_t,
                    &mut desired,
                    true,
                    &self.tracker,
                )?;
            }
        }
        Ok((desired, cacheable, this_series_index))
    }

    fn buffer_unconsumed_series(&mut self) -> Result<(), Error> {
        if !self.cache_unconsumed_results || !self.extents.should_write_cache_entry {
            return Ok(());
        }
        let mut unconsumed = self.series_metadata.len() as i64 - self.next_output_series_idx as i64;
        if self.have_read_series_metadata && unconsumed <= 0 {
            return Ok(());
        }
        if !self.have_read_series_metadata {
            let mut series = self.series_metadata(&[], Arc::clone(&self.tracker))?;
            unconsumed = series.len() as i64;
            crate::types::pool::put_series_metadata_slice(&mut series, &self.tracker);
        }
        while self.next_output_series_idx < self.series_metadata.len() {
            let (_, cacheable, series_idx) = self.get_data_for_next_series(false)?;
            self.data[series_idx] = cacheable;
        }
        self.metrics
            .observe_unconsumed_series_read(unconsumed.max(0) as u64);
        Ok(())
    }

    fn finalize_extents(
        &mut self,
    ) -> Result<
        (
            OperatorEvaluationStats,
            Option<OperatorEvaluationStats>,
            Annotations,
        ),
        Error,
    > {
        let mut desired_stats: Option<OperatorEvaluationStats> = None;
        let mut cacheable_stats: Option<OperatorEvaluationStats> = None;
        let mut annotations = Annotations::new();

        for extent in &mut self.extents.in_desired {
            let (mut extent_stats, extent_annotations) = extent.finalize(&self.tracker)?;
            if extent.end_t() >= self.desired_time_range.start_t
                && extent.start_t() <= self.desired_time_range.end_t
            {
                if desired_stats.is_none() {
                    desired_stats = Some(OperatorEvaluationStats::new_with_tracker(
                        self.desired_time_range,
                        Arc::clone(&self.tracker),
                        mimir_proto::statspb::SafeStats::new(),
                        extent_stats.get_subset_count(),
                    )?);
                }
                if let Some(stats) = &mut desired_stats {
                    stats.add_sub_range(&extent_stats)?;
                }
            }
            if self.extents.should_write_cache_entry
                && extent.start_t() <= self.extents.cacheable_range_end_t
            {
                if cacheable_stats.is_none() {
                    let range = QueryTimeRange::new_range(
                        self.extents.cacheable_range_start_t,
                        self.extents.cacheable_range_end_t,
                        self.desired_time_range.interval_milliseconds,
                    );
                    cacheable_stats = Some(OperatorEvaluationStats::new_with_tracker(
                        range,
                        Arc::clone(&self.tracker),
                        mimir_proto::statspb::SafeStats::new(),
                        extent_stats.get_subset_count(),
                    )?);
                }
                if let Some(stats) = &mut cacheable_stats {
                    stats.add_sub_range(&extent_stats)?;
                }
            }
            extent_stats.close();
            annotations.merge(&extent_annotations);
        }
        let desired_stats = desired_stats.unwrap_or_else(|| {
            OperatorEvaluationStats::new(
                self.desired_time_range,
                0,
                mimir_proto::statspb::SafeStats::new(),
            )
        });
        Ok((desired_stats, cacheable_stats, annotations))
    }

    fn encode_series_for_cache_entry(&self) -> (Vec<SeriesMetadata>, Vec<InstantVectorSeriesData>) {
        let mut metadata = Vec::new();
        let mut data = Vec::new();
        for (idx, series_data) in self.data.iter().enumerate() {
            if series_data.floats.is_empty() && series_data.histograms.is_empty() {
                continue;
            }
            if let Some(series) = self.series_metadata.get(idx) {
                metadata.push(series.clone());
                data.push(series_data.clone());
            }
        }
        (metadata, data)
    }

    fn write_cache_entry(
        &mut self,
        stats: &OperatorEvaluationStats,
        annotations: &Annotations,
    ) -> Result<(), Error> {
        if !self.have_read_series_metadata {
            return Ok(());
        }
        if self.next_output_series_idx < self.series_metadata.len() {
            return Ok(());
        }
        if !self.finished_reading {
            return Err(WRITE_CACHE_BEFORE_FINISHED_READING_ERROR.into());
        }

        let mut extents = Vec::new();
        extents.extend(self.extents.cacheable_before.clone());
        let (series_metadata, data) = self.encode_series_for_cache_entry();
        let oldest_evaluation_time = self.determine_new_extent_evaluation_timestamp();
        let newest_evaluation_trace_id = self.newest_evaluation_trace_id.clone();
        extents.push(CachedExtent {
            start_t: self.extents.cacheable_range_start_t,
            end_t: self.extents.cacheable_range_end_t,
            series_metadata,
            data,
            annotations: encode_annotations(
                annotations,
                &self.query_parameters.original_expression,
            ),
            stats: stats.encode(),
            newest_evaluation_trace_id,
            oldest_evaluation_time,
        });
        extents.extend(self.extents.cacheable_after.clone());

        let entry = CacheEntry {
            cache_key: self.key.clone(),
            extents,
        };
        let ttl = Duration::from_millis(self.ttl_for_extents(&entry.extents).max(0) as u64);
        let value = entry.marshal()?;
        let hashed_key = self.hashed_key.clone();
        self.store.set(hashed_key, value, ttl)?;
        self.metrics.record_cache_entry_written();
        Ok(())
    }

    pub fn set_materializer(
        &mut self,
        materializer: Box<dyn InstantVectorMaterializer + Send + Sync>,
    ) {
        self.materializer = Some(materializer);
    }

    pub fn into_materializer(
        &mut self,
    ) -> Option<Box<dyn InstantVectorMaterializer + Send + Sync>> {
        self.materializer.take()
    }

    pub fn set_evaluation_time_ms(&mut self, evaluation_time_ms: i64) {
        self.evaluation_time_ms = evaluation_time_ms;
    }

    pub fn set_newest_evaluation_trace_id(&mut self, trace_id: impl Into<String>) {
        self.newest_evaluation_trace_id = trace_id.into();
    }

    pub fn materialized_time_ranges(&self) -> Vec<QueryTimeRange> {
        self.materialized_ranges.clone()
    }
}

impl CacheExtents {
    fn append_extent(
        &mut self,
        extent: Extent,
        start_t: i64,
        end_t: i64,
        max_freshness_threshold: i64,
        is_cached_extent: bool,
    ) {
        if self.in_desired.is_empty() {
            self.cacheable_range_start_t = start_t;
        }
        if is_cached_extent && end_t > self.cacheable_range_end_t {
            self.cacheable_range_end_t = end_t.min(max_freshness_threshold);
        }
        self.in_desired.push(extent);
    }
}

pub fn calculate_last_step_aligned_point(start: i64, end: i64, step: i64) -> i64 {
    end - (end - start).rem_euclid(step)
}

impl Operator for CacheOperator {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        for extent in &mut self.extents.cacheable_before {
            extent.series_metadata.clear();
            extent.data.clear();
        }
        for extent in &mut self.extents.cacheable_after {
            extent.series_metadata.clear();
            extent.data.clear();
        }
        for extent in &mut self.extents.in_desired {
            extent.close();
        }
        self.output_series.clear();
        crate::types::pool::put_series_metadata_slice(&mut self.series_metadata, &self.tracker);
        for data in &mut self.data {
            crate::types::pool::put_fpoint_slice(&mut data.floats, &self.tracker);
            crate::types::pool::put_hpoint_slice(&mut data.histograms, &self.tracker);
        }
        self.data.clear();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        if self.prepared {
            return Err("cache operator already prepared".into());
        }
        let now = self.evaluation_time_ms;
        Self::prepare_cache_operators(&mut [self], params, now)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        for extent in &mut self.extents.in_desired {
            extent.after_prepare()?;
        }
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.finished_reading = true;
        self.buffer_unconsumed_series()?;
        for extent in &mut self.extents.in_desired {
            extent.finished_reading()?;
        }
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let (desired_stats, cacheable_stats, annotations) = self.finalize_extents()?;
        if self.extents.should_write_cache_entry {
            if let Some(stats) = cacheable_stats {
                self.write_cache_entry(&stats, &annotations)?;
            }
        }
        for extent in &self.extents.in_desired {
            if extent.is_cache_hit() {
                self.metrics.record_used_extent();
            } else {
                self.metrics.record_evaluated_extent();
            }
        }
        Ok((desired_stats, annotations))
    }
}

impl SeriesOperator for CacheOperator {
    fn series_metadata(
        &mut self,
        _matchers: &[Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut source_series = Vec::with_capacity(self.extents.in_desired.len());
        for extent in &mut self.extents.in_desired {
            source_series.push(extent.series_metadata(&[], &self.tracker)?);
        }
        let (series, output_series) =
            merge_series_metadata_from_metadata_sources_tracked(source_series, &self.tracker)?;
        self.output_series = output_series;
        self.have_read_series_metadata = true;
        if self.extents.should_write_cache_entry {
            self.buffer_series_metadata_for_cache_entry(&series)?;
            self.data = vec![InstantVectorSeriesData::default(); series.len()];
        }
        Ok(series)
    }
}

impl InstantVectorOperator for CacheOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let (desired, cacheable, series_idx) = self.get_data_for_next_series(true)?;
        if self.extents.should_write_cache_entry {
            self.data[series_idx] = cacheable;
        }
        Ok(desired)
    }
}

struct EmptyInstantVectorOperator;

impl Operator for EmptyInstantVectorOperator {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }

    fn close(&mut self) {}

    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok((
            OperatorEvaluationStats::new(
                QueryTimeRange::new_instant(0),
                0,
                mimir_proto::statspb::SafeStats::new(),
            ),
            Annotations::new(),
        ))
    }
}

impl SeriesOperator for EmptyInstantVectorOperator {
    fn series_metadata(
        &mut self,
        _matchers: &[Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        Ok(Vec::new())
    }
}

impl InstantVectorOperator for EmptyInstantVectorOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        Err(EOS)
    }
}

pub fn cache_entry_from_memory_entry(entry: &MemoryCacheEntry) -> Result<CacheEntry, String> {
    CacheEntry::unmarshal(&entry.value)
}

pub fn encode_for_test(
    metadata: &[SeriesMetadata],
    data: &[InstantVectorSeriesData],
) -> (
    Vec<querierpb::SeriesMetadata>,
    Vec<querierpb::InstantVectorSeriesData>,
) {
    let mut encoded_metadata = Vec::new();
    let mut encoded_data = Vec::new();
    for (metadata, data) in metadata.iter().zip(data) {
        if data.floats.is_empty() && data.histograms.is_empty() {
            continue;
        }
        encoded_metadata.push(querierpb::SeriesMetadata {
            labels: metadata
                .labels
                .iter()
                .map(|(name, value)| mimir_proto::compat::LabelAdapter {
                    name: name.to_string(),
                    value: value.to_string(),
                })
                .collect(),
            drop_name: metadata.drop_name,
        });
        encoded_data.push(encode_series_data(data));
    }
    (encoded_metadata, encoded_data)
}

pub fn materialized_range_with_step(start_t: i64, end_t: i64, step_ms: i64) -> QueryTimeRange {
    QueryTimeRange::new_range(start_t, end_t, step_ms)
}

#[allow(dead_code)]
fn _assert_fpoint_used(_: FPoint, _: HPoint, _: EncodedOperatorEvaluationStats) {}
