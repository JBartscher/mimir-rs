//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/operator.go
//! and the operator factory types in model.go.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_proto::querierpb;

use super::cache::{Cache, CacheFactory, CacheStats, GetRange, GetResult, SplitCodec};
use super::functions::{SplitCombineFunc, SplitGenerateFunc};
use super::ranges::{query_time_range_for_split, Range};
use crate::materialize::{
    materialize_node_with_sub_range, MaterializeContext, MaterializedOperator,
};
use crate::operators::functions::common::{
    AnnotationGenerator, EmitAnnotation, FunctionOverRangeVectorDefinition,
    RangeVectorSeriesValidationFunction,
};
use crate::operators::functions::Function;
use crate::operators::metric_names::MetricNames;
use crate::optimize::plan::splitandcache::planning::cache_operator::{
    decode_annotations, decode_series_metadata, encode_annotations, encode_series_metadata,
};
use crate::planning::Node;
use crate::types::annotations::{Annotation, Annotations};
use crate::types::pool::{
    get_fpoint_slice, get_hpoint_slice, get_series_metadata_slice, put_fpoint_slice,
    put_hpoint_slice, put_series_metadata_slice, LabelsMemoryAccounting, SERIES_METADATA_SIZE,
};
use crate::types::{
    Error, FPoint, HPoint, InstantVectorOperator, InstantVectorSeriesData, Matcher, Operator,
    OperatorEvaluationStats, PrepareParams, QueryTimeRange, RangeVectorOperator, SeriesMetadata,
    SeriesOperator, EOS,
};

/// The arguments Go passes to a `SplitOperatorFactory`.
pub struct SplitOperatorArgs {
    pub inner_node: Box<dyn Node>,
    pub materialize_ctx: MaterializeContext,
    pub time_range: QueryTimeRange,
    pub ranges: Vec<Range>,
    pub cache_key: Vec<u8>,
    pub cache_factory: CacheFactory,
    pub expression_position: PositionRange,
}

/// Go `FunctionOverRangeVectorSplit[T]`: evaluates a function over a range vector per split
/// range, reading and writing the intermediate results cache. `T` is the intermediate result
/// produced by the function's generate step.
pub struct FunctionOverRangeVectorSplit<T> {
    tracker: Arc<MemoryConsumptionTracker>,
    func_id: Function,
    func_def: FunctionOverRangeVectorDefinition,
    annotations: Annotations,

    metric_names: Option<MetricNames>,
    enable_delayed_name_removal: bool,
    expression_position: PositionRange,
    inner_node_expression_position: PositionRange,
    series_validation_func: Option<Box<RangeVectorSeriesValidationFunction>>,

    cache: Cache<T>,

    inner_node: Box<dyn Node>,
    materialize_ctx: MaterializeContext,
    query_time_range: QueryTimeRange,
    inner_cache_key: Vec<u8>,
    split_ranges: Vec<Range>,

    generate: SplitGenerateFunc<T>,
    combine: SplitCombineFunc<T>,

    splits: Vec<Split<T>>,
    // Ordered like the series metadata.
    series_to_splits: Vec<Vec<SplitSeries>>,
    current_series_idx: usize,

    metadata_consumed: bool,
    finished_reading_called: bool,
    stored_in_cache: bool,

    has_ranges_to_cache: bool,
    unconsumed_series_read: usize,

    cache_stats: CacheStats,

    prepare_start: Option<Instant>,
    prepare_end: Option<Instant>,
    series_metadata_start: Option<Instant>,
    series_metadata_end: Option<Instant>,
    finished_reading_start: Option<Instant>,
    finished_reading_end: Option<Instant>,
}

/// Go `NewSplittingFunctionOverRangeVector`.
pub fn new_splitting_function_over_range_vector<T: Clone + Send + Sync + 'static>(
    args: SplitOperatorArgs,
    func_id: Function,
    func_def: FunctionOverRangeVectorDefinition,
    generate: SplitGenerateFunc<T>,
    combine: SplitCombineFunc<T>,
    codec: Arc<dyn SplitCodec<T>>,
) -> Result<FunctionOverRangeVectorSplit<T>, Error> {
    if !args.time_range.is_instant {
        return Err(Error::Message(
            "FunctionOverRangeVectorSplit only supports instant queries".into(),
        ));
    }
    let inner_node_expression_position = args.inner_node.expression_position().map_err(|err| {
        Error::Message(format!(
            "failed to get inner node expression position: {err}"
        ))
    })?;
    let series_validation_func = func_def
        .series_validation_func_factory
        .as_ref()
        .map(|factory| factory());
    let metric_names = func_def
        .needs_series_names_for_annotations
        .then(MetricNames::new);
    Ok(FunctionOverRangeVectorSplit {
        tracker: Arc::clone(&args.materialize_ctx.memory_tracker),
        func_id,
        func_def,
        annotations: Annotations::new(),
        metric_names,
        enable_delayed_name_removal: args
            .materialize_ctx
            .query_params
            .enable_delayed_name_removal,
        expression_position: args.expression_position,
        inner_node_expression_position,
        series_validation_func,
        cache: Cache::new(&args.cache_factory, codec),
        inner_node: args.inner_node,
        materialize_ctx: args.materialize_ctx,
        query_time_range: args.time_range,
        inner_cache_key: args.cache_key,
        split_ranges: args.ranges,
        generate,
        combine,
        splits: Vec::new(),
        series_to_splits: Vec::new(),
        current_series_idx: 0,
        metadata_consumed: false,
        finished_reading_called: false,
        stored_in_cache: false,
        has_ranges_to_cache: false,
        unconsumed_series_read: 0,
        cache_stats: CacheStats::default(),
        prepare_start: None,
        prepare_end: None,
        series_metadata_start: None,
        series_metadata_end: None,
        finished_reading_start: None,
        finished_reading_end: None,
    })
}

/// Runs `f` with an emit function that renders annotations for `metric_name` at `pos`.
fn collect_annotations<R>(
    metric_name: &str,
    pos: PositionRange,
    f: impl FnOnce(&EmitAnnotation) -> R,
) -> (R, Vec<Annotation>) {
    let emitted = Arc::new(Mutex::new(Vec::new()));
    let target = Arc::clone(&emitted);
    let metric_name = metric_name.to_string();
    let emit = move |generator: AnnotationGenerator| {
        let annotation = generator(&metric_name, pos);
        match target.lock() {
            Ok(mut target) => target.push(annotation),
            Err(poisoned) => poisoned.into_inner().push(annotation),
        }
    };
    let result = f(&emit);
    drop(emit);
    let emitted = match emitted.lock() {
        Ok(mut emitted) => std::mem::take(&mut *emitted),
        Err(poisoned) => std::mem::take(&mut *poisoned.into_inner()),
    };
    (result, emitted)
}

fn metric_name_for(metric_names: Option<&MetricNames>, idx: usize) -> String {
    metric_names
        .map(|names| names.get_metric_name_for_series(idx).to_string())
        .unwrap_or_default()
}

fn query_context(ctx: &MaterializeContext) -> Option<&crate::planning::QueryContext> {
    ctx.query_context.as_ref()
}

fn query_stats(ctx: &MaterializeContext) -> mimir_proto::statspb::SafeStats {
    ctx.query_context
        .as_ref()
        .and_then(|ctx| ctx.query_stats())
        .unwrap_or_default()
}

/// Go `SeriesMetadataSlicePool.AppendToSlice` for a single element whose labels are already
/// accounted for.
fn append_series_metadata(
    slice: &mut Vec<SeriesMetadata>,
    item: SeriesMetadata,
    tracker: &MemoryConsumptionTracker,
) -> Result<(), Error> {
    if slice.len() == slice.capacity() {
        let mut grown = get_series_metadata_slice(slice.len() + 1, tracker)?;
        let old_capacity = slice.capacity();
        grown.append(slice);
        release_series_metadata_capacity(old_capacity, tracker);
        *slice = grown;
    }
    slice.push(item);
    Ok(())
}

/// Go `clear(s); SeriesMetadataSlicePool.Put(&s)`: releases only the slice, not the labels.
fn release_series_metadata_capacity(capacity: usize, tracker: &MemoryConsumptionTracker) {
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * SERIES_METADATA_SIZE,
            MemoryConsumptionSource::SeriesMetadataSlices,
        );
    }
}

impl<T: Clone + Send + Sync + 'static> FunctionOverRangeVectorSplit<T> {
    fn create_splits(&mut self) -> Result<(), Error> {
        let cached_results = self.get_cached_results()?;

        let mut current_uncached_ranges: Vec<Range> = Vec::new();
        let mut current_range_length = 0i64;

        let split_ranges = self.split_ranges.clone();
        for (i, split_range) in split_ranges.iter().enumerate() {
            if split_range.cacheable {
                if let Some(cached) = cached_results.get(i).filter(|cached| cached.found) {
                    self.flush_uncached_ranges(&mut current_uncached_ranges, current_range_length)?;
                    let cached_split = CachedSplit::new(cached.clone(), self)?;
                    self.splits.push(Split::Cached(cached_split));
                    continue;
                }
                self.has_ranges_to_cache = true;
            }

            let this_range_length = split_range.end - split_range.start;
            if !current_uncached_ranges.is_empty() && this_range_length == current_range_length {
                current_uncached_ranges.push(*split_range);
            } else {
                self.flush_uncached_ranges(&mut current_uncached_ranges, current_range_length)?;
                current_uncached_ranges.push(*split_range);
                current_range_length = this_range_length;
            }
        }

        self.flush_uncached_ranges(&mut current_uncached_ranges, current_range_length)
    }

    fn flush_uncached_ranges(
        &mut self,
        ranges: &mut Vec<Range>,
        range_length: i64,
    ) -> Result<(), Error> {
        if ranges.is_empty() {
            return Ok(());
        }
        let ranges = std::mem::take(ranges);
        let operator = self.materialize_operator_for_time_range(
            ranges[0].start,
            ranges[ranges.len() - 1].end,
            range_length,
        )?;
        self.splits
            .push(Split::Uncached(UncachedSplit::new(ranges, operator)));
        Ok(())
    }

    /// Go `getCachedResults`: one cache request for all cacheable ranges, aligned with the split
    /// ranges. Non-cacheable ranges are never found.
    fn get_cached_results(&mut self) -> Result<Vec<GetResult<T>>, Error> {
        let cacheable_ranges: Vec<GetRange> = self
            .split_ranges
            .iter()
            .filter(|r| r.cacheable)
            .map(|r| GetRange {
                start: r.start,
                end: r.end,
            })
            .collect();
        if cacheable_ranges.is_empty() {
            return Ok(Vec::new());
        }
        let cached_results = self
            .cache
            .get_multi(
                query_context(&self.materialize_ctx),
                self.func_id,
                &self.inner_cache_key,
                &cacheable_ranges,
                &mut self.cache_stats,
            )
            .map_err(Error::Message)?;

        let mut results = Vec::with_capacity(self.split_ranges.len());
        let mut cached = cached_results.into_iter();
        for split_range in &self.split_ranges {
            if !split_range.cacheable {
                results.push(GetResult::default());
                continue;
            }
            let result = cached
                .next()
                .ok_or_else(|| Error::Message("missing cached result for split range".into()))?;
            if result.start != split_range.start || result.end != split_range.end {
                return Err(Error::Message(format!(
                    "cached result time range ({}, {}] does not match split range ({}, {}]",
                    result.start, result.end, split_range.start, split_range.end
                )));
            }
            results.push(result);
        }
        Ok(results)
    }

    fn materialize_operator_for_time_range(
        &self,
        start: i64,
        end: i64,
        step: i64,
    ) -> Result<Box<dyn RangeVectorOperator>, Error> {
        let (split_time_range, override_time_params) = query_time_range_for_split(start, end, step);
        match materialize_node_with_sub_range(
            self.inner_node.as_ref(),
            split_time_range,
            override_time_params,
            &self.materialize_ctx,
        )? {
            MaterializedOperator::Range(op) => Ok(op),
            other => Err(Error::Message(format!(
                "error materializing subnode: expected RangeVectorOperator, got {:?}",
                other.kind()
            ))),
        }
    }

    fn merge_splits_metadata(
        &mut self,
        matchers: &[Matcher],
    ) -> Result<(Vec<SeriesMetadata>, Vec<Vec<SplitSeries>>), Error> {
        if self.splits.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let tracker = Arc::clone(&self.tracker);
        let mut series_map: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut series_to_splits: Vec<Vec<SplitSeries>> = Vec::new();
        let mut label_bytes = Vec::new();

        // Split 0's metadata is the base.
        let mut merged_metadata = self.splits[0].series_metadata(matchers, &tracker)?;
        for (split_local_idx, series) in merged_metadata.iter().enumerate() {
            label_bytes.clear();
            series.labels.bytes(&mut label_bytes);
            // Storage guarantees unique series, so each label set appears only once.
            series_map.insert(label_bytes.clone(), split_local_idx);
            series_to_splits.push(vec![SplitSeries {
                split_idx: 0,
                split_local_series_idx: split_local_idx,
            }]);
            self.splits[0].append_merged_series_index(split_local_idx, split_local_idx);
        }

        for split_idx in 1..self.splits.len() {
            let mut split_metadata = self.splits[split_idx].series_metadata(matchers, &tracker)?;
            let capacity = split_metadata.capacity();
            for (split_local_idx, series) in split_metadata.drain(..).enumerate() {
                label_bytes.clear();
                series.labels.bytes(&mut label_bytes);
                let merged_idx = match series_map.get(&label_bytes) {
                    Some(&idx) => {
                        // With subquery splitting and delayed name removal, a series can carry
                        // different DropName values in different splits. The split that first
                        // introduced the series wins, which can differ from unsplit evaluation.
                        tracker.decrease_memory_consumption_for_labels_compat(&series.labels);
                        idx
                    }
                    None => {
                        let idx = merged_metadata.len();
                        series_map.insert(label_bytes.clone(), idx);
                        append_series_metadata(&mut merged_metadata, series, &tracker)?;
                        series_to_splits.push(Vec::new());
                        idx
                    }
                };
                series_to_splits[merged_idx].push(SplitSeries {
                    split_idx,
                    split_local_series_idx: split_local_idx,
                });
                self.splits[split_idx].append_merged_series_index(split_local_idx, merged_idx);
            }
            release_series_metadata_capacity(capacity, &tracker);
        }

        Ok((merged_metadata, series_to_splits))
    }

    /// Go `consumeRemainingSeries`: reads series the parent did not consume so complete
    /// intermediate results can be cached.
    fn consume_remaining_series(&mut self) -> Result<(), Error> {
        if !self.has_ranges_to_cache {
            return Ok(());
        }
        if !self.metadata_consumed {
            let tracker = Arc::clone(&self.tracker);
            let mut metadata = self.series_metadata(&[], tracker)?;
            put_series_metadata_slice(&mut metadata, &self.tracker);
        }
        self.unconsumed_series_read = self.series_to_splits.len() - self.current_series_idx;
        while self.current_series_idx < self.series_to_splits.len() {
            let data = self.next_series()?;
            // The intermediate results are retained for the cache; the parent won't read this.
            let mut floats = data.floats;
            let mut histograms = data.histograms;
            put_fpoint_slice(&mut floats, &self.tracker);
            put_hpoint_slice(&mut histograms, &self.tracker);
        }
        Ok(())
    }

    fn store_results_in_cache(&mut self) -> Result<(), Error> {
        if self.stored_in_cache {
            return Err(Error::Message(
                "should not call FunctionOverRangeVectorSplit.storeResultsInCache multiple times"
                    .into(),
            ));
        }
        if !self.finished_reading_called {
            return Err(Error::Message(
                "should not call FunctionOverRangeVectorSplit.storeResultsInCache before FinishedReading".into(),
            ));
        }

        // Defensive: FinishedReading consumes all remaining data when there are cacheable misses.
        let mut should_cache = true;
        if !self.metadata_consumed {
            tracing::debug!("skipping caching as SeriesMetadata() was not called");
            should_cache = false;
        }
        if self.current_series_idx < self.series_to_splits.len() {
            tracing::debug!("skipping caching as not all series processed by NextSeries()");
            should_cache = false;
        }

        let store_start = Instant::now();
        let (mut cached_split_count, mut uncached_split_count) = (0usize, 0usize);
        let (mut cached_range_count, mut uncached_range_count) = (0usize, 0usize);
        for split in &self.splits {
            if split.is_cached() {
                cached_split_count += 1;
                cached_range_count += split.range_count();
            } else {
                uncached_split_count += 1;
                uncached_range_count += split.range_count();
            }
        }

        if should_cache {
            let ctx = query_context(&self.materialize_ctx).cloned();
            for split in &mut self.splits {
                if let Split::Uncached(split) = split {
                    split.store_results_in_cache(
                        &self.cache,
                        ctx.as_ref(),
                        self.func_id,
                        &self.inner_cache_key,
                        &mut self.cache_stats,
                    )?;
                }
            }
        }
        self.stored_in_cache = true;
        let store_end = Instant::now();

        let since = |from: Option<Instant>, to: Option<Instant>| match (from, to) {
            (Some(from), Some(to)) => to.saturating_duration_since(from),
            _ => std::time::Duration::ZERO,
        };
        // Info level while the feature is experimental.
        tracing::info!(
            function = %self.func_id.promql_name(),
            query_start_ms = self.query_time_range.start_t,
            query_end_ms = self.query_time_range.end_t,
            inner_describe = %self.inner_node.describe(),
            splits_total = self.splits.len(),
            splits_cached = cached_split_count,
            splits_uncached = uncached_split_count,
            ranges_total = uncached_range_count + cached_range_count,
            ranges_cached = cached_range_count,
            ranges_uncached = uncached_range_count,
            series_read = self.current_series_idx,
            unconsumed_series_read = self.unconsumed_series_read,
            eligible_to_store_results_in_cache = should_cache,
            cache_entries_read = self.cache_stats.read_entries,
            cache_entries_written = self.cache_stats.written_entries,
            max_series_per_entry = self.cache_stats.max_series,
            min_series_per_entry = self.cache_stats.min_series,
            total_series_across_entries = self.cache_stats.total_series,
            filtered_out_series_across_entries = self.cache_stats.filtered_out_series,
            max_bytes_per_entry = self.cache_stats.max_bytes,
            min_bytes_per_entry = self.cache_stats.min_bytes,
            total_cache_bytes = self.cache_stats.total_bytes,
            prepare_duration = ?since(self.prepare_start, self.prepare_end),
            series_metadata_duration = ?since(self.series_metadata_start, self.series_metadata_end),
            metadata_end_to_finished_reading_start_duration = ?since(self.series_metadata_end, self.finished_reading_start),
            finished_reading_duration = ?since(self.finished_reading_start, self.finished_reading_end),
            store_results_in_cache_duration = ?store_end.saturating_duration_since(store_start),
            total_duration = ?since(self.prepare_start, Some(store_end)),
            "range vector splitting stats"
        );
        Ok(())
    }
}

impl<T: Clone + Send + Sync + 'static> Operator for FunctionOverRangeVectorSplit<T> {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        for split in &mut self.splits {
            split.close(&self.tracker);
        }
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.prepare_start = Some(Instant::now());
        if let Some(ctx) = self.materialize_ctx.query_context.as_ref() {
            ctx.add_split_range_vectors(1);
        }
        let result = (|| {
            self.create_splits()?;
            for split in &mut self.splits {
                split.prepare(params, Arc::clone(&tracker))?;
            }
            Ok(())
        })();
        self.prepare_end = Some(Instant::now());
        result
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        for split in &mut self.splits {
            split.after_prepare()?;
        }
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        if self.finished_reading_called {
            return Ok(());
        }
        self.finished_reading_start = Some(Instant::now());
        self.consume_remaining_series()?;
        for split in &mut self.splits {
            split.finished_reading()?;
        }
        self.finished_reading_end = Some(Instant::now());
        self.finished_reading_called = true;
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let mut final_stats: Option<OperatorEvaluationStats> = None;
        let query_stats = query_stats(&self.materialize_ctx);
        for split in &mut self.splits {
            let (range_stats, range_annotations) = split.finalize()?;
            // Created once the first split reports stats, so the subset count is known.
            if final_stats.is_none() {
                let subset_count = range_stats
                    .first()
                    .map(|s| s.get_subset_count())
                    .unwrap_or(0);
                final_stats = Some(OperatorEvaluationStats::new_with_tracker(
                    self.query_time_range,
                    Arc::clone(&self.tracker),
                    query_stats.clone(),
                    subset_count,
                )?);
            }
            if let Some(final_stats) = final_stats.as_mut() {
                for s in range_stats {
                    final_stats.add_single_step(s)?;
                }
            }
            self.annotations.merge(&range_annotations);
        }

        // All splits have reported their stats, so the results can be cached now.
        self.store_results_in_cache()?;

        let final_stats = match final_stats {
            Some(stats) => stats,
            None => OperatorEvaluationStats::new_with_tracker(
                self.query_time_range,
                Arc::clone(&self.tracker),
                query_stats,
                0,
            )?,
        };
        Ok((final_stats, self.annotations.clone()))
    }
}

impl<T: Clone + Send + Sync + 'static> SeriesOperator for FunctionOverRangeVectorSplit<T> {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if self.metadata_consumed {
            return Err(Error::Message(
                "SeriesMetadata() called multiple times on FunctionOverRangeVectorSplit".into(),
            ));
        }
        self.series_metadata_start = Some(Instant::now());
        let result = self.merge_splits_metadata(matchers);
        self.series_metadata_end = Some(Instant::now());
        let (metadata, series_to_splits) = result?;
        self.series_to_splits = series_to_splits;
        if let Some(names) = self.metric_names.as_mut() {
            names.capture_metric_names(&metadata);
        }
        self.metadata_consumed = true;
        if let Some(func) = &self.func_def.series_metadata_function.func {
            return func(metadata, &self.tracker, self.enable_delayed_name_removal);
        }
        Ok(metadata)
    }
}

impl<T: Clone + Send + Sync + 'static> InstantVectorOperator for FunctionOverRangeVectorSplit<T> {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.current_series_idx >= self.series_to_splits.len() {
            return Err(EOS);
        }

        let mut pieces: Vec<T> =
            Vec::with_capacity(self.series_to_splits[self.current_series_idx].len());
        {
            let series_ctx = SeriesContext {
                metric_names: self.metric_names.as_ref(),
                inner_node_expression_position: self.inner_node_expression_position,
                generate: self.generate,
                tracker: &self.tracker,
            };
            for split_series in &self.series_to_splits[self.current_series_idx] {
                let results = self.splits[split_series.split_idx]
                    .get_results_at(split_series.split_local_series_idx, &series_ctx)?;
                pieces.extend(results);
            }
        }

        let range_start = self.split_ranges[0].start;
        let range_end = self.split_ranges[self.split_ranges.len() - 1].end;
        let metric_name = metric_name_for(self.metric_names.as_ref(), self.current_series_idx);
        let combine = self.combine;
        let (combined, emitted) =
            collect_annotations(&metric_name, self.inner_node_expression_position, |emit| {
                combine(&pieces, range_start, range_end, emit, &self.tracker)
            });
        for annotation in emitted {
            self.annotations.add(annotation);
        }
        let (f, has_float, h) = combined?;

        let mut data = InstantVectorSeriesData::default();
        let step_t = self.query_time_range.start_t;
        if has_float {
            data.floats = get_fpoint_slice(1, &self.tracker)?;
            data.floats.push(FPoint::new(step_t, f));
        }
        if let Some(h) = h {
            data.histograms = get_hpoint_slice(1, &self.tracker)?;
            data.histograms.push(HPoint::new(step_t, Some(Arc::new(h))));
        }

        // Validation after a single step: this wouldn't work for range queries.
        if let Some(validate) = self.series_validation_func.as_mut() {
            let (_, emitted) =
                collect_annotations(&metric_name, self.inner_node_expression_position, |emit| {
                    validate(&data, &metric_name, emit)
                });
            for annotation in emitted {
                self.annotations.add(annotation);
            }
        }

        self.current_series_idx += 1;
        Ok(data)
    }
}

/// What an uncached split needs from its parent to generate results for one series.
struct SeriesContext<'a, T> {
    metric_names: Option<&'a MetricNames>,
    inner_node_expression_position: PositionRange,
    generate: SplitGenerateFunc<T>,
    tracker: &'a Arc<MemoryConsumptionTracker>,
}

/// Go `SplitSeries`.
#[derive(Clone, Copy, Debug)]
struct SplitSeries {
    split_idx: usize,
    split_local_series_idx: usize,
}

/// Go `Split[T]`.
enum Split<T> {
    Cached(CachedSplit<T>),
    Uncached(UncachedSplit<T>),
}

impl<T: Clone> Split<T> {
    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        match self {
            Split::Cached(_) => Ok(()),
            Split::Uncached(split) => split.operator.prepare(params, tracker),
        }
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        match self {
            Split::Cached(_) => Ok(()),
            Split::Uncached(split) => split.operator.after_prepare(),
        }
    }

    /// The caller owns the returned metadata and returns it to the pool.
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        match self {
            // Taking the metadata defends against double reads.
            Split::Cached(split) => Ok(std::mem::take(&mut split.series_metadata)),
            Split::Uncached(split) => split.series_metadata(matchers, tracker),
        }
    }

    fn get_results_at(&mut self, idx: usize, ctx: &SeriesContext<'_, T>) -> Result<Vec<T>, Error> {
        match self {
            Split::Cached(split) => split
                .results
                .get(idx)
                .cloned()
                .map(|result| vec![result])
                .ok_or_else(|| {
                    Error::Message(format!(
                        "index {idx} out of range for {} results",
                        split.results.len()
                    ))
                }),
            Split::Uncached(split) => split.get_results_at_idx(idx, ctx),
        }
    }

    /// Records the mapping from a split-local series index to the parent's merged index, so
    /// annotations emitted for an uncached split name the right metric.
    fn append_merged_series_index(&mut self, split_local_idx: usize, merged_idx: usize) {
        if let Split::Uncached(split) = self {
            split.local_to_merged_idx[split_local_idx] = merged_idx;
        }
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        match self {
            Split::Cached(_) => Ok(()),
            Split::Uncached(split) => {
                if split.finished_reading_called {
                    return Ok(());
                }
                split.operator.finished_reading()?;
                split.finished_reading_called = true;
                Ok(())
            }
        }
    }

    /// One stats instance per range.
    fn finalize(&mut self) -> Result<(&[OperatorEvaluationStats], Annotations), Error> {
        match self {
            Split::Cached(split) => Ok((
                std::slice::from_ref(&split.stats),
                decode_annotations(&split.annotations),
            )),
            Split::Uncached(split) => split.finalize(),
        }
    }

    fn close(&mut self, tracker: &Arc<MemoryConsumptionTracker>) {
        match self {
            Split::Cached(split) => {
                put_series_metadata_slice(&mut split.series_metadata, tracker);
                split.stats.close();
            }
            Split::Uncached(split) => {
                split.operator.close();
                for stats in &mut split.stats {
                    stats.close();
                }
            }
        }
    }

    fn is_cached(&self) -> bool {
        matches!(self, Split::Cached(_))
    }

    fn range_count(&self) -> usize {
        match self {
            Split::Cached(_) => 1,
            Split::Uncached(split) => split.ranges.len(),
        }
    }
}

/// Go `CachedSplit[T]`.
struct CachedSplit<T> {
    series_metadata: Vec<SeriesMetadata>,
    annotations: querierpb::Annotations,
    results: Vec<T>,
    stats: OperatorEvaluationStats,
}

impl<T: Clone + Send + Sync + 'static> CachedSplit<T> {
    /// Go `NewCachedSplit`.
    fn new(cached: GetResult<T>, parent: &FunctionOverRangeVectorSplit<T>) -> Result<Self, Error> {
        let mut series_metadata =
            get_series_metadata_slice(cached.series_metadata.len(), &parent.tracker)?;
        for entry in &cached.series_metadata {
            let series = decode_series_metadata(entry);
            parent
                .tracker
                .increase_memory_consumption_for_labels_compat(&series.labels)?;
            series_metadata.push(series);
        }
        let stats = OperatorEvaluationStats::decode(
            &cached.stats,
            &parent.tracker,
            query_stats(&parent.materialize_ctx),
        )?;
        Ok(Self {
            series_metadata,
            annotations: cached.annotations,
            results: cached.results,
            stats,
        })
    }
}

/// Go `UncachedSplit[T]`.
struct UncachedSplit<T> {
    ranges: Vec<Range>,
    operator: Box<dyn RangeVectorOperator>,

    // Data to cache.
    range_results: Vec<Vec<T>>,
    range_annotations: Vec<Annotations>,
    series_metadata: Vec<querierpb::SeriesMetadata>,
    // Metadata index per range index.
    range_series_metadata: Vec<Vec<usize>>,
    stats: Vec<OperatorEvaluationStats>,

    // Annotations from the inner operator's Finalize (for example from a function nested in a
    // split subquery): they apply to the whole group, not to one range.
    operator_annotations: Annotations,

    local_to_merged_idx: Vec<usize>,
    current_local_series_idx: usize,

    finished_reading_called: bool,

    // Go `ResultGetter`.
    result_buffer: HashMap<usize, Vec<T>>,
    next_series_idx: usize,
}

impl<T: Clone> UncachedSplit<T> {
    /// Go `NewUncachedSplit`, with the operator materialized by the parent.
    fn new(ranges: Vec<Range>, operator: Box<dyn RangeVectorOperator>) -> Self {
        let range_count = ranges.len();
        Self {
            ranges,
            operator,
            range_results: (0..range_count).map(|_| Vec::new()).collect(),
            range_annotations: (0..range_count).map(|_| Annotations::new()).collect(),
            series_metadata: Vec::new(),
            range_series_metadata: (0..range_count).map(|_| Vec::new()).collect(),
            stats: Vec::new(),
            operator_annotations: Annotations::new(),
            local_to_merged_idx: Vec::new(),
            current_local_series_idx: 0,
            finished_reading_called: false,
            result_buffer: HashMap::new(),
            next_series_idx: 0,
        }
    }

    fn series_metadata(
        &mut self,
        _: &[Matcher],
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        // Optional matchers are ignored so the cached data doesn't depend on whether narrow
        // selectors are enabled: the matchers aren't part of the cache key.
        let series_metadata = self.operator.series_metadata(&[], Arc::clone(tracker))?;
        self.series_metadata = series_metadata.iter().map(encode_series_metadata).collect();
        self.local_to_merged_idx = vec![0; series_metadata.len()];
        Ok(series_metadata)
    }

    /// Go `ResultGetter.GetResultsAtIdx`: series before the requested one are buffered, each is
    /// read once.
    fn get_results_at_idx(
        &mut self,
        split_series_idx: usize,
        ctx: &SeriesContext<'_, T>,
    ) -> Result<Vec<T>, Error> {
        if split_series_idx < self.next_series_idx {
            return self.result_buffer.remove(&split_series_idx).ok_or_else(|| {
                Error::Message(format!(
                    "could not find buffered result for index {split_series_idx}, nextSeriesIdx {}",
                    self.next_series_idx
                ))
            });
        }
        while self.next_series_idx < split_series_idx {
            let results = self.next_series(ctx)?;
            self.result_buffer.insert(self.next_series_idx, results);
            self.next_series_idx += 1;
        }
        let results = self.next_series(ctx)?;
        self.next_series_idx += 1;
        Ok(results)
    }

    fn next_series(&mut self, ctx: &SeriesContext<'_, T>) -> Result<Vec<T>, Error> {
        let local_series_idx = self.current_local_series_idx;
        self.current_local_series_idx += 1;

        self.operator.next_series()?;

        let metric_name = ctx
            .metric_names
            .map(|names| {
                names
                    .get_metric_name_for_series(self.local_to_merged_idx[local_series_idx])
                    .to_string()
            })
            .unwrap_or_default();
        let mut results = Vec::with_capacity(self.ranges.len());
        for range_idx in 0..self.ranges.len() {
            let step = self.operator.next_step_samples()?;
            let generate = ctx.generate;
            let (generated, emitted) =
                collect_annotations(&metric_name, ctx.inner_node_expression_position, |emit| {
                    generate(&step, emit, ctx.tracker)
                });
            for annotation in emitted {
                self.range_annotations[range_idx].add(annotation);
            }
            let (result, has_value) = generated?;
            if has_value {
                self.range_results[range_idx].push(result.clone());
                self.range_series_metadata[range_idx].push(local_series_idx);
            }
            results.push(result);
        }
        Ok(results)
    }

    fn finalize(&mut self) -> Result<(&[OperatorEvaluationStats], Annotations), Error> {
        let (mut combined_stats_for_all_ranges, mut combined_annotations) =
            self.operator.finalize()?;
        self.operator_annotations = combined_annotations.clone();
        if self.ranges.len() > 1 && !self.operator_annotations.is_empty() {
            // Annotations from the inner operator can't be attributed to individual ranges, so none
            // of this group's ranges are cached: that could return an annotation for a range that
            // didn't produce it.
            for range in &mut self.ranges {
                range.cacheable = false;
            }
        }
        for annotations in &self.range_annotations {
            if !annotations.is_empty() {
                combined_annotations.merge(annotations);
            }
        }
        let mut stats = Vec::with_capacity(self.ranges.len());
        for range in &self.ranges {
            match combined_stats_for_all_ranges
                .clone_single_step(QueryTimeRange::new_instant(range.end))
            {
                Ok(range_stats) => stats.push(range_stats),
                Err(err) => {
                    combined_stats_for_all_ranges.close();
                    return Err(err);
                }
            }
        }
        combined_stats_for_all_ranges.close();
        self.stats = stats;
        Ok((&self.stats, combined_annotations))
    }

    fn store_results_in_cache(
        &self,
        cache: &Cache<T>,
        ctx: Option<&crate::planning::QueryContext>,
        func_id: Function,
        inner_cache_key: &[u8],
        cache_stats: &mut CacheStats,
    ) -> Result<(), Error> {
        for (range_idx, split_range) in self.ranges.iter().enumerate() {
            if !split_range.cacheable {
                continue;
            }
            let series_metadata: Vec<querierpb::SeriesMetadata> = self.range_series_metadata
                [range_idx]
                .iter()
                .map(|&idx| self.series_metadata[idx].clone())
                .collect();
            let mut range_annotations = self.range_annotations[range_idx].clone();
            if !self.operator_annotations.is_empty() {
                range_annotations.merge(&self.operator_annotations);
            }
            cache
                .set(
                    ctx,
                    func_id,
                    inner_cache_key,
                    split_range.start,
                    split_range.end,
                    series_metadata,
                    encode_annotations(&range_annotations, ""),
                    &self.range_results[range_idx],
                    self.stats[range_idx].encode(),
                    self.series_metadata.len(),
                    cache_stats,
                )
                .map_err(Error::Message)?;
        }
        Ok(())
    }
}
