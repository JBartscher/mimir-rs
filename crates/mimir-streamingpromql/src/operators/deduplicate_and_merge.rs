//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/deduplicate_and_merge.go.

use std::collections::HashMap;
use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::pool::{
    get_series_metadata_slice, put_series_metadata_slice, LabelsMemoryAccounting,
};
use crate::types::{
    has_duplicate_series, Annotations, Error, InstantVectorOperator, InstantVectorSeriesData,
    Operator, OperatorEvaluationStats, PrepareParams, SeriesMetadata, SeriesOperator, EOS,
};

use super::operator_buffer::InstantVectorOperatorBuffer;
use super::series_merging::merge_series;

pub const VECTOR_CONTAINS_METRICS_WITH_SAME_LABELS: &str =
    "vector cannot contain metrics with the same labelset";

pub struct DeduplicateAndMerge {
    inner: Option<Box<dyn InstantVectorOperator>>,
    tracker: Arc<MemoryConsumptionTracker>,
    passthrough: bool,
    groups: Vec<Vec<usize>>,
    buffer: Option<InstantVectorOperatorBuffer>,
    expression_position: PositionRange,
}

impl std::fmt::Debug for DeduplicateAndMerge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeduplicateAndMerge")
            .field("passthrough", &self.passthrough)
            .field("groups", &self.groups)
            .finish()
    }
}

impl DeduplicateAndMerge {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        let expression_position = inner.expression_position();
        Self {
            inner: Some(inner),
            tracker,
            passthrough: false,
            groups: Vec::new(),
            buffer: None,
            expression_position,
        }
    }

    fn compute_output_series_groups(
        &self,
        inner_metadata: &[SeriesMetadata],
    ) -> Result<(Vec<Vec<usize>>, Vec<SeriesMetadata>), Error> {
        let mut output_group_map: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        let mut label_bytes = Vec::new();
        for (series_idx, series) in inner_metadata.iter().enumerate() {
            label_bytes.clear();
            series.labels.bytes(&mut label_bytes);
            output_group_map
                .entry(label_bytes.clone())
                .or_default()
                .push(series_idx);
        }

        let mut output_groups: Vec<Vec<usize>> = output_group_map.into_values().collect();
        output_groups.sort_by_key(|group| group.last().copied().unwrap_or(0));

        let mut output_metadata = get_series_metadata_slice(output_groups.len(), &self.tracker)?;
        for group in &output_groups {
            if let Some(series) = group.first().and_then(|idx| inner_metadata.get(*idx)) {
                self.tracker
                    .increase_memory_consumption_for_labels_compat(&series.labels)?;
                output_metadata.push(series.clone());
            }
        }
        Ok((output_groups, output_metadata))
    }

    fn call_source<T>(
        &mut self,
        f: impl FnOnce(&mut dyn InstantVectorOperator) -> Result<T, Error>,
    ) -> Result<T, Error> {
        if let Some(inner) = &mut self.inner {
            return f(inner.as_mut());
        }
        if let Some(buffer) = &mut self.buffer {
            return f(buffer.source_mut());
        }
        Err(Error::from("deduplicate operator has no source"))
    }
}

impl Operator for DeduplicateAndMerge {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.buffer = None;
        if let Some(inner) = &mut self.inner {
            inner.close();
        }
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.call_source(|source| source.prepare(params, tracker))
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.call_source(|source| source.after_prepare())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        if let Some(buffer) = &mut self.buffer {
            buffer.finished_reading();
        }
        self.call_source(|source| source.finished_reading())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.call_source(|source| source.finalize())
    }
}

impl SeriesOperator for DeduplicateAndMerge {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let Some(inner) = &mut self.inner else {
            return Err(Error::from("series metadata already read"));
        };
        let inner_metadata = inner.series_metadata(matchers, tracker)?;
        if !has_duplicate_series(&inner_metadata) {
            self.passthrough = true;
            return Ok(inner_metadata);
        }

        let (groups, output_metadata) = self.compute_output_series_groups(&inner_metadata)?;
        self.groups = groups;
        let source = self
            .inner
            .take()
            .ok_or_else(|| Error::from("missing source"))?;
        self.buffer = Some(InstantVectorOperatorBuffer::new(
            source,
            None,
            inner_metadata.len().saturating_sub(1),
            Arc::clone(&self.tracker),
        ));
        let mut inner_metadata = inner_metadata;
        put_series_metadata_slice(&mut inner_metadata, &self.tracker);
        Ok(output_metadata)
    }
}

impl InstantVectorOperator for DeduplicateAndMerge {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.passthrough {
            return self.inner.as_mut().ok_or(EOS)?.next_series();
        }
        if self.groups.is_empty() {
            return Err(EOS);
        }
        let group = self.groups.remove(0);
        let Some(buffer) = &mut self.buffer else {
            return Err(EOS);
        };
        let series = buffer.get_series(&group)?;
        let (merged, conflict) = merge_series(series, group, &self.tracker)?;
        if conflict.is_some() {
            return Err(VECTOR_CONTAINS_METRICS_WITH_SAME_LABELS.into());
        }
        Ok(merged)
    }
}
