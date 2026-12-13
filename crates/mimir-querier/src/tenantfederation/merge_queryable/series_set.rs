use std::sync::Arc;

use mimir_promql::engine::storage::{
    ChunkIterator, Sample, SampleValueKind, Series, SeriesSet,
};
use mimir_tsdb::labels::{Label, Labels};

use crate::tenantfederation::{labels_to_string, set_labels_retain_existing};

pub struct ErrorSeriesSet {
    err: String,
}

impl ErrorSeriesSet {
    pub fn new(err: impl Into<String>) -> Self {
        Self { err: err.into() }
    }
}

impl SeriesSet for ErrorSeriesSet {
    fn next(&mut self) -> bool {
        false
    }

    fn at(&self) -> &dyn Series {
        &EMPTY_SERIES
    }

    fn err(&self) -> Option<String> {
        Some(self.err.clone())
    }
}

struct EmptySeries {
    labels: Labels,
}

static EMPTY_SERIES: EmptySeries = EmptySeries {
    labels: Labels::empty(),
};

impl Series for EmptySeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        Box::new(VecChunkIterator::new(Vec::new()))
    }
}

pub(crate) struct OwnedSeries {
    labels: Labels,
    samples: Vec<Sample>,
    drop_name: bool,
    err: Option<String>,
}

struct ErrorChunkIterator(String);

impl ChunkIterator for ErrorChunkIterator {
    fn next(&mut self) -> SampleValueKind {
        SampleValueKind::None
    }

    fn seek(&mut self, _t: i64) -> SampleValueKind {
        SampleValueKind::None
    }

    fn at(&self) -> Sample {
        Sample {
            t: 0,
            st: 0,
            f: 0.0,
            h: None,
            fh: None,
        }
    }

    fn err(&self) -> Option<String> {
        Some(self.0.clone())
    }
}

impl OwnedSeries {
    fn snapshot(series: &dyn Series) -> Self {
        let mut iter = series.iterator();
        let mut samples = Vec::new();
        while iter.next() != SampleValueKind::None {
            samples.push(iter.at());
        }
        let err = iter.err();
        if err.is_some() {
            samples.clear();
        }
        Self {
            labels: series.labels().clone(),
            samples,
            drop_name: series.drop_name(),
            err,
        }
    }
}

impl Series for OwnedSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        if let Some(err) = &self.err {
            return Box::new(ErrorChunkIterator(err.clone()));
        }
        Box::new(VecChunkIterator::new(self.samples.clone()))
    }

    fn drop_name(&self) -> bool {
        self.drop_name
    }
}

pub(crate) fn collect_series(set: &mut dyn SeriesSet) -> Vec<Arc<dyn Series>> {
    let mut out = Vec::new();
    while set.next() {
        if let Some(series) = set.at_arc() {
            out.push(series);
        } else {
            out.push(Arc::new(OwnedSeries::snapshot(set.at())));
        }
    }
    out
}

/// Adds the federation tenant label to every series of the wrapped set.
pub struct AddLabelsSeriesSet {
    series: Vec<Arc<dyn Series>>,
    index: isize,
    err: Option<String>,
    warnings: Vec<String>,
}

impl AddLabelsSeriesSet {
    pub fn new(mut upstream: Box<dyn SeriesSet>, labels: Vec<Label>) -> Self {
        let raw_series = collect_series(upstream.as_mut());
        let err = upstream
            .err()
            .map(|err| format!("error querying {}: {}", labels_to_string(&labels), err));
        let warnings = upstream
            .warnings()
            .into_iter()
            .map(|warning| {
                format!(
                    "warning querying {}: {}",
                    labels_to_string(&labels),
                    warning
                )
            })
            .collect();
        let series = raw_series
            .into_iter()
            .map(|series| {
                let new_labels = set_labels_retain_existing(series.labels(), &labels);
                Arc::new(RelabeledSeries {
                    inner: series,
                    labels: new_labels,
                }) as Arc<dyn Series>
            })
            .collect();
        Self {
            series,
            index: -1,
            err,
            warnings,
        }
    }
}

struct RelabeledSeries {
    inner: Arc<dyn Series>,
    labels: Labels,
}

impl Series for RelabeledSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        self.inner.iterator()
    }

    fn drop_name(&self) -> bool {
        self.inner.drop_name()
    }
}

impl SeriesSet for AddLabelsSeriesSet {
    fn next(&mut self) -> bool {
        self.index += 1;
        self.index < self.series.len() as isize
    }

    fn at(&self) -> &dyn Series {
        self.series[self.index.max(0) as usize].as_ref()
    }

    fn at_arc(&self) -> Option<Arc<dyn Series>> {
        self.series.get(self.index.max(0) as usize).cloned()
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }

    fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }
}

/// Merges already sorted series sets, deduplicating equal label sets by
/// chaining their samples, matching storage.NewMergeSeriesSet with
/// ChainedSeriesMerge.
pub struct MergeSeriesSet {
    series: Vec<Arc<dyn Series>>,
    index: isize,
    err: Option<String>,
    warnings: Vec<String>,
}

impl MergeSeriesSet {
    pub fn new(mut sets: Vec<Box<dyn SeriesSet>>, limit: usize) -> Self {
        let mut all: Vec<Arc<dyn Series>> = Vec::new();
        let mut err = None;
        let mut warnings = Vec::new();
        for set in &mut sets {
            all.extend(collect_series(set.as_mut()));
            if err.is_none() {
                err = set.err();
            }
            warnings.extend(set.warnings());
        }
        all.sort_by(|a, b| a.labels().cmp(b.labels()));
        let mut merged: Vec<Arc<dyn Series>> = Vec::new();
        let mut group: Vec<Arc<dyn Series>> = Vec::new();
        for series in all {
            if let Some(first) = group.first() {
                if first.labels() != series.labels() {
                    merged.push(chain_group(std::mem::take(&mut group)));
                }
            }
            group.push(series);
        }
        if !group.is_empty() {
            merged.push(chain_group(group));
        }
        if limit > 0 {
            merged.truncate(limit);
        }

        Self {
            series: merged,
            index: -1,
            err,
            warnings,
        }
    }
}

fn chain_group(group: Vec<Arc<dyn Series>>) -> Arc<dyn Series> {
    let first = group
        .first()
        .map(|series| series.labels().clone())
        .unwrap_or_default();
    let drop_name = group.first().is_some_and(|series| series.drop_name());
    Arc::new(ChainedSeries {
        labels: first,
        sources: group,
        drop_name,
    })
}

struct ChainedSeries {
    labels: Labels,
    sources: Vec<Arc<dyn Series>>,
    drop_name: bool,
}

impl Series for ChainedSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        let mut samples = Vec::new();
        let mut err = None;
        for source in &self.sources {
            let mut iter = source.iterator();
            while iter.next() != SampleValueKind::None {
                samples.push(iter.at());
            }
            if err.is_none() {
                err = iter.err();
            }
            if err.is_some() {
                break;
            }
        }
        if let Some(err) = err {
            return Box::new(VecChunkIterator::with_err(Vec::new(), Some(err)));
        }
        samples.sort_by_key(|sample| sample.t);
        samples.dedup_by_key(|sample| sample.t);
        Box::new(VecChunkIterator::new(samples))
    }

    fn drop_name(&self) -> bool {
        self.drop_name
    }
}

impl SeriesSet for MergeSeriesSet {
    fn next(&mut self) -> bool {
        self.index += 1;
        self.index < self.series.len() as isize
    }

    fn at(&self) -> &dyn Series {
        self.series[self.index.max(0) as usize].as_ref()
    }

    fn at_arc(&self) -> Option<Arc<dyn Series>> {
        self.series.get(self.index.max(0) as usize).cloned()
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }

    fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }
}

pub(crate) struct VecChunkIterator {
    samples: Vec<Sample>,
    idx: isize,
    current_kind: SampleValueKind,
    err: Option<String>,
}

impl VecChunkIterator {
    pub(crate) fn new(samples: Vec<Sample>) -> Self {
        Self::with_err(samples, None)
    }

    pub(crate) fn with_err(samples: Vec<Sample>, err: Option<String>) -> Self {
        Self {
            samples,
            idx: -1,
            current_kind: SampleValueKind::None,
            err,
        }
    }

    fn load(&mut self, idx: usize) {
        if idx >= self.samples.len() {
            self.current_kind = SampleValueKind::None;
            return;
        }
        self.current_kind = self.samples[idx].kind();
    }
}

impl ChunkIterator for VecChunkIterator {
    fn next(&mut self) -> SampleValueKind {
        if self.err.is_some() {
            self.current_kind = SampleValueKind::None;
            return SampleValueKind::None;
        }
        let next = self.idx + 1;
        if next < 0 || next as usize >= self.samples.len() {
            self.idx = self.samples.len() as isize;
            self.current_kind = SampleValueKind::None;
            return SampleValueKind::None;
        }
        self.idx = next;
        self.load(next as usize);
        self.current_kind
    }

    fn seek(&mut self, t: i64) -> SampleValueKind {
        if self.err.is_some() {
            self.current_kind = SampleValueKind::None;
            return SampleValueKind::None;
        }
        let mut idx = 0;
        while idx < self.samples.len() && self.samples[idx].t < t {
            idx += 1;
        }
        self.idx = idx as isize;
        self.load(idx);
        self.current_kind
    }

    fn at(&self) -> Sample {
        if self.idx < 0 || self.idx as usize >= self.samples.len() {
            return Sample::default();
        }
        self.samples[self.idx as usize].clone()
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }
}

