//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/sort_by_label.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::labels::Labels;

use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, SeriesMetadata};
use crate::types::operator::{InstantVectorOperator, Matcher, Operator, PrepareParams, EOS};
use crate::types::stats::{finalize_and_combine, OperatorEvaluationStats};

pub struct SortByLabel {
    inner: Box<dyn InstantVectorOperator>,
    descending: bool,
    labels: Vec<String>,
    expression_position: PositionRange,
    series_index: usize,
    original_indexes: Vec<usize>,
    buffered: Vec<Option<InstantVectorSeriesData>>,
    next_inner: usize,
}

impl SortByLabel {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        descending: bool,
        labels: Vec<String>,
        _memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            inner,
            descending,
            labels,
            expression_position,
            series_index: 0,
            original_indexes: Vec::new(),
            buffered: Vec::new(),
            next_inner: 0,
        }
    }

    fn cmp_metadata(&self, a: &Labels, b: &Labels) -> std::cmp::Ordering {
        for label in &self.labels {
            let v1 = a.get(label);
            let v2 = b.get(label);
            if v1 == v2 {
                continue;
            }
            let ord = natural_cmp(v1, v2);
            if ord != std::cmp::Ordering::Equal {
                return if self.descending { ord.reverse() } else { ord };
            }
        }
        let ord = Labels::compare(a, b).cmp(&0);
        if self.descending {
            ord.reverse()
        } else {
            ord
        }
    }
}

fn chunkify(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    let mut start = 0;
    let mut in_digits = bytes.first().is_some_and(u8::is_ascii_digit);
    for (i, b) in bytes.iter().enumerate() {
        let digit = b.is_ascii_digit();
        if digit != in_digits {
            out.push(&s[start..i]);
            start = i;
            in_digits = digit;
        }
    }
    if start < s.len() {
        out.push(&s[start..]);
    }
    out
}

fn cmp_numeric_chunk(a: &str, b: &str) -> std::cmp::Ordering {
    let a_trim = a.trim_start_matches('0');
    let b_trim = b.trim_start_matches('0');
    a_trim
        .len()
        .cmp(&b_trim.len())
        .then_with(|| a_trim.cmp(b_trim))
}

fn natural_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    let ca = chunkify(a);
    let cb = chunkify(b);
    for (chunk_a, chunk_b) in ca.iter().zip(cb.iter()) {
        let a_is_digits = chunk_a.as_bytes().first().is_some_and(u8::is_ascii_digit);
        let b_is_digits = chunk_b.as_bytes().first().is_some_and(u8::is_ascii_digit);
        let ord = if a_is_digits && b_is_digits {
            cmp_numeric_chunk(chunk_a, chunk_b)
        } else {
            chunk_a.cmp(chunk_b)
        };
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    ca.len().cmp(&cb.len())
}

impl Operator for SortByLabel {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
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
        self.buffered.clear();
        self.original_indexes.clear();
        self.inner.finished_reading()
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        finalize_and_combine(vec![self.inner.as_mut()])
    }
}

impl crate::types::operator::SeriesOperator for SortByLabel {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut metadata = self.inner.series_metadata(matchers, tracker)?;
        let mut indexes: Vec<usize> = (0..metadata.len()).collect();
        let descending = self.descending;
        let labels = self.labels.clone();
        let this = &*self;
        indexes.sort_by(|&i, &j| this.cmp_metadata(&metadata[i].labels, &metadata[j].labels));
        let _ = (descending, labels);
        let mut sorted_metadata: Vec<SeriesMetadata> = Vec::with_capacity(metadata.len());
        for &i in &indexes {
            sorted_metadata.push(std::mem::take(&mut metadata[i]));
        }
        self.buffered = vec![None; indexes.len()];
        self.original_indexes = indexes;
        self.series_index = 0;
        self.next_inner = 0;
        Ok(sorted_metadata)
    }
}

impl InstantVectorOperator for SortByLabel {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.series_index >= self.original_indexes.len() {
            return Err(EOS);
        }
        let original_index = self.original_indexes[self.series_index];
        self.series_index += 1;
        while self.next_inner <= original_index {
            let data = self.inner.next_series()?;
            self.buffered[self.next_inner] = Some(data);
            self.next_inner += 1;
        }
        self.buffered[original_index]
            .take()
            .ok_or_else(|| Error::Message("series returned more than once".into()))
    }
}
