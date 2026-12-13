//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/concat.go

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    pool::{get_int_slice, put_int_slice},
    Annotations, Error, FPoint, HPoint, InstantVectorOperator, InstantVectorSeriesData, Matcher,
    Operator, OperatorEvaluationStats, PrepareParams, SeriesMetadata, SeriesOperator,
};

pub struct Concat {
    pub inner: Vec<Box<dyn InstantVectorOperator>>,
    pub memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    series_counts: Vec<i64>,
    next_operator_index: usize,
}

impl Concat {
    pub fn new(
        inner: Vec<Box<dyn InstantVectorOperator>>,
        memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Self, String> {
        if inner.is_empty() {
            return Err("no inner operators passed to NewConcat".to_string());
        }
        Ok(Self {
            inner,
            memory_consumption_tracker,
            series_counts: Vec::new(),
            next_operator_index: 0,
        })
    }

    pub fn series_counts(&self) -> &[i64] {
        &self.series_counts
    }

    pub fn next_operator_index(&self) -> usize {
        self.next_operator_index
    }
}

impl Operator for Concat {
    fn expression_position(&self) -> PositionRange {
        self.inner
            .first()
            .map(|inner| inner.expression_position())
            .unwrap_or_default()
    }

    fn close(&mut self) {
        for inner in &mut self.inner {
            inner.close();
        }
        put_int_slice(&mut self.series_counts, &self.memory_consumption_tracker);
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        for inner in &mut self.inner {
            inner.prepare(params, Arc::clone(&tracker))?;
        }
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        for inner in &mut self.inner {
            inner.after_prepare()?;
        }
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        for inner in &mut self.inner {
            inner.finished_reading()?;
        }
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let operators: Vec<&mut dyn Operator> = self
            .inner
            .iter_mut()
            .map(|inner| inner.as_mut() as &mut dyn Operator)
            .collect();
        crate::types::finalize_and_combine(operators)
    }
}

impl SeriesOperator for Concat {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.series_counts = get_int_slice(self.inner.len(), &self.memory_consumption_tracker)?;
        let mut results = Vec::with_capacity(self.inner.len());
        let mut series_count = 0usize;
        for inner in &mut self.inner {
            let result = inner.series_metadata(matchers, Arc::clone(&tracker))?;
            series_count += result.len();
            self.series_counts.push(result.len() as i64);
            results.push(result);
        }

        let mut combined = crate::types::pool::get_series_metadata_slice(
            series_count,
            &self.memory_consumption_tracker,
        )?;
        for mut result in results {
            combined.append(&mut result);
            // The labels stay accounted for through combined. Clear the inner
            // slice before returning it so only its allocation is released.
            result.clear();
            crate::types::pool::put_series_metadata_slice(
                &mut result,
                &self.memory_consumption_tracker,
            );
        }
        Ok(combined)
    }
}

impl InstantVectorOperator for Concat {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.next_operator_index >= self.inner.len() {
            return Err(crate::types::EOS);
        }
        while self
            .series_counts
            .get(self.next_operator_index)
            .copied()
            .unwrap_or(0)
            == 0
        {
            self.next_operator_index += 1;
            if self.next_operator_index >= self.inner.len() {
                return Err(crate::types::EOS);
            }
        }

        let data = self.inner[self.next_operator_index].next_series();
        if let Some(count) = self.series_counts.get_mut(self.next_operator_index) {
            *count -= 1;
        }
        data
    }
}

pub fn create_mock_data(
    idx: i64,
    tracker: &Arc<MemoryConsumptionTracker>,
) -> Result<InstantVectorSeriesData, Error> {
    let mut floats = crate::types::pool::get_fpoint_slice(2, tracker)?;
    floats.push(FPoint::new(0, 100.0 + idx as f64));
    floats.push(FPoint::new(1000, 200.0 + idx as f64));

    let mut histograms = crate::types::pool::get_hpoint_slice(2, tracker)?;
    for (t, count) in [(2000, 300.0 + idx as f64), (3000, 400.0 + idx as f64)] {
        histograms.push(HPoint::new(
            t,
            Some(Arc::new(mimir_tsdb::chunkenc::FloatHistogram {
                count,
                ..Default::default()
            })),
        ));
    }

    Ok(InstantVectorSeriesData { floats, histograms })
}
