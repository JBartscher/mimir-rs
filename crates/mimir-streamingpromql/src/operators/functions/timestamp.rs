//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/timestamp.go.

use std::sync::Arc;

use super::common::{
    drop_series_name_definition, FunctionOverInstantVectorDefinition, InstantVectorSeriesFunction,
};
use crate::types::data::{FPoint, InstantVectorSeriesData, InstantVectorSeriesDataIterator};
use crate::types::pool::put_fpoint_slice;

pub fn timestamp_definition() -> FunctionOverInstantVectorDefinition {
    FunctionOverInstantVectorDefinition {
        series_data_func: Arc::new(timestamp),
        series_metadata_function: drop_series_name_definition(),
    }
}

pub fn timestamp(
    data: InstantVectorSeriesData,
    _scalar_args: &[crate::types::data::ScalarData],
    _time_range: crate::types::data::QueryTimeRange,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) -> Result<InstantVectorSeriesData, crate::types::operator::Error> {
    let data_for_iter = data.clone();
    let mut output = InstantVectorSeriesData::default();
    let mut output_floats = if !data.histograms.is_empty() {
        let mut floats = crate::types::pool::get_fpoint_slice(
            data.floats.len() + data.histograms.len(),
            tracker,
        )?;
        floats.reserve(data.floats.len() + data.histograms.len());
        floats
    } else {
        let mut floats = data.floats;
        floats.clear();
        floats
    };
    let mut it = InstantVectorSeriesDataIterator::default();
    it.reset(data_for_iter);
    while let Some(sample) = it.next() {
        let t = match sample {
            crate::types::data::NextSample::Float(t, _) => t,
            crate::types::data::NextSample::Histogram(t, _, _) => t,
        };
        output_floats.push(FPoint::new(t, t as f64 / 1000.0));
    }
    output.floats = output_floats;
    Ok(output)
}

#[allow(dead_code)]
fn _put(
    data: &mut Vec<FPoint>,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) {
    put_fpoint_slice(data, tracker);
}

#[allow(dead_code)]
fn _unused_arc(_: Arc<InstantVectorSeriesFunction>) {}
