//! Helpers shared by operators.

use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    pool::{put_fpoint_slice, put_hpoint_slice},
    InstantVectorSeriesData,
};

pub(crate) fn put_instant_vector_series_data(
    mut data: InstantVectorSeriesData,
    tracker: &MemoryConsumptionTracker,
) {
    for point in &mut data.histograms {
        point.h = None;
    }
    put_fpoint_slice(&mut data.floats, tracker);
    put_hpoint_slice(&mut data.histograms, tracker);
}
