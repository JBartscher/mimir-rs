//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/aggregations/topkbottomk/topk_bottomk.go.

use std::sync::Arc;

use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;

use super::instant_query::InstantQuery;
use super::range_query::RangeQuery;
use crate::types::annotations::Error;
use crate::types::data::QueryTimeRange;
use crate::types::operator::{InstantVectorOperator, ScalarOperator};
use mimir_proto::client::streaming::MemoryConsumptionSource;

pub(crate) fn get_f64_slice(
    len: usize,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) -> Result<Vec<f64>, Error> {
    let capacity = len.max(1).next_power_of_two();
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * crate::types::pool::F64_SIZE,
        MemoryConsumptionSource::Float64Slices,
    )?;
    Ok(Vec::with_capacity(capacity))
}

pub(crate) fn put_f64_slice(
    slice: &mut Vec<f64>,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) {
    let mut owned = std::mem::take(slice);
    let capacity = owned.capacity();
    owned.clear();
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * crate::types::pool::F64_SIZE,
            MemoryConsumptionSource::Float64Slices,
        );
    }
}

pub(crate) fn get_usize_slice(
    len: usize,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) -> Result<Vec<usize>, Error> {
    let capacity = len.max(1).next_power_of_two();
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * crate::types::pool::I64_SIZE,
        MemoryConsumptionSource::Int64Slices,
    )?;
    Ok(Vec::with_capacity(capacity))
}

pub(crate) fn put_usize_slice(
    slice: &mut Vec<usize>,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) {
    let mut owned = std::mem::take(slice);
    let capacity = owned.capacity();
    owned.clear();
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * crate::types::pool::I64_SIZE,
            MemoryConsumptionSource::Int64Slices,
        );
    }
}

pub fn format_parameter_value(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value == f64::INFINITY {
        return "+Inf".to_string();
    }
    if value == f64::NEG_INFINITY {
        return "-Inf".to_string();
    }
    value.to_string()
}

pub fn convertible_to_int64(value: f64) -> bool {
    value <= i64::MAX as f64 && value >= i64::MIN as f64
}

pub fn topk_less(i: f64, j: f64) -> bool {
    if i.is_nan() {
        return true;
    }
    if j.is_nan() {
        return false;
    }
    i < j
}

pub fn bottomk_less(i: f64, j: f64) -> bool {
    if i.is_nan() {
        return false;
    }
    if j.is_nan() {
        return true;
    }
    i > j
}

#[allow(clippy::too_many_arguments)]
pub fn new(
    inner: Box<dyn InstantVectorOperator>,
    param: Box<dyn ScalarOperator>,
    time_range: QueryTimeRange,
    mut grouping: Vec<String>,
    without: bool,
    is_topk: bool,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    expression_position: PositionRange,
) -> Box<dyn InstantVectorOperator> {
    if without {
        grouping.push(mimir_tsdb::labels::METRIC_NAME.to_string());
    }
    grouping.sort();
    if time_range.step_count == 1 {
        Box::new(InstantQuery::new(
            inner,
            param,
            time_range,
            grouping,
            without,
            is_topk,
            tracker,
            expression_position,
        ))
    } else {
        Box::new(RangeQuery::new(
            inner,
            param,
            time_range,
            grouping,
            without,
            is_topk,
            tracker,
            expression_position,
        ))
    }
}

pub fn operation_for(op: ItemType, is_topk: bool) -> bool {
    let _ = op;
    is_topk
}
