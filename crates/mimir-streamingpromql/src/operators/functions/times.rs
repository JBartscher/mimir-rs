//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/times.go.

use std::sync::Arc;

use mimir_common::go_time::{go_float_to_i64, GoUtc};

use super::common::{drop_series_name_definition, InstantVectorSeriesFunction};
use crate::types::pool::put_hpoint_slice;

fn time_wrapper(
    f: impl Fn(TimeParts) -> f64 + Send + Sync + 'static,
) -> Arc<InstantVectorSeriesFunction> {
    let f = Arc::new(f);
    Arc::new(move |mut data, _, _, tracker| {
        put_hpoint_slice(&mut data.histograms, tracker);
        for p in &mut data.floats {
            let t = TimeParts::from_unix_seconds(go_float_to_i64(p.f.floor()));
            p.f = f(t);
        }
        Ok(data)
    })
}

#[derive(Clone, Copy)]
pub struct TimeParts {
    pub year: i64,
    pub month: u32,
    pub day: u32,
    pub hour: u32,
    pub minute: u32,
    pub weekday: u32,
    pub year_day: u32,
    pub days_in_month: u32,
}

impl TimeParts {
    pub fn from_unix_seconds(seconds: i64) -> Self {
        let t = GoUtc::from_unix(seconds);
        Self {
            year: t.year(),
            month: t.month(),
            day: t.day(),
            hour: t.hour(),
            minute: t.minute(),
            weekday: t.weekday(),
            year_day: t.year_day(),
            days_in_month: t.days_in_month(),
        }
    }
}

pub fn days_in_month() -> Arc<InstantVectorSeriesFunction> {
    time_wrapper(|t| t.days_in_month as f64)
}
pub fn day_of_month() -> Arc<InstantVectorSeriesFunction> {
    time_wrapper(|t| t.day as f64)
}
pub fn day_of_week() -> Arc<InstantVectorSeriesFunction> {
    time_wrapper(|t| t.weekday as f64)
}
pub fn day_of_year() -> Arc<InstantVectorSeriesFunction> {
    time_wrapper(|t| t.year_day as f64)
}
pub fn hour() -> Arc<InstantVectorSeriesFunction> {
    time_wrapper(|t| t.hour as f64)
}
pub fn minute() -> Arc<InstantVectorSeriesFunction> {
    time_wrapper(|t| t.minute as f64)
}
pub fn month() -> Arc<InstantVectorSeriesFunction> {
    time_wrapper(|t| t.month as f64)
}
pub fn year() -> Arc<InstantVectorSeriesFunction> {
    time_wrapper(|t| t.year as f64)
}

pub fn time_definition(
    func: Arc<InstantVectorSeriesFunction>,
) -> super::common::FunctionOverInstantVectorDefinition {
    super::common::FunctionOverInstantVectorDefinition {
        series_data_func: func,
        series_metadata_function: drop_series_name_definition(),
    }
}
