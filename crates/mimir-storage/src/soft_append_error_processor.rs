//! Identifies soft append errors and dispatches the matching callback.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/soft_append_error_processor.go

use mimir_proto::compat::LabelAdapter;
use mimir_tsdb::chunkenc::HistogramValidationError;

/// A non-nil append error passed to SoftAppendErrorProcessor::process_err.
#[derive(Debug, Clone, PartialEq)]
pub enum AppendError {
    OutOfBounds,
    OutOfOrderSample,
    TooOldSample,
    TooFarInFuture,
    DuplicateSampleForTimestamp(String),
    MaxSeriesPerUser,
    MaxSeriesPerMetric,
    Histogram(HistogramValidationError),
    SeriesLabelsNotSorted,
    Other(String),
}

impl AppendError {
    pub fn message(&self) -> String {
        match self {
            Self::OutOfBounds => "out of bounds".to_string(),
            Self::OutOfOrderSample => "out of order sample".to_string(),
            Self::TooOldSample => "too old sample".to_string(),
            Self::TooFarInFuture => {
                "received a sample whose timestamp is too far in the future".to_string()
            }
            Self::DuplicateSampleForTimestamp(msg) => msg.clone(),
            Self::MaxSeriesPerUser => "per-user series limit exceeded".to_string(),
            Self::MaxSeriesPerMetric => "per-metric series limit exceeded".to_string(),
            Self::Histogram(err) => err.to_string(),
            Self::SeriesLabelsNotSorted => "series labels are not sorted".to_string(),
            Self::Other(msg) => msg.clone(),
        }
    }
}

type LabelsCallback = Box<dyn Fn(i64, &[LabelAdapter]) + Send + Sync>;
type DuplicateCallback = Box<dyn Fn(&str, i64, &[LabelAdapter]) + Send + Sync>;
type LabelsOnlyCallback = Box<dyn Fn(&[LabelAdapter]) + Send + Sync>;
type HistogramCallback = Box<dyn Fn(&AppendError, i64, &[LabelAdapter]) -> bool + Send + Sync>;

/// Ported from util/globalerror callbacks used by soft append processing.
pub struct SoftAppendErrorProcessor {
    common_callback: Box<dyn Fn() + Send + Sync>,
    err_out_of_bounds: LabelsCallback,
    err_out_of_order_sample: LabelsCallback,
    err_too_old_sample: LabelsCallback,
    sample_too_far_in_future: LabelsCallback,
    err_duplicate_sample_for_timestamp: DuplicateCallback,
    max_series_per_user: LabelsOnlyCallback,
    max_series_per_metric: LabelsOnlyCallback,
    err_histogram: HistogramCallback,
    err_labels_not_sorted: LabelsOnlyCallback,
}

impl SoftAppendErrorProcessor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        common_callback: Box<dyn Fn() + Send + Sync>,
        err_out_of_bounds: LabelsCallback,
        err_out_of_order_sample: LabelsCallback,
        err_too_old_sample: LabelsCallback,
        sample_too_far_in_future: LabelsCallback,
        err_duplicate_sample_for_timestamp: DuplicateCallback,
        max_series_per_user: LabelsOnlyCallback,
        max_series_per_metric: LabelsOnlyCallback,
        err_histogram: HistogramCallback,
        err_labels_not_sorted: LabelsOnlyCallback,
    ) -> Self {
        Self {
            common_callback,
            err_out_of_bounds,
            err_out_of_order_sample,
            err_too_old_sample,
            sample_too_far_in_future,
            err_duplicate_sample_for_timestamp,
            max_series_per_user,
            max_series_per_metric,
            err_histogram,
            err_labels_not_sorted,
        }
    }

    /// Returns true for a soft error, calling the matching callback.
    pub fn process_err(&mut self, err: &AppendError, ts: i64, labels: &[LabelAdapter]) -> bool {
        (self.common_callback)();
        match err {
            AppendError::OutOfBounds => {
                (self.err_out_of_bounds)(ts, labels);
                true
            }
            AppendError::OutOfOrderSample => {
                (self.err_out_of_order_sample)(ts, labels);
                true
            }
            AppendError::TooOldSample => {
                (self.err_too_old_sample)(ts, labels);
                true
            }
            AppendError::TooFarInFuture => {
                (self.sample_too_far_in_future)(ts, labels);
                true
            }
            AppendError::DuplicateSampleForTimestamp(msg) => {
                (self.err_duplicate_sample_for_timestamp)(msg, ts, labels);
                true
            }
            AppendError::MaxSeriesPerUser => {
                (self.max_series_per_user)(labels);
                true
            }
            AppendError::MaxSeriesPerMetric => {
                (self.max_series_per_metric)(labels);
                true
            }
            AppendError::Histogram(_) => (self.err_histogram)(err, ts, labels),
            AppendError::SeriesLabelsNotSorted => {
                (self.err_labels_not_sorted)(labels);
                true
            }
            AppendError::Other(_) => false,
        }
    }
}
