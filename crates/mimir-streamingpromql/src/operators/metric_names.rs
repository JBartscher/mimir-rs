//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/metric_names.go.

use crate::types::SeriesMetadata;

#[derive(Clone, Debug, Default)]
pub struct MetricNames {
    names: Vec<String>,
}

impl MetricNames {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn capture_metric_names(&mut self, metadata: &[SeriesMetadata]) {
        self.names = metadata
            .iter()
            .map(|series| {
                series
                    .labels
                    .get(mimir_tsdb::labels::METRIC_NAME)
                    .to_string()
            })
            .collect();
    }

    pub fn get_metric_name_for_series(&self, series_index: usize) -> &str {
        &self.names[series_index]
    }
}
