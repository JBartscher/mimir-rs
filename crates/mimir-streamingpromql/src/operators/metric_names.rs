//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/metric_names.go.

use crate::types::SeriesMetadata;

/// Run-length encoded metric names: each run is `(end_exclusive_idx, name)`.
#[derive(Clone, Debug, Default)]
pub struct MetricNames {
    runs: Vec<(usize, String)>,
}

impl MetricNames {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn capture_metric_names(&mut self, metadata: &[SeriesMetadata]) {
        self.runs.clear();
        for (idx, series) in metadata.iter().enumerate() {
            let name = series.labels.get(mimir_tsdb::labels::METRIC_NAME);
            match self.runs.last_mut() {
                Some(last) if last.1 == name => last.0 = idx + 1,
                _ => self.runs.push((idx + 1, name.to_string())),
            }
        }
    }

    pub fn get_metric_name_for_series(&self, series_index: usize) -> &str {
        if self.runs.len() == 1 && series_index < self.runs[0].0 {
            return &self.runs[0].1;
        }
        let pos = self.runs.partition_point(|(end, _)| *end <= series_index);
        &self.runs[pos].1
    }

    pub fn get(&self, idx: usize) -> &str {
        match self.runs.last() {
            Some(last) if idx < last.0 => self.get_metric_name_for_series(idx),
            _ => "",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mimir_tsdb::labels::Labels;

    fn md(name: &str) -> SeriesMetadata {
        SeriesMetadata {
            labels: Labels::from_strings(&["__name__", name]),
            drop_name: false,
        }
    }

    #[test]
    fn empty() {
        let mut m = MetricNames::new();
        m.capture_metric_names(&[]);
        assert_eq!(m.get(0), "");
    }

    #[test]
    fn single_metric_one_run() {
        let mut m = MetricNames::new();
        let md: Vec<_> = (0..100).map(|_| md("a")).collect();
        m.capture_metric_names(&md);
        assert_eq!(m.runs.len(), 1);
        assert_eq!(m.get_metric_name_for_series(99), "a");
        assert_eq!(m.get(100), "");
    }

    #[test]
    fn alternating_and_grouped() {
        let mut m = MetricNames::new();
        m.capture_metric_names(&[md("a"), md("b"), md("a"), md("a"), md("c")]);
        assert_eq!(m.runs.len(), 4);
        let got: Vec<&str> = (0..5).map(|i| m.get_metric_name_for_series(i)).collect();
        assert_eq!(got, ["a", "b", "a", "a", "c"]);
        assert_eq!(m.get(5), "");
        assert_eq!(m.get(1000), "");
    }
}
