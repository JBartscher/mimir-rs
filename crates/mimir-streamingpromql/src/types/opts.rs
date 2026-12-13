//! Ported from github.com/grafana/mimir/pkg/streamingpromql/types/opts.go.

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ExplainValue {
    Unknown,
    Cost,
}

pub fn parse_explain_values(values: &[String]) -> Vec<ExplainValue> {
    let mut out = Vec::new();
    for value in values {
        if value.eq_ignore_ascii_case("cost") && !out.contains(&ExplainValue::Cost) {
            out.push(ExplainValue::Cost);
        }
    }
    out
}

#[derive(Clone, Debug)]
pub struct MimirQueryOpts {
    enable_per_step_stats: bool,
    lookback_delta_ms: i64,
    use_start_timestamps: Option<bool>,
    explain: Vec<ExplainValue>,
}

impl MimirQueryOpts {
    pub fn new(
        enable_per_step_stats: bool,
        lookback_delta_ms: i64,
        use_start_timestamps: Option<bool>,
        explain: Vec<ExplainValue>,
    ) -> Self {
        Self {
            enable_per_step_stats,
            lookback_delta_ms,
            use_start_timestamps,
            explain,
        }
    }

    pub fn enable_per_step_stats(&self) -> bool {
        self.enable_per_step_stats
    }

    pub fn lookback_delta_ms(&self) -> i64 {
        self.lookback_delta_ms
    }

    pub fn use_start_timestamps(&self) -> Option<bool> {
        self.use_start_timestamps
    }

    pub fn explain(&self) -> &[ExplainValue] {
        &self.explain
    }
}
