//! Ported from github.com/grafana/mimir/pkg/mimirtool/minisdk/panel.go.

use serde::{Deserialize, Serialize};

use crate::minisdk::datasource::DatasourceRef;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Panel {
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub title: String,
    #[serde(default, rename = "type")]
    pub panel_type: String,
    #[serde(default)]
    pub datasource: Option<DatasourceRef>,
    #[serde(default)]
    pub targets: Vec<Target>,
    #[serde(default)]
    pub panels: Vec<Panel>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Target {
    #[serde(default)]
    pub expr: String,
    #[serde(default)]
    pub query: String,
    #[serde(default)]
    pub raw_sql: String,
    #[serde(default)]
    pub datasource: Option<DatasourceRef>,
}

impl Panel {
    pub fn supports_targets(&self) -> bool {
        if !is_known_panel_type(&self.panel_type) {
            return true;
        }
        matches!(
            self.panel_type.as_str(),
            "graph"
                | "table"
                | "singlestat"
                | "stat"
                | "bargauge"
                | "heatmap"
                | "timeseries"
                | "gauge"
                | "barchart"
                | "piechart"
                | "state-timeline"
                | "status-history"
                | "histogram"
                | "candlestick"
                | "canvas"
                | "flamegraph"
                | "geomap"
                | "nodeGraph"
                | "trend"
                | "xychart"
        )
    }

    pub fn get_targets(&self) -> &[Target] {
        &self.targets
    }
}

fn is_known_panel_type(panel_type: &str) -> bool {
    matches!(
        panel_type,
        "graph"
            | "table"
            | "text"
            | "singlestat"
            | "stat"
            | "dashlist"
            | "bargauge"
            | "heatmap"
            | "timeseries"
            | "row"
            | "gauge"
            | "barchart"
            | "trend"
            | "traces"
            | "logs"
            | "news"
            | "alertlist"
            | "canvas"
            | "piechart"
            | "annolist"
            | "histogram"
            | "status-history"
            | "candlestick"
            | "state-timeline"
            | "flamegraph"
            | "geomap"
            | "nodeGraph"
            | "xychart"
    )
}
