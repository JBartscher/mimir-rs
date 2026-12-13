//! Ported from github.com/grafana/mimir/pkg/mimirtool/minisdk/row.go.

use serde::{Deserialize, Serialize};

use crate::minisdk::panel::Panel;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Row {
    #[serde(default)]
    pub panels: Vec<Panel>,
}
