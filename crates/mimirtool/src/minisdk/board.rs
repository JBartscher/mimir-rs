//! Ported from github.com/grafana/mimir/pkg/mimirtool/minisdk/board.go.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::minisdk::datasource::{null_to_default, DatasourceRef};
use crate::minisdk::panel::Panel;
use crate::minisdk::row::Row;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Board {
    #[serde(default, deserialize_with = "null_to_default")]
    pub id: u64,
    #[serde(default)]
    pub uid: String,
    #[serde(default)]
    pub slug: String,
    #[serde(default)]
    pub title: String,
    #[serde(default, deserialize_with = "null_to_default")]
    pub tags: Vec<String>,
    #[serde(default, deserialize_with = "null_to_default")]
    pub panels: Vec<Panel>,
    #[serde(default, deserialize_with = "null_to_default")]
    pub rows: Vec<Row>,
    #[serde(default)]
    pub templating: Templating,
    #[serde(default)]
    pub annotations: Annotations,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Templating {
    #[serde(default)]
    pub list: Vec<TemplateVariable>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TemplateVariable {
    #[serde(default)]
    pub name: String,
    #[serde(default, rename = "type")]
    pub variable_type: String,
    #[serde(default)]
    pub datasource: Option<DatasourceRef>,
    #[serde(default)]
    pub query: Value,
    #[serde(default)]
    pub definition: Value,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Annotations {
    #[serde(default)]
    pub list: Vec<Annotation>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Annotation {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub datasource: Option<DatasourceRef>,
    #[serde(default)]
    pub query: String,
    #[serde(default)]
    pub expr: String,
    #[serde(default, rename = "type")]
    pub annotation_type: String,
}
