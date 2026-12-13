//! Ported from github.com/grafana/mimir/pkg/mimirtool/analyze/ruler.go and grafana.go.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

fn null_if_empty<T>(values: &[T]) -> Option<&[T]> {
    if values.is_empty() {
        None
    } else {
        Some(values)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct MetricsInRuler {
    pub metrics_used: Vec<String>,
    pub overall_metrics: BTreeSet<String>,
    pub rule_groups: Vec<RuleGroupMetrics>,
}

impl Serialize for MetricsInRuler {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("MetricsInRuler", 2)?;
        state.serialize_field("metricsUsed", &null_if_empty(&self.metrics_used))?;
        state.serialize_field("ruleGroups", &null_if_empty(&self.rule_groups))?;
        state.end()
    }
}

impl<'de> Deserialize<'de> for MetricsInRuler {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Raw {
            #[serde(default, rename = "metricsUsed")]
            metrics_used: Option<Vec<String>>,
            #[serde(default, rename = "ruleGroups")]
            rule_groups: Option<Vec<RuleGroupMetrics>>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            metrics_used: raw.metrics_used.unwrap_or_default(),
            overall_metrics: BTreeSet::new(),
            rule_groups: raw.rule_groups.unwrap_or_default(),
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RuleGroupMetrics {
    pub namespace: String,
    pub group_name: String,
    pub metrics: Option<Vec<String>>,
    pub parse_errors: Option<Vec<String>>,
}

impl Serialize for RuleGroupMetrics {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("RuleGroupMetrics", 4)?;
        state.serialize_field("namspace", &self.namespace)?;
        state.serialize_field("name", &self.group_name)?;
        state.serialize_field("metrics", &self.metrics)?;
        state.serialize_field("parse_errors", &self.parse_errors)?;
        state.end()
    }
}

impl<'de> Deserialize<'de> for RuleGroupMetrics {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Raw {
            #[serde(default, rename = "namspace")]
            namespace: String,
            #[serde(default)]
            name: String,
            #[serde(default)]
            metrics: Option<Vec<String>>,
            #[serde(default)]
            parse_errors: Option<Vec<String>>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            namespace: raw.namespace,
            group_name: raw.name,
            metrics: raw.metrics,
            parse_errors: raw.parse_errors,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct MetricsInGrafana {
    pub metrics_used: Vec<String>,
    pub overall_metrics: BTreeSet<String>,
    pub dashboards: Vec<DashboardMetrics>,
}

impl Serialize for MetricsInGrafana {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("MetricsInGrafana", 2)?;
        state.serialize_field("metricsUsed", &null_if_empty(&self.metrics_used))?;
        state.serialize_field("dashboards", &null_if_empty(&self.dashboards))?;
        state.end()
    }
}

impl<'de> Deserialize<'de> for MetricsInGrafana {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Raw {
            #[serde(default, rename = "metricsUsed")]
            metrics_used: Option<Vec<String>>,
            #[serde(default)]
            dashboards: Option<Vec<DashboardMetrics>>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            metrics_used: raw.metrics_used.unwrap_or_default(),
            overall_metrics: BTreeSet::new(),
            dashboards: raw.dashboards.unwrap_or_default(),
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DashboardMetrics {
    pub slug: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub uid: String,
    pub title: String,
    pub metrics: Vec<String>,
    pub parse_errors: Vec<String>,
}

pub fn sorted_strings(set: &BTreeSet<String>) -> Vec<String> {
    set.iter().cloned().collect()
}

pub fn valid_metric_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_' || first == ':') {
        return false;
    }
    chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == ':')
}
