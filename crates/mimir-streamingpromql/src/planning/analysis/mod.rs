//! Query analysis: parsing, planning stages, and their JSON representation.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/analysis.

use std::time::Duration;

use serde_json::{json, Map, Value};

use crate::expression::{build_plan, ensure_subquery_steps, parse_expression, preprocess_expr};
use crate::planning::{QueryPlan, QueryPlanEncodingOptions, QueryPlanVersion};
use crate::types::QueryTimeRange;

#[derive(Clone, Debug, PartialEq)]
pub struct AstStage {
    pub name: String,
    pub duration: Option<Duration>,
    pub output_expression: String,
}

impl AstStage {
    pub fn new(name: impl Into<String>, output_expression: String) -> Option<Self> {
        Some(Self {
            name: name.into(),
            duration: None,
            output_expression,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PlanningStage {
    pub name: String,
    pub duration: Option<Duration>,
    pub output_plan: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AnalysisResult {
    pub original_expression: String,
    pub time_range: QueryTimeRange,
    pub ast_stages: Vec<AstStage>,
    pub planning_stages: Vec<PlanningStage>,
    pub plan_version: QueryPlanVersion,
}

impl AnalysisResult {
    pub fn to_json(&self) -> Result<Value, String> {
        let ast_stages = self
            .ast_stages
            .iter()
            .map(|stage| {
                json!({
                    "name": stage.name,
                    "duration": stage.duration.map(duration_nanos),
                    "outputExpression": stage.output_expression,
                })
            })
            .collect::<Vec<_>>();
        let planning_stages = self
            .planning_stages
            .iter()
            .map(|stage| {
                json!({
                    "name": stage.name,
                    "duration": stage.duration.map(duration_nanos),
                    "outputPlan": stage.output_plan,
                })
            })
            .collect::<Vec<_>>();
        Ok(json!({
            "originalExpression": self.original_expression,
            "timeRange": encoded_time_range(&self.time_range),
            "astStages": ast_stages,
            "planningStages": planning_stages,
            "planVersion": self.plan_version.0,
        }))
    }
}

fn duration_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn encoded_time_range(time_range: &QueryTimeRange) -> Value {
    json!({
        "startT": time_range.start_t,
        "endT": time_range.end_t,
        "intervalMilliseconds": time_range.interval_milliseconds,
        "isInstant": time_range.is_instant,
    })
}

pub fn encoded_plan_json(
    plan: &QueryPlan,
    options: QueryPlanEncodingOptions,
) -> Result<Value, String> {
    let (encoded, _) = plan.to_encoded_plan(options, &[])?;
    let mut out = Map::new();
    out.insert(
        "timeRange".to_string(),
        encoded_time_range(&QueryTimeRange::decode(&encoded.time_range)),
    );
    out.insert("lookbackDelta".to_string(), json!(encoded.lookback_delta.0));
    let nodes = encoded
        .nodes
        .iter()
        .map(|node| {
            let mut value = Map::new();
            if node.node_type != 0 {
                value.insert("nodeType".to_string(), json!(node.node_type));
            }
            if !node.children.is_empty() {
                value.insert("children".to_string(), json!(node.children));
            }
            if !node.r#type.is_empty() {
                value.insert("type".to_string(), json!(node.r#type));
            }
            if !node.description.is_empty() {
                value.insert("description".to_string(), json!(node.description));
            }
            if !node.children_labels.is_empty() {
                value.insert("childrenLabels".to_string(), json!(node.children_labels));
            }
            if node.node_id != 0 {
                value.insert("nodeId".to_string(), json!(node.node_id));
            }
            Value::Object(value)
        })
        .collect::<Vec<_>>();
    out.insert("nodes".to_string(), Value::Array(nodes));
    out.insert("rootNode".to_string(), json!(encoded.root_node));
    out.insert(
        "originalExpression".to_string(),
        json!(encoded.original_expression),
    );
    out.insert("version".to_string(), json!(encoded.version));
    if encoded.enable_delayed_name_removal {
        out.insert(
            "enableDelayedNameRemoval".to_string(),
            json!(encoded.enable_delayed_name_removal),
        );
    }
    if encoded.cache_disabled {
        out.insert("cacheDisabled".to_string(), json!(encoded.cache_disabled));
    }
    Ok(Value::Object(out))
}

pub struct AnalysisPlanningObserver {
    pub result: AnalysisResult,
}

impl AnalysisPlanningObserver {
    pub fn new(expression: &str, time_range: QueryTimeRange) -> Self {
        Self {
            result: AnalysisResult {
                original_expression: expression.to_string(),
                time_range,
                ast_stages: Vec::new(),
                planning_stages: Vec::new(),
                plan_version: QueryPlanVersion::default(),
            },
        }
    }

    pub fn on_ast_stage_complete(
        &mut self,
        stage_name: &str,
        output_expression: String,
        duration: Option<Duration>,
    ) -> Result<(), String> {
        self.result.ast_stages.push(AstStage {
            name: stage_name.to_string(),
            duration,
            output_expression,
        });
        Ok(())
    }

    pub fn on_all_ast_stages_complete(&mut self, final_expression: String) -> Result<(), String> {
        self.result.ast_stages.push(AstStage {
            name: "Final expression".to_string(),
            duration: None,
            output_expression: final_expression,
        });
        Ok(())
    }

    pub fn on_planning_stage_complete(
        &mut self,
        stage_name: &str,
        updated_plan: &mut QueryPlan,
        duration: Option<Duration>,
    ) -> Result<(), String> {
        updated_plan.determine_plan_version()?;
        let output_plan = encoded_plan_json(updated_plan, analysis_encoding_options())?;
        self.result.plan_version = updated_plan.version;
        self.result.planning_stages.push(PlanningStage {
            name: stage_name.to_string(),
            duration,
            output_plan,
        });
        Ok(())
    }

    pub fn on_all_planning_stages_complete(
        &mut self,
        final_plan: &mut QueryPlan,
    ) -> Result<(), String> {
        let output_plan = encoded_plan_json(final_plan, analysis_encoding_options())?;
        self.result.plan_version = final_plan.version;
        self.result.planning_stages.push(PlanningStage {
            name: "Final plan".to_string(),
            duration: None,
            output_plan,
        });
        Ok(())
    }

    pub fn result(&self) -> &AnalysisResult {
        &self.result
    }

    pub fn result_json(&self) -> Result<Value, String> {
        self.result.to_json()
    }
}

fn analysis_encoding_options() -> QueryPlanEncodingOptions {
    QueryPlanEncodingOptions {
        include_descriptions: true,
        include_details: false,
        include_node_id: true,
    }
}

pub type AnalysisResultAlias = AnalysisResult;

pub fn parse_time(s: &str) -> Result<i64, String> {
    if let Ok(seconds) = s.parse::<f64>() {
        if seconds.is_finite() {
            let sec = seconds.trunc();
            let nanos = (seconds.fract() * 1_000_000_000.0).round();
            return Ok(sec as i64 * 1_000 + (nanos as i64) / 1_000_000);
        }
    }
    parse_rfc3339_millis(s).ok_or_else(|| format!("cannot parse {s:?} to a valid timestamp"))
}

fn parse_rfc3339_millis(s: &str) -> Option<i64> {
    let bytes = s.as_bytes();
    if bytes.len() < 20 || bytes[4] != b'-' || bytes[7] != b'-' || bytes[10] != b'T' {
        return None;
    }
    let year: i64 = s.get(0..4)?.parse().ok()?;
    let month: i64 = s.get(5..7)?.parse().ok()?;
    let day: i64 = s.get(8..10)?.parse().ok()?;
    let hour: i64 = s.get(11..13)?.parse().ok()?;
    let minute: i64 = s.get(14..16)?.parse().ok()?;
    let second: i64 = s.get(17..19)?.parse().ok()?;
    let mut idx = 19;
    let mut millis = 0_i64;
    if bytes.get(idx) == Some(&b'.') {
        idx += 1;
        let start = idx;
        while bytes.get(idx).is_some_and(u8::is_ascii_digit) {
            idx += 1;
        }
        let fraction = s.get(start..idx)?;
        let mut digits = fraction.chars().take(3).collect::<String>();
        while digits.len() < 3 {
            digits.push('0');
        }
        millis = digits.parse().ok()?;
    }
    let zone = s.get(idx..)?;
    let offset_minutes = match zone {
        "Z" => 0,
        _ => {
            let sign = match zone.as_bytes().first()? {
                b'+' => 1,
                b'-' => -1,
                _ => return None,
            };
            let zh: i64 = zone.get(1..3)?.parse().ok()?;
            let zm: i64 = zone.get(4..6)?.parse().ok()?;
            sign * (zh * 60 + zm)
        }
    };
    let days = days_from_civil(year, month, day)?;
    Some(
        (days * 86_400 + hour * 3600 + minute * 60 + second) * 1000 + millis
            - offset_minutes * 60 * 1000,
    )
}

fn days_from_civil(year: i64, month: i64, day: i64) -> Option<i64> {
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

pub fn parse_duration(s: &str) -> Result<i64, String> {
    if let Ok(seconds) = s.parse::<f64>() {
        let millis = seconds * 1000.0;
        if !millis.is_finite() || millis > i64::MAX as f64 || millis < i64::MIN as f64 {
            return Err(format!(
                "cannot parse {s:?} to a valid duration. It overflows int64"
            ));
        }
        return Ok(millis as i64);
    }
    parse_prometheus_duration(s).ok_or_else(|| format!("cannot parse {s:?} to a valid duration"))
}

fn parse_prometheus_duration(s: &str) -> Option<i64> {
    let mut total_ms = 0_i64;
    let mut rest = s;
    if rest.is_empty() {
        return None;
    }
    while !rest.is_empty() {
        let number_end = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        if number_end == 0 {
            return None;
        }
        let value: i64 = rest[..number_end].parse().ok()?;
        rest = &rest[number_end..];
        let unit_end = rest
            .find(|c: char| c.is_ascii_digit())
            .unwrap_or(rest.len());
        let unit = &rest[..unit_end];
        rest = &rest[unit_end..];
        let multiplier = match unit {
            "ms" => 1,
            "s" => 1000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            "w" => 604_800_000,
            "y" => 31_536_000_000,
            _ => return None,
        };
        total_ms = total_ms.checked_add(value.checked_mul(multiplier)?)?;
    }
    Some(total_ms)
}

pub fn analyze_expression(
    expression: &str,
    time_range: QueryTimeRange,
    lookback_delta: Duration,
    enable_delayed_name_removal: bool,
) -> Result<AnalysisResult, String> {
    let mut observer = AnalysisPlanningObserver::new(expression, time_range);
    let mut parsed = parse_expression(expression)?;
    observer.on_ast_stage_complete("Parsing", parsed.to_string(), Some(Duration::ZERO))?;
    let step_ms = if time_range.is_instant {
        0
    } else {
        time_range.interval_milliseconds
    };
    ensure_subquery_steps(&mut parsed);
    preprocess_expr(&mut parsed, time_range.start_t, time_range.end_t, step_ms)?;
    let pretty = mimir_promql::prettify(&parsed);
    observer.on_ast_stage_complete("Pre-processing", pretty.clone(), Some(Duration::ZERO))?;
    observer.on_all_ast_stages_complete(pretty)?;

    let lookback_ms = i64::try_from(lookback_delta.as_millis()).unwrap_or(i64::MAX);
    let mut plan = build_plan(
        expression,
        time_range,
        lookback_ms,
        enable_delayed_name_removal,
        Vec::new(),
    )?;
    observer.on_planning_stage_complete("Original plan", &mut plan, Some(Duration::ZERO))?;
    observer.on_all_planning_stages_complete(&mut plan)?;
    Ok(observer.result)
}

pub fn analyze(
    expression: &str,
    time_range: QueryTimeRange,
    lookback_delta: Duration,
    enable_delayed_name_removal: bool,
) -> Result<AnalysisResult, String> {
    analyze_expression(
        expression,
        time_range,
        lookback_delta,
        enable_delayed_name_removal,
    )
}
