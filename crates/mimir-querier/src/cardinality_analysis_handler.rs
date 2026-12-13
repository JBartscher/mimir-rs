//! Ported from github.com/grafana/mimir/pkg/querier/cardinality_analysis_handler.go

use std::collections::BTreeMap;

use mimir_proto::ingesterpb::{LabelValueSeriesCount, LabelValues};
use mimir_tsdb::labels::Labels;

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct LabelNamesCardinalityItem {
    pub label_name: String,
    pub label_values_count: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct LabelNamesCardinalityResponse {
    pub label_values_count_total: usize,
    pub label_names_count: usize,
    pub cardinality: Vec<LabelNamesCardinalityItem>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct LabelValuesCardinality {
    pub label_value: String,
    pub series_count: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct LabelNamesCardinality {
    pub label_name: String,
    pub label_values_count: u64,
    pub series_count: u64,
    pub cardinality: Vec<LabelValuesCardinality>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct LabelValuesCardinalityResponse {
    pub series_count_total: u64,
    pub labels: Vec<LabelNamesCardinality>,
}

pub fn sort_by_values_count_and_name(items: &mut [LabelValues]) {
    items.sort_by(|left, right| {
        right
            .values
            .len()
            .cmp(&left.values.len())
            .then_with(|| left.label_name.cmp(&right.label_name))
    });
}

pub fn get_values_count_total(items: &[LabelValues]) -> usize {
    items.iter().map(|item| item.values.len()).sum()
}

pub fn to_label_names_cardinality_response(
    mut items: Vec<LabelValues>,
    limit: usize,
) -> LabelNamesCardinalityResponse {
    sort_by_values_count_and_name(&mut items);
    let label_values_count_total = get_values_count_total(&items);
    let label_names_count = items.len();
    let cardinality = items
        .into_iter()
        .take(limit)
        .map(|item| LabelNamesCardinalityItem {
            label_name: item.label_name,
            label_values_count: item.values.len(),
        })
        .collect();
    LabelNamesCardinalityResponse {
        label_values_count_total,
        label_names_count,
        cardinality,
    }
}

pub fn sort_label_values_series_count_and_name(labels: &mut [LabelNamesCardinality]) {
    labels.sort_by(|left, right| {
        right
            .series_count
            .cmp(&left.series_count)
            .then_with(|| left.label_name.cmp(&right.label_name))
    });
}

pub fn sort_by_series_count_and_label_value(values: &mut [LabelValuesCardinality]) {
    values.sort_by(|left, right| {
        right
            .series_count
            .cmp(&left.series_count)
            .then_with(|| left.label_value.cmp(&right.label_value))
    });
}

pub fn limit_label_values_cardinality(
    values: Vec<LabelValuesCardinality>,
    limit: usize,
) -> Vec<LabelValuesCardinality> {
    values.into_iter().take(limit).collect()
}

pub fn to_label_values_cardinality_response(
    series_count_total: u64,
    items: Vec<LabelValueSeriesCount>,
    limit: usize,
) -> LabelValuesCardinalityResponse {
    let mut labels = Vec::with_capacity(items.len());
    for item in items {
        let mut label_values_series_count_total = 0_u64;
        let mut cardinality: Vec<LabelValuesCardinality> = item
            .label_value_series
            .into_iter()
            .map(|(label_value, series_count)| {
                label_values_series_count_total += series_count;
                LabelValuesCardinality {
                    label_value,
                    series_count,
                }
            })
            .collect();
        sort_by_series_count_and_label_value(&mut cardinality);
        let label_values_count = cardinality.len() as u64;
        labels.push(LabelNamesCardinality {
            label_name: item.label_name,
            label_values_count,
            series_count: label_values_series_count_total,
            cardinality: limit_label_values_cardinality(cardinality, limit),
        });
    }
    sort_label_values_series_count_and_name(&mut labels);
    LabelValuesCardinalityResponse {
        series_count_total,
        labels,
    }
}

fn labels_to_json_map(labels: &Labels) -> std::collections::BTreeMap<&str, &str> {
    labels.iter().collect()
}

pub fn active_series_response_json(series: &[Labels]) -> String {
    let data: Vec<std::collections::BTreeMap<&str, &str>> =
        series.iter().map(labels_to_json_map).collect();
    serde_json::json!({ "data": data }).to_string()
}

pub fn active_series_accepts_framed(accept_header: &str) -> bool {
    accept_header.split(',').any(|clause| {
        let clause = clause.trim();
        let mut parts = clause.split(';');
        let media = parts.next().unwrap_or("").trim();
        if media != crate::api::CONTENT_TYPE_ACTIVE_SERIES_FRAMED {
            return false;
        }
        let mut q = 1.0_f64;
        for param in parts {
            let param = param.trim();
            if let Some((k, v)) = param.split_once('=') {
                if k.trim().eq_ignore_ascii_case("q") {
                    match v.trim().parse::<f64>() {
                        Ok(parsed) if parsed.is_finite() => q = parsed,
                        _ => return false,
                    }
                }
            }
        }
        q > 0.0
    })
}

pub fn active_series_framed_response(series: &[Labels]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    for labels in series {
        let json =
            serde_json::to_vec(&labels_to_json_map(labels)).map_err(|err| err.to_string())?;
        if json.len() > crate::api::MAX_ACTIVE_SERIES_FRAME_SIZE {
            return Err(format!(
                "active series frame size {} exceeds maximum {}",
                json.len(),
                crate::api::MAX_ACTIVE_SERIES_FRAME_SIZE
            ));
        }
        let mut length = [0_u8; 10];
        let mut value = json.len() as u64;
        let mut idx = 0;
        while value >= 0x80 {
            length[idx] = (value as u8) | 0x80;
            value >>= 7;
            idx += 1;
        }
        length[idx] = value as u8;
        out.extend_from_slice(&length[..=idx]);
        out.extend_from_slice(&json);
    }
    Ok(out)
}

pub fn decode_active_series_framed(mut bytes: &[u8]) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    while !bytes.is_empty() {
        let mut value = 0_u64;
        let mut shift = 0;
        let mut consumed = 0;
        for byte in bytes {
            consumed += 1;
            value |= ((byte & 0x7f) as u64) << shift;
            if byte & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift > 63 {
                return Err("invalid varint".into());
            }
        }
        if consumed == 0 || value as usize > bytes.len().saturating_sub(consumed) {
            return Err("truncated frame".into());
        }
        let frame = &bytes[consumed..consumed + value as usize];
        let _: BTreeMap<String, String> =
            serde_json::from_slice(frame).map_err(|err| err.to_string())?;
        let text = String::from_utf8(frame.to_vec()).map_err(|err| err.to_string())?;
        out.push(text);
        bytes = &bytes[consumed + value as usize..];
    }
    Ok(out)
}

pub fn decode_active_series_framed_labels(
    bytes: &[u8],
) -> Result<Vec<BTreeMap<String, String>>, String> {
    decode_active_series_framed(bytes)?
        .into_iter()
        .map(|raw| serde_json::from_str(&raw).map_err(|err| err.to_string()))
        .collect()
}

#[allow(dead_code)]
fn _btree_map_type(_: Option<BTreeMap<String, u64>>) {}
