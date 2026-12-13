//! Info-function grouping internals.
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/info.go.

use std::collections::HashMap;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::labels::Labels;

use crate::types::data::FPoint;
use crate::types::operator::Error;
use crate::types::pool::{put_fpoint_slice, put_series_metadata_slice};

pub const INNER_SERIES_KEY: &str = "inner";
pub const IDENTIFYING_LABELS: &[&str] = &["instance", "job"];

pub type LabelSetsHashId = u32;
pub const INNER_SERIES_HASH_ID: LabelSetsHashId = 0;

#[derive(Clone, Debug)]
pub struct InfoSeries {
    pub labels: Labels,
    pub metric_index: usize,
    pub floats: Vec<FPoint>,
}

#[derive(Clone, Debug, Default)]
pub struct InfoGroupTransition {
    pub t: i64,
    pub hash_id: LabelSetsHashId,
}

#[derive(Clone, Debug, Default)]
pub struct InfoSignature {
    pub series: Vec<InfoSeries>,
    pub remaining_series: usize,
    pub label_sets_by_hash: Option<HashMap<String, Vec<Labels>>>,
    pub transitions: Vec<InfoGroupTransition>,
}

impl InfoSignature {
    pub fn return_samples_to_pool(&mut self, tracker: &MemoryConsumptionTracker) {
        for series in &mut self.series {
            put_fpoint_slice(&mut series.floats, tracker);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InfoMetricWinner {
    pub series: isize,
    pub original_t: i64,
}

impl Default for InfoMetricWinner {
    fn default() -> Self {
        Self {
            series: -1,
            original_t: 0,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct InfoGroupWalker {
    pub next_samples: Vec<usize>,
    pub winners: Vec<InfoMetricWinner>,
    pub previous_winners: Vec<isize>,
    pub started: bool,
    pub label_sets: Vec<Labels>,
    pub hash: String,
}

fn resize_clear<T: Clone + Default>(values: &mut Vec<T>, size: usize) {
    if values.len() < size {
        values.resize(size, T::default());
    } else {
        values.truncate(size);
    }
    for v in values.iter_mut() {
        *v = T::default();
    }
}

impl InfoGroupWalker {
    pub fn reset(&mut self, series_len: usize, metric_count: usize) {
        resize_clear(&mut self.next_samples, series_len);
        resize_clear(&mut self.winners, metric_count);
        resize_clear(&mut self.previous_winners, metric_count);
        self.started = false;
        self.label_sets.clear();
        self.hash.clear();
    }

    pub fn next(&mut self, signature: &InfoSignature) -> Result<(i64, bool, bool), Error> {
        let mut ts = i64::MAX;
        let mut ok = false;
        for (idx, series) in signature.series.iter().enumerate() {
            if let Some(sample) = series.floats.get(self.next_samples[idx]) {
                if sample.t < ts {
                    ts = sample.t;
                    ok = true;
                }
            }
        }
        if !ok {
            return Ok((0, false, false));
        }
        for metric_index in 0..self.winners.len() {
            self.previous_winners[metric_index] = self.winners[metric_index].series;
            self.winners[metric_index] = InfoMetricWinner::default();
        }
        for (series_index, series) in signature.series.iter().enumerate() {
            let sample_index = self.next_samples[series_index];
            let Some(sample) = series.floats.get(sample_index) else {
                continue;
            };
            if sample.t != ts {
                continue;
            }
            self.next_samples[series_index] += 1;
            let original_t = (sample.f * 1000.0) as i64;
            let winner = &mut self.winners[series.metric_index];
            if winner.series != -1 {
                if winner.original_t == original_t {
                    return Err(format!(
                        "found duplicate series for info metric: existing {}, new {}, @ {} ({})",
                        signature.series[winner.series as usize].labels,
                        series.labels,
                        ts,
                        format_timestamp(ts)
                    )
                    .into());
                } else if winner.original_t > original_t {
                    continue;
                }
            }
            *winner = InfoMetricWinner {
                series: series_index as isize,
                original_t,
            };
        }
        let mut changed = !self.started;
        for metric_index in 0..self.winners.len() {
            if self.winners[metric_index].series != self.previous_winners[metric_index] {
                changed = true;
                break;
            }
        }
        self.started = true;
        if changed {
            self.label_sets.clear();
            for winner in &self.winners {
                if winner.series != -1 {
                    self.label_sets
                        .push(signature.series[winner.series as usize].labels.clone());
                }
            }
            self.hash = make_label_sets_hash(&self.label_sets);
        }
        Ok((ts, changed, true))
    }
}

fn format_timestamp(ts_ms: i64) -> String {
    let secs = ts_ms.div_euclid(1000);
    let days = secs.div_euclid(86_400);
    let time = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe + era * 400;
    let doy = doe - yoe * 365 - yoe / 4 + yoe / 100;
    let mut month = (5 * doy + 2) / 153;
    let day = doy - (153 * month + 2) / 5 + 1;
    if month < 10 {
        month += 3;
    } else {
        month -= 9;
        year += 1;
    }
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        time / 3600,
        (time % 3600) / 60,
        time % 60
    )
}

pub fn make_label_sets_hash(label_sets: &[Labels]) -> String {
    if label_sets.is_empty() {
        return INNER_SERIES_KEY.to_string();
    }
    if label_sets.len() == 1 {
        return format!("{:x}", label_sets[0].hash());
    }
    let mut hashes: Vec<u64> = label_sets.iter().map(|l| l.hash()).collect();
    hashes.sort_unstable();
    hashes
        .iter()
        .map(|h| format!("{h:x}"))
        .collect::<Vec<_>>()
        .join(",")
}

pub fn complete_signature(
    signature: &mut InfoSignature,
    walker: &mut InfoGroupWalker,
    metric_count: usize,
    interval: i64,
    hash_ids: &mut HashMap<String, LabelSetsHashId>,
    tracker: &MemoryConsumptionTracker,
) -> Result<(), Error> {
    if signature.series.is_empty() {
        return Ok(());
    }
    walker.reset(signature.series.len(), metric_count);
    signature.label_sets_by_hash = Some(HashMap::new());
    signature.transitions = Vec::with_capacity(2);
    let mut hash_id = INNER_SERIES_HASH_ID;
    let mut previous_t = 0i64;
    let mut started = false;
    loop {
        let (t, changed, ok) = walker.next(signature)?;
        if !ok {
            break;
        }
        let gap = started && t > previous_t + interval;
        if gap {
            signature.transitions.push(InfoGroupTransition {
                t: previous_t + interval,
                hash_id: INNER_SERIES_HASH_ID,
            });
        }
        if changed {
            if let Some(existing) = hash_ids.get(&walker.hash) {
                hash_id = *existing;
            } else {
                hash_id = hash_ids.len() as LabelSetsHashId;
                hash_ids.insert(walker.hash.clone(), hash_id);
            }
            if let Some(map) = &mut signature.label_sets_by_hash {
                map.entry(walker.hash.clone())
                    .or_insert_with(|| walker.label_sets.clone());
            }
        }
        if changed || gap {
            signature
                .transitions
                .push(InfoGroupTransition { t, hash_id });
        }
        previous_t = t;
        started = true;
    }
    if started {
        signature.transitions.push(InfoGroupTransition {
            t: previous_t + interval,
            hash_id: INNER_SERIES_HASH_ID,
        });
    }
    signature.return_samples_to_pool(tracker);
    signature.series.clear();
    Ok(())
}

#[derive(Clone, Debug, Default)]
pub struct InfoGroupLookup {
    pub transitions: Vec<InfoGroupTransition>,
    pub next: usize,
    pub hash_id: LabelSetsHashId,
}

impl InfoGroupLookup {
    pub fn reset(&mut self, signature: Option<&InfoSignature>) {
        self.transitions = signature.map(|s| s.transitions.clone()).unwrap_or_default();
        self.next = 0;
        self.hash_id = INNER_SERIES_HASH_ID;
    }

    pub fn at(&mut self, t: i64) -> LabelSetsHashId {
        while self.next < self.transitions.len() && self.transitions[self.next].t <= t {
            self.hash_id = self.transitions[self.next].hash_id;
            self.next += 1;
        }
        self.hash_id
    }
}

#[allow(dead_code)]
fn _unused(
    metadata: &mut Vec<crate::types::data::SeriesMetadata>,
    tracker: &MemoryConsumptionTracker,
) {
    put_series_metadata_slice(metadata, tracker);
}
