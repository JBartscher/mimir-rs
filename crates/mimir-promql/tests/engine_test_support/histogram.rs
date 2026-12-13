//! Native histogram conversion helpers.

use super::*;

const SUFFIX_BUCKET: &str = "_bucket";
const SUFFIX_COUNT: &str = "_count";
const SUFFIX_SUM: &str = "_sum";

fn histogram_metric_base_name(name: &str) -> (&'static str, String) {
    for (suffix, kind) in [
        (SUFFIX_BUCKET, "bucket"),
        (SUFFIX_COUNT, "count"),
        (SUFFIX_SUM, "sum"),
    ] {
        if let Some(base) = name.strip_suffix(suffix) {
            return (kind, base.to_string());
        }
    }
    ("", name.to_string())
}

fn histogram_metric_base(metric: &Labels, name: &str) -> Labels {
    let mut pairs: Vec<(String, String)> = metric
        .iter()
        .filter(|(n, _)| *n != "__name__" && *n != "le")
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect();
    pairs.push(("__name__".to_string(), name.to_string()));
    pairs.sort();
    Labels::from_pairs(pairs.iter().map(|(n, v)| (n.as_str(), v.as_str())))
}

#[derive(Clone, Debug)]
struct TempHistogram {
    count: Option<f64>,
    sum: f64,
    buckets: BTreeMap<u64, f64>,
}

impl TempHistogram {
    fn new() -> Self {
        Self {
            count: None,
            sum: 0.0,
            buckets: BTreeMap::new(),
        }
    }
    fn convert(&self) -> Result<mimir_tsdb::chunkenc::FloatHistogram, String> {
        let mut buckets: Vec<(f64, f64)> = self
            .buckets
            .iter()
            .map(|(bits, count)| (f64::from_bits(*bits), *count))
            .collect();
        buckets.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        if self.count.is_none() && buckets.is_empty() {
            return Err("missing count".to_string());
        }
        let count = self
            .count
            .or_else(|| buckets.last().map(|(_, c)| *c))
            .unwrap_or(0.0);
        if buckets.last().map(|b| b.0) != Some(f64::INFINITY) {
            buckets.push((f64::INFINITY, count));
        }
        let mut custom_values = Vec::new();
        let mut positive_buckets = Vec::new();
        let mut prev = 0.0;
        for (bound, cumulative) in &buckets {
            if *bound != f64::INFINITY {
                custom_values.push(*bound);
            }
            positive_buckets.push(*cumulative - prev);
            prev = *cumulative;
        }
        let sum = self.sum;
        let spans = if positive_buckets.is_empty() {
            Vec::new()
        } else {
            vec![mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: positive_buckets.len() as u32,
            }]
        };
        let mut histogram = mimir_tsdb::chunkenc::FloatHistogram {
            counter_reset_hint: mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset,
            schema: mimir_tsdb::chunkenc::CUSTOM_BUCKETS_SCHEMA,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count,
            sum,
            positive_spans: spans,
            negative_spans: Vec::new(),
            positive_buckets,
            negative_buckets: Vec::new(),
            custom_values,
        };
        let _ = histogram;
        histogram.compact(0);
        Ok(histogram)
    }
}

pub fn append_custom_histograms(
    series: &[LoadedSeries],
    converted: &mut Vec<LoadedSeries>,
) -> Result<(), String> {
    let mut histogram_map: BTreeMap<Vec<u8>, (Labels, BTreeMap<i64, TempHistogram>)> =
        BTreeMap::new();
    for loaded in series {
        let name = loaded.metric.get("__name__");
        let (suffix, base_name) = histogram_metric_base_name(name);
        if suffix.is_empty() {
            continue;
        }
        let base_metric = histogram_metric_base(&loaded.metric, &base_name);
        let key = base_metric.as_bytes().to_vec();
        let entry = histogram_map
            .entry(key)
            .or_insert_with(|| (base_metric, BTreeMap::new()));
        for sample in &loaded.samples {
            if sample.h.is_some() || sample.fh.is_some() {
                continue;
            }
            let histogram = entry.1.entry(sample.t).or_insert_with(TempHistogram::new);
            match suffix {
                "bucket" => {
                    let Ok(le) = loaded.metric.get("le").parse::<f64>() else {
                        continue;
                    };
                    if le.is_nan() {
                        continue;
                    }
                    histogram.buckets.insert(le.to_bits(), sample.f);
                }
                "count" => histogram.count = Some(sample.f),
                "sum" => histogram.sum = sample.f,
                _ => {}
            }
        }
    }
    for (_, (metric, by_ts)) in histogram_map {
        let mut samples = Vec::new();
        for (t, histogram) in by_ts {
            let h = histogram.convert()?;
            h.validate().map_err(|e| e.to_string())?;
            samples.push(Sample {
                t,
                st: 0,
                f: 0.0,
                h: None,
                fh: Some(h),
            });
        }
        samples.sort_by_key(|s| s.t);
        converted.push(LoadedSeries { metric, samples });
    }
    Ok(())
}

pub fn merge_loaded_series(
    loaded: &mut Vec<LoadedSeries>,
    incoming: Vec<LoadedSeries>,
) -> Result<(), String> {
    for mut new_series in incoming {
        if let Some(existing) = loaded.iter_mut().find(|s| s.metric == new_series.metric) {
            for sample in new_series.samples.drain(..) {
                if let Some(slot) = existing.samples.iter_mut().find(|s| s.t == sample.t) {
                    *slot = sample;
                } else {
                    existing.samples.push(sample);
                }
            }
            existing.samples.sort_by_key(|s| s.t);
        } else {
            loaded.push(new_series);
        }
    }
    check_no_duplicate_series(loaded)
}

pub fn check_no_duplicate_series(series: &[LoadedSeries]) -> Result<(), String> {
    let mut seen: HashMap<u64, &Labels> = HashMap::new();
    for s in series {
        let hash = s.metric.hash();
        if let Some(previous) = seen.insert(hash, &s.metric) {
            if previous == &s.metric {
                return Err("vector cannot contain metrics with the same labelset".to_string());
            }
        }
    }
    Ok(())
}
