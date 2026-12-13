//! Prometheus summary without quantiles (Go client_golang's default SummaryOpts).

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use prometheus::core::{Collector, Desc};
use prometheus::proto::{LabelPair, Metric, MetricFamily, MetricType, Summary as ProtoSummary};
use prometheus::{Error, Opts};

#[derive(Clone, Default)]
struct SummaryState {
    count: u64,
    sum: f64,
}

#[derive(Clone)]
pub struct Summary {
    desc: Desc,
    labels: Vec<LabelPair>,
    state: Arc<Mutex<SummaryState>>,
}

fn opts_to_desc(
    opts: &Opts,
    label_names: &[&str],
    values: &[&str],
) -> Result<(Desc, Vec<LabelPair>), Error> {
    let mut labels = Vec::with_capacity(values.len());
    for (name, value) in label_names.iter().zip(values) {
        let mut pair = LabelPair::new();
        pair.set_name((*name).to_string());
        pair.set_value((*value).to_string());
        labels.push(pair);
    }
    let const_labels = opts.const_labels.clone();
    let desc = Desc::new(
        opts.fq_name(),
        opts.help.clone(),
        label_names.iter().map(|s| (*s).to_string()).collect(),
        const_labels,
    )?;
    Ok((desc, labels))
}

impl Summary {
    pub fn with_opts(opts: Opts) -> Result<Self, Error> {
        let (desc, labels) = opts_to_desc(&opts, &[], &[])?;
        Ok(Self {
            desc,
            labels,
            state: Arc::new(Mutex::new(SummaryState::default())),
        })
    }

    pub fn observe(&self, value: f64) {
        let mut state = self.state.lock();
        state.count += 1;
        state.sum += value;
    }
}

impl Collector for Summary {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let state = self.state.lock();
        let mut summary = ProtoSummary::new();
        summary.set_sample_count(state.count);
        summary.set_sample_sum(state.sum);
        let mut metric = Metric::new();
        metric.set_label(self.labels.clone().into());
        metric.set_summary(summary);
        let mut family = MetricFamily::new();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(MetricType::SUMMARY);
        family.set_metric(vec![metric].into());
        vec![family]
    }
}

#[derive(Clone)]
pub struct SummaryVec {
    opts: Arc<Opts>,
    label_names: Vec<String>,
    children: Arc<Mutex<HashMap<Vec<String>, Summary>>>,
    desc: Desc,
}

impl SummaryVec {
    pub fn new(opts: Opts, label_names: &[&str]) -> Result<Self, Error> {
        let desc = Desc::new(
            opts.fq_name(),
            opts.help.clone(),
            label_names.iter().map(|s| (*s).to_string()).collect(),
            opts.const_labels.clone(),
        )?;
        Ok(Self {
            opts: Arc::new(opts),
            label_names: label_names.iter().map(|s| (*s).to_string()).collect(),
            children: Arc::new(Mutex::new(HashMap::new())),
            desc,
        })
    }

    pub fn with_label_values(&self, values: &[&str]) -> Summary {
        let key: Vec<String> = values.iter().map(|s| (*s).to_string()).collect();
        let mut children = self.children.lock();
        if let Some(summary) = children.get(&key) {
            return summary.clone();
        }
        let label_names: Vec<&str> = self.label_names.iter().map(String::as_str).collect();
        let (desc, labels) = opts_to_desc(&self.opts, &label_names, values)
            .unwrap_or_else(|_| (self.desc.clone(), Vec::new()));
        let summary = Summary {
            desc,
            labels,
            state: Arc::new(Mutex::new(SummaryState::default())),
        };
        children.insert(key, summary.clone());
        summary
    }
}

impl Collector for SummaryVec {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let children: Vec<Summary> = self.children.lock().values().cloned().collect();
        let metrics: Vec<Metric> = children
            .iter()
            .flat_map(|child| {
                child
                    .collect()
                    .first()
                    .map(|family| family.get_metric().to_vec())
                    .unwrap_or_default()
            })
            .collect();
        if metrics.is_empty() {
            return Vec::new();
        }
        let mut family = MetricFamily::new();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(MetricType::SUMMARY);
        family.set_metric(metrics.into());
        vec![family]
    }
}
