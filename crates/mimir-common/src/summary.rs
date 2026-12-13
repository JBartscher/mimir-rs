//! Prometheus summary with sliding-window quantiles.
//!
//! Ported from github.com/prometheus/client_golang/prometheus/summary.go and
//! github.com/beorn7/perks/quantile (used by client_golang).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use prometheus::core::{Collector, Desc};
use prometheus::proto::{
    LabelPair, Metric, MetricFamily, MetricType, Quantile, Summary as ProtoSummary,
};

#[derive(Clone, Debug)]
pub struct SummaryOpts {
    pub name: String,
    pub help: String,
    pub const_labels: HashMap<String, String>,
    pub objectives: Vec<(f64, f64)>,
    pub max_age: Duration,
    pub age_buckets: u32,
    pub buf_cap: usize,
}

impl SummaryOpts {
    pub fn new(name: impl Into<String>, help: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            help: help.into(),
            const_labels: HashMap::new(),
            objectives: Vec::new(),
            max_age: Duration::from_secs(600),
            age_buckets: 5,
            buf_cap: 500,
        }
    }

    pub fn const_labels(mut self, labels: HashMap<String, String>) -> Self {
        self.const_labels = labels;
        self
    }
}

#[derive(Clone, Copy, Debug)]
struct Sample {
    value: f64,
    width: f64,
    delta: f64,
}

#[derive(Clone)]
struct Target {
    quantile: f64,
    epsilon: f64,
}

#[derive(Clone)]
struct Invariant {
    targets: Vec<Target>,
}

impl Invariant {
    fn value(&self, stream: &QuantileStream, r: f64) -> f64 {
        let mut m = f64::MAX;
        for t in &self.targets {
            let f = if t.quantile * stream.n <= r {
                (2.0 * t.epsilon * r) / t.quantile
            } else {
                (2.0 * t.epsilon * (stream.n - r)) / (1.0 - t.quantile)
            };
            if f < m {
                m = f;
            }
        }
        m
    }
}

#[derive(Clone)]
struct QuantileStream {
    n: f64,
    l: Vec<Sample>,
    targets: Arc<Invariant>,
}

impl QuantileStream {
    fn new(targets: Arc<Invariant>) -> Self {
        Self {
            n: 0.0,
            l: Vec::new(),
            targets,
        }
    }

    fn reset(&mut self) {
        self.l.clear();
        self.n = 0.0;
    }

    fn count(&self) -> usize {
        self.n as usize
    }

    fn merge(&mut self, samples: &[Sample]) {
        let mut r = 0.0;
        let mut i = 0;
        for sample in samples {
            let mut inserted = false;
            while i < self.l.len() {
                let c = self.l[i];
                if c.value > sample.value {
                    self.l.insert(
                        i,
                        Sample {
                            value: sample.value,
                            width: sample.width,
                            delta: sample
                                .delta
                                .max((self.targets.value(self, r)).floor() - 1.0),
                        },
                    );
                    i += 1;
                    inserted = true;
                    break;
                }
                r += c.width;
                i += 1;
            }
            if !inserted {
                self.l.push(Sample {
                    value: sample.value,
                    width: sample.width,
                    delta: 0.0,
                });
                i += 1;
            }
            self.n += sample.width;
            r += sample.width;
        }
        self.compress();
    }

    fn query(&self, q: f64) -> f64 {
        if self.l.is_empty() {
            return 0.0;
        }
        let mut t = (q * self.n).ceil();
        t += (self.targets.value(self, t) / 2.0).ceil();
        let mut p = self.l[0];
        let mut r = 0.0;
        for c in self.l.iter().skip(1) {
            r += p.width;
            if r + c.width + c.delta > t {
                return p.value;
            }
            p = *c;
        }
        p.value
    }

    fn compress(&mut self) {
        if self.l.len() < 2 {
            return;
        }
        let mut x = self.l[self.l.len() - 1];
        let mut xi = self.l.len() - 1;
        let mut r = self.n - 1.0 - x.width;
        let mut i = self.l.len() as isize - 2;
        while i >= 0 {
            let c = self.l[i as usize];
            if c.width + x.width + x.delta <= self.targets.value(self, r) {
                x.width += c.width;
                self.l[xi] = x;
                self.l.remove(i as usize);
                xi -= 1;
            } else {
                x = c;
                xi = i as usize;
            }
            r -= c.width;
            i -= 1;
        }
    }
}

struct Stream {
    stream: QuantileStream,
    buffer: Vec<Sample>,
    buffer_cap: usize,
    sorted: bool,
}

impl Stream {
    fn new(targets: Arc<Invariant>, buffer_cap: usize) -> Self {
        Self {
            stream: QuantileStream::new(targets),
            buffer: Vec::with_capacity(buffer_cap),
            buffer_cap,
            sorted: true,
        }
    }

    fn insert(&mut self, value: f64) {
        self.buffer.push(Sample {
            value,
            width: 1.0,
            delta: 0.0,
        });
        self.sorted = false;
        if self.buffer.len() == self.buffer_cap {
            self.flush();
        }
    }

    fn maybe_sort(&mut self) {
        if !self.sorted {
            self.buffer.sort_by(|a, b| {
                a.value
                    .partial_cmp(&b.value)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            self.sorted = true;
        }
    }

    fn flush(&mut self) {
        self.maybe_sort();
        let samples = std::mem::take(&mut self.buffer);
        self.stream.merge(&samples);
        self.buffer = Vec::with_capacity(self.buffer_cap);
    }

    fn flushed(&self) -> bool {
        !self.stream.l.is_empty()
    }

    fn reset(&mut self) {
        self.stream.reset();
        self.buffer.clear();
        self.sorted = true;
    }

    fn query(&mut self, q: f64) -> f64 {
        if !self.flushed() {
            let l = self.buffer.len();
            if l == 0 {
                return 0.0;
            }
            let mut i = ((l as f64) * q).ceil() as isize;
            if i > 0 {
                i -= 1;
            }
            self.maybe_sort();
            let idx = (i.max(0) as usize).min(l - 1);
            return self.buffer[idx].value;
        }
        self.flush();
        self.stream.query(q)
    }

    fn count(&self) -> usize {
        self.buffer.len() + self.stream.count()
    }
}

struct SummaryState {
    count: u64,
    sum: f64,
    hot: Vec<f64>,
    cold: Vec<f64>,
    hot_buf_exp_time: Instant,
    head_stream_exp_time: Instant,
    head_stream_idx: usize,
    streams: Vec<Stream>,
}

struct SummaryInner {
    desc: Desc,
    objectives: Vec<f64>,
    stream_duration: Duration,
    buf_cap: usize,
    label_pairs: Vec<LabelPair>,
    state: Mutex<SummaryState>,
}

impl SummaryInner {
    fn new(opts: &SummaryOpts, label_names: &[&str], label_values: &[&str]) -> Self {
        let mut targets: Vec<Target> = opts
            .objectives
            .iter()
            .map(|&(quantile, epsilon)| Target { quantile, epsilon })
            .collect();
        targets.sort_by(|a, b| {
            a.quantile
                .partial_cmp(&b.quantile)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        let mut objectives: Vec<f64> = opts.objectives.iter().map(|(q, _)| *q).collect();
        objectives.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let invariant = Arc::new(Invariant { targets });
        let now = Instant::now();
        let stream_duration = opts.max_age / opts.age_buckets.max(1);
        let streams = (0..opts.age_buckets.max(1))
            .map(|_| Stream::new(invariant.clone(), opts.buf_cap))
            .collect();
        let mut label_pairs = Vec::new();
        for (name, value) in label_names.iter().zip(label_values.iter()) {
            let mut lp = LabelPair::default();
            lp.set_name((*name).to_string());
            lp.set_value((*value).to_string());
            label_pairs.push(lp);
        }
        for (name, value) in &opts.const_labels {
            let mut lp = LabelPair::default();
            lp.set_name(name.clone());
            lp.set_value(value.clone());
            label_pairs.push(lp);
        }
        label_pairs.sort_by(|a, b| a.get_name().cmp(b.get_name()));
        let mut desc = Desc::new(
            opts.name.clone(),
            opts.help.clone(),
            label_names.iter().map(|s| (*s).to_string()).collect(),
            opts.const_labels.clone(),
        )
        .unwrap_or_else(|_| {
            Desc::new(
                "invalid_summary".to_string(),
                "invalid summary".to_string(),
                Vec::new(),
                HashMap::new(),
            )
            .unwrap_or_else(|_| unreachable!())
        });
        desc.help = opts.help.clone();
        Self {
            desc,
            objectives,
            stream_duration,
            buf_cap: opts.buf_cap,
            label_pairs,
            state: Mutex::new(SummaryState {
                count: 0,
                sum: 0.0,
                hot: Vec::with_capacity(opts.buf_cap),
                cold: Vec::with_capacity(opts.buf_cap),
                hot_buf_exp_time: now + stream_duration,
                head_stream_exp_time: now + stream_duration,
                head_stream_idx: 0,
                streams,
            }),
        }
    }

    fn observe(&self, value: f64) {
        if self.objectives.is_empty() {
            let mut st = self.state.lock();
            st.count += 1;
            st.sum += value;
            return;
        }
        let now = Instant::now();
        let mut st = self.state.lock();
        if now > st.hot_buf_exp_time {
            self.flush(&mut st);
        }
        st.hot.push(value);
        if st.hot.len() >= st.hot.capacity() {
            self.flush(&mut st);
        }
    }

    fn flush(&self, st: &mut SummaryState) {
        std::mem::swap(&mut st.hot, &mut st.cold);
        while st.hot.capacity() < self.buf_cap {
            st.hot.reserve(self.buf_cap - st.hot.len());
        }
        let now = Instant::now();
        while now > st.hot_buf_exp_time {
            st.hot_buf_exp_time += self.stream_duration;
        }
        let cold = std::mem::take(&mut st.cold);
        for v in cold {
            for stream in &mut st.streams {
                stream.insert(v);
            }
            st.count += 1;
            st.sum += v;
        }
        st.cold = Vec::with_capacity(self.buf_cap);
        self.maybe_rotate(st);
    }

    fn maybe_rotate(&self, st: &mut SummaryState) {
        while st.hot_buf_exp_time != st.head_stream_exp_time {
            st.streams[st.head_stream_idx].reset();
            st.head_stream_idx = (st.head_stream_idx + 1) % st.streams.len();
            st.head_stream_exp_time += self.stream_duration;
        }
    }

    fn collect_inner(&self) -> (u64, f64, Vec<Quantile>) {
        let mut st = self.state.lock();
        if self.objectives.is_empty() {
            return (st.count, st.sum, Vec::new());
        }
        self.flush(&mut st);
        let count = st.count;
        let sum = st.sum;
        let head_idx = st.head_stream_idx;
        let head = &mut st.streams[head_idx];
        let head_empty = head.count() == 0;
        let qs = self
            .objectives
            .iter()
            .map(|&q| {
                let mut quantile = Quantile::default();
                quantile.set_quantile(q);
                quantile.set_value(if head_empty { f64::NAN } else { head.query(q) });
                quantile
            })
            .collect();
        (count, sum, qs)
    }
}

#[derive(Clone)]
pub struct Summary {
    inner: Arc<SummaryInner>,
}

impl Summary {
    pub fn with_opts(opts: SummaryOpts) -> Result<Self, prometheus::Error> {
        validate_summary_opts(&opts)?;
        Ok(Self {
            inner: Arc::new(SummaryInner::new(&opts, &[], &[])),
        })
    }

    pub fn observe(&self, value: f64) {
        self.inner.observe(value);
    }

    pub fn sample_count(&self) -> u64 {
        self.inner.collect_inner().0
    }
}

impl Collector for Summary {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.inner.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let (count, sum, quantiles) = self.inner.collect_inner();
        let mut s = ProtoSummary::default();
        s.set_sample_count(count);
        s.set_sample_sum(sum);
        s.set_quantile(quantiles.into());
        let mut metric = Metric::default();
        metric.set_label(self.inner.label_pairs.clone().into());
        metric.set_summary(s);
        let mut family = MetricFamily::default();
        family.set_name(self.inner.desc.fq_name.clone());
        family.set_help(self.inner.desc.help.clone());
        family.set_field_type(MetricType::SUMMARY);
        family.set_metric(vec![metric].into());
        vec![family]
    }
}

fn validate_summary_opts(opts: &SummaryOpts) -> Result<(), prometheus::Error> {
    if opts.name.is_empty() || opts.help.is_empty() {
        return Err(prometheus::Error::Msg("invalid summary options".into()));
    }
    if opts.max_age.is_zero() {
        return Err(prometheus::Error::Msg("illegal max age MaxAge=0s".into()));
    }
    Ok(())
}

#[derive(Clone)]
pub struct SummaryVec {
    opts: Arc<SummaryOpts>,
    label_names: Vec<String>,
    children: Arc<Mutex<HashMap<Vec<String>, Summary>>>,
    desc: Desc,
}

impl SummaryVec {
    pub fn new(opts: SummaryOpts, label_names: &[&str]) -> Result<Self, prometheus::Error> {
        validate_summary_opts(&opts)?;
        if label_names.contains(&"quantile") {
            return Err(prometheus::Error::Msg(
                "quantile is an illegal label name for a summary".into(),
            ));
        }
        let desc = Desc::new(
            opts.name.clone(),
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
        assert_eq!(values.len(), self.label_names.len());
        let key: Vec<String> = values.iter().map(|s| (*s).to_string()).collect();
        let mut children = self.children.lock();
        if let Some(s) = children.get(&key) {
            return s.clone();
        }
        let label_names: Vec<&str> = self.label_names.iter().map(String::as_str).collect();
        let inner = SummaryInner::new(&self.opts, &label_names, values);
        let summary = Summary {
            inner: Arc::new(inner),
        };
        children.insert(key, summary.clone());
        summary
    }

    pub fn remove_label_values(&self, values: &[&str]) -> bool {
        let key: Vec<String> = values.iter().map(|s| (*s).to_string()).collect();
        self.children.lock().remove(&key).is_some()
    }

    pub fn reset(&self) {
        self.children.lock().clear();
    }

    pub fn collect_count(&self) -> usize {
        self.children.lock().len()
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
        let mut family = MetricFamily::default();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(MetricType::SUMMARY);
        family.set_metric(metrics.into());
        vec![family]
    }
}

#[allow(dead_code)]
fn age_seconds(d: Duration) -> f64 {
    d.as_secs_f64()
}
