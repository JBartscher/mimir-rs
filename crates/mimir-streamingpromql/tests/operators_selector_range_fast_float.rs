// Differential tests: RangeVectorSelector::eval_fast_float_series vs the general
// for_each_step_sample path (results bit-for-bit, evaluation stats and physical reads exact).

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::statspb::SafeStats;
use mimir_streamingpromql::operators::functions::{
    range_vectors, rate_increase, FunctionOverRangeVector, FunctionOverRangeVectorDefinition,
};
use mimir_streamingpromql::operators::selectors::{
    MemorySeries, MemoryStorage, RangeVectorSelector, Selector, StorageSeries,
};
use mimir_streamingpromql::operators::selectors::selector::Subset;
use mimir_streamingpromql::types::operator::FastFloatRangeFunc;
use mimir_streamingpromql::types::{
    FPoint, InstantVectorOperator, Matcher, Operator, QueryTimeRange, RangeVectorOperator,
    SeriesOperator,
};
use mimir_tsdb::chunkenc::{FloatHistogram, STALE_NAN_BITS};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

const ALL_FUNCS: [FastFloatRangeFunc; 8] = [
    FastFloatRangeFunc::Rate,
    FastFloatRangeFunc::Increase,
    FastFloatRangeFunc::Delta,
    FastFloatRangeFunc::CountOverTime,
    FastFloatRangeFunc::SumOverTime,
    FastFloatRangeFunc::AvgOverTime,
    FastFloatRangeFunc::MinOverTime,
    FastFloatRangeFunc::MaxOverTime,
];

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn definition(func: FastFloatRangeFunc) -> FunctionOverRangeVectorDefinition {
    let def = match func {
        FastFloatRangeFunc::Rate => rate_increase::rate_definition(true),
        FastFloatRangeFunc::Increase => rate_increase::rate_definition(false),
        FastFloatRangeFunc::Delta => rate_increase::delta_definition(),
        FastFloatRangeFunc::CountOverTime => range_vectors::count_over_time_definition(),
        FastFloatRangeFunc::SumOverTime => range_vectors::sum_over_time_definition(),
        FastFloatRangeFunc::AvgOverTime => range_vectors::avg_over_time_definition(),
        FastFloatRangeFunc::MinOverTime => range_vectors::min_over_time_definition(),
        FastFloatRangeFunc::MaxOverTime => range_vectors::max_over_time_definition(),
    };
    assert_eq!(def.fast_float_func, Some(func));
    def
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Shape {
    Monotonic,
    Resets,
    Nan,
    Stale,
    Gauge,
    Gaps,
    NearZero,
}

fn gen_points(shape: Shape, n: usize, scrape_ms: i64, seed: u64) -> Vec<(i64, f64)> {
    let mut rng = Rng(seed);
    let mut t = 7_000;
    let mut v = 0.0f64;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        t += match shape {
            Shape::Gaps => scrape_ms * (1 + (rng.next() % 40) as i64),
            _ => scrape_ms + (rng.next() % 3) as i64 * 100 - 100,
        };
        v += (rng.next() % 1000) as f64 / 10.0;
        let mut f = v;
        match shape {
            Shape::Resets if i % 17 == 16 => {
                v = (rng.next() % 50) as f64;
                f = v;
            }
            Shape::Nan if i % 11 == 5 => f = f64::NAN,
            Shape::Stale if i % 9 == 4 => f = f64::from_bits(STALE_NAN_BITS),
            Shape::Gauge => f = (rng.next() % 2001) as f64 - 1000.0,
            Shape::NearZero => f = (rng.next() % 1000) as f64 * 1e-9,
            _ => {}
        }
        out.push((t, f));
    }
    out
}

struct Run {
    floats: Vec<Vec<(i64, u64)>>,
    hists: Vec<String>,
    stats: String,
    physical: u64,
}

struct Config {
    start: i64,
    end: i64,
    step: i64,
    range: i64,
    offset: i64,
}

fn run(
    data: &[Arc<MemorySeries>],
    cfg: &Config,
    func: FastFloatRangeFunc,
    fast: bool,
    with_subset: bool,
) -> Run {
    let storage = Arc::new(MemoryStorage::new(
            data.iter()
                .map(|s| Arc::clone(s) as Arc<dyn StorageSeries>)
                .collect(),
        ).with_time_range_filtering());
    let time_range = if cfg.start == cfg.end {
        QueryTimeRange::new_instant(cfg.start)
    } else {
        QueryTimeRange::new_range(cfg.start, cfg.end, cfg.step)
    };
    let tr = tracker();
    let mut selector = Selector::new(
        storage,
        time_range,
        vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
        Arc::clone(&tr),
    );
    selector.range_ms = cfg.range;
    selector.offset_ms = cfg.offset;
    selector.lookback_delta_ms = 300_000;
    let query_stats = SafeStats::new();
    selector.query_stats = Some(query_stats.clone());
    if with_subset {
        selector.subsets.push(Subset::new(
            vec![LabelMatcher::new(MatchType::Equal, "instance", "1").unwrap()],
            vec![
                Matcher::new(MatchType::Equal, "__name__", "metric"),
                Matcher::new(MatchType::Equal, "instance", "1"),
            ],
        ));
    }
    let inner = RangeVectorSelector::new(selector, Arc::clone(&tr), if with_subset { 7 } else { 0 });
    let mut def = definition(func);
    if !fast {
        def.fast_float_func = None;
    }
    let mut op = FunctionOverRangeVector::new(
        Box::new(inner),
        Vec::new(),
        Arc::clone(&tr),
        def,
        PositionRange::default(),
        time_range,
        false,
    );
    op.prepare(&Default::default(), Arc::clone(&tr)).unwrap();
    let metadata = op.series_metadata(&Vec::new(), Arc::clone(&tr)).unwrap();
    let mut floats = Vec::new();
    let mut hists = Vec::new();
    for _ in 0..metadata.len() {
        let data = op.next_series().unwrap();
        hists.push(format!("{:?}", data.histograms));
        floats.push(data.floats.iter().map(|p| (p.t, p.f.to_bits())).collect());
    }
    assert!(op.next_series().unwrap_err().is_eos());
    op.finished_reading().unwrap();
    let (stats, _) = op.finalize().unwrap();
    let stats = format!("{:?}", stats.encode());
    op.close();
    Run {
        floats,
        hists,
        stats,
        physical: query_stats.load_physical_samples_read(),
    }
}

fn series(instance: &str, points: Vec<(i64, f64)>) -> Arc<MemorySeries> {
    Arc::new(MemorySeries::from_floats(
        Labels::from_pairs([("__name__", "metric"), ("instance", instance)]),
        points,
    ))
}

fn compare(data: &[Arc<MemorySeries>], cfg: &Config, what: &str) {
    for func in ALL_FUNCS {
        for with_subset in [false, true] {
            let slow = run(data, cfg, func, false, with_subset);
            let fast = run(data, cfg, func, true, with_subset);
            assert_eq!(slow.floats, fast.floats, "{what} {func:?} values");
            assert_eq!(slow.hists, fast.hists, "{what} {func:?} histograms");
            assert_eq!(slow.stats, fast.stats, "{what} {func:?} stats");
            assert_eq!(slow.physical, fast.physical, "{what} {func:?} physical");
        }
    }
}

const SHAPES: [Shape; 7] = [
    Shape::Monotonic,
    Shape::Resets,
    Shape::Nan,
    Shape::Stale,
    Shape::Gauge,
    Shape::Gaps,
    Shape::NearZero,
];

#[test]
fn fast_matches_general_across_shapes_and_configs() {
    let configs = [
        Config { start: 600_000, end: 3_600_000, step: 15_000, range: 60_000, offset: 0 },
        Config { start: 600_000, end: 3_600_000, step: 15_000, range: 300_000, offset: 0 },
        Config { start: 600_000, end: 3_600_000, step: 120_000, range: 60_000, offset: 0 },
        Config { start: 600_000, end: 3_600_000, step: 60_000, range: 60_000, offset: 0 },
        Config { start: 600_000, end: 3_600_000, step: 30_000, range: 90_000, offset: 45_000 },
        Config { start: 1_800_000, end: 1_800_000, step: 1, range: 120_000, offset: 0 },
        Config { start: 1_800_000, end: 1_800_000, step: 1, range: 120_000, offset: 30_000 },
        Config { start: 0, end: 600_000, step: 10_000, range: 5_000, offset: 0 },
    ];
    for shape in SHAPES {
        let data = vec![
            series("1", gen_points(shape, 400, 15_000, 1)),
            series("2", gen_points(shape, 300, 15_000, 2)),
            series("3", vec![]),
            series("4", gen_points(shape, 1, 15_000, 3)),
        ];
        for (i, cfg) in configs.iter().enumerate() {
            compare(&data, cfg, &format!("shape#{} cfg#{i}", shape as usize));
        }
    }
}

#[test]
fn fast_matches_general_extrapolation_to_zero() {
    let data = vec![
        series("1", vec![(10_000, 0.5), (20_000, 1.5), (30_000, 2.5)]),
        series("2", vec![(1_000, 100.0), (2_000, 100.5), (59_000, 101.0)]),
        series("3", vec![(0, 0.0), (30_000, 0.0), (59_999, 0.0)]),
    ];
    let cfg = Config { start: 60_000, end: 60_000, step: 1, range: 60_000, offset: 0 };
    compare(&data, &cfg, "zero");
    let cfg = Config { start: 30_000, end: 120_000, step: 10_000, range: 60_000, offset: 0 };
    compare(&data, &cfg, "zero range");
}

#[test]
fn fast_falls_back_for_histograms_and_large_ranges() {
    let h = |count: f64| {
        Arc::new(FloatHistogram {
            schema: 0,
            count,
            sum: count,
            ..FloatHistogram::default()
        })
    };
    let hist_only = Arc::new(MemorySeries::from_histograms(
        Labels::from_pairs([("__name__", "metric"), ("instance", "1")]),
        (1..40).map(|i| (i * 15_000, h(i as f64))).collect(),
    ));
    let mixed = Arc::new(MemorySeries::new(
        Labels::from_pairs([("__name__", "metric"), ("instance", "2")]),
        {
            use mimir_streamingpromql::operators::selectors::StorageSample;
            let mut v: Vec<StorageSample> = (1..20)
                .map(|i| StorageSample::Float(FPoint::new(i * 15_000, i as f64)))
                .collect();
            v.push(StorageSample::Histogram(
                mimir_streamingpromql::types::HPoint::new(300_000, Some(h(3.0))),
            ));
            v
        },
    ));
    let cfg = Config { start: 300_000, end: 600_000, step: 30_000, range: 120_000, offset: 0 };
    compare(&[hist_only, mixed], &cfg, "histograms");

    let big = vec![series("1", gen_points(Shape::Monotonic, 9_000, 1_000, 9))];
    let cfg = Config { start: 3_000_000, end: 9_000_000, step: 60_000, range: 5_000_000, offset: 0 };
    compare(&big, &cfg, ">4096");
    let cfg = Config { start: 3_000_000, end: 9_000_000, step: 60_000, range: 3_000_000, offset: 0 };
    compare(&big, &cfg, "<=4096 window, many samples");
}

#[test]
fn fast_path_is_taken_or_declined_as_expected() {
    let try_fast = |points: Vec<(i64, f64)>, anchored: bool, range: i64| {
        let storage = Arc::new(MemoryStorage::new(vec![series("1", points)]).with_time_range_filtering());
        let time_range = QueryTimeRange::new_range(60_000, 600_000, 30_000);
        let tr = tracker();
        let mut selector = Selector::new(
            storage,
            time_range,
            vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
            Arc::clone(&tr),
        );
        selector.range_ms = range;
        selector.lookback_delta_ms = 60_000;
        selector.anchored = anchored;
        let mut op = RangeVectorSelector::new(selector, Arc::clone(&tr), 0);
        op.prepare(&Default::default(), Arc::clone(&tr)).unwrap();
        op.series_metadata(&Vec::new(), Arc::clone(&tr)).unwrap();
        op.next_series().unwrap();
        op.eval_fast_float_series(FastFloatRangeFunc::Rate, &tr)
            .unwrap()
            .is_some()
    };
    let pts = gen_points(Shape::Monotonic, 100, 15_000, 4);
    assert!(try_fast(pts.clone(), false, 60_000));
    assert!(!try_fast(pts, true, 60_000));
    assert!(!try_fast(gen_points(Shape::Monotonic, 9_000, 100, 4), false, 600_000));
}
