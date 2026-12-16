#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/selectors/selector_test.go::TestSeriesList_BasicListOperations
// Upstream: pkg/streamingpromql/operators/selectors/selector_test.go::TestSeriesList_OperationsNearBatchBoundaries
// Upstream: pkg/streamingpromql/operators/selectors/selector_test.go::TestSelector_QueryRanges
// Upstream: pkg/streamingpromql/operators/selectors/selector_test.go::TestSelector_ReportsCardinality

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::statspb::SafeStats;
use mimir_streamingpromql::operators::selectors::{
    compute_queried_time_range, MemorySeries, MemoryStorage, Selector, SeriesList,
};
use mimir_streamingpromql::types::{Matcher, QueryTimeRange, SeriesMetadata};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn series(index: usize) -> Arc<MemorySeries> {
    Arc::new(MemorySeries::from_floats(
        Labels::from_pairs([("series", index.to_string().as_str())]),
        Vec::new(),
    ))
}

fn expected_metadata(series: &[Arc<MemorySeries>]) -> Vec<SeriesMetadata> {
    series
        .iter()
        .map(|series| SeriesMetadata {
            labels: series.labels.clone(),
            drop_name: false,
        })
        .collect()
}

#[test]
fn series_list_basic_list_operations() {
    let mut list = SeriesList::new(tracker());
    assert_eq!(list.len(), 0);
    let series: Vec<_> = (1..=4).map(series).collect();
    list.add(series[0].clone());
    assert_eq!(list.len(), 1);
    assert_eq!(
        list.to_series_metadata().expect("metadata"),
        expected_metadata(&series[..1])
    );
    list.add(series[1].clone());
    list.add(series[2].clone());
    list.add(series[3].clone());
    assert_eq!(list.len(), 4);
    assert_eq!(
        list.to_series_metadata().expect("metadata"),
        expected_metadata(&series)
    );
    for expected in &series {
        assert_eq!(list.pop().expect("series").labels(), &expected.labels);
    }
    list.close();
}

#[test]
fn series_list_operations_near_batch_boundaries() {
    for count in [255, 256, 257, 511, 512, 513] {
        let mut list = SeriesList::new(tracker());
        let expected: Vec<_> = (0..count).map(series).collect();
        for series in &expected {
            list.add(series.clone());
        }
        assert_eq!(list.len(), count);
        assert_eq!(
            list.to_series_metadata().expect("metadata"),
            expected_metadata(&expected)
        );
        for expected_series in &expected {
            assert_eq!(
                list.pop().expect("series").labels(),
                &expected_series.labels
            );
        }
        assert!(list.pop().is_none());
    }
}

#[test]
fn selector_query_ranges() {
    let start = 1_733_894_565_000;
    let end = start + 3_600_000;
    let time_range = QueryTimeRange::new_range(start, end, 60_000);
    let env_matcher = Matcher::new(MatchType::RegexMatch, "env", "prod");
    let region_matcher = Matcher::new(MatchType::RegexMatch, "region", "us-east-1");

    let storage = Arc::new(MemoryStorage::new(Vec::new()));
    let mut selector = Selector::new(
        storage.clone(),
        time_range,
        vec![env_matcher.clone()],
        tracker(),
    );
    selector.lookback_delta_ms = 300_000;
    selector.series_metadata(&[]).expect("metadata");
    let call = &storage.calls()[0];
    assert_eq!(call.mint, start - 300_000 + 1);
    assert_eq!(call.maxt, end);
    assert_eq!(call.hints.start, start - 300_000 + 1);
    assert_eq!(call.hints.end, end);
    assert_eq!(call.matchers.len(), 1);
    assert_eq!(call.matchers[0].name, "env");

    let storage = Arc::new(MemoryStorage::new(Vec::new()));
    let mut selector = Selector::new(
        storage.clone(),
        time_range,
        vec![env_matcher.clone(), region_matcher],
        tracker(),
    );
    selector.lookback_delta_ms = 300_000;
    let runtime = Matcher::new(MatchType::RegexMatch, "container", "querier");
    selector
        .series_metadata(&[env_matcher.clone(), runtime])
        .expect("metadata");
    let call = &storage.calls()[0];
    let mut names: Vec<_> = call
        .matchers
        .iter()
        .map(|matcher| matcher.name.as_str())
        .collect();
    names.sort();
    assert_eq!(names, vec!["container", "env", "region"]);

    let storage = Arc::new(MemoryStorage::new(Vec::new()));
    let mut selector = Selector::new(
        storage.clone(),
        time_range,
        vec![env_matcher.clone()],
        tracker(),
    );
    selector.range_ms = 900_000;
    selector.series_metadata(&[]).expect("metadata");
    let call = &storage.calls()[0];
    assert_eq!(call.mint, start - 900_000 + 1);
    assert_eq!(call.maxt, end);
    assert_eq!(call.hints.range, 900_000);

    let storage = Arc::new(MemoryStorage::new(Vec::new()));
    let mut selector = Selector::new(
        storage.clone(),
        time_range,
        vec![env_matcher.clone()],
        tracker(),
    );
    selector.range_ms = 900_000;
    selector
        .series_metadata(&[Matcher::new(MatchType::RegexMatch, "container", "querier")])
        .expect("metadata");
    let call = &storage.calls()[0];
    assert_eq!(call.mint, start - 900_000 + 1);
    assert_eq!(call.maxt, end);
}

#[test]
fn selector_reports_cardinality() {
    let labels = |instance: &str, env: &str| {
        Labels::from_pairs([("__name__", "foo"), ("env", env), ("instance", instance)])
    };
    let storage = Arc::new(MemoryStorage::new(vec![
        Arc::new(MemorySeries::from_floats(labels("a", "prod"), Vec::new())),
        Arc::new(MemorySeries::from_floats(labels("b", "prod"), Vec::new())),
        Arc::new(MemorySeries::from_floats(labels("c", "dev"), Vec::new())),
    ]));
    let time_range = QueryTimeRange::new_range(0, 300_000, 60_000);
    let base = Matcher::new(MatchType::Equal, "__name__", "foo");
    let new_selector = |stats: SafeStats| {
        let mut selector =
            Selector::new(storage.clone(), time_range, vec![base.clone()], tracker());
        selector.lookback_delta_ms = 300_000;
        selector.query_stats = Some(stats);
        selector
    };
    let (min_t, max_t) = compute_queried_time_range(time_range, None, 0, 0, 300_000, false, false);

    let stats = SafeStats::new();
    let mut selector = new_selector(stats.clone());
    selector.series_metadata(&[]).expect("metadata");
    selector.finished_reading();
    let reported = stats.load_seen_selector_cardinalities();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].series_count, 3);
    assert_eq!(reported[0].min_t, min_t);
    assert_eq!(reported[0].max_t, max_t);

    let stats = SafeStats::new();
    let mut selector = new_selector(stats.clone());
    selector.finished_reading();
    let reported = stats.load_seen_selector_cardinalities();
    assert_eq!(reported[0].series_count, 0);

    let stats = SafeStats::new();
    let mut selector = new_selector(stats.clone());
    selector.subsets = vec![
        mimir_streamingpromql::operators::selectors::Subset::new(
            vec![LabelMatcher::new(MatchType::Equal, "env", "prod").expect("matcher")],
            vec![
                base.clone(),
                Matcher::new(MatchType::Equal, "env", "prod"),
                Matcher::new(
                    MatchType::Equal,
                    "full-matchers",
                    "some-matcher-dropped-during-cse",
                ),
            ],
        ),
        mimir_streamingpromql::operators::selectors::Subset::new(
            vec![LabelMatcher::new(MatchType::Equal, "env", "dev").expect("matcher")],
            vec![
                base.clone(),
                Matcher::new(MatchType::Equal, "env", "dev"),
                Matcher::new(
                    MatchType::Equal,
                    "full-matchers",
                    "some-matcher-dropped-during-cse",
                ),
            ],
        ),
    ];
    selector.series_metadata(&[]).expect("metadata");
    selector.finished_reading();
    let reported = stats.load_seen_selector_cardinalities();
    assert_eq!(reported.len(), 3);
    assert_eq!(reported[0].series_count, 3);
    assert_eq!(reported[1].series_count, 2);
    assert_eq!(reported[2].series_count, 1);
}
