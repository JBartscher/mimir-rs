#![allow(clippy::unwrap_used)]
//! Ports of postings/snappy-gob codecs and metadata fetcher metrics tests.

use std::collections::BTreeSet;

use mimir_storegateway::metadata_fetcher_metrics::MetadataFetcherMetrics;
use mimir_storegateway::postings_codec::{
    canonical_label_matchers_key, diff_varint_encode_no_header, diff_varint_snappy_decode,
    diff_varint_snappy_encode, diff_varint_snappy_matchers_decode,
    diff_varint_snappy_with_matchers_encode, expand_postings, matcher_type_code,
    DiffVarintPostings,
};
use mimir_storegateway::snappy_gob_codec::{
    decode_snappy_gob, encode_snappy_gob, encode_snappy_gob_with_check,
    set_snappy_encoding_check_fn,
};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::index::{IndexReader, IndexWriter};
use mimir_tsdb::labels::{Label, Labels, METRIC_NAME};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use mimir_tsdb::postings::{ListPostings, PostingsIter};
use prometheus::{Counter, GaugeVec, Histogram, HistogramOpts, Opts, Registry};
use serde::{Deserialize, Serialize};

const LABEL_LONG_SUFFIX: &str = "aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd";

fn matcher(match_type: MatchType, name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(match_type, name, value).unwrap()
}

fn compare_postings(a: &mut dyn PostingsIter, b: &mut dyn PostingsIter) {
    loop {
        let a_next = a.next();
        let b_next = b.next();
        assert_eq!(a_next, b_next, "postings length differs");
        if !a_next {
            break;
        }
        assert_eq!(a.at(), b.at());
    }
    assert!(a.err().is_none(), "left postings error: {:?}", a.err());
    assert!(b.err().is_none(), "right postings error: {:?}", b.err());
}

fn assert_matchers(actual: &[LabelMatcher], expected: &[LabelMatcher]) {
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(expected.to_string(), actual.to_string());
    }
}

struct TestIndex {
    _dir: tempfile::TempDir,
    reader: IndexReader,
}

impl TestIndex {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index");
        let mut series = Vec::new();
        let mut symbols = BTreeSet::from([String::new()]);

        let mut add = |labels: Vec<(&str, String)>| {
            let labels = Labels::from_labels(
                labels
                    .into_iter()
                    .map(|(name, value)| Label::new(name, value))
                    .collect(),
            );
            for (name, value) in labels.iter() {
                symbols.insert(name.to_owned());
                symbols.insert(value.to_owned());
            }
            series.push(labels);
        };

        for n in 0..10 {
            for i in 0..200 {
                let i = i.to_string() + LABEL_LONG_SUFFIX;
                let n_value = n.to_string() + LABEL_LONG_SUFFIX;
                add(vec![
                    ("i", i.clone()),
                    ("n", n_value.clone()),
                    ("j", "foo".to_owned()),
                    ("p", "foo".to_owned()),
                ]);
                add(vec![
                    ("i", i.clone()),
                    ("n", n_value.clone()),
                    ("j", "bar".to_owned()),
                    ("q", "foo".to_owned()),
                ]);
                add(vec![
                    ("i", i.clone()),
                    ("n", "0_".to_owned() + &n_value),
                    ("j", "bar".to_owned()),
                    ("r", "foo".to_owned()),
                ]);
                add(vec![
                    ("i", i.clone()),
                    ("n", "1_".to_owned() + &n_value),
                    ("j", "bar".to_owned()),
                    ("s", "foo".to_owned()),
                ]);
                add(vec![
                    ("i", i),
                    ("n", "2_".to_owned() + &n_value),
                    ("j", "foo".to_owned()),
                    ("t", "foo".to_owned()),
                ]);
            }
        }
        series.sort();

        let mut writer = IndexWriter::new(&path).unwrap();
        for symbol in &symbols {
            writer.add_symbol(symbol).unwrap();
        }
        for (index, labels) in series.iter().enumerate() {
            writer
                .add_series(index as u64 + 1, labels, &[] as &[ChunkMeta])
                .unwrap();
        }
        writer.close().unwrap();

        Self {
            _dir: dir,
            reader: IndexReader::open(&path).unwrap(),
        }
    }

    fn postings_for(&self, matcher: &LabelMatcher) -> Vec<u64> {
        let values = self.reader.label_values(&matcher.name).unwrap();
        let matching: Vec<&str> = values
            .iter()
            .map(String::as_str)
            .filter(|value| matcher.matches(value))
            .collect();
        self.reader.postings(&matcher.name, &matching).unwrap()
    }

    fn all_postings(&self) -> Vec<u64> {
        self.reader.postings("", &[""]).unwrap()
    }
}

fn codec_postings(index: &TestIndex) -> Vec<(&'static str, Vec<u64>)> {
    vec![
        ("all", index.all_postings()),
        (
            "n=\"1\"",
            index.postings_for(&matcher(
                MatchType::Equal,
                "n",
                &("1".to_owned() + LABEL_LONG_SUFFIX),
            )),
        ),
        (
            "j=\"foo\"",
            index.postings_for(&matcher(MatchType::Equal, "j", "foo")),
        ),
        (
            "j!=\"foo\"",
            index.postings_for(&matcher(MatchType::NotEqual, "j", "foo")),
        ),
        (
            "i=~\".*\"",
            index.postings_for(&matcher(MatchType::RegexMatch, "i", ".*")),
        ),
        (
            "i=~\".+\"",
            index.postings_for(&matcher(MatchType::RegexMatch, "i", ".+")),
        ),
        (
            "i=~\"1.+\"",
            index.postings_for(&matcher(MatchType::RegexMatch, "i", "1.+")),
        ),
        (
            "i=~\"^$\"",
            index.postings_for(&matcher(MatchType::RegexMatch, "i", "^$")),
        ),
        (
            "i!=\"\"",
            index.postings_for(&matcher(MatchType::NotEqual, "i", "")),
        ),
        (
            "n!=\"2\"",
            index.postings_for(&matcher(
                MatchType::NotEqual,
                "n",
                &("2".to_owned() + LABEL_LONG_SUFFIX),
            )),
        ),
        (
            "i!~\"2.*\"",
            index.postings_for(&matcher(MatchType::RegexNotMatch, "i", "^2.*$")),
        ),
    ]
}

#[test]
// Upstream: pkg/storegateway/postings_codec_test.go::TestDiffVarintCodec
fn test_diff_varint_codec() {
    let index = TestIndex::new();
    for (_name, values) in codec_postings(&index) {
        let length = values.len();

        let mut raw_input = ListPostings::new(values.clone());
        let raw = diff_varint_encode_no_header(&mut raw_input, length).unwrap();
        let mut raw_decoded = DiffVarintPostings::new(raw);
        let mut expected = ListPostings::new(values.clone());
        compare_postings(&mut expected, &mut raw_decoded);

        let mut snappy_input = ListPostings::new(values.clone());
        let encoded = diff_varint_snappy_encode(&mut snappy_input, length).unwrap();
        assert!(encoded.starts_with(b"dvs"));
        let mut decoded = diff_varint_snappy_decode(&encoded).unwrap();
        let mut expected = ListPostings::new(values);
        compare_postings(&mut expected, &mut decoded);
    }
}

#[test]
// Upstream: pkg/storegateway/postings_codec_test.go::TestLabelMatchersTypeValues
fn test_label_matchers_type_values() {
    for (match_type, expected) in [
        (MatchType::Equal, 0),
        (MatchType::NotEqual, 1),
        (MatchType::RegexMatch, 2),
        (MatchType::RegexNotMatch, 3),
    ] {
        let matcher = LabelMatcher::new(match_type, "", "").unwrap();
        assert_eq!(matcher_type_code(matcher.match_type), expected);
    }
}

fn matcher_list(entries: &[(MatchType, &str, &str)]) -> Vec<LabelMatcher> {
    entries
        .iter()
        .map(|&(match_type, name, value)| matcher(match_type, name, value))
        .collect()
}

fn matcher_cases() -> Vec<Vec<LabelMatcher>> {
    vec![
        vec![],
        vec![],
        vec![matcher(MatchType::Equal, "", "")],
        matcher_list(&[(MatchType::Equal, METRIC_NAME, "cpu_seconds")]),
        matcher_list(&[(MatchType::NotEqual, METRIC_NAME, "cpu_seconds")]),
        matcher_list(&[(MatchType::RegexMatch, METRIC_NAME, "^cpu_.*$")]),
        matcher_list(&[(MatchType::RegexNotMatch, METRIC_NAME, "^cpu_.*$")]),
        matcher_list(&[(MatchType::Equal, "n", &("1".to_owned() + LABEL_LONG_SUFFIX))]),
        matcher_list(&[(
            MatchType::Equal,
            LABEL_LONG_SUFFIX,
            &("1".to_owned() + LABEL_LONG_SUFFIX),
        )]),
        matcher_list(&[(MatchType::Equal, "n", "")]),
        matcher_list(&[(MatchType::Equal, "n", "1"), (MatchType::Equal, "i", "2")]),
        matcher_list(&[
            (MatchType::RegexMatch, "n", ""),
            (MatchType::Equal, "i", "1"),
        ]),
        matcher_list(&[(MatchType::Equal, METRIC_NAME, "\n")]),
    ]
}

#[test]
// Upstream: pkg/storegateway/postings_codec_test.go::TestDiffVarintMatchersCodec
fn test_diff_varint_matchers_codec() {
    let index = TestIndex::new();
    let mut postings = codec_postings(&index);
    postings.insert(0, ("no postings", Vec::new()));
    postings.insert(1, ("single posting", vec![123]));
    let matchers_list = matcher_cases();

    for (postings_name, values) in postings {
        for (request_idx, request_matchers) in matchers_list.iter().enumerate() {
            for (pending_idx, pending_matchers) in matchers_list.iter().enumerate() {
                let request_key = canonical_label_matchers_key(request_matchers);
                let mut input = ListPostings::new(values.clone());
                let encoded = diff_varint_snappy_with_matchers_encode(
                    &mut input,
                    values.len(),
                    &request_key,
                    pending_matchers,
                )
                .unwrap();
                assert!(encoded.starts_with(b"dm"));

                let (mut decoded, decoded_key, decoded_matchers) =
                    diff_varint_snappy_matchers_decode(&encoded).unwrap();
                assert_eq!(
                    request_key, decoded_key,
                    "{postings_name} {request_idx}_{pending_idx}"
                );
                assert_matchers(&decoded_matchers, pending_matchers);
                let mut expected = ListPostings::new(values.clone());
                compare_postings(&mut expected, &mut decoded);

                let mut decoded_again = diff_varint_snappy_matchers_decode(&encoded).unwrap().0;
                assert_eq!(values, expand_postings(&mut decoded_again).unwrap());
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TestLabel {
    name: String,
    value: String,
}

impl From<&TestLabel> for Label {
    fn from(label: &TestLabel) -> Self {
        Label::new(&label.name, &label.value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TestSeriesCacheEntry {
    label_sets: Vec<Vec<TestLabel>>,
    matchers_key: String,
}

fn test_cache_entry() -> TestSeriesCacheEntry {
    TestSeriesCacheEntry {
        label_sets: vec![
            vec![TestLabel {
                name: "foo".to_owned(),
                value: "bar".to_owned(),
            }],
            vec![TestLabel {
                name: "baz".to_owned(),
                value: "boo".to_owned(),
            }],
        ],
        matchers_key: canonical_label_matchers_key(&[matcher(MatchType::RegexMatch, "foo", "bar")]),
    }
}

#[test]
// Upstream: pkg/storegateway/snappy_gob_codec_test.go::TestSnappyGobSeriesCacheEntryCodec
fn test_snappy_gob_series_cache_entry_codec() {
    let entry = test_cache_entry();

    let data = encode_snappy_gob(&entry).unwrap();
    let mut decoded = TestSeriesCacheEntry {
        label_sets: vec![],
        matchers_key: String::new(),
    };
    decode_snappy_gob(&data, &mut decoded).unwrap();
    assert_eq!(entry, decoded);

    let mut wrong_codec = data.clone();
    wrong_codec[0] = b'x';
    let mut decoded = test_cache_entry();
    assert!(decode_snappy_gob(&wrong_codec, &mut decoded).is_err());

    let mut wrong_data = data;
    wrong_data.truncate(b"gob:".len() + 1);
    let mut decoded = test_cache_entry();
    assert!(decode_snappy_gob(&wrong_data, &mut decoded).is_err());

    let old = set_snappy_encoding_check_fn(|_| -1);
    assert!(encode_snappy_gob(&entry).is_err());
    let _ = set_snappy_encoding_check_fn(old);

    assert!(encode_snappy_gob_with_check(&entry, |_| -1).is_err());
}

struct MetadataFetcherMetricsMock {
    syncs: Counter,
    sync_failures: Counter,
    sync_duration: Histogram,
    synced: GaugeVec,
    meta_loads: Counter,
    meta_cached_loads: Counter,
    meta_disk_loads: Counter,
}

impl MetadataFetcherMetricsMock {
    fn new(registry: &Registry) -> Self {
        let counter = |name: &str, help: &str| {
            let counter = Counter::with_opts(Opts::new(name, help)).unwrap();
            registry.register(Box::new(counter.clone())).unwrap();
            counter
        };
        let syncs = counter(
            "blocks_meta_syncs_total",
            "Total blocks metadata synchronization attempts",
        );
        let sync_failures = counter(
            "blocks_meta_sync_failures_total",
            "Total blocks metadata synchronization failures",
        );
        let sync_duration = Histogram::with_opts(
            HistogramOpts::new(
                "blocks_meta_sync_duration_seconds",
                "Duration of the blocks metadata synchronization in seconds",
            )
            .buckets(vec![0.01, 1.0, 10.0, 100.0, 1000.0]),
        )
        .unwrap();
        registry.register(Box::new(sync_duration.clone())).unwrap();
        let synced = GaugeVec::new(
            Opts::new("blocks_meta_synced", "Number of block metadata synced"),
            &["state"],
        )
        .unwrap();
        registry.register(Box::new(synced.clone())).unwrap();
        let meta_loads = counter(
            "blocks_meta_loads_total",
            "Total number of block metadata load attempts",
        );
        let meta_cached_loads = counter(
            "blocks_meta_cached_loads",
            "Block metadata loads served from in-memory cache",
        );
        let meta_disk_loads = counter(
            "blocks_meta_disk_loads",
            "Block metadata loads served from local disk",
        );
        Self {
            syncs,
            sync_failures,
            sync_duration,
            synced,
            meta_loads,
            meta_cached_loads,
            meta_disk_loads,
        }
    }

    fn populate(&self, base: f64) {
        self.syncs.inc_by(base);
        self.sync_failures.inc_by(base * 2.0);
        self.sync_duration.observe(3.0);
        self.synced
            .with_label_values(&["corrupted-meta-json"])
            .set(base * 5.0);
        self.synced.with_label_values(&["loaded"]).set(base * 6.0);
        self.meta_loads.inc_by(base * 7.0);
        self.meta_cached_loads.inc_by(base * 9.0);
        self.meta_disk_loads.inc_by(base * 15.0);
    }
}

#[test]
// Upstream: pkg/storegateway/metadata_fetcher_metrics_test.go::TestMetadataFetcherMetrics
fn test_metadata_fetcher_metrics() {
    let metrics = MetadataFetcherMetrics::new(());
    for (tenant, base) in [("user1", 3.0), ("user2", 5.0), ("user3", 7.0)] {
        let tenant_registry = Registry::new();
        let mock = MetadataFetcherMetricsMock::new(&tenant_registry);
        mock.populate(base);
        metrics.add_user_registry(tenant, tenant_registry);
    }
    let registry = Registry::new();
    registry.register(Box::new(metrics)).unwrap();

    let families = registry.gather();
    let mut values = std::collections::BTreeMap::new();
    for family in &families {
        match family.get_name() {
            "cortex_blocks_meta_cached_loads"
            | "cortex_blocks_meta_disk_loads"
            | "cortex_blocks_meta_loads_total"
            | "cortex_blocks_meta_sync_failures_total"
            | "cortex_blocks_meta_syncs_total" => {
                values.insert(
                    family.get_name().to_string(),
                    family.get_metric()[0].get_counter().get_value(),
                );
            }
            "cortex_blocks_meta_sync_duration_seconds" => {
                let hist = family.get_metric()[0].get_histogram();
                assert_eq!(3, hist.get_sample_count());
                assert_eq!(9.0, hist.get_sample_sum());
                for bucket in hist.get_bucket() {
                    values.insert(
                        format!("duration_bucket_{}", bucket.get_upper_bound()),
                        bucket.get_cumulative_count() as f64,
                    );
                }
            }
            "cortex_blocks_meta_synced" => {
                for metric in family.get_metric() {
                    let state = metric.get_label()[0].get_value();
                    values.insert(format!("synced_{state}"), metric.get_gauge().get_value());
                }
            }
            _ => {}
        }
    }
    let expected = [
        ("cortex_blocks_meta_cached_loads", 135.0),
        ("cortex_blocks_meta_disk_loads", 225.0),
        ("cortex_blocks_meta_loads_total", 105.0),
        ("cortex_blocks_meta_sync_failures_total", 30.0),
        ("cortex_blocks_meta_syncs_total", 15.0),
        ("synced_corrupted-meta-json", 75.0),
        ("synced_loaded", 90.0),
        ("duration_bucket_0.01", 0.0),
        ("duration_bucket_1", 0.0),
        ("duration_bucket_10", 3.0),
        ("duration_bucket_100", 3.0),
        ("duration_bucket_1000", 3.0),
    ];
    for (name, expected) in expected {
        assert_eq!(Some(expected), values.get(name).copied(), "{name}");
    }
}
