#![allow(clippy::unwrap_used)]
#![allow(clippy::type_complexity)]
#![allow(clippy::useless_vec)]
#![allow(clippy::vec_init_then_push)]
//! Ports of pkg/storegateway/bucket_index_postings_test.go.

use mimir_storage::indexheader::index::{PostingListOffset, Range};
use mimir_storegateway::bucket_index_postings::*;
use mimir_tsdb::labels::{Label, METRIC_NAME};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

fn group(total_size: i64) -> PostingGroup {
    PostingGroup {
        total_size,
        ..Default::default()
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_index_postings_test.go::TestBigEndianPostingsCount
fn test_big_endian_postings_count() {
    const COUNT: usize = 1000;
    let mut raw = vec![0u8; COUNT * 4];
    let mut seed = 0x1234_5678u32;
    for ix in 0..COUNT {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        raw[4 * ix..4 * ix + 4].copy_from_slice(&seed.to_be_bytes());
    }
    let p = BigEndianPostings::new(raw);
    assert_eq!(COUNT, p.length());
    let mut count = 0;
    let mut it = p;
    while it.next() {
        count += 1;
    }
    assert_eq!(COUNT, count);
}

#[test]
// Upstream: pkg/storegateway/bucket_index_postings_test.go::TestWorstCaseFetchedDataStrategy
fn test_worst_case_fetched_data_strategy() {
    let all = Label::new("", "");
    let name_foo = Label::new(METRIC_NAME, "foo");
    let cases: Vec<(&str, Vec<PostingGroup>, Vec<i64>, Vec<i64>)> = vec![
        (
            "single posting group is selected",
            vec![group(128)],
            vec![128],
            vec![],
        ),
        (
            "only all-postings & subtracting groups",
            vec![
                PostingGroup {
                    keys: vec![all.clone()],
                    ..Default::default()
                },
                PostingGroup {
                    is_subtract: true,
                    total_size: 128,
                    ..Default::default()
                },
                PostingGroup {
                    is_subtract: true,
                    total_size: 64 * 1024 * 1024,
                    ..Default::default()
                },
            ],
            vec![0, 128, 64 * 1024 * 1024],
            vec![],
        ),
        (
            "only small posting lists",
            vec![group(1024), group(256), group(128)],
            vec![128, 256, 1024],
            vec![],
        ),
        (
            "two small and one large list",
            vec![group(64 * 1024 * 1024), group(256), group(128)],
            vec![128, 256],
            vec![64 * 1024 * 1024],
        ),
        (
            "if smallest group is subtractive it's not used as min size",
            vec![
                group(64 * 1024 * 1024),
                group(1024 * 1024),
                PostingGroup {
                    is_subtract: true,
                    total_size: 128,
                    ..Default::default()
                },
            ],
            vec![128, 1024 * 1024, 64 * 1024 * 1024],
            vec![],
        ),
        (
            "one small and two mid size lists are all selected",
            vec![group(128), group(4 * 1024), group(4 * 1024)],
            vec![128, 4 * 1024, 4 * 1024],
            vec![],
        ),
        (
            "two small, one large list, one with __name__",
            vec![
                group(64 * 1024 * 1024),
                PostingGroup {
                    total_size: 64 * 1024 * 1024,
                    keys: vec![name_foo.clone()],
                    ..Default::default()
                },
                group(256),
                group(128),
            ],
            vec![128, 256, 64 * 1024 * 1024],
            vec![64 * 1024 * 1024],
        ),
    ];

    for (name, mut input, mut expected_selected, mut expected_omitted) in cases {
        let strategy = WorstCaseFetchedDataStrategy {
            posting_list_actual_size_factor: 1.0,
        };
        let (mut selected, mut omitted) = strategy.select_postings(&mut input);
        let mut selected_sizes: Vec<i64> = selected.drain(..).map(|g| g.total_size).collect();
        let mut omitted_sizes: Vec<i64> = omitted.drain(..).map(|g| g.total_size).collect();
        selected_sizes.sort_unstable();
        omitted_sizes.sort_unstable();
        expected_selected.sort_unstable();
        expected_omitted.sort_unstable();
        assert_eq!(expected_selected, selected_sizes, "{name} selected");
        assert_eq!(expected_omitted, omitted_sizes, "{name} omitted");
        assert_eq!("worst-case1.0", strategy.name());
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_index_postings_test.go::TestLabelValuesPostingsStrategy
fn test_label_values_postings_strategy() {
    let case = |lists: Vec<(i64, i64)>, groups: Vec<i64>| {
        let all_label_values: Vec<PostingListOffset> = lists
            .into_iter()
            .map(|(start, end)| PostingListOffset {
                label_value: String::new(),
                off: Range::new(start, end),
            })
            .collect();
        let input: Vec<PostingGroup> = groups.into_iter().map(group).collect();
        (all_label_values, input)
    };
    let cases = vec![
        (
            "posting lists are shortcuttable and per-value lists are very large",
            case(vec![(0, 1024 * 1024)], vec![128, 256, 1024 * 1024]),
            vec![128, 256],
            vec![1024 * 1024],
            true,
        ),
        (
            "posting lists are small enough to not be able to do shortcuts, but per-value lists are very large",
            case(vec![(0, 1024 * 1024)], vec![128, 256, 1024]),
            vec![128, 256, 1024],
            vec![],
            true,
        ),
        (
            "posting lists are shortcuttable, but per-value posting list is much smaller than series, so we prefer per-value postings",
            case(vec![(0, 1024)], vec![4 * 1024 * 1024, 33 * 1024, 33 * 1024]),
            vec![33 * 1024, 33 * 1024, 4 * 1024 * 1024],
            vec![],
            false,
        ),
    ];

    for (
        name,
        (all_label_values, mut input),
        mut expected_selected,
        mut expected_omitted,
        expected_prefer,
    ) in cases
    {
        let strategy = LabelValuesPostingsStrategy {
            matchers_strategy: WorstCaseFetchedDataStrategy {
                posting_list_actual_size_factor: 1.0,
            },
            all_label_values,
        };
        let (selected, omitted) = strategy.select_postings(&mut input);
        let mut selected_sizes: Vec<i64> = selected.iter().map(|g| g.total_size).collect();
        let mut omitted_sizes: Vec<i64> = omitted.iter().map(|g| g.total_size).collect();
        selected_sizes.sort_unstable();
        omitted_sizes.sort_unstable();
        expected_selected.sort_unstable();
        expected_omitted.sort_unstable();
        assert_eq!(expected_selected, selected_sizes, "{name} selected");
        assert_eq!(expected_omitted, omitted_sizes, "{name} omitted");
        let prefer = strategy.prefer_series_to_postings(&vec![
            0;
            num_series_in_smallest_intersecting_posting_group(&selected).max(0)
                as usize
        ]);
        assert_eq!(expected_prefer, prefer, "{name} prefer series");
        assert!(strategy.name().starts_with("lv-worst-case"));
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_index_postings_test.go::TestToRawPostingGroup_RegexpWithEmptyAlternative
fn test_to_raw_posting_group_regexp_with_empty_alternative() {
    let cases = [
        ("|checkout|payments", MatchType::RegexMatch, true, true),
        ("checkout|payments", MatchType::RegexMatch, false, false),
        ("", MatchType::RegexMatch, true, true),
        ("|checkout", MatchType::RegexNotMatch, false, true),
        ("checkout|payments", MatchType::RegexNotMatch, true, false),
        ("|host-1|host-2|host-3", MatchType::RegexMatch, true, true),
    ];
    for (value, match_type, subtract, lazy) in cases {
        let name = if value.contains("host") {
            "node"
        } else {
            "service"
        };
        let matcher = LabelMatcher::new(match_type, name, value).unwrap_or_else(|e| panic!("{e}"));
        let group = to_raw_posting_group(&matcher);
        assert_eq!(subtract, group.is_subtract, "{match_type} {value}");
        assert_eq!(lazy, group.is_lazy, "{match_type} {value}");
        assert_eq!(group.label_name, name);
        assert_eq!(group.prefix, if lazy { matcher.prefix() } else { "" });
    }
}

#[allow(dead_code)]
fn assert_elements_match<T: PartialEq + std::fmt::Debug>(mut a: Vec<T>, mut b: Vec<T>) {
    a.sort_by_key(|v| format!("{v:?}"));
    b.sort_by_key(|v| format!("{v:?}"));
    assert_eq!(a, b);
}
