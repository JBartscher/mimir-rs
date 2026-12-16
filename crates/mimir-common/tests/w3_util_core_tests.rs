#![allow(clippy::unwrap_used)]
//! Upstream-ported tests for core pkg/util helpers.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, SecondsFormat, Utc};
use mimir_common::active_groups::ActiveGroups;
use mimir_common::active_user::ActiveUsers;
use mimir_common::allow_list::AllowList;
use mimir_common::matcher_util::{
    label_matchers_to_string, LabelMatcher, MatchType, MatchersStringer, MultiMatchersStringer,
};
use mimir_common::shard::{shuffle_shard_expected_instances_per_zone, yolo_buf};
use mimir_common::slice_ops::{
    merge_slices, remove_slice_indexes, remove_slice_indexes_with_stats,
};
use mimir_common::test_util::unindent;
use mimir_common::time::{
    duration_with_jitter, duration_with_negative_jitter, duration_with_positive_jitter,
    format_rfc3339, parse_time, prometheus_max_time, prometheus_min_time, time_from_millis,
    time_to_millis, UnixSeconds,
};

fn st(s: &str) -> String {
    s.to_string()
}

fn sorted(mut values: Vec<String>) -> Vec<String> {
    values.sort();
    values
}

// Upstream: pkg/util/active_groups_test.go::TestActiveGroups
#[test]
fn test_active_groups() {
    let ag = ActiveGroups::new(100);
    let t = |nanos| UNIX_EPOCH + Duration::from_nanos(nanos);

    ag.update_group_timestamp_for_user("user1", "group1", t(10));
    ag.update_group_timestamp_for_user("user1", "group2", t(15));
    ag.update_group_timestamp_for_user("user1", "group3", t(20));
    ag.update_group_timestamp_for_user("user2", "group4", t(10));
    ag.update_group_timestamp_for_user("user2", "group5", t(15));
    ag.update_group_timestamp_for_user("user2", "group6", t(20));

    assert!(ag.purge_inactive_groups_for_user("user1", 5).is_empty());
    assert_eq!(
        sorted(ag.purge_inactive_groups_for_user("user1", 16)),
        vec![st("group1"), st("group2")]
    );
    assert!(ag.purge_inactive_groups_for_user("user2", 5).is_empty());
    assert_eq!(
        sorted(ag.purge_inactive_groups_for_user("user2", 11)),
        vec![st("group4")]
    );

    ag.update_group_timestamp_for_user("user1", "group1", t(25));
    assert_eq!(
        sorted(ag.purge_inactive_groups_for_user("user1", 21)),
        vec![st("group3")]
    );
}

// Upstream: pkg/util/active_groups_test.go::TestActiveGroupsConcurrentUpdateAndPurge
#[test]
fn test_active_groups_concurrent_update_and_purge() {
    let ag = Arc::new(ActiveGroups::new(100));
    let stop = Arc::new(AtomicBool::new(false));
    let latest_ts = Arc::new(AtomicI64::new(0));
    let mut handles = Vec::new();
    for _ in 0..10 {
        let ag = Arc::clone(&ag);
        let stop = Arc::clone(&stop);
        let latest_ts = Arc::clone(&latest_ts);
        handles.push(thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                let ts = latest_ts.fetch_add(1, Ordering::SeqCst) + 1;
                ag.update_group_timestamp_for_user(
                    "user1",
                    &ts.to_string(),
                    UNIX_EPOCH + Duration::from_nanos(ts as u64),
                );
                thread::sleep(Duration::from_millis(1));
            }
        }));
    }

    let mut previous_latest = 0;
    for _ in 0..10 {
        thread::sleep(Duration::from_millis(100));
        let latest = latest_ts.load(Ordering::SeqCst);
        assert!(latest > previous_latest);
        previous_latest = latest;
        assert!(!ag
            .purge_inactive_groups_for_user("user1", latest)
            .is_empty());
    }

    stop.store(true, Ordering::SeqCst);
    for handle in handles {
        handle.join().unwrap();
    }

    let latest = latest_ts.load(Ordering::SeqCst);
    ag.purge_inactive_groups_for_user("user1", latest);
    assert!(ag
        .purge_inactive_groups_for_user("user1", latest)
        .is_empty());
}

// Upstream: pkg/util/active_user_test.go::TestActiveUser
#[test]
fn test_active_user() {
    let users = ActiveUsers::new();
    users.update_user_timestamp("test1", 5);
    users.update_user_timestamp("test2", 10);
    users.update_user_timestamp("test3", 15);

    assert!(users.purge_inactive_users(2).is_empty());
    assert_eq!(users.purge_inactive_users(5), vec![st("test1")]);
    assert!(users.purge_inactive_users(7).is_empty());
    assert_eq!(users.purge_inactive_users(12), vec![st("test2")]);

    users.update_user_timestamp("test1", 17);
    assert_eq!(users.purge_inactive_users(16), vec![st("test3")]);
    assert_eq!(users.purge_inactive_users(20), vec![st("test1")]);
}

// Upstream: pkg/util/active_user_test.go::TestActiveUserConcurrentUpdateAndPurge
#[test]
fn test_active_user_concurrent_update_and_purge() {
    let users = Arc::new(ActiveUsers::new());
    let stop = Arc::new(AtomicBool::new(false));
    let latest_ts = Arc::new(AtomicI64::new(0));
    let mut handles = Vec::new();
    for _ in 0..10 {
        let users = Arc::clone(&users);
        let stop = Arc::clone(&stop);
        let latest_ts = Arc::clone(&latest_ts);
        handles.push(thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                let ts = latest_ts.fetch_add(1, Ordering::SeqCst) + 1;
                users.update_user_timestamp(&ts.to_string(), ts);
                thread::sleep(Duration::from_millis(1));
            }
        }));
    }

    let mut previous_latest = 0;
    for _ in 0..10 {
        thread::sleep(Duration::from_millis(50));
        let latest = latest_ts.load(Ordering::SeqCst);
        assert!(latest > previous_latest);
        previous_latest = latest;
        assert!(!users.purge_inactive_users(latest).is_empty());
    }

    stop.store(true, Ordering::SeqCst);
    for handle in handles {
        handle.join().unwrap();
    }

    let latest = latest_ts.load(Ordering::SeqCst);
    users.purge_inactive_users(latest);
    assert!(users.purge_inactive_users(latest).is_empty());
}

// Upstream: pkg/util/allow_list_test.go::TestAllowList_NoConfig
#[test]
fn test_allow_list_no_config() {
    let a = AllowList::new(&[], &[]);
    assert!(AllowList::is_allowed(Some(&a), "all"));
    assert!(AllowList::is_allowed(Some(&a), "tenants"));
    assert!(AllowList::is_allowed(Some(&a), "allowed"));
}

// Upstream: pkg/util/allow_list_test.go::TestAllowList_Enabled
#[test]
fn test_allow_list_enabled() {
    let a = AllowList::new(&[st("A"), st("B")], &[]);
    assert!(AllowList::is_allowed(Some(&a), "A"));
    assert!(AllowList::is_allowed(Some(&a), "B"));
    assert!(!AllowList::is_allowed(Some(&a), "C"));
    assert!(!AllowList::is_allowed(Some(&a), "D"));
}

// Upstream: pkg/util/allow_list_test.go::TestAllowList_Disabled
#[test]
fn test_allow_list_disabled() {
    let a = AllowList::new(&[], &[st("A"), st("B")]);
    assert!(!AllowList::is_allowed(Some(&a), "A"));
    assert!(!AllowList::is_allowed(Some(&a), "B"));
    assert!(AllowList::is_allowed(Some(&a), "C"));
    assert!(AllowList::is_allowed(Some(&a), "D"));
}

// Upstream: pkg/util/allow_list_test.go::TestAllowList_Combination
#[test]
fn test_allow_list_combination() {
    let a = AllowList::new(&[st("A"), st("B")], &[st("B"), st("C")]);
    assert!(AllowList::is_allowed(Some(&a), "A"));
    assert!(!AllowList::is_allowed(Some(&a), "B"));
    assert!(!AllowList::is_allowed(Some(&a), "C"));
    assert!(!AllowList::is_allowed(Some(&a), "D"));
}

// Upstream: pkg/util/allow_list_test.go::TestAllowList_Nil
#[test]
fn test_allow_list_nil() {
    assert!(AllowList::is_allowed(None, "A"));
    assert!(AllowList::is_allowed(None, "B"));
    assert!(AllowList::is_allowed(None, "C"));
}

// Upstream: pkg/util/shard_test.go::TestShuffleShardExpectedInstancesPerZone
#[test]
fn test_shuffle_shard_expected_instances_per_zone() {
    let cases = [(1, 1, 1), (1, 3, 1), (3, 3, 1), (4, 3, 2), (6, 3, 2)];
    for (shard_size, num_zones, expected) in cases {
        assert_eq!(
            shuffle_shard_expected_instances_per_zone(shard_size, num_zones),
            expected
        );
    }
}

// Upstream: pkg/util/shard_test.go::TestYoloBuf
#[test]
fn test_yolo_buf() {
    assert_eq!(yolo_buf("hello world"), b"hello world");
}

// Upstream: pkg/util/slice_operations_test.go::TestRemoveSliceIndexes
#[test]
fn test_remove_slice_indexes() {
    struct Case {
        name: &'static str,
        input: Vec<i32>,
        indexes: Vec<isize>,
        output: Vec<i32>,
        removed_elements: usize,
        removed_ranges: usize,
    }
    let cases = [
        Case {
            name: "no change",
            input: vec![0, 1, 2, 3, 4],
            indexes: vec![],
            output: vec![0, 1, 2, 3, 4],
            removed_elements: 0,
            removed_ranges: 0,
        },
        Case {
            name: "remove first",
            input: vec![0, 1, 2, 3, 4],
            indexes: vec![0],
            output: vec![1, 2, 3, 4],
            removed_elements: 1,
            removed_ranges: 1,
        },
        Case {
            name: "remove middle",
            input: vec![0, 1, 2, 3, 4],
            indexes: vec![2],
            output: vec![0, 1, 3, 4],
            removed_elements: 1,
            removed_ranges: 1,
        },
        Case {
            name: "remove last",
            input: vec![0, 1, 2, 3, 4],
            indexes: vec![4],
            output: vec![0, 1, 2, 3],
            removed_elements: 1,
            removed_ranges: 1,
        },
        Case {
            name: "remove all",
            input: vec![0, 1, 2, 3, 4],
            indexes: vec![0, 1, 2, 3, 4],
            output: vec![],
            removed_elements: 5,
            removed_ranges: 1,
        },
        Case {
            name: "remove two ranges",
            input: vec![0, 1, 2, 3, 4],
            indexes: vec![0, 1, 3, 4],
            output: vec![2],
            removed_elements: 4,
            removed_ranges: 2,
        },
        Case {
            name: "index overrun",
            input: vec![0, 1, 2, 3, 4],
            indexes: vec![4, 5],
            output: vec![0, 1, 2, 3],
            removed_elements: 1,
            removed_ranges: 1,
        },
        Case {
            name: "duplicate indexes",
            input: vec![0, 1, 2, 3, 4],
            indexes: vec![4, 4, 4, 4],
            output: vec![0, 1, 2, 3],
            removed_elements: 1,
            removed_ranges: 1,
        },
        Case {
            name: "negative indexes",
            input: vec![0, 1, 2, 3, 4],
            indexes: vec![-1, 0, 1],
            output: vec![2, 3, 4],
            removed_elements: 2,
            removed_ranges: 1,
        },
        Case {
            name: "all cases combined",
            input: vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
            indexes: vec![-1, -1, 0, 3, 5, 6, 8, 9, 9, 10, 11],
            output: vec![1, 2, 4, 7],
            removed_elements: 6,
            removed_ranges: 4,
        },
    ];

    for case in &cases {
        let (output, removed_elements, removed_ranges) =
            remove_slice_indexes_with_stats(&case.input, &case.indexes);
        assert_eq!(output, case.output, "case: {}", case.name);
        assert_eq!(
            removed_elements, case.removed_elements,
            "case: {}",
            case.name
        );
        assert_eq!(removed_ranges, case.removed_ranges, "case: {}", case.name);
        assert_eq!(
            remove_slice_indexes(&case.input, &case.indexes),
            case.output,
            "case: {}",
            case.name
        );
    }
}

// Upstream: pkg/util/merger_test.go::TestMergeSlices
#[test]
fn test_merge_slices() {
    let no_inputs: &[&[String]] = &[];
    assert_eq!(merge_slices(no_inputs), None);
    let a = [st("a"), st("b"), st("c")];
    let b = [st("a"), st("b"), st("c")];
    assert_eq!(merge_slices(&[&a]), Some(vec![st("a"), st("b"), st("c")]));
    assert_eq!(
        merge_slices(&[&a, &b]),
        Some(vec![st("a"), st("b"), st("c")])
    );

    let c = [st("a"), st("c"), st("e")];
    let d = [st("b"), st("d"), st("f")];
    assert_eq!(
        merge_slices(&[&c, &d]),
        Some(vec![st("a"), st("b"), st("c"), st("d"), st("e"), st("f")])
    );
    let short = [st("a")];
    assert_eq!(
        merge_slices(&[&short, &d]),
        Some(vec![st("a"), st("b"), st("d"), st("f")])
    );
    let one = [st("b")];
    assert_eq!(
        merge_slices(&[&c, &one]),
        Some(vec![st("a"), st("b"), st("c"), st("e")])
    );
    let dup = [st("b"), st("c")];
    assert_eq!(
        merge_slices(&[&c, &dup]),
        Some(vec![st("a"), st("b"), st("c"), st("e")])
    );
}

// Upstream: pkg/util/labels_test.go::TestLabelMatchersToString
#[test]
fn test_label_matchers_to_string() {
    assert_eq!(label_matchers_to_string(&[]), "{}");
    assert_eq!(
        label_matchers_to_string(&[LabelMatcher::new(MatchType::Equal, "foo", "bar")]),
        "{foo=\"bar\"}"
    );
    assert_eq!(
        label_matchers_to_string(&[
            LabelMatcher::new(MatchType::Equal, "foo", "bar"),
            LabelMatcher::new(MatchType::NotEqual, "who", "boh"),
        ]),
        "{foo=\"bar\",who!=\"boh\"}"
    );
    assert_eq!(
        label_matchers_to_string(&[
            LabelMatcher::new(MatchType::Equal, "__name__", "metric"),
            LabelMatcher::new(MatchType::NotEqual, "who", "boh"),
        ]),
        "{__name__=\"metric\",who!=\"boh\"}"
    );
}

// Upstream: pkg/util/matchers_test.go::TestMultiMatchersStringer
#[test]
fn test_multi_matchers_stringer() {
    let dev = vec![
        LabelMatcher::new(MatchType::Equal, "env", "dev"),
        LabelMatcher::new(MatchType::Equal, "class", "public"),
    ];
    assert_eq!(
        MultiMatchersStringer(vec![dev.clone()]).to_string(),
        "{env=\"dev\",class=\"public\"}"
    );
    let prd = vec![
        LabelMatcher::new(MatchType::Equal, "env", "prd"),
        LabelMatcher::new(MatchType::Equal, "user", "admin"),
    ];
    assert_eq!(
        MultiMatchersStringer(vec![dev, prd]).to_string(),
        "{env=\"dev\",class=\"public\"},{env=\"prd\",user=\"admin\"}"
    );
}

// Upstream: pkg/util/matchers_test.go::TestMatchersStringer
#[test]
fn test_matchers_stringer() {
    let one = vec![LabelMatcher::new(MatchType::Equal, "name", "value")];
    assert_eq!(MatchersStringer(one).to_string(), "name=\"value\"");

    let two = vec![
        LabelMatcher::new(MatchType::Equal, "name1", "value1"),
        LabelMatcher::new(MatchType::Equal, "name2", "value2"),
    ];
    assert_eq!(
        MatchersStringer(two).to_string(),
        "name1=\"value1\",name2=\"value2\""
    );
}

// Upstream: pkg/util/test/unindent_test.go::TestUnindent
#[test]
fn test_unindent() {
    let tabs = unindent(
        "
				overrides:
					\"1234\":
						ha_cluster_label: \"cluster\"
						ha_replica_label: \"replica\"
			",
    );
    assert_eq!(
        tabs,
        "
overrides:
	\"1234\":
		ha_cluster_label: \"cluster\"
		ha_replica_label: \"replica\"
"
    );

    let spaces = unindent(
        "
              overrides:
                \"1234\":
                  ha_cluster_label: \"cluster\"
                  ha_replica_label: \"replica\"
            ",
    );
    assert_eq!(
        spaces,
        "
overrides:
  \"1234\":
    ha_cluster_label: \"cluster\"
    ha_replica_label: \"replica\"
"
    );

    let mixed = unindent(
        "
				overrides:
				  \"1234\":
				    ha_cluster_label: \"cluster\"
				    ha_replica_label: \"replica\"
			",
    );
    assert_eq!(
        mixed,
        "
overrides:
  \"1234\":
    ha_cluster_label: \"cluster\"
    ha_replica_label: \"replica\"
"
    );
}

// Upstream: pkg/util/time_test.go::TestTimeFromMillis
#[test]
fn test_time_from_millis() {
    assert_eq!(
        time_from_millis(1000),
        DateTime::<Utc>::from_timestamp(1, 0).unwrap()
    );
    assert_eq!(
        time_from_millis(1500),
        DateTime::<Utc>::from_timestamp(1, 500_000_000).unwrap()
    );
}

// Upstream: pkg/util/time_test.go::TestTimeRoundTripUsingPrometheusMinAndMaxTimestamps
#[test]
fn test_time_round_trip_using_prometheus_min_and_max_timestamps() {
    let ref_time = SystemTime::from(DateTime::from_timestamp(1_136_239_445, 0).unwrap());
    let expected = [
        (ref_time, "2006-01-02T22:04:05Z", 1_136_239_445_000),
        (
            prometheus_min_time(),
            "-292273086-05-16T16:47:06Z",
            -9_223_309_901_257_974_000,
        ),
        (
            prometheus_max_time(),
            "292277025-08-18T07:12:54Z",
            9_223_309_901_257_974_999,
        ),
    ];
    for (input, expected_rfc3339, expected_ms) in expected {
        let ms = time_to_millis(input);
        assert_eq!(ms, expected_ms);
        assert_eq!(format_rfc3339(ms), expected_rfc3339);
        let round_tripped = time_from_millis(ms);
        if let Ok(expected) = DateTime::parse_from_rfc3339(expected_rfc3339) {
            assert_eq!(
                round_tripped.to_rfc3339_opts(SecondsFormat::Secs, true),
                expected
                    .with_timezone(&Utc)
                    .to_rfc3339_opts(SecondsFormat::Secs, true)
            );
        }
    }

    let ref_time = DateTime::<Utc>::from_timestamp(1_136_239_445, 0).unwrap();
    let round_tripped = time_from_millis(time_to_millis(SystemTime::from(ref_time)));
    assert_eq!(
        round_tripped.to_rfc3339_opts(SecondsFormat::Secs, true),
        ref_time.to_rfc3339_opts(SecondsFormat::Secs, true)
    );
}

// Upstream: pkg/util/time_test.go::TestDurationWithJitter
#[test]
fn test_duration_with_jitter() {
    for _ in 0..1000 {
        let actual = duration_with_jitter(Duration::from_secs(60), 0.5);
        assert!(actual >= Duration::from_secs(30), "{actual:?}");
        assert!(actual <= Duration::from_secs(90), "{actual:?}");
    }
}

// Upstream: pkg/util/time_test.go::TestDurationWithPositiveJitter
#[test]
fn test_duration_with_positive_jitter() {
    for _ in 0..1000 {
        let actual = duration_with_positive_jitter(Duration::from_secs(60), 0.5);
        assert!(actual >= Duration::from_secs(60), "{actual:?}");
        assert!(actual <= Duration::from_secs(90), "{actual:?}");
    }
}

// Upstream: pkg/util/time_test.go::TestDurationWithNegativeJitter
#[test]
fn test_duration_with_negative_jitter() {
    for _ in 0..1000 {
        let actual = duration_with_negative_jitter(Duration::from_secs(60), 0.5);
        assert!(actual >= Duration::from_secs(30), "{actual:?}");
        assert!(actual <= Duration::from_secs(60), "{actual:?}");
    }
}

// Upstream: pkg/util/time_test.go::TestDurationWithJitterFamily_ZeroVariance
#[test]
fn test_duration_with_jitter_family_zero_variance() {
    let cases = [
        (Duration::ZERO, 0.5),
        (Duration::from_nanos(7), 0.1),
        (Duration::from_nanos(7), -0.1),
        (Duration::from_secs(10 * 60), -0.1),
        (Duration::from_secs(1), 0.0),
    ];
    for (input, variance) in cases {
        assert_eq!(duration_with_jitter(input, variance), input);
        assert_eq!(duration_with_negative_jitter(input, variance), input);
        assert_eq!(duration_with_positive_jitter(input, variance), input);
    }
}

// Upstream: pkg/util/time_test.go::TestParseTime
#[test]
fn test_parse_time() {
    let failures = ["", "abc", "30s"];
    for input in failures {
        assert!(parse_time(input).is_err(), "input: {input:?}");
    }

    let cases = [
        ("123", 123_000),
        ("123.123", 123_123),
        ("2015-06-03T13:21:58.555Z", 1_433_337_718_555),
        ("2015-06-03T14:21:58.555+01:00", 1_433_337_718_555),
        ("2015-06-03T13:21:58.56789Z", 1_433_337_718_567),
        ("1543578564.705", 1_543_578_564_705),
    ];
    for (input, expected_ms) in cases {
        assert_eq!(parse_time(input).unwrap(), expected_ms, "input: {input:?}");
    }
}

// Upstream: pkg/util/time_test.go::TestUnixSecondsJSON
#[test]
fn test_unix_seconds_json() {
    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Obj {
        #[serde(default, skip_serializing_if = "is_zero")]
        val: UnixSeconds,
    }
    fn is_zero(v: &UnixSeconds) -> bool {
        v.0 == 0
    }

    let now = SystemTime::now();
    let cases = [
        (
            Obj {
                val: UnixSeconds(0),
            },
            "{}".to_string(),
        ),
        (
            Obj {
                val: UnixSeconds::from_time(now),
            },
            format!("{{\"val\":{}}}", UnixSeconds::from_time(now).0),
        ),
    ];
    for (obj, expected_json) in cases {
        let serialized = serde_json::to_string(&obj).unwrap();
        assert_eq!(serialized, expected_json);
        assert_eq!(serde_json::from_str::<Obj>(&expected_json).unwrap(), obj);
    }
}
