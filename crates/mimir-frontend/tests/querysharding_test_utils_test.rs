#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/querysharding_test_utils_test.go.

use mimir_frontend::querymiddleware::querysharding::{
    format_shard_id_label_value, parse_shard_id_label_value, ShardSelector,
};

fn gen_labels(label_set: &[&str], buckets: usize) -> Vec<Vec<(String, String)>> {
    if label_set.is_empty() {
        return Vec::new();
    }
    let rest = gen_labels(&label_set[1..], buckets);
    let mut result = Vec::new();
    for bucket in 0..buckets {
        let current = (label_set[0].to_string(), bucket.to_string());
        if rest.is_empty() {
            result.push(vec![current]);
            continue;
        }
        for others in &rest {
            let mut set = others.clone();
            set.push(current.clone());
            result.push(set);
        }
    }
    result
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test_utils_test.go::TestGenLabelsCorrectness
#[test]
fn test_gen_labels_correctness() {
    let mut labels = gen_labels(&["a", "b"], 2);
    for set in &mut labels {
        set.sort();
    }
    assert_eq!(
        labels,
        vec![
            vec![
                ("a".to_string(), "0".to_string()),
                ("b".to_string(), "0".to_string())
            ],
            vec![
                ("a".to_string(), "0".to_string()),
                ("b".to_string(), "1".to_string())
            ],
            vec![
                ("a".to_string(), "1".to_string()),
                ("b".to_string(), "0".to_string())
            ],
            vec![
                ("a".to_string(), "1".to_string()),
                ("b".to_string(), "1".to_string())
            ],
        ]
    );
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test_utils_test.go::TestGenLabelsSize
#[test]
fn test_gen_labels_size() {
    for (set, buckets) in [(vec!["a", "b"], 5), (vec!["a", "b", "c"], 10)] {
        assert_eq!(
            gen_labels(&set, buckets).len(),
            buckets.pow(set.len() as u32)
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/querysharding_test_utils_test.go::TestNewMockShardedQueryable
#[test]
fn test_new_mock_sharded_queryable() {
    let shard = ShardSelector {
        shard_index: 1,
        shard_count: 8,
    };
    assert_eq!(shard.label_value(), "2_of_8");
    assert_eq!(
        parse_shard_id_label_value(&shard.label_value()).expect("shard"),
        (1, 8)
    );
    assert_eq!(format_shard_id_label_value(0, 2), "1_of_2");
}
