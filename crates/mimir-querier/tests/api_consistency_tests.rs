#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/api/consistency.go.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use mimir_querier::api::*;
use mimir_storage::ingest::PartitionOffsets;

fn v1(entries: &[(i32, i64)]) -> BTreeMap<i32, i64> {
    entries.iter().copied().collect()
}

fn v2(entries: &[(i64, i32, Vec<i64>)]) -> BTreeMap<i64, BTreeMap<i32, PartitionOffsets>> {
    let mut out: BTreeMap<i64, BTreeMap<i32, PartitionOffsets>> = BTreeMap::new();
    for (compartment, partition, offsets) in entries {
        out.entry(*compartment).or_default().insert(
            *partition,
            PartitionOffsets::new_multi_cluster(offsets.clone()),
        );
    }
    out
}

fn assert_lookup(
    encoded: &EncodedOffsets,
    compartment: i64,
    partition: i32,
    expected: Option<Vec<i64>>,
) {
    let (actual, found) = encoded.lookup(compartment, partition);
    assert_eq!(
        found,
        expected.is_some(),
        "lookup({compartment}, {partition}) in {encoded:?}"
    );
    if let Some(expected) = expected {
        assert_eq!(actual.0, expected);
    }
}

// Upstream: pkg/querier/api/consistency_test.go::TestConsistencyExtractor
#[test]
fn test_consistency_extractor() {
    let encoded = encode_offsets_v1(&v1(&[(0, 1), (1, 2)]));
    let mut headers = HashMap::new();
    headers.insert(
        READ_CONSISTENCY_HEADER.to_string(),
        READ_CONSISTENCY_STRONG.to_string(),
    );
    headers.insert(
        READ_CONSISTENCY_OFFSETS_HEADER.to_string(),
        encoded.0.clone(),
    );
    headers.insert(
        READ_CONSISTENCY_MAX_DELAY_HEADER.to_string(),
        "1m".to_string(),
    );
    let mut ctx = ReadConsistencyContext::default();
    consistency_extract(&mut ctx, &headers);
    assert_eq!(
        read_consistency_level_from_context(&ctx),
        (READ_CONSISTENCY_STRONG.to_string(), true)
    );
    assert_eq!(
        read_consistency_encoded_offsets_from_context(&ctx),
        (encoded, true)
    );
    assert_eq!(
        read_consistency_max_delay_from_context(&ctx),
        (Duration::from_secs(60), true)
    );
}

// Upstream: pkg/querier/api/consistency_test.go::TestConsistencyInjector
#[test]
fn test_consistency_injector() {
    let mut ctx = context_with_read_consistency_level(READ_CONSISTENCY_STRONG);
    ctx.max_delay = Some(Duration::from_secs(60));
    ctx.offsets = Some(encode_offsets_v1(&v1(&[(0, 1), (1, 2)])));
    let mut headers = HashMap::new();
    consistency_inject(&ctx, &mut headers);
    assert_eq!(
        headers.get(READ_CONSISTENCY_HEADER).map(String::as_str),
        Some(READ_CONSISTENCY_STRONG)
    );
    assert_eq!(
        headers
            .get(READ_CONSISTENCY_MAX_DELAY_HEADER)
            .map(String::as_str),
        Some("1m0s")
    );
    assert!(!headers.contains_key(READ_CONSISTENCY_OFFSETS_HEADER));
}

// Upstream: pkg/querier/api/consistency_test.go::TestReadConsistencyClientUnaryInterceptor_And_ReadConsistencyServerUnaryInterceptor
#[test]
fn test_read_consistency_client_unary_interceptor_and_server_unary_interceptor() {
    let encoded = encode_offsets_v1(&v1(&[(0, 1), (1, 2)]));
    let mut client = context_with_read_consistency_level(READ_CONSISTENCY_STRONG);
    client.offsets = Some(encoded.clone());
    client.max_delay = Some(Duration::from_secs(60));
    let metadata = client_metadata(&client);
    let mut server = ReadConsistencyContext::default();
    server_metadata(&mut server, &metadata);
    assert_eq!(
        read_consistency_level_from_context(&server),
        (READ_CONSISTENCY_STRONG.to_string(), true)
    );
    assert_eq!(
        read_consistency_encoded_offsets_from_context(&server),
        (encoded, true)
    );
    assert_eq!(
        read_consistency_max_delay_from_context(&server),
        (Duration::from_secs(60), true)
    );
}

// Upstream: pkg/querier/api/consistency_test.go::TestReadConsistencyClientStreamInterceptor_And_ReadConsistencyServerStreamInterceptor
#[test]
fn test_read_consistency_client_stream_interceptor_and_server_stream_interceptor() {
    let encoded = encode_offsets_v1(&v1(&[(0, 1), (1, 2)]));
    let mut client = context_with_read_consistency_level(READ_CONSISTENCY_STRONG);
    client.offsets = Some(encoded.clone());
    client.max_delay = Some(Duration::from_secs(60));
    let metadata = client_metadata(&client);
    let mut server = ReadConsistencyContext::default();
    server_metadata(&mut server, &metadata);
    assert_eq!(
        read_consistency_level_from_context(&server),
        (READ_CONSISTENCY_STRONG.to_string(), true)
    );
    assert_eq!(
        read_consistency_encoded_offsets_from_context(&server),
        (encoded, true)
    );
    assert_eq!(
        read_consistency_max_delay_from_context(&server),
        (Duration::from_secs(60), true)
    );
}

// Upstream: pkg/querier/api/consistency_test.go::TestEncodeOffsetsV1
#[test]
fn test_encode_offsets_v1() {
    assert_eq!(
        encode_offsets_v1(&BTreeMap::new()),
        EncodedOffsets::default()
    );
    assert_eq!(encode_offsets_v1(&v1(&[(0, 1000)])).0, "v1=0:1000");
    assert_eq!(
        encode_offsets_v1(&v1(&[(123456, 654321)])).0,
        "v1=123456:654321"
    );
    let encoded = encode_offsets_v1(&v1(&[(1, 1), (2, 2), (10, 9), (123, 456)]));
    let mut parts: Vec<&str> = encoded.0[3..].split(',').collect();
    parts.sort_unstable();
    let mut expected = vec!["1:1", "2:2", "10:9", "123:456"];
    expected.sort_unstable();
    assert_eq!(parts, expected);
    assert_eq!(
        encode_offsets_v1(&v1(&[(123, 321), (456, -1)])).0,
        "v1=123:321,456:-1"
    );
}

// Upstream: pkg/querier/api/consistency_test.go::TestEncodedOffsets_LookupV1_SpecialCases
#[test]
fn test_encoded_offsets_lookup_v1_special_cases() {
    let cases: Vec<(EncodedOffsets, &[(i32, i64)], &[i32])> = vec![
        (EncodedOffsets::default(), &[], &[0]),
        (EncodedOffsets("0:1".into()), &[], &[0]),
        (EncodedOffsets("v1=x".into()), &[], &[0]),
        (EncodedOffsets("v1=1:x".into()), &[], &[0]),
        (encode_offsets_v1(&v1(&[(0, 123)])), &[(0, 123)], &[1]),
        (encode_offsets_v1(&v1(&[(0, -123)])), &[(0, -123)], &[1]),
        (
            encode_offsets_v1(&v1(&[(0, -123), (1, 456), (2, i64::MAX)])),
            &[(0, -123), (1, 456), (2, i64::MAX)],
            &[3],
        ),
        (
            EncodedOffsets("v1=10:100,1:10".into()),
            &[(1, 10), (10, 100)],
            &[0, 100],
        ),
    ];
    for (encoded, expected, missing) in cases {
        for (partition, offset) in expected {
            assert_lookup(&encoded, 0, *partition, Some(vec![*offset]));
        }
        for partition in missing {
            assert_lookup(&encoded, 0, *partition, None);
        }
    }
}

// Upstream: pkg/querier/api/consistency_test.go::TestEncodedOffsets_LookupV1_First1000Partitions
#[test]
fn test_encoded_offsets_lookup_v1_first_1000_partitions() {
    let entries: Vec<(i32, i64)> = (0..1000).map(|i| (i, i64::MAX - i as i64)).collect();
    let encoded = encode_offsets_v1(&v1(&entries));
    for (partition, offset) in entries {
        assert_lookup(&encoded, 0, partition, Some(vec![offset]));
    }
}

// Upstream: pkg/querier/api/consistency_test.go::TestEncodedOffsets_LookupV1_Fuzzy
#[test]
fn test_encoded_offsets_lookup_v1_fuzzy() {
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    for _ in 0..100 {
        let mut map = BTreeMap::new();
        for _ in 0..1000 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let partition = ((seed >> 33) & 0x7fff_ffff) as i32;
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let offset = ((seed >> 1) & i64::MAX as u64) as i64;
            map.insert(partition, offset);
        }
        let encoded = encode_offsets_v1(&map);
        for (partition, offset) in map {
            assert_lookup(&encoded, 0, partition, Some(vec![offset]));
        }
    }
}

// Upstream: pkg/querier/api/consistency_test.go::TestEncodeOffsetsV2
#[test]
fn test_encode_offsets_v2() {
    assert_eq!(
        encode_offsets_v2(&BTreeMap::new()),
        EncodedOffsets::default()
    );
    assert_eq!(
        encode_offsets_v2(&v2(&[(0, 0, vec![1000])])).0,
        "v2=0/0:1000"
    );
    assert_eq!(
        encode_offsets_v2(&v2(&[(3, 7, vec![100, 200, -1])])).0,
        "v2=3/7:100;200;-1"
    );
    let encoded = encode_offsets_v2(&v2(&[
        (0, 1, vec![10, 11]),
        (0, 2, vec![20, 21]),
        (1, 1, vec![30, 31]),
    ]));
    assert!(encoded.0.starts_with("v2="));
    let mut parts: Vec<&str> = encoded.0[3..].split(',').collect();
    parts.sort_unstable();
    assert_eq!(parts, vec!["0/1:10;11", "0/2:20;21", "1/1:30;31"]);
}

// Upstream: pkg/querier/api/consistency_test.go::TestEncodedOffsets_LookupV2_SpecialCases
#[test]
fn test_encoded_offsets_lookup_v2_special_cases() {
    let reverse_entries = vec![(1, 1, vec![10, 11]), (1, 10, vec![100, 101])];
    let adjacent_entries = vec![
        (1, 2, vec![5, 6]),
        (11, 2, vec![7, 8]),
        (1, 22, vec![9, 10]),
    ];
    let cases: Vec<(EncodedOffsets, Vec<(i64, i32, Vec<i64>)>, Vec<(i64, i32)>)> = vec![
        (EncodedOffsets::default(), vec![], vec![(0, 0)]),
        (EncodedOffsets("0/0:1".into()), vec![], vec![(0, 0)]),
        (EncodedOffsets("v2=x".into()), vec![], vec![(0, 0)]),
        (EncodedOffsets("v2=0/0:x".into()), vec![], vec![(0, 0)]),
        (
            encode_offsets_v2(&v2(&[(0, 0, vec![123])])),
            vec![(0, 0, vec![123])],
            vec![(0, 1), (1, 0)],
        ),
        (
            encode_offsets_v2(&v2(&[(2, 5, vec![-123, -1])])),
            vec![(2, 5, vec![-123, -1])],
            vec![(5, 2)],
        ),
        (
            EncodedOffsets("v2=1/10:100;101,1/1:10;11".into()),
            reverse_entries,
            vec![(1, 0), (1, 100)],
        ),
        (
            EncodedOffsets("v2=1/2:5;6,11/2:7;8,1/22:9;10".into()),
            adjacent_entries,
            vec![(1, 1)],
        ),
    ];
    for (encoded, expected, missing) in cases {
        for (compartment, partition, offsets) in expected {
            assert_lookup(&encoded, compartment, partition, Some(offsets.clone()));
        }
        for (compartment, partition) in missing {
            assert_lookup(&encoded, compartment, partition, None);
        }
    }
}

// Upstream: pkg/querier/api/consistency_test.go::TestEncodedOffsets_LookupV2_First1000Partitions
#[test]
fn test_encoded_offsets_lookup_v2_first_1000_partitions() {
    let mut entries = Vec::new();
    for compartment in 0..4 {
        for partition in 0..250 {
            let offsets = (0..3)
                .map(|cluster| i64::MAX - compartment - partition - cluster)
                .collect();
            entries.push((compartment as i64, partition as i32, offsets));
        }
    }
    let encoded = encode_offsets_v2(&v2(&entries));
    for (compartment, partition, offsets) in entries {
        assert_lookup(&encoded, compartment, partition, Some(offsets));
    }
}

// Upstream: pkg/querier/api/consistency_test.go::TestEncodedOffsets_LookupV2_Fuzzy
#[test]
fn test_encoded_offsets_lookup_v2_fuzzy() {
    let mut seed = 0xd1b5_4a32_d192_ed03_u64;
    for _ in 0..100 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let clusters = 1 + ((seed >> 33) % 4) as usize;
        let mut entries = Vec::new();
        for compartment in 0..8 {
            for _ in 0..128 {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                let partition = ((seed >> 33) & 0x7fff_ffff) as i32;
                let offsets = (0..clusters)
                    .map(|_| {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        ((seed >> 1) & i64::MAX as u64) as i64
                    })
                    .collect();
                entries.push((compartment, partition, offsets));
            }
        }
        let encoded = encode_offsets_v2(&v2(&entries));
        for (compartment, partition, offsets) in entries {
            assert_lookup(&encoded, compartment, partition, Some(offsets));
        }
    }
}

// Upstream: pkg/querier/api/consistency_test.go::TestEncodedOffsets_Lookup
#[test]
fn test_encoded_offsets_lookup() {
    let v1_encoded = encode_offsets_v1(&v1(&[(0, 123), (1, -1)]));
    assert_lookup(&v1_encoded, 0, 0, Some(vec![123]));
    assert_lookup(&v1_encoded, 0, 1, Some(vec![-1]));
    assert_lookup(&v1_encoded, 0, 2, None);
    assert_lookup(&v1_encoded, 1, 0, None);
    assert_lookup(&EncodedOffsets("v3=0/0:1".into()), 0, 0, None);
    assert_lookup(&EncodedOffsets("v1=0:x".into()), 0, 0, None);
    let v2_encoded = encode_offsets_v2(&v2(&[(0, 0, vec![123])]));
    assert_lookup(&v2_encoded, 0, 0, Some(vec![123]));
    assert_lookup(&v2_encoded, 0, 1, None);
    assert_lookup(&v2_encoded, 1, 0, None);
    let multi = encode_offsets_v2(&v2(&[(2, 5, vec![100, -1, i64::MAX])]));
    assert_lookup(&multi, 2, 5, Some(vec![100, -1, i64::MAX]));
    assert_lookup(&multi, 5, 2, None);
    let adjacent = EncodedOffsets("v2=1/2:5;6,11/2:7;8,1/22:9;10".into());
    assert_lookup(&adjacent, 1, 2, Some(vec![5, 6]));
    assert_lookup(&adjacent, 11, 2, Some(vec![7, 8]));
    assert_lookup(&adjacent, 1, 22, Some(vec![9, 10]));
    assert_lookup(&adjacent, 1, 1, None);
}
