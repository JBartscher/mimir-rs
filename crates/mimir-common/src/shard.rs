//! Shuffle-shard helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/util/shard.go

pub fn yolo_buf(s: &str) -> &[u8] {
    s.as_bytes()
}

pub fn shuffle_shard_expected_instances_per_zone(shard_size: usize, num_zones: usize) -> usize {
    if num_zones == 0 {
        return 0;
    }
    (shard_size as f64 / num_zones as f64).ceil() as usize
}

pub fn shuffle_shard_seed(identifier: &str, zone: &str) -> i64 {
    use md5::{Digest, Md5};
    let mut hasher = Md5::new();
    hasher.update(yolo_buf(identifier));
    if !zone.is_empty() {
        hasher.update([0u8]);
        hasher.update(yolo_buf(zone));
    }
    let checksum = hasher.finalize();
    let mut first8 = [0u8; 8];
    first8.copy_from_slice(&checksum[..8]);
    i64::from_be_bytes(first8)
}
