#![allow(clippy::unwrap_used)]
use mimir_streamingpromql::caching::{
    hash_cache_key, static_prefix_generator, tenant_prefix_generator,
    versioning_and_item_type_prefix_generator, CacheKeyGenerator, PrefixGenerator,
    TenantPrefixGenerator,
};

#[test]
// Upstream: pkg/streamingpromql/caching/prefix_test.go::TestCacheKeyGenerator_NoNonHashablePrefix
fn test_cache_key_generator_no_non_hashable_prefix() {
    let generator = CacheKeyGenerator::new(None, Some(tenant_prefix_generator()), false);
    let (key, hashed) = generator
        .compute_cache_key(Some("tenant-1"), b"my-key")
        .unwrap();
    assert_eq!(b"tenant-1:my-key".to_vec(), key);
    assert_eq!(hash_cache_key(&key, false), hashed);
}

#[test]
// Upstream: pkg/streamingpromql/caching/prefix_test.go::TestCacheKeyGenerator_WithNonHashablePrefix
fn test_cache_key_generator_with_non_hashable_prefix() {
    let generator = CacheKeyGenerator::new(
        Some(versioning_and_item_type_prefix_generator("MQEQR", 1)),
        Some(tenant_prefix_generator()),
        false,
    );
    let (key, hashed) = generator
        .compute_cache_key(Some("tenant-1"), b"my-key")
        .unwrap();
    assert_eq!(b"MQEQR@v1:tenant-1:my-key".to_vec(), key);
    assert_eq!(
        format!("MQEQR@v1:{}", hash_cache_key(b"tenant-1:my-key", false)),
        hashed
    );
}

#[test]
// Upstream: pkg/streamingpromql/caching/prefix_test.go::TestCacheKeyGenerator_CryptographicHash
fn test_cache_key_generator_cryptographic_hash() {
    let non_cryptographic = CacheKeyGenerator::new(
        Some(versioning_and_item_type_prefix_generator("MQEQR", 1)),
        Some(tenant_prefix_generator()),
        false,
    );
    let cryptographic = CacheKeyGenerator::new(
        Some(versioning_and_item_type_prefix_generator("MQEQR", 1)),
        Some(tenant_prefix_generator()),
        true,
    );
    let (plain_non_cryptographic, hash_non_cryptographic) = non_cryptographic
        .compute_cache_key(Some("tenant-1"), b"my-key")
        .unwrap();
    let (plain_cryptographic, hash_cryptographic) = cryptographic
        .compute_cache_key(Some("tenant-1"), b"my-key")
        .unwrap();
    assert_eq!(
        b"MQEQR@v1:tenant-1:my-key".to_vec(),
        plain_non_cryptographic
    );
    assert_eq!(plain_non_cryptographic, plain_cryptographic);
    assert_eq!(
        format!("MQEQR@v1:{}", hash_cache_key(b"tenant-1:my-key", true)),
        hash_cryptographic
    );
    assert_ne!(hash_cryptographic, hash_non_cryptographic);

    let static_prefix = static_prefix_generator("static:");
    assert_eq!("static:", static_prefix.generate(None).unwrap());
}

#[test]
// Upstream: pkg/streamingpromql/caching/prefix_test.go::TestTenantPrefixGenerator
fn test_tenant_prefix_generator() {
    let generator = TenantPrefixGenerator;
    assert_eq!("tenant-1:", generator.generate(Some("tenant-1")).unwrap());
    assert_eq!(
        "tenant-1|tenant-2:",
        generator.generate(Some("tenant-1|tenant-2")).unwrap()
    );
    assert!(generator.generate(None).is_err());
}

// Go caching.HashCacheKey with the cryptographic hash is base64.RawURLEncoding(blake2b.Sum256(key)),
// so keys must match golang.org/x/crypto/blake2b for every input length, including partial and
// exact final blocks.
#[test]
fn test_hash_cache_key_cryptographic_hash_is_blake2b_256() {
    for (len, expected) in [
        (0, "DldRwCblQ7Loqy6wYJnaodHl30d3j3eH-qtFzfEv46g"),
        (3, "n6zWQBMMgefzGKjVxmC8Gw9dA4Yf-9TME1jg6QRZPCg"),
        (127, "ya44WZZLNfBMVLNtM88pnXKQ7mIQBdKOUVmKlDVgqqo"),
        (128, "8FAdBll4gFkrxJI07vEA7B_zSQWNDp2bdTUE4kr4bdY"),
        (129, "o0pOHgPFQd-_MJnEtsFDwCLO1lwovX6KEOCgmEYa7PA"),
        (256, "2T67nIAvVjCrIlFv2CtsIbyL1VHVMTSbcV8EbtEe2HE"),
        (300, "P3EtiHCnmjTtSu17ToISPOoZWvlW5-vvEdip0vZEc04"),
    ] {
        let data: Vec<u8> = (0..len).map(|i: usize| ((i * 7 + 3) % 256) as u8).collect();
        assert_eq!(hash_cache_key(&data, true), expected, "input length {len}");
    }
}
