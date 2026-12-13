//! Cache key generation and in-memory cache helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/caching.

use std::collections::BTreeMap;
use std::time::Duration;

pub const DEFAULT_TENANT_SEPARATOR: char = '|';

/// Go `caching.Backend`.
pub trait Backend: Send + Sync {
    fn get_multi(&self, keys: &[String]) -> BTreeMap<String, Vec<u8>>;
    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration);
    fn set_multi_async(&self, entries: BTreeMap<String, Vec<u8>>, ttl: Duration);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InMemoryCacheEntry {
    pub value: Vec<u8>,
    pub ttl: Duration,
}

#[derive(Clone, Debug, Default)]
struct InMemoryCacheState {
    entries: BTreeMap<String, InMemoryCacheEntry>,
    get_count: usize,
    hit_count: usize,
    set_count: usize,
    keys_count: usize,
}

/// Go `caching.InMemoryCache`.
#[derive(Debug, Default)]
pub struct InMemoryCache {
    state: parking_lot::Mutex<InMemoryCacheState>,
}

impl InMemoryCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn reset(&self) {
        *self.state.lock() = InMemoryCacheState::default();
    }

    pub fn entries(&self) -> BTreeMap<String, InMemoryCacheEntry> {
        self.state.lock().entries.clone()
    }

    pub fn get_count(&self) -> usize {
        self.state.lock().get_count
    }

    pub fn hit_count(&self) -> usize {
        self.state.lock().hit_count
    }

    pub fn set_count(&self) -> usize {
        self.state.lock().set_count
    }

    pub fn keys_count(&self) -> usize {
        self.state.lock().keys_count
    }
}

impl Backend for InMemoryCache {
    fn get_multi(&self, keys: &[String]) -> BTreeMap<String, Vec<u8>> {
        let mut state = self.state.lock();
        state.get_count += 1;
        state.keys_count += keys.len();
        let mut results = BTreeMap::new();
        for key in keys {
            if let Some(entry) = state.entries.get(key) {
                if !entry.value.is_empty() {
                    results.insert(key.clone(), entry.value.clone());
                }
            }
        }
        state.hit_count += results.len();
        results
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        let mut state = self.state.lock();
        state.set_count += 1;
        state.entries.insert(key, InMemoryCacheEntry { value, ttl });
    }

    fn set_multi_async(&self, entries: BTreeMap<String, Vec<u8>>, ttl: Duration) {
        for (key, value) in entries {
            self.set_async(key, value, ttl);
        }
    }
}

pub trait PrefixGenerator {
    fn generate(&self, tenant: Option<&str>) -> Result<String, String>;
}

impl<F> PrefixGenerator for F
where
    F: Fn(Option<&str>) -> Result<String, String>,
{
    fn generate(&self, tenant: Option<&str>) -> Result<String, String> {
        self(tenant)
    }
}

#[derive(Clone, Default)]
pub struct CacheKeyGenerator {
    non_hashable: Option<std::sync::Arc<dyn PrefixGenerator + Send + Sync>>,
    prefix: Option<std::sync::Arc<dyn PrefixGenerator + Send + Sync>>,
    use_cryptographic_hash: bool,
}

impl std::fmt::Debug for CacheKeyGenerator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheKeyGenerator")
            .field("use_cryptographic_hash", &self.use_cryptographic_hash)
            .finish()
    }
}

impl CacheKeyGenerator {
    pub fn new(
        non_hashable: Option<std::sync::Arc<dyn PrefixGenerator + Send + Sync>>,
        prefix: Option<std::sync::Arc<dyn PrefixGenerator + Send + Sync>>,
        use_cryptographic_hash: bool,
    ) -> Self {
        Self {
            non_hashable,
            prefix,
            use_cryptographic_hash,
        }
    }

    pub fn compute_cache_key(
        &self,
        tenant: Option<&str>,
        key: &[u8],
    ) -> Result<(Vec<u8>, String), String> {
        let mut plain = key.to_vec();
        if let Some(prefix) = &self.prefix {
            let mut value = prefix.generate(tenant)?.into_bytes();
            value.extend_from_slice(&plain);
            plain = value;
        }

        let mut hashed = hash_cache_key(&plain, self.use_cryptographic_hash);
        if let Some(non_hashable) = &self.non_hashable {
            let prefix = non_hashable.generate(tenant)?;
            let mut value = prefix.clone().into_bytes();
            value.extend_from_slice(&plain);
            plain = value;
            hashed = format!("{prefix}{hashed}");
        }

        Ok((plain, hashed))
    }
}

pub struct TenantPrefixGenerator;

impl PrefixGenerator for TenantPrefixGenerator {
    fn generate(&self, tenant: Option<&str>) -> Result<String, String> {
        let tenant = tenant.ok_or_else(|| "no tenant ID in context".to_string())?;
        let tenant_ids = tenant
            .split(DEFAULT_TENANT_SEPARATOR)
            .map(str::to_string)
            .collect::<Vec<_>>();
        Ok(format!(
            "{}:",
            mimir_common::tenant::join_tenant_ids(&tenant_ids)
        ))
    }
}

pub fn tenant_prefix_generator() -> std::sync::Arc<dyn PrefixGenerator + Send + Sync> {
    std::sync::Arc::new(TenantPrefixGenerator)
}

pub fn static_prefix_generator(
    prefix: impl Into<String>,
) -> std::sync::Arc<dyn PrefixGenerator + Send + Sync> {
    let prefix = prefix.into();
    std::sync::Arc::new(move |_: Option<&str>| Ok(prefix.clone()))
}

pub fn versioning_and_item_type_prefix_generator(
    item_type: &str,
    version: u64,
) -> std::sync::Arc<dyn PrefixGenerator + Send + Sync> {
    static_prefix_generator(format!("{item_type}@v{version}:"))
}

pub fn hash_cache_key(key: &[u8], use_cryptographic_hash: bool) -> String {
    if use_cryptographic_hash {
        base64_raw_url_encode(&blake2b_256(key))
    } else {
        fnv64a_hex(key)
    }
}

fn fnv64a_hex(key: &[u8]) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in key {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hex_encode(&hash.to_be_bytes())
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn base64_raw_url_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((bytes.len() * 4).div_ceil(3));
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        out.push(ALPHABET[(b0 >> 2) as usize] as char);
        out.push(ALPHABET[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[(b2 & 0x3f) as usize] as char);
        }
    }
    out
}

fn blake2b_256(input: &[u8]) -> [u8; 32] {
    const IV: [u64; 8] = [
        0x6a09e667f3bcc908,
        0xbb67ae8584caa73b,
        0x3c6ef372fe94f82b,
        0xa54ff53a5f1d36f1,
        0x510e527fade682d1,
        0x9b05688c2b3e6c1f,
        0x1f83d9abfb41bd6b,
        0x5be0cd19137e2179,
    ];
    const SIGMA: [[usize; 16]; 12] = [
        [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
        [14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3],
        [11, 8, 12, 0, 5, 2, 15, 13, 10, 14, 3, 6, 7, 1, 9, 4],
        [7, 9, 3, 1, 13, 12, 11, 14, 2, 6, 5, 10, 4, 0, 15, 8],
        [9, 0, 5, 7, 2, 4, 10, 15, 14, 1, 11, 12, 6, 8, 3, 13],
        [2, 12, 6, 10, 0, 11, 8, 3, 4, 13, 7, 5, 15, 14, 1, 9],
        [12, 5, 1, 15, 14, 13, 4, 10, 0, 7, 6, 3, 9, 2, 8, 11],
        [13, 11, 7, 14, 12, 1, 3, 9, 5, 0, 15, 4, 8, 6, 2, 10],
        [6, 15, 14, 9, 11, 3, 0, 8, 12, 2, 13, 7, 1, 4, 10, 5],
        [10, 2, 8, 4, 7, 6, 1, 5, 15, 11, 9, 14, 3, 12, 13, 0],
        [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
        [14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3],
    ];

    let mut h = IV;
    h[0] ^= 0x0101_0000 ^ 32;
    let mut offset = 0u128;
    let mut compress = |block: &[u8; 128], len: usize, last: bool, h: &mut [u64; 8]| {
        offset += len as u128;
        let mut m = [0u64; 16];
        let (chunks, _) = block.as_chunks::<8>();
        for (word, chunk) in m.iter_mut().zip(chunks.iter()) {
            *word = u64::from_le_bytes(*chunk);
        }
        let mut v = [0u64; 16];
        v[..8].copy_from_slice(h);
        v[8..].copy_from_slice(&IV);
        v[12] ^= offset as u64;
        v[13] ^= (offset >> 64) as u64;
        if last {
            v[14] = !v[14];
        }
        for s in &SIGMA {
            let g = |a: usize, b: usize, c: usize, d: usize, x: u64, y: u64, v: &mut [u64; 16]| {
                v[a] = v[a].wrapping_add(v[b]).wrapping_add(x);
                v[d] = (v[d] ^ v[a]).rotate_right(32);
                v[c] = v[c].wrapping_add(v[d]);
                v[b] = (v[b] ^ v[c]).rotate_right(24);
                v[a] = v[a].wrapping_add(v[b]).wrapping_add(y);
                v[d] = (v[d] ^ v[a]).rotate_right(16);
                v[c] = v[c].wrapping_add(v[d]);
                v[b] = (v[b] ^ v[c]).rotate_right(63);
            };
            g(0, 4, 8, 12, m[s[0]], m[s[1]], &mut v);
            g(1, 5, 9, 13, m[s[2]], m[s[3]], &mut v);
            g(2, 6, 10, 14, m[s[4]], m[s[5]], &mut v);
            g(3, 7, 11, 15, m[s[6]], m[s[7]], &mut v);
            g(0, 5, 10, 15, m[s[8]], m[s[9]], &mut v);
            g(1, 6, 11, 12, m[s[10]], m[s[11]], &mut v);
            g(2, 7, 8, 13, m[s[12]], m[s[13]], &mut v);
            g(3, 4, 9, 14, m[s[14]], m[s[15]], &mut v);
        }
        for i in 0..8 {
            h[i] ^= v[i] ^ v[i + 8];
        }
    };

    let (chunks, remainder) = input.as_chunks::<128>();
    let mut chunks = chunks.iter().peekable();
    while let Some(chunk) = chunks.next() {
        let mut block = [0u8; 128];
        block.copy_from_slice(chunk);
        let last = chunks.peek().is_none() && remainder.is_empty();
        compress(&block, 128, last, &mut h);
    }
    if !remainder.is_empty() {
        let mut block = [0u8; 128];
        block[..remainder.len()].copy_from_slice(remainder);
        compress(&block, remainder.len(), true, &mut h);
    } else if input.is_empty() {
        compress(&[0u8; 128], 0, true, &mut h);
    }

    let mut out = [0u8; 32];
    let (chunks, _) = out.as_chunks_mut::<8>();
    for (chunk, word) in chunks.iter_mut().zip(h.iter()) {
        chunk.copy_from_slice(&word.to_le_bytes());
    }
    out
}
