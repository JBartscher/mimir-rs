//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache/{cache.go,stats.go}
//! and pkg/streamingpromql/caching/{caching.go,prefix.go}.
//!
//! Cache keys are derived from a tenant prefix and a function/selector/time suffix.
//! The full key is stored in the entry for collision detection; the backend sees only
//! the hashed key.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::optimize::plan::kinds::Function;
use crate::types::data::SeriesMetadata;

pub const CACHE_ITEM_TYPE_PREFIX: &str = "IR";
pub const RESULTS_CACHE_VERSION: u8 = 1;

pub trait SplitCodec<T> {
    fn marshal(&self, results: &[T]) -> Result<Vec<u8>, String>;
    fn unmarshal(&self, data: &[u8]) -> Result<Vec<T>, String>;
}

pub trait TTLProvider {
    fn get_min_results_cache_ttl(&self) -> Result<Duration, String>;
}

#[derive(Clone, Debug, Default)]
pub struct StaticTtl(pub Duration);

impl TTLProvider for StaticTtl {
    fn get_min_results_cache_ttl(&self) -> Result<Duration, String> {
        Ok(self.0)
    }
}

pub trait PrefixGenerator {
    fn prefix(&self) -> Result<String, String>;
}

impl<F> PrefixGenerator for F
where
    F: Fn() -> Result<String, String>,
{
    fn prefix(&self) -> Result<String, String> {
        self()
    }
}

#[derive(Clone)]
pub struct StaticPrefixGenerator(pub String);

impl PrefixGenerator for StaticPrefixGenerator {
    fn prefix(&self) -> Result<String, String> {
        Ok(self.0.clone())
    }
}

#[derive(Clone)]
pub struct CacheKeyGenerator {
    prefix: Arc<dyn PrefixGenerator + Send + Sync>,
    use_cryptographic_hash: bool,
    version: u8,
}

impl std::fmt::Debug for CacheKeyGenerator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheKeyGenerator")
            .field("use_cryptographic_hash", &self.use_cryptographic_hash)
            .field("version", &self.version)
            .finish()
    }
}

impl CacheKeyGenerator {
    pub fn new(
        prefix: Arc<dyn PrefixGenerator + Send + Sync>,
        use_cryptographic_hash: bool,
    ) -> Self {
        Self {
            prefix,
            use_cryptographic_hash,
            version: RESULTS_CACHE_VERSION,
        }
    }

    pub fn compute_cache_key(&self, suffix: &[u8]) -> Result<(Vec<u8>, String), String> {
        let prefix = self.prefix.prefix()?;
        let prefix_suffix = format!("{CACHE_ITEM_TYPE_PREFIX}@v{}:", self.version);
        let mut full = Vec::with_capacity(prefix.len() + prefix_suffix.len() + suffix.len());
        full.extend_from_slice(prefix.as_bytes());
        full.extend_from_slice(prefix_suffix.as_bytes());
        full.extend_from_slice(suffix);
        let hashed = hash_cache_key(&full, self.use_cryptographic_hash);
        Ok((full, hashed))
    }
}

pub fn hash_cache_key(key: &[u8], cryptographic: bool) -> String {
    if cryptographic {
        blake2b_256_base64url(key)
    } else {
        let mut hash: u64 = 0xcbf29ce484222325;
        for byte in key {
            hash ^= *byte as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        format!("{hash:016x}")
    }
}

const SIGMA: [[usize; 16]; 10] = [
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
];

fn g(v: &mut [u64; 16], a: usize, b: usize, c: usize, d: usize, x: u64, y: u64) {
    v[a] = v[a].wrapping_add(v[b]).wrapping_add(x);
    v[d] = (v[d] ^ v[a]).rotate_right(32);
    v[c] = v[c].wrapping_add(v[d]);
    v[b] = (v[b] ^ v[c]).rotate_right(24);
    v[a] = v[a].wrapping_add(v[b]).wrapping_add(y);
    v[d] = (v[d] ^ v[a]).rotate_right(16);
    v[c] = v[c].wrapping_add(v[d]);
    v[b] = (v[b] ^ v[c]).rotate_right(63);
}
fn blake2b_256_base64url(input: &[u8]) -> String {
    const BLOCK: usize = 128;
    const OUT: usize = 32;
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

    let mut h = IV;
    h[0] ^= 0x0101_0000 ^ OUT as u64;
    let mut offset = 0usize;
    let mut remaining = input.len();
    let mut counter = 0u128;
    if remaining == 0 {
        let mut block = [0u8; BLOCK];
        block[0] = 0;
        compress(&mut h, &block, 0, true);
        return encode(&h);
    }
    while remaining > BLOCK {
        let mut block = [0u8; BLOCK];
        block.copy_from_slice(&input[offset..offset + BLOCK]);
        counter = counter.wrapping_add(BLOCK as u128);
        compress(&mut h, &block, counter, false);
        offset += BLOCK;
        remaining -= BLOCK;
    }
    let mut block = [0u8; BLOCK];
    block[..remaining].copy_from_slice(&input[offset..]);
    counter = counter.wrapping_add(remaining as u128);
    compress(&mut h, &block, counter, true);
    encode(&h)
}

#[allow(clippy::chunks_exact_to_as_chunks)]
fn compress(h: &mut [u64; 8], block: &[u8; 128], counter: u128, last: bool) {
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
    let mut m = [0u64; 16];
    for (idx, chunk) in block.chunks_exact(8).enumerate() {
        m[idx] = u64::from_le_bytes(chunk.try_into().unwrap_or_default());
    }
    let mut v = [0u64; 16];
    v[..8].copy_from_slice(h);
    v[8..].copy_from_slice(&IV);
    v[12] ^= counter as u64;
    v[13] ^= (counter >> 64) as u64;
    if last {
        v[14] = !v[14];
    }
    for round in 0..12 {
        let s = &SIGMA[round % 10];
        g(&mut v, 0, 4, 8, 12, m[s[0]], m[s[1]]);
        g(&mut v, 1, 5, 9, 13, m[s[2]], m[s[3]]);
        g(&mut v, 2, 6, 10, 14, m[s[4]], m[s[5]]);
        g(&mut v, 3, 7, 11, 15, m[s[6]], m[s[7]]);
        g(&mut v, 0, 5, 10, 15, m[s[8]], m[s[9]]);
        g(&mut v, 1, 6, 11, 12, m[s[10]], m[s[11]]);
        g(&mut v, 2, 7, 8, 13, m[s[12]], m[s[13]]);
        g(&mut v, 3, 4, 9, 14, m[s[14]], m[s[15]]);
    }
    for idx in 0..8 {
        h[idx] ^= v[idx] ^ v[idx + 8];
    }
}

fn encode(h: &[u64; 8]) -> String {
    let mut bytes = [0u8; 32];
    for (idx, word) in h.iter().take(4).enumerate() {
        bytes[idx * 8..idx * 8 + 8].copy_from_slice(&word.to_le_bytes());
    }
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        out.push(TABLE[(b0 >> 2) as usize] as char);
        out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(TABLE[(b2 & 0x3f) as usize] as char);
        }
    }
    out
}

pub trait CacheBackend: Send + Sync {
    fn get_multi(&self, keys: &[String]) -> Result<HashMap<String, Vec<u8>>, String>;
    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) -> Result<(), String>;
}

#[derive(Default)]
struct InMemoryState {
    entries: HashMap<String, (Vec<u8>, std::time::Instant)>,
    get_count: usize,
    keys_count: usize,
}

#[derive(Clone)]
pub struct InMemoryCache {
    state: Arc<Mutex<InMemoryState>>,
    set_count: Arc<std::sync::atomic::AtomicUsize>,
    hit_count: Arc<std::sync::atomic::AtomicUsize>,
}

impl Default for InMemoryCache {
    fn default() -> Self {
        Self {
            state: Arc::new(Mutex::new(InMemoryState::default())),
            set_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            hit_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }
}

impl InMemoryCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_count(&self) -> usize {
        self.set_count.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn hit_count(&self) -> usize {
        self.hit_count.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn get_count(&self) -> usize {
        self.state.lock().map(|s| s.get_count).unwrap_or(0)
    }

    pub fn keys_count(&self) -> usize {
        self.state.lock().map(|s| s.keys_count).unwrap_or(0)
    }

    pub fn len(&self) -> usize {
        self.state.lock().map(|s| s.entries.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn insert(&self, key: String, value: Vec<u8>) {
        if let Ok(mut state) = self.state.lock() {
            state.entries.insert(
                key,
                (value, std::time::Instant::now() + Duration::from_secs(3600)),
            );
        }
    }
}

impl CacheBackend for InMemoryCache {
    fn get_multi(&self, keys: &[String]) -> Result<HashMap<String, Vec<u8>>, String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "in-memory cache lock poisoned".to_string())?;
        state.get_count += 1;
        state.keys_count += keys.len();
        let now = std::time::Instant::now();
        let mut found = HashMap::new();
        for key in keys {
            if let Some((value, expires_at)) = state.entries.get(key) {
                if now < *expires_at {
                    found.insert(key.clone(), value.clone());
                    self.hit_count
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
        }
        Ok(found)
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "in-memory cache lock poisoned".to_string())?;
        state
            .entries
            .insert(key, (value, std::time::Instant::now() + ttl));
        self.set_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub read_entries: i64,
    pub written_entries: i64,
    pub total_series: i64,
    pub min_series: i64,
    pub max_series: i64,
    pub filtered_out_series: i64,
    pub total_bytes: i64,
    pub min_bytes: i64,
    pub max_bytes: i64,
}

impl CacheStats {
    pub fn add_read_entry_stat(&mut self, series_count: i64, size: i64) {
        self.read_entries += 1;
        self.total_series += series_count;
        if self.min_series == 0 || series_count < self.min_series {
            self.min_series = series_count;
        }
        if series_count > self.max_series {
            self.max_series = series_count;
        }
        self.total_bytes += size;
        if self.min_bytes == 0 || size < self.min_bytes {
            self.min_bytes = size;
        }
        if size > self.max_bytes {
            self.max_bytes = size;
        }
    }

    pub fn add_write_entry_stat(&mut self, series_count: i64, total_series_count: i64, size: i64) {
        self.written_entries += 1;
        self.total_series += series_count;
        self.filtered_out_series += total_series_count - series_count;
        if self.min_series == 0 || series_count < self.min_series {
            self.min_series = series_count;
        }
        if series_count > self.max_series {
            self.max_series = series_count;
        }
        self.total_bytes += size;
        if self.min_bytes == 0 || size < self.min_bytes {
            self.min_bytes = size;
        }
        if size > self.max_bytes {
            self.max_bytes = size;
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CachedAnnotations {
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CachedSeries {
    pub cache_key: Vec<u8>,
    pub start: i64,
    pub end: i64,
    pub series_metadata: Vec<SeriesMetadata>,
    pub annotations: CachedAnnotations,
    pub results: Vec<u8>,
    pub stats: Vec<u8>,
}

impl CachedSeries {
    pub fn marshal(&self) -> Result<Vec<u8>, String> {
        let mut out = Vec::new();
        put_bytes(&mut out, &self.cache_key);
        out.extend_from_slice(&self.start.to_le_bytes());
        out.extend_from_slice(&self.end.to_le_bytes());
        put_u64(&mut out, self.series_metadata.len() as u64);
        for metadata in &self.series_metadata {
            put_bool(&mut out, metadata.drop_name);
            let label_bytes = metadata.labels.as_bytes();
            put_bytes(&mut out, label_bytes);
        }
        put_u64(&mut out, self.annotations.warnings.len() as u64);
        for warning in &self.annotations.warnings {
            put_bytes(&mut out, warning.as_bytes());
        }
        put_u64(&mut out, self.annotations.infos.len() as u64);
        for info in &self.annotations.infos {
            put_bytes(&mut out, info.as_bytes());
        }
        put_bytes(&mut out, &self.stats);
        put_bytes(&mut out, &self.results);
        Ok(out)
    }

    pub fn unmarshal(data: &[u8]) -> Result<Self, String> {
        let mut cursor = 0;
        let cache_key = get_bytes(data, &mut cursor)?;
        let start = get_i64(data, &mut cursor)?;
        let end = get_i64(data, &mut cursor)?;
        let metadata_len = get_u64(data, &mut cursor)? as usize;
        let mut series_metadata = Vec::with_capacity(metadata_len);
        for _ in 0..metadata_len {
            let drop_name = get_bool(data, &mut cursor)?;
            let label_bytes = get_bytes(data, &mut cursor)?;
            let labels = mimir_tsdb::labels::Labels::try_from_raw_stringlabels_bytes(
                bytes::Bytes::from(label_bytes),
            )
            .map_err(|e| format!("invalid labels in cached series: {e}"))?;
            series_metadata.push(SeriesMetadata { labels, drop_name });
        }
        let warning_len = get_u64(data, &mut cursor)? as usize;
        let mut warnings = Vec::with_capacity(warning_len);
        for _ in 0..warning_len {
            warnings.push(
                String::from_utf8(get_bytes(data, &mut cursor)?)
                    .map_err(|_| "invalid annotation bytes in cached series".to_string())?,
            );
        }
        let info_len = get_u64(data, &mut cursor)? as usize;
        let mut infos = Vec::with_capacity(info_len);
        for _ in 0..info_len {
            infos.push(
                String::from_utf8(get_bytes(data, &mut cursor)?)
                    .map_err(|_| "invalid annotation bytes in cached series".to_string())?,
            );
        }
        let stats = get_bytes(data, &mut cursor)?;
        let results = get_bytes(data, &mut cursor)?;
        Ok(Self {
            cache_key,
            start,
            end,
            series_metadata,
            annotations: CachedAnnotations { warnings, infos },
            results,
            stats,
        })
    }
}

fn put_bool(out: &mut Vec<u8>, value: bool) {
    out.push(u8::from(value));
}

fn get_bool(data: &[u8], cursor: &mut usize) -> Result<bool, String> {
    let value = *data
        .get(*cursor)
        .ok_or_else(|| "unexpected end of cached series".to_string())?;
    *cursor += 1;
    Ok(value != 0)
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn get_u64(data: &[u8], cursor: &mut usize) -> Result<u64, String> {
    let bytes = data
        .get(*cursor..*cursor + 8)
        .ok_or_else(|| "unexpected end of cached series".to_string())?;
    *cursor += 8;
    Ok(u64::from_le_bytes(bytes.try_into().map_err(|_| "bad u64")?))
}

fn get_i64(data: &[u8], cursor: &mut usize) -> Result<i64, String> {
    Ok(get_u64(data, cursor)? as i64)
}

fn put_bytes(out: &mut Vec<u8>, value: &[u8]) {
    put_u64(out, value.len() as u64);
    out.extend_from_slice(value);
}

fn get_bytes(data: &[u8], cursor: &mut usize) -> Result<Vec<u8>, String> {
    let len = get_u64(data, cursor)? as usize;
    let bytes = data
        .get(*cursor..*cursor + len)
        .ok_or_else(|| "unexpected end of cached series".to_string())?;
    *cursor += len;
    Ok(bytes.to_vec())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GetRange {
    pub start: i64,
    pub end: i64,
}

#[derive(Clone, Debug)]
pub struct GetResult<T> {
    pub series_metadata: Vec<SeriesMetadata>,
    pub annotations: CachedAnnotations,
    pub results: Vec<T>,
    pub stats: Vec<u8>,
    pub start: i64,
    pub end: i64,
    pub found: bool,
}

pub struct CacheFactory {
    backend: Arc<dyn CacheBackend>,
    ttl_provider: Arc<dyn TTLProvider + Send + Sync>,
    key_generator: CacheKeyGenerator,
}

impl CacheFactory {
    pub fn new(
        backend: Arc<dyn CacheBackend>,
        ttl_provider: Arc<dyn TTLProvider + Send + Sync>,
        key_generator: CacheKeyGenerator,
    ) -> Self {
        Self {
            backend,
            ttl_provider,
            key_generator,
        }
    }
}

pub struct Cache<T> {
    backend: Arc<dyn CacheBackend>,
    ttl_provider: Arc<dyn TTLProvider + Send + Sync>,
    key_generator: CacheKeyGenerator,
    codec: Arc<dyn SplitCodec<T> + Send + Sync>,
}

impl<T> Cache<T> {
    pub fn new(factory: &CacheFactory, codec: Arc<dyn SplitCodec<T> + Send + Sync>) -> Self {
        Self {
            backend: Arc::clone(&factory.backend),
            ttl_provider: Arc::clone(&factory.ttl_provider),
            key_generator: factory.key_generator.clone(),
            codec,
        }
    }

    pub fn cache_keys(
        &self,
        function: Function,
        inner_key: &[u8],
        start: i64,
        end: i64,
    ) -> Result<(Vec<u8>, String), String> {
        self.key_generator
            .compute_cache_key(&generate_key_suffix(function, inner_key, start, end))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_multi(
        &self,
        function: Function,
        inner_key: &[u8],
        ranges: &[GetRange],
        stats: &mut CacheStats,
    ) -> Result<Vec<GetResult<T>>, String> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        let mut keys = Vec::with_capacity(ranges.len());
        let mut hashed_keys = Vec::with_capacity(ranges.len());
        for range in ranges {
            let (full, hashed) = self.cache_keys(function, inner_key, range.start, range.end)?;
            keys.push(full);
            hashed_keys.push(hashed);
        }

        let found = self
            .backend
            .get_multi(&hashed_keys)
            .map_err(|e| format!("getting cached results: {e}"))?;

        let mut results = Vec::with_capacity(ranges.len());
        for (idx, range) in ranges.iter().enumerate() {
            let mut result = GetResult {
                series_metadata: Vec::new(),
                annotations: CachedAnnotations::default(),
                results: Vec::new(),
                stats: Vec::new(),
                start: range.start,
                end: range.end,
                found: false,
            };
            let Some(data) = found.get(&hashed_keys[idx]) else {
                results.push(result);
                continue;
            };
            if data.is_empty() {
                results.push(result);
                continue;
            }
            let Ok(cached) = CachedSeries::unmarshal(data) else {
                results.push(result);
                continue;
            };
            if cached.cache_key != keys[idx] {
                results.push(result);
                continue;
            }
            let decoded = self
                .codec
                .unmarshal(&cached.results)
                .map_err(|e| format!("unmarshaling cached results: {e}"))?;
            stats.add_read_entry_stat(cached.series_metadata.len() as i64, data.len() as i64);
            result.series_metadata = cached.series_metadata;
            result.annotations = cached.annotations;
            result.results = decoded;
            result.stats = cached.stats;
            result.start = cached.start;
            result.end = cached.end;
            result.found = true;
            results.push(result);
        }
        Ok(results)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn set(
        &self,
        function: Function,
        inner_key: &[u8],
        start: i64,
        end: i64,
        series_metadata: Vec<SeriesMetadata>,
        annotations: CachedAnnotations,
        results: &[T],
        operator_stats: Vec<u8>,
        total_series_count: usize,
        stats: &mut CacheStats,
    ) -> Result<(), String> {
        let ttl = self
            .ttl_provider
            .get_min_results_cache_ttl()
            .map_err(|e| format!("getting results cache TTL: {e}"))?;
        let (cache_key, hashed_key) = self.cache_keys(function, inner_key, start, end)?;
        let result_bytes = self
            .codec
            .marshal(results)
            .map_err(|e| format!("marshaling results: {e}"))?;
        let cached = CachedSeries {
            cache_key,
            start,
            end,
            series_metadata: series_metadata.clone(),
            annotations,
            results: result_bytes,
            stats: operator_stats,
        };
        let data = cached
            .marshal()
            .map_err(|e| format!("marshalling cached series: {e}"))?;
        self.backend
            .set_async(hashed_key, data.clone(), ttl)
            .map_err(|e| format!("storing cached results: {e}"))?;
        stats.add_write_entry_stat(
            series_metadata.len() as i64,
            total_series_count as i64,
            data.len() as i64,
        );
        Ok(())
    }
}

pub fn generate_key_suffix(function: Function, selector: &[u8], start: i64, end: i64) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(format!("{}:", function as u64).as_bytes());
    out.extend_from_slice(selector);
    out.extend_from_slice(format!(":{start}:{end}").as_bytes());
    out
}

pub fn test_generate_hashed_cache_key(
    key_generator: &CacheKeyGenerator,
    function: Function,
    selector: &[u8],
    start: i64,
    end: i64,
) -> Result<String, String> {
    key_generator
        .compute_cache_key(&generate_key_suffix(function, selector, start, end))
        .map(|(_, hashed)| hashed)
}
