//! Ported from github.com/grafana/mimir/pkg/storegateway/postings_codec.go

use std::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};

use mimir_storage::tsdb_blocks::indexcache::LabelMatchersKey;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use mimir_tsdb::postings::{PostingsError, PostingsIter};
use thiserror::Error;

pub const CODEC_HEADER_SNAPPY: &str = "dvs";
pub const CODEC_HEADER_SNAPPY_WITH_MATCHERS: &str = "dm";

static FAIL_ON_UNCOMPRESSED_DATA: AtomicBool = AtomicBool::new(false);
static SNAPPY_ENCODING_CHECK: Mutex<Option<fn(usize) -> bool>> = Mutex::new(None);

fn lock_unpoison<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

#[allow(non_upper_case_globals)]
pub const codecHeaderSnappy: &str = CODEC_HEADER_SNAPPY;
#[allow(non_upper_case_globals)]
pub const codecHeaderSnappyWithMatchers: &str = CODEC_HEADER_SNAPPY_WITH_MATCHERS;

#[derive(Debug, Error)]
pub enum CodecError {
    #[error("{0} header not found")]
    HeaderNotFound(&'static str),
    #[error(
        "postings entries must be in increasing order, current: {current}, previous: {previous}"
    )]
    Order { current: u64, previous: u64 },
    #[error("too small buffer to encode matchers: need at least {need}, got {got}")]
    BufferTooSmall { need: usize, got: usize },
    #[error(
        "encoding matchers wrote unexpected number of bytes: wrote {wrote}, expected {expected}"
    )]
    MatchersLength { wrote: usize, expected: usize },
    #[error("snappy: {0}")]
    Snappy(#[from] snap::Error),
    #[error("decoding request matchers: {0}")]
    DecodeMatchers(String),
    #[error("postings iteration: {0}")]
    Postings(String),
    #[error("varint decode")]
    Varint,
    #[error("invalid matcher type: {0}")]
    MatcherType(u8),
    #[error("data too large")]
    DataTooLarge,
    #[error("snappy encoding failed")]
    SnappyEncode,
}

pub type CodecResult<T> = Result<T, CodecError>;

pub fn set_fail_on_uncompressed_data(fail: bool) -> bool {
    FAIL_ON_UNCOMPRESSED_DATA.swap(fail, Ordering::SeqCst)
}

pub fn set_snappy_encoding_check(check: Option<fn(usize) -> bool>) -> Option<fn(usize) -> bool> {
    std::mem::replace(&mut *lock_unpoison(&SNAPPY_ENCODING_CHECK), check)
}

fn snappy_encoding_fails(len: usize) -> bool {
    if FAIL_ON_UNCOMPRESSED_DATA.load(Ordering::SeqCst) {
        return true;
    }
    lock_unpoison(&SNAPPY_ENCODING_CHECK)
        .as_ref()
        .is_some_and(|check| !check(len))
}

/// RAII guard restoring the global check function, mirroring Go defer in the upstream test.
pub struct SnappyEncodingCheckGuard(Option<fn(usize) -> bool>);
impl SnappyEncodingCheckGuard {
    pub fn install(check: fn(usize) -> bool) -> Self {
        Self(set_snappy_encoding_check(Some(check)))
    }
}
impl Drop for SnappyEncodingCheckGuard {
    fn drop(&mut self) {
        let _ = set_snappy_encoding_check(self.0);
    }
}

/// Matcher fields used by the cache codec, implemented for both TSDB and index-cache matchers.
pub trait CodecMatcher {
    fn match_type(&self) -> MatchType;
    fn name(&self) -> &str;
    fn value(&self) -> &str;
}

impl CodecMatcher for LabelMatcher {
    fn match_type(&self) -> MatchType {
        self.match_type
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn value(&self) -> &str {
        &self.value
    }
}

impl CodecMatcher for mimir_storage::tsdb_blocks::indexcache::LabelMatcher {
    fn match_type(&self) -> MatchType {
        match self.match_type {
            mimir_storage::tsdb_blocks::indexcache::MatchType::Equal => MatchType::Equal,
            mimir_storage::tsdb_blocks::indexcache::MatchType::NotEqual => MatchType::NotEqual,
            mimir_storage::tsdb_blocks::indexcache::MatchType::RegexMatch => MatchType::RegexMatch,
            mimir_storage::tsdb_blocks::indexcache::MatchType::RegexNotMatch => {
                MatchType::RegexNotMatch
            }
        }
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn value(&self) -> &str {
        &self.value
    }
}

impl<T: CodecMatcher + ?Sized> CodecMatcher for &T {
    fn match_type(&self) -> MatchType {
        (*self).match_type()
    }

    fn name(&self) -> &str {
        (*self).name()
    }

    fn value(&self) -> &str {
        (*self).value()
    }
}

pub fn matcher_type_code(mt: MatchType) -> u8 {
    match mt {
        MatchType::Equal => 0,
        MatchType::NotEqual => 1,
        MatchType::RegexMatch => 2,
        MatchType::RegexNotMatch => 3,
    }
}

pub fn matcher_type_from_code(code: u8) -> CodecResult<MatchType> {
    match code {
        0 => Ok(MatchType::Equal),
        1 => Ok(MatchType::NotEqual),
        2 => Ok(MatchType::RegexMatch),
        3 => Ok(MatchType::RegexNotMatch),
        _ => Err(CodecError::MatcherType(code)),
    }
}

pub fn uvarint_size(mut v: u64) -> usize {
    let mut n = 1;
    while v >= 0x80 {
        v >>= 7;
        n += 1;
    }
    n
}

fn put_uvarint(dst: &mut [u8], mut v: u64) -> usize {
    let mut n = 0;
    while v >= 0x80 {
        dst[n] = v as u8 | 0x80;
        v >>= 7;
        n += 1;
    }
    dst[n] = v as u8;
    n + 1
}

fn postings_error(err: &PostingsError) -> CodecError {
    CodecError::Postings(err.to_string())
}

fn indexcache_matcher<M: CodecMatcher>(
    m: &M,
) -> mimir_storage::tsdb_blocks::indexcache::LabelMatcher {
    let match_type = match m.match_type() {
        MatchType::Equal => mimir_storage::tsdb_blocks::indexcache::MatchType::Equal,
        MatchType::NotEqual => mimir_storage::tsdb_blocks::indexcache::MatchType::NotEqual,
        MatchType::RegexMatch => mimir_storage::tsdb_blocks::indexcache::MatchType::RegexMatch,
        MatchType::RegexNotMatch => {
            mimir_storage::tsdb_blocks::indexcache::MatchType::RegexNotMatch
        }
    };
    mimir_storage::tsdb_blocks::indexcache::LabelMatcher::new(match_type, m.name(), m.value())
}

pub fn canonical_label_matchers_key<M: CodecMatcher>(matchers: &[M]) -> LabelMatchersKey {
    let converted: Vec<_> = matchers.iter().map(|m| indexcache_matcher(&m)).collect();
    mimir_storage::tsdb_blocks::indexcache::canonical_label_matchers_key(&converted)
}

#[allow(non_snake_case)]
pub fn CanonicalLabelMatchersKey<M: CodecMatcher>(matchers: &[M]) -> LabelMatchersKey {
    canonical_label_matchers_key(matchers)
}

pub fn is_diff_varint_snappy_encoded_postings(input: &[u8]) -> bool {
    input.starts_with(CODEC_HEADER_SNAPPY.as_bytes())
}

pub fn is_diff_varint_snappy_with_matchers_encoded_postings(input: &[u8]) -> bool {
    input.starts_with(CODEC_HEADER_SNAPPY_WITH_MATCHERS.as_bytes())
}

pub fn diff_varint_encode_no_header<P: PostingsIter + ?Sized>(
    p: &mut P,
    length: usize,
) -> CodecResult<Vec<u8>> {
    let mut buf = Vec::with_capacity(if length > 0 { 5 * length / 4 } else { 0 });
    let mut prev = 0u64;
    while p.next() {
        let v = p.at();
        if v < prev {
            return Err(CodecError::Order {
                current: v,
                previous: prev,
            });
        }
        let mut scratch = [0u8; 10];
        let n = put_uvarint(&mut scratch, v - prev);
        buf.extend_from_slice(&scratch[..n]);
        prev = v;
    }
    if let Some(err) = p.err() {
        return Err(postings_error(err));
    }
    Ok(buf)
}

pub fn diff_varint_snappy_encode<P: PostingsIter + ?Sized>(
    p: &mut P,
    length: usize,
) -> CodecResult<Vec<u8>> {
    let raw = diff_varint_encode_no_header(p, length)?;
    if snappy_encoding_fails(raw.len()) {
        return Err(CodecError::SnappyEncode);
    }
    let mut encoder = snap::raw::Encoder::new();
    let compressed = encoder.compress_vec(&raw)?;
    let mut result = Vec::with_capacity(CODEC_HEADER_SNAPPY.len() + compressed.len());
    result.extend_from_slice(CODEC_HEADER_SNAPPY.as_bytes());
    result.extend_from_slice(&compressed);
    Ok(result)
}

pub fn diff_varint_snappy_decode(input: &[u8]) -> CodecResult<DiffVarintPostings> {
    if !is_diff_varint_snappy_encoded_postings(input) {
        return Err(CodecError::HeaderNotFound(CODEC_HEADER_SNAPPY));
    }
    let raw = snap::raw::Decoder::new().decompress_vec(&input[CODEC_HEADER_SNAPPY.len()..])?;
    Ok(DiffVarintPostings::new(raw))
}
pub fn encoded_matchers_len<M: CodecMatcher>(matchers: &[M]) -> usize {
    let mut n = uvarint_size(matchers.len() as u64);
    for m in matchers {
        let name_len = m.name().len();
        let value_len = m.value().len();
        n += uvarint_size(name_len as u64) + name_len + 1;
        n += uvarint_size(value_len as u64) + value_len;
    }
    n
}

pub fn encode_matchers<M: CodecMatcher>(
    expected_len: usize,
    matchers: &[M],
    dest: &mut [u8],
) -> CodecResult<usize> {
    if dest.len() < expected_len {
        return Err(CodecError::BufferTooSmall {
            need: expected_len,
            got: dest.len(),
        });
    }
    let mut written = put_uvarint(dest, matchers.len() as u64);
    for m in matchers {
        written += put_uvarint(&mut dest[written..], m.name().len() as u64);
        dest[written..written + m.name().len()].copy_from_slice(m.name().as_bytes());
        written += m.name().len();
        dest[written] = matcher_type_code(m.match_type());
        written += 1;
        written += put_uvarint(&mut dest[written..], m.value().len() as u64);
        dest[written..written + m.value().len()].copy_from_slice(m.value().as_bytes());
        written += m.value().len();
    }
    Ok(written)
}

fn take_bytes<'a>(src: &'a [u8], offset: &mut usize, len: usize) -> CodecResult<&'a [u8]> {
    let end = offset.checked_add(len).ok_or(CodecError::Varint)?;
    let out = src.get(*offset..end).ok_or(CodecError::Varint)?;
    *offset = end;
    Ok(out)
}

pub fn decode_matchers(src: &[u8]) -> CodecResult<(Vec<LabelMatcher>, usize)> {
    let initial_len = src.len();
    let (num_matchers, mut offset) =
        mimir_tsdb::encoding::decode_uvarint(src).ok_or(CodecError::Varint)?;
    if num_matchers == 0 {
        return Ok((Vec::new(), offset));
    }
    let capacity = usize::try_from(num_matchers).map_err(|_| CodecError::Varint)?;
    let mut matchers = Vec::with_capacity(capacity);

    for _ in 0..num_matchers {
        let (name_len, n) =
            mimir_tsdb::encoding::decode_uvarint(src.get(offset..).ok_or(CodecError::Varint)?)
                .ok_or(CodecError::Varint)?;
        offset += n;
        let name_len = usize::try_from(name_len).map_err(|_| CodecError::Varint)?;
        let name = std::str::from_utf8(take_bytes(src, &mut offset, name_len)?)
            .map_err(|e| CodecError::DecodeMatchers(e.to_string()))?
            .to_owned();
        let code = *src.get(offset).ok_or(CodecError::Varint)?;
        offset += 1;
        let match_type = matcher_type_from_code(code)?;
        let (value_len, n) =
            mimir_tsdb::encoding::decode_uvarint(src.get(offset..).ok_or(CodecError::Varint)?)
                .ok_or(CodecError::Varint)?;
        offset += n;
        let value_len = usize::try_from(value_len).map_err(|_| CodecError::Varint)?;
        let value = std::str::from_utf8(take_bytes(src, &mut offset, value_len)?)
            .map_err(|e| CodecError::DecodeMatchers(e.to_string()))?
            .to_owned();
        matchers.push(
            LabelMatcher::new(match_type, name, value)
                .map_err(|e| CodecError::DecodeMatchers(e.to_string()))?,
        );
    }

    Ok((matchers, initial_len - src[offset..].len()))
}

pub fn diff_varint_snappy_with_matchers_encode<P: PostingsIter + ?Sized, M: CodecMatcher>(
    p: &mut P,
    length: usize,
    request_matchers: &LabelMatchersKey,
    pending_matchers: &[M],
) -> CodecResult<Vec<u8>> {
    let varint_postings = diff_varint_encode_no_header(p, length)?;
    if snappy_encoding_fails(varint_postings.len()) {
        return Err(CodecError::SnappyEncode);
    }
    let req_len = uvarint_size(request_matchers.len() as u64) + request_matchers.len();
    let matchers_len = encoded_matchers_len(pending_matchers);
    let mut result = Vec::with_capacity(
        CODEC_HEADER_SNAPPY_WITH_MATCHERS.len()
            + req_len
            + matchers_len
            + snap::raw::max_compress_len(varint_postings.len()),
    );
    result.extend_from_slice(CODEC_HEADER_SNAPPY_WITH_MATCHERS.as_bytes());
    let mut len_buf = [0u8; 10];
    let n = put_uvarint(&mut len_buf, request_matchers.len() as u64);
    result.extend_from_slice(&len_buf[..n]);
    result.extend_from_slice(request_matchers.as_bytes());

    let start = result.len();
    result.resize(start + matchers_len, 0);
    let actual = encode_matchers(matchers_len, pending_matchers, &mut result[start..])?;
    if actual != matchers_len {
        return Err(CodecError::MatchersLength {
            wrote: actual,
            expected: matchers_len,
        });
    }

    let compressed = snap::raw::Encoder::new().compress_vec(&varint_postings)?;
    result.extend_from_slice(&compressed);
    Ok(result)
}

pub fn diff_varint_snappy_matchers_decode(
    input: &[u8],
) -> CodecResult<(DiffVarintPostings, LabelMatchersKey, Vec<LabelMatcher>)> {
    if !is_diff_varint_snappy_with_matchers_encoded_postings(input) {
        return Err(CodecError::HeaderNotFound(
            CODEC_HEADER_SNAPPY_WITH_MATCHERS,
        ));
    }
    let mut offset = CODEC_HEADER_SNAPPY_WITH_MATCHERS.len();
    let (req_len, n) =
        mimir_tsdb::encoding::decode_uvarint(input.get(offset..).ok_or(CodecError::Varint)?)
            .ok_or(CodecError::Varint)?;
    offset += n;
    let req_len = usize::try_from(req_len).map_err(|_| CodecError::Varint)?;
    let request_matchers = std::str::from_utf8(take_bytes(input, &mut offset, req_len)?)
        .map_err(|e| CodecError::DecodeMatchers(e.to_string()))?
        .to_owned();

    let (pending_matchers, pending_len) = decode_matchers(&input[offset..])?;
    offset += pending_len;
    let raw = snap::raw::Decoder::new().decompress_vec(&input[offset..])?;
    Ok((
        DiffVarintPostings::new(raw),
        request_matchers,
        pending_matchers,
    ))
}

#[derive(Debug)]
pub struct DiffVarintPostings {
    buf: Vec<u8>,
    pos: usize,
    cur: u64,
    err: Option<PostingsError>,
}

impl DiffVarintPostings {
    pub fn new(buf: Vec<u8>) -> Self {
        Self {
            buf,
            pos: 0,
            cur: 0,
            err: None,
        }
    }

    pub fn reset(&mut self) {
        self.pos = 0;
        self.cur = 0;
        self.err = None;
    }
}

impl PostingsIter for DiffVarintPostings {
    fn next(&mut self) -> bool {
        if self.err.is_some() || self.pos >= self.buf.len() {
            return false;
        }
        match mimir_tsdb::encoding::decode_uvarint(&self.buf[self.pos..]) {
            Some((delta, n)) => {
                self.pos += n;
                self.cur = self.cur.wrapping_add(delta);
                true
            }
            None => {
                self.err = Some(PostingsError::Index("invalid varint encoding".to_string()));
                false
            }
        }
    }

    fn seek(&mut self, x: u64) -> bool {
        if self.cur >= x {
            return true;
        }
        while self.next() {
            if self.at() >= x {
                return true;
            }
        }
        false
    }

    fn at(&self) -> u64 {
        self.cur
    }

    fn err(&self) -> Option<&PostingsError> {
        self.err.as_ref()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

pub fn expand_postings<P: PostingsIter + ?Sized>(p: &mut P) -> CodecResult<Vec<u64>> {
    let mut out = Vec::new();
    while p.next() {
        out.push(p.at());
    }
    if let Some(err) = p.err() {
        return Err(postings_error(err));
    }
    Ok(out)
}

pub fn append_postings<P: PostingsIter + ?Sized>(dst: &mut Vec<u64>, p: &mut P) -> CodecResult<()> {
    while p.next() {
        dst.push(p.at());
    }
    if let Some(err) = p.err() {
        return Err(postings_error(err));
    }
    Ok(())
}
