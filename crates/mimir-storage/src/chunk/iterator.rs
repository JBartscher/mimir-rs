//! Iterator and batch types for encoded chunks.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/chunk.go and
//! pkg/storage/chunk/prometheus_chunk.go.

use mimir_tsdb::chunkenc::{self, ChunkError as TsdbChunkError, FloatHistogram, Histogram};

pub use mimir_tsdb::chunkenc::{CounterResetHint as HistogramCounterResetHint, ValueType};

/// Number of samples per batch, matching Go `chunk.BatchSize`.
pub const BATCH_SIZE: usize = 12;
/// Alias matching the upstream Go constant name.
#[allow(non_upper_case_globals)]
pub const BatchSize: usize = BATCH_SIZE;

/// Prometheus `model.SamplePair` equivalent.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SamplePair {
    pub timestamp: i64,
    pub value: f64,
}

/// Prometheus `model.SampleValue` equivalent.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SampleValue(pub f64);

impl From<SampleValue> for f64 {
    #[inline]
    fn from(value: SampleValue) -> Self {
        value.0
    }
}

impl From<f64> for SampleValue {
    #[inline]
    fn from(value: f64) -> Self {
        Self(value)
    }
}

/// Error returned by the chunk facade.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkError {
    /// Wrapping error from Prometheus chunk codecs.
    Prometheus(String),
    /// Error reported by an `ErrorIterator`.
    Iterator(String),
    /// An operation is invalid for the chunk's type.
    Unsupported(&'static str),
    /// Unsupported operation with a dynamically constructed message.
    UnsupportedMessage(String),
}

impl std::fmt::Display for ChunkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Prometheus(msg) | Self::Iterator(msg) => f.write_str(msg),
            Self::Unsupported(msg) => f.write_str(msg),
            Self::UnsupportedMessage(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for ChunkError {}

impl From<TsdbChunkError> for ChunkError {
    #[inline]
    fn from(value: TsdbChunkError) -> Self {
        Self::Prometheus(value.to_string())
    }
}

#[derive(Clone, Debug, PartialEq)]
enum DecodedValues {
    Float(Vec<(i64, f64)>),
    FloatSt(Vec<(i64, f64, i64)>),
    Histogram(Vec<(i64, i64, Box<Histogram>)>),
    FloatHistogram(Vec<(i64, i64, Box<FloatHistogram>)>),
}

impl DecodedValues {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Float(v) => v.len(),
            Self::FloatSt(v) => v.len(),
            Self::Histogram(v) => v.len(),
            Self::FloatHistogram(v) => v.len(),
        }
    }

    #[inline]
    fn value_type(&self) -> ValueType {
        match self {
            Self::Float(_) | Self::FloatSt(_) => ValueType::Float,
            Self::Histogram(_) => ValueType::Histogram,
            Self::FloatHistogram(_) => ValueType::FloatHistogram,
        }
    }

    #[inline]
    fn timestamp(&self, idx: usize) -> i64 {
        match self {
            Self::Float(v) => v[idx].0,
            Self::FloatSt(v) => v[idx].0,
            Self::Histogram(v) => v[idx].0,
            Self::FloatHistogram(v) => v[idx].0,
        }
    }

    #[inline]
    fn start_timestamp(&self, idx: usize) -> i64 {
        match self {
            Self::Float(_) => 0,
            Self::FloatSt(v) => v[idx].2,
            Self::Histogram(v) => v[idx].1,
            Self::FloatHistogram(v) => v[idx].1,
        }
    }
}

/// A batch of samples yielded by a chunk iterator.
///
/// Float values are stored in `values`. Integer and float histogram values
/// are stored in `histogram_values` / `float_histogram_values` and are
/// addressable by the same index as `timestamps`.
#[derive(Clone, Debug, PartialEq)]
pub struct Batch {
    pub timestamps: [i64; BATCH_SIZE],
    pub values: [f64; BATCH_SIZE],
    pub histogram_values: Vec<Histogram>,
    pub float_histogram_values: Vec<FloatHistogram>,
    pub value_type: ValueType,
    pub index: isize,
    pub length: usize,
    iterator_ids: [i32; BATCH_SIZE],
}

impl Default for Batch {
    fn default() -> Self {
        Self {
            timestamps: [0; BATCH_SIZE],
            values: [0.0; BATCH_SIZE],
            histogram_values: Vec::new(),
            float_histogram_values: Vec::new(),
            value_type: ValueType::None,
            index: 0,
            length: 0,
            iterator_ids: [0; BATCH_SIZE],
        }
    }
}

impl Batch {
    /// Go `Batch.HasNext`.
    #[inline]
    pub fn has_next(&self) -> ValueType {
        if self.index >= 0 && (self.index as usize) < self.length {
            self.value_type
        } else {
            ValueType::None
        }
    }

    /// Go `Batch.Next`.
    #[inline]
    pub fn next(&mut self) {
        self.index += 1;
    }

    /// Go `Batch.AtTime`.
    #[inline]
    pub fn at_time(&self) -> i64 {
        self.timestamps[self.index as usize]
    }

    /// Go `Batch.At` for float samples.
    #[inline]
    pub fn at(&self) -> (i64, f64) {
        let i = self.index as usize;
        (self.timestamps[i], self.values[i])
    }

    /// Go `Batch.AtHistogram`.
    #[inline]
    pub fn at_histogram(&self) -> Option<(i64, &Histogram)> {
        let i = self.index as usize;
        self.histogram_values
            .get(i)
            .map(|h| (self.timestamps[i], h))
    }

    /// Go `Batch.AtFloatHistogram`.
    #[inline]
    pub fn at_float_histogram(&self) -> Option<(i64, &FloatHistogram)> {
        let i = self.index as usize;
        self.float_histogram_values
            .get(i)
            .map(|h| (self.timestamps[i], h))
    }

    /// Go `Batch.GetIteratorID`.
    #[inline]
    pub fn get_iterator_id(&self) -> i32 {
        self.iterator_ids[self.index as usize]
    }

    /// Go `Batch.SetIteratorID`.
    #[inline]
    pub fn set_iterator_id(&mut self, id: i32) {
        self.iterator_ids[self.index as usize] = id;
    }
}

/// Shared interface for encoded chunks (Go `chunk.EncodedChunk`).
pub trait EncodedChunk: std::fmt::Debug + Send + Sync {
    fn add(&mut self, sample: SamplePair) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError>;
    fn add_histogram(
        &mut self,
        timestamp: i64,
        histogram: &Histogram,
    ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError>;
    fn add_float_histogram(
        &mut self,
        timestamp: i64,
        histogram: &FloatHistogram,
    ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError>;
    fn new_iterator(&self, reuse: Option<Box<dyn Iterator>>) -> Box<dyn Iterator>;
    fn marshal(&self) -> Result<Vec<u8>, ChunkError>;
    fn marshal_to(&self, writer: &mut dyn std::io::Write) -> Result<(), ChunkError> {
        let bytes = self.marshal()?;
        writer
            .write_all(&bytes)
            .map_err(|e| ChunkError::UnsupportedMessage(e.to_string()))
    }
    fn unmarshal_from_buf(&mut self, buf: &[u8]) -> Result<(), ChunkError>;
    fn encoding(&self) -> crate::chunk::Encoding;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn as_bytes(&self) -> &[u8];
    fn clone_box(&self) -> Box<dyn EncodedChunk>;
}

impl Clone for Box<dyn EncodedChunk> {
    fn clone(&self) -> Self {
        self.clone_box()
    }
}

/// Shared iterator interface (Go `chunk.Iterator`).
pub trait Iterator: std::fmt::Debug + Send {
    fn scan(&mut self) -> ValueType;
    fn find_at_or_after(&mut self, time: i64) -> ValueType;
    fn value(&self) -> SamplePair;
    fn at_histogram(&mut self) -> (i64, Histogram);
    fn at_float_histogram(&mut self) -> (i64, FloatHistogram);
    fn at_histogram_ref(&self) -> Option<(i64, &Histogram)> {
        None
    }
    fn at_float_histogram_ref(&self) -> Option<(i64, &FloatHistogram)> {
        None
    }
    fn timestamp(&self) -> i64;
    fn at_st(&self) -> i64;
    fn batch(&mut self, size: usize, value_type: ValueType) -> Batch;
    fn err(&self) -> Option<ChunkError>;

    fn fill_float_samples(&mut self, dst: &mut [(i64, f64)], stop_after_t: i64) -> usize {
        let _ = (dst, stop_after_t);
        0
    }
}

/// Decoded iterator shared by all six Prometheus chunk wrappers.
#[derive(Clone, Debug)]
pub struct DecodedChunkIterator {
    values: DecodedValues,
    next_index: usize,
    current: Option<usize>,
    err: Option<ChunkError>,
}

impl DecodedChunkIterator {
    fn new(values: DecodedValues, _value_type: ValueType, err: Option<ChunkError>) -> Self {
        Self {
            values,
            next_index: 0,
            current: None,
            err,
        }
    }

    fn error(err: ChunkError) -> Self {
        Self {
            values: DecodedValues::Float(Vec::new()),
            next_index: 0,
            current: None,
            err: Some(err),
        }
    }

    #[inline]
    fn current_index(&self) -> Option<usize> {
        self.current.filter(|&i| i < self.values.len())
    }
}

impl Iterator for DecodedChunkIterator {
    fn scan(&mut self) -> ValueType {
        if self.err.is_some() || self.next_index >= self.values.len() {
            return ValueType::None;
        }
        self.current = Some(self.next_index);
        self.next_index += 1;
        self.values.value_type()
    }

    fn find_at_or_after(&mut self, time: i64) -> ValueType {
        if self.err.is_some() {
            return ValueType::None;
        }

        if let Some(idx) = self.current_index() {
            let cur_t = self.values.timestamp(idx);
            if cur_t == time {
                return self.values.value_type();
            }
            if cur_t > time {
                // Go's wrapper resets to a fresh iterator in this case so
                // FindAtOrAfter always returns the OLDEST value at or after
                // the requested time.
                self.next_index = 0;
                self.current = None;
            }
        }

        let len = self.values.len();
        if self.next_index >= len {
            return ValueType::None;
        }
        let found = match &self.values {
            DecodedValues::Float(v) => {
                self.next_index + v[self.next_index..].partition_point(|&(t, _)| t < time)
            }
            DecodedValues::FloatSt(v) => {
                self.next_index + v[self.next_index..].partition_point(|&(t, _, _)| t < time)
            }
            DecodedValues::Histogram(v) => {
                self.next_index + v[self.next_index..].partition_point(|(t, _, _)| *t < time)
            }
            DecodedValues::FloatHistogram(v) => {
                self.next_index + v[self.next_index..].partition_point(|(t, _, _)| *t < time)
            }
        };
        if found < len {
            self.current = Some(found);
            self.next_index = found + 1;
            self.values.value_type()
        } else {
            self.current = Some(len - 1);
            self.next_index = len;
            ValueType::None
        }
    }

    fn value(&self) -> SamplePair {
        let Some(idx) = self.current_index() else {
            return SamplePair {
                timestamp: 0,
                value: 0.0,
            };
        };
        match &self.values {
            DecodedValues::Float(v) => SamplePair {
                timestamp: v[idx].0,
                value: v[idx].1,
            },
            DecodedValues::FloatSt(v) => SamplePair {
                timestamp: v[idx].0,
                value: v[idx].1,
            },
            _ => panic!("no float value"),
        }
    }

    fn at_histogram(&mut self) -> (i64, Histogram) {
        let Some(idx) = self.current_index() else {
            panic!("cannot call xorIterator.AtHistogram");
        };
        match &self.values {
            DecodedValues::Histogram(v) => (v[idx].0, (*v[idx].2).clone()),
            _ => panic!("cannot call xorIterator.AtHistogram"),
        }
    }

    fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
        let Some(idx) = self.current_index() else {
            panic!("no float histogram");
        };
        match &self.values {
            DecodedValues::FloatHistogram(v) => (v[idx].0, (*v[idx].2).clone()),
            // The integer histogram iterator in Prometheus also supports
            // AtFloatHistogram by converting the integer histogram.
            DecodedValues::Histogram(v) => (v[idx].0, v[idx].2.to_float()),
            _ => panic!("no float histogram"),
        }
    }

    fn at_histogram_ref(&self) -> Option<(i64, &Histogram)> {
        let idx = self.current_index()?;
        match &self.values {
            DecodedValues::Histogram(v) => Some((v[idx].0, v[idx].2.as_ref())),
            _ => None,
        }
    }

    fn at_float_histogram_ref(&self) -> Option<(i64, &FloatHistogram)> {
        let idx = self.current_index()?;
        match &self.values {
            DecodedValues::FloatHistogram(v) => Some((v[idx].0, v[idx].2.as_ref())),
            _ => None,
        }
    }

    fn timestamp(&self) -> i64 {
        self.current_index()
            .map_or(0, |idx| self.values.timestamp(idx))
    }

    fn at_st(&self) -> i64 {
        self.current_index()
            .map_or(0, |idx| self.values.start_timestamp(idx))
    }

    fn batch(&mut self, size: usize, value_type: ValueType) -> Batch {
        let mut batch = Batch {
            value_type,
            index: 0,
            ..Default::default()
        };
        if size == 0 || value_type == ValueType::None || self.err.is_some() {
            return batch;
        }
        assert!(
            matches!(
                value_type,
                ValueType::Float | ValueType::Histogram | ValueType::FloatHistogram
            ),
            "invalid chunk encoding {value_type:?}"
        );

        let Some(mut current) = self.current else {
            return batch;
        };
        let len = self.values.len();
        let limit = size;
        while batch.length < limit && current < len {
            match (value_type, &self.values) {
                (ValueType::Float, DecodedValues::Float(v)) => {
                    batch.timestamps[batch.length] = v[current].0;
                    batch.values[batch.length] = v[current].1;
                }
                (ValueType::Float, DecodedValues::FloatSt(v)) => {
                    batch.timestamps[batch.length] = v[current].0;
                    batch.values[batch.length] = v[current].1;
                }
                (ValueType::Histogram, DecodedValues::Histogram(v)) => {
                    batch.timestamps[batch.length] = v[current].0;
                    batch.histogram_values.push((*v[current].2).clone());
                }
                (ValueType::FloatHistogram, DecodedValues::FloatHistogram(v)) => {
                    batch.timestamps[batch.length] = v[current].0;
                    batch.float_histogram_values.push((*v[current].2).clone());
                }
                _ => panic!(
                    "chunk encoding expected to be consistent in chunk start {:?} now {:?}",
                    value_type,
                    self.values.value_type()
                ),
            }
            batch.length += 1;

            if batch.length >= limit || current + 1 >= len {
                self.current = Some(current);
                self.next_index = current + 1;
                break;
            }
            current += 1;
            self.current = Some(current);
            self.next_index = current + 1;
        }
        batch
    }

    fn err(&self) -> Option<ChunkError> {
        self.err.clone()
    }
}

/// Lazy, allocation-free decoder for Prometheus XOR chunks.
///
/// Bit-for-bit equivalent to `chunkenc::XorIterator`, but owns its chunk so
/// it needs no lifetime and decodes samples only when asked for them.
#[derive(Clone, Debug)]
pub struct StreamingXorIterator {
    chunk: std::sync::Arc<chunkenc::EncodedChunk>,
    st: XorState,
}

#[derive(Clone, Debug)]
struct XorState {
    byte_pos: usize,
    bit_buf: u64,
    valid_bits: u8,
    num_total: u16,
    num_read: u16,
    leading: u8,
    trailing: u8,
    t: i64,
    val: f64,
    t_delta: u64,
    has_current: bool,
    err: Option<ChunkError>,
}

const XOR_HEADER_SIZE: usize = 2;

#[inline]
fn xor_data(chunk: &chunkenc::EncodedChunk) -> &[u8] {
    let b = chunk.as_bytes();
    if b.len() < XOR_HEADER_SIZE {
        &[]
    } else {
        &b[XOR_HEADER_SIZE..]
    }
}

#[inline(always)]
fn refill_inline(data: &[u8], byte_pos: &mut usize, bit_buf: &mut u64, valid_bits: &mut u8) {
    if *valid_bits >= 56 {
        return;
    }
    if *byte_pos + 8 <= data.len() {
        let mut w = [0u8; 8];
        w.copy_from_slice(&data[*byte_pos..*byte_pos + 8]);
        let w = u64::from_be_bytes(w);
        *bit_buf |= w >> *valid_bits;
        let consumed = (64 - *valid_bits) / 8;
        *byte_pos += usize::from(consumed);
        *valid_bits += consumed * 8;
    } else {
        while *valid_bits <= 56 && *byte_pos < data.len() {
            *bit_buf |= u64::from(data[*byte_pos]) << (56 - *valid_bits);
            *valid_bits += 8;
            *byte_pos += 1;
        }
    }
}

/// Reads `n` (1..=32) bits, refilling as needed.
#[inline(always)]
fn take_bits(
    data: &[u8],
    byte_pos: &mut usize,
    bit_buf: &mut u64,
    valid_bits: &mut u8,
    n: u8,
) -> Option<u64> {
    if *valid_bits < n {
        refill_inline(data, byte_pos, bit_buf, valid_bits);
        if *valid_bits < n {
            return None;
        }
    }
    let v = *bit_buf >> (64 - u32::from(n));
    *bit_buf <<= n;
    *valid_bits -= n;
    Some(v)
}

impl XorState {
    /// Register-local decode loop for samples with `num_read >= 2`. Calls
    /// `emit(t, value_bits)` per sample; stops when it returns `true`
    /// (returning `true`), at the end of the chunk, or on error.
    #[inline(always)]
    fn decode_run(&mut self, data: &[u8], mut emit: impl FnMut(i64, u64) -> bool) -> bool {
        debug_assert!(self.num_read >= 2);
        if self.err.is_some() {
            return false;
        }
        let mut byte_pos = self.byte_pos;
        let mut bit_buf = self.bit_buf;
        let mut valid_bits = self.valid_bits;
        let mut num_read = self.num_read;
        let num_total = self.num_total;
        let mut t = self.t;
        let mut val_bits = self.val.to_bits();
        let mut t_delta = self.t_delta;
        let mut leading = self.leading;
        let mut trailing = self.trailing;
        let mut err: Option<TsdbChunkError> = None;
        let mut stopped = false;
        let mut advanced = false;

        'outer: while num_read < num_total {
            if valid_bits < 56 {
                refill_inline(data, &mut byte_pos, &mut bit_buf, &mut valid_bits);
            }
            if valid_bits == 0 {
                err = Some(TsdbChunkError::UnexpectedEof);
                break 'outer;
            }
            if (bit_buf as i64) >= 0 {
                bit_buf <<= 1;
                valid_bits -= 1;
                t = t.wrapping_add(t_delta as i64);
            } else {
                let top = bit_buf >> 60;
                let (ctl, sz): (u8, u8) = if top & 0b0100 == 0 {
                    (2, 14)
                } else if top & 0b0010 == 0 {
                    (3, 17)
                } else if top & 0b0001 == 0 {
                    (4, 20)
                } else {
                    (4, 64)
                };
                let dod: i64 = if sz == 64 {
                    bit_buf <<= 4;
                    valid_bits -= 4;
                    let Some(hi) =
                        take_bits(data, &mut byte_pos, &mut bit_buf, &mut valid_bits, 32)
                    else {
                        err = Some(TsdbChunkError::UnexpectedEof);
                        break 'outer;
                    };
                    let Some(lo) =
                        take_bits(data, &mut byte_pos, &mut bit_buf, &mut valid_bits, 32)
                    else {
                        err = Some(TsdbChunkError::UnexpectedEof);
                        break 'outer;
                    };
                    ((hi << 32) | lo) as i64
                } else {
                    let need = ctl + sz;
                    if valid_bits < need {
                        err = Some(TsdbChunkError::UnexpectedEof);
                        break 'outer;
                    }
                    let mut bits = (bit_buf << ctl) >> (64 - u32::from(sz));
                    bit_buf <<= need;
                    valid_bits -= need;
                    if bits > (1u64 << (sz - 1)) {
                        bits = bits.wrapping_sub(1u64 << sz);
                    }
                    bits as i64
                };
                t_delta = (t_delta as i64).wrapping_add(dod) as u64;
                t = t.wrapping_add(t_delta as i64);
            }

            if valid_bits < 16 {
                refill_inline(data, &mut byte_pos, &mut bit_buf, &mut valid_bits);
            }
            if valid_bits == 0 {
                err = Some(TsdbChunkError::UnexpectedEof);
                break 'outer;
            }
            if (bit_buf as i64) >= 0 {
                bit_buf <<= 1;
                valid_bits -= 1;
            } else {
                if valid_bits < 2 {
                    err = Some(TsdbChunkError::UnexpectedEof);
                    break 'outer;
                }
                let mbits: u8;
                if (bit_buf & (1u64 << 62)) == 0 {
                    bit_buf <<= 2;
                    valid_bits -= 2;
                    let used = u16::from(leading) + u16::from(trailing);
                    if used >= 64 {
                        err = Some(TsdbChunkError::InvalidChunk);
                        break 'outer;
                    }
                    mbits = (64 - used) as u8;
                } else {
                    if valid_bits < 13 {
                        err = Some(TsdbChunkError::UnexpectedEof);
                        break 'outer;
                    }
                    let nl = ((bit_buf << 2) >> 59) as u8;
                    let mut mb = ((bit_buf << 7) >> 58) as u8;
                    bit_buf <<= 13;
                    valid_bits -= 13;
                    if mb == 0 {
                        mb = 64;
                    }
                    let used = u16::from(nl) + u16::from(mb);
                    if used > 64 {
                        err = Some(TsdbChunkError::InvalidChunk);
                        break 'outer;
                    }
                    let nt = (64 - used) as u8;
                    leading = nl;
                    trailing = nt;
                    mbits = mb;
                }
                let v: u64;
                if mbits <= 56 {
                    if valid_bits < mbits {
                        refill_inline(data, &mut byte_pos, &mut bit_buf, &mut valid_bits);
                        if valid_bits < mbits {
                            err = Some(TsdbChunkError::UnexpectedEof);
                            break 'outer;
                        }
                    }
                    v = bit_buf >> (64 - u32::from(mbits));
                    bit_buf <<= mbits;
                    valid_bits -= mbits;
                } else {
                    let Some(hi) = take_bits(
                        data,
                        &mut byte_pos,
                        &mut bit_buf,
                        &mut valid_bits,
                        mbits - 32,
                    ) else {
                        err = Some(TsdbChunkError::UnexpectedEof);
                        break 'outer;
                    };
                    let Some(lo) =
                        take_bits(data, &mut byte_pos, &mut bit_buf, &mut valid_bits, 32)
                    else {
                        err = Some(TsdbChunkError::UnexpectedEof);
                        break 'outer;
                    };
                    v = (hi << 32) | lo;
                }
                val_bits ^= v << trailing;
            }

            num_read += 1;
            advanced = true;
            if emit(t, val_bits) {
                stopped = true;
                break 'outer;
            }
        }

        self.byte_pos = byte_pos;
        self.bit_buf = bit_buf;
        self.valid_bits = valid_bits;
        self.num_read = num_read;
        self.t = t;
        self.val = f64::from_bits(val_bits);
        self.t_delta = t_delta;
        self.leading = leading;
        self.trailing = trailing;
        if advanced {
            self.has_current = true;
        }
        if let Some(e) = err {
            self.err = Some(ChunkError::from(e));
        }
        stopped
    }

    fn new(chunk: &chunkenc::EncodedChunk) -> Self {
        let mut st = Self {
            byte_pos: 0,
            bit_buf: 0,
            valid_bits: 0,
            num_total: 0,
            num_read: 0,
            leading: 0,
            trailing: 0,
            t: i64::MIN,
            val: 0.0,
            t_delta: 0,
            has_current: false,
            err: None,
        };
        st.rewind(chunk);
        st
    }

    fn rewind(&mut self, chunk: &chunkenc::EncodedChunk) {
        let b = chunk.as_bytes();
        self.num_total = if b.len() < XOR_HEADER_SIZE {
            0
        } else {
            u16::from_be_bytes([b[0], b[1]])
        };
        self.byte_pos = 0;
        self.bit_buf = 0;
        self.valid_bits = 0;
        self.num_read = 0;
        self.leading = 0;
        self.trailing = 0;
        self.t = i64::MIN;
        self.val = 0.0;
        self.t_delta = 0;
        self.has_current = false;
    }

    #[inline(always)]
    fn refill(&mut self, data: &[u8]) {
        refill_inline(data, &mut self.byte_pos, &mut self.bit_buf, &mut self.valid_bits);
    }

    #[inline]
    fn read_bits(&mut self, nbits: u8, data: &[u8]) -> Result<u64, TsdbChunkError> {
        if nbits == 0 {
            return Ok(0);
        }
        if nbits > 32 {
            let hi = self.read_bits(nbits - 32, data)?;
            let lo = self.read_bits(32, data)?;
            return Ok((hi << 32) | lo);
        }
        if self.valid_bits < nbits {
            self.refill(data);
            if self.valid_bits < nbits {
                return Err(TsdbChunkError::UnexpectedEof);
            }
        }
        let v = self.bit_buf >> (64 - u32::from(nbits));
        self.bit_buf <<= nbits;
        self.valid_bits -= nbits;
        Ok(v)
    }

    #[inline]
    fn read_bit(&mut self, data: &[u8]) -> Result<bool, TsdbChunkError> {
        if self.valid_bits == 0 {
            self.refill(data);
            if self.valid_bits == 0 {
                return Err(TsdbChunkError::UnexpectedEof);
            }
        }
        let b = (self.bit_buf >> 63) != 0;
        self.bit_buf <<= 1;
        self.valid_bits -= 1;
        Ok(b)
    }

    fn read_uvarint(&mut self, data: &[u8]) -> Result<u64, TsdbChunkError> {
        let mut x = 0u64;
        let mut s = 0u32;
        for _ in 0..10 {
            let byt = self.read_bits(8, data)? as u8;
            if byt < 0x80 {
                if s >= 64 || (s == 63 && byt > 1) {
                    return Err(TsdbChunkError::UnexpectedEof);
                }
                return Ok(x | (u64::from(byt) << s));
            }
            x |= u64::from(byt & 0x7f) << s;
            s += 7;
        }
        Err(TsdbChunkError::UnexpectedEof)
    }

    fn read_varint(&mut self, data: &[u8]) -> Result<i64, TsdbChunkError> {
        let ux = self.read_uvarint(data)?;
        let x = (ux >> 1) as i64;
        Ok(if (ux & 1) != 0 { !x } else { x })
    }

    fn read_value(&mut self, data: &[u8]) -> Result<(), TsdbChunkError> {
        if !self.read_bit(data)? {
            return Ok(());
        }
        let (new_trailing, mbits) = if !self.read_bit(data)? {
            let Some(mb) = 64u8
                .checked_sub(self.leading)
                .and_then(|r| r.checked_sub(self.trailing))
            else {
                return Err(TsdbChunkError::InvalidChunk);
            };
            if mb == 0 {
                return Err(TsdbChunkError::InvalidChunk);
            }
            (self.trailing, mb)
        } else {
            let nl = self.read_bits(5, data)? as u8;
            let mut mb = self.read_bits(6, data)? as u8;
            if mb == 0 {
                mb = 64;
            }
            let Some(nt) = 64u8.checked_sub(nl).and_then(|r| r.checked_sub(mb)) else {
                return Err(TsdbChunkError::InvalidChunk);
            };
            self.leading = nl;
            self.trailing = nt;
            (nt, mb)
        };
        let bits = self.read_bits(mbits, data)?;
        self.val = f64::from_bits(self.val.to_bits() ^ (bits << new_trailing));
        Ok(())
    }

    fn decode_next(&mut self, data: &[u8]) -> Result<bool, TsdbChunkError> {
        if self.num_read == self.num_total {
            return Ok(false);
        }
        if self.num_read == 0 {
            let t = self.read_varint(data)?;
            let v_bits = self.read_bits(64, data)?;
            self.t = t;
            self.val = f64::from_bits(v_bits);
            self.num_read += 1;
            return Ok(true);
        }
        if self.num_read == 1 {
            let t_delta = self.read_uvarint(data)?;
            self.t_delta = t_delta;
            self.t = self.t.wrapping_add(t_delta as i64);
            self.read_value(data)?;
            self.num_read += 1;
            return Ok(true);
        }

        let mut d: u8 = 0;
        for _ in 0..4 {
            d <<= 1;
            if !self.read_bit(data)? {
                break;
            }
            d |= 1;
        }
        let mut sz: u8 = 0;
        let mut dod: i64 = 0;
        match d {
            0b0 => {}
            0b10 => sz = 14,
            0b110 => sz = 17,
            0b1110 => sz = 20,
            _ => dod = self.read_bits(64, data)? as i64,
        }
        if sz != 0 {
            let mut bits = self.read_bits(sz, data)?;
            if bits > (1u64 << (sz - 1)) {
                bits = bits.wrapping_sub(1u64 << sz);
            }
            dod = bits as i64;
        }
        self.t_delta = (self.t_delta as i64).wrapping_add(dod) as u64;
        self.t = self.t.wrapping_add(self.t_delta as i64);
        self.read_value(data)?;
        self.num_read += 1;
        Ok(true)
    }

    /// Advances to the next sample; `false` at the end or on error.
    #[inline]
    fn advance_with_data(&mut self, data: &[u8]) -> bool {
        if self.err.is_some() {
            return false;
        }
        match self.decode_next(data) {
            Ok(true) => {
                self.has_current = true;
                true
            }
            Ok(false) => false,
            Err(e) => {
                self.err = Some(ChunkError::from(e));
                false
            }
        }
    }
}

impl StreamingXorIterator {
    pub fn new(chunk: std::sync::Arc<chunkenc::EncodedChunk>) -> Self {
        let st = XorState::new(&chunk);
        Self { chunk, st }
    }

    fn rewind(&mut self) {
        self.st.rewind(&self.chunk);
    }
}

impl Iterator for StreamingXorIterator {
    fn scan(&mut self) -> ValueType {
        if self.st.advance_with_data(xor_data(&self.chunk)) {
            ValueType::Float
        } else {
            ValueType::None
        }
    }

    fn find_at_or_after(&mut self, time: i64) -> ValueType {
        if self.st.err.is_some() {
            return ValueType::None;
        }
        if self.st.has_current {
            if self.st.t == time {
                return ValueType::Float;
            }
            if self.st.t > time {
                self.rewind();
            }
        }
        let data = xor_data(&self.chunk);
        while self.st.num_read < 2 {
            if !self.st.advance_with_data(data) {
                return ValueType::None;
            }
            if self.st.t >= time {
                return ValueType::Float;
            }
        }
        if self.st.decode_run(data, |t, _| t >= time) {
            ValueType::Float
        } else {
            ValueType::None
        }
    }

    fn fill_float_samples(&mut self, dst: &mut [(i64, f64)], stop_after_t: i64) -> usize {
        let data = xor_data(&self.chunk);
        let mut n = 0;
        while n < dst.len() && self.st.num_read < 2 {
            if !self.st.advance_with_data(data) {
                return n;
            }
            dst[n] = (self.st.t, self.st.val);
            n += 1;
            if self.st.t >= stop_after_t {
                return n;
            }
        }
        if n < dst.len() {
            let cap = dst.len();
            self.st.decode_run(data, |t, vb| {
                dst[n] = (t, f64::from_bits(vb));
                n += 1;
                n == cap || t >= stop_after_t
            });
        }
        n
    }

    fn value(&self) -> SamplePair {
        if !self.st.has_current {
            return SamplePair {
                timestamp: 0,
                value: 0.0,
            };
        }
        SamplePair {
            timestamp: self.st.t,
            value: self.st.val,
        }
    }

    fn at_histogram(&mut self) -> (i64, Histogram) {
        panic!("cannot call xorIterator.AtHistogram");
    }

    fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
        panic!("no float histogram");
    }

    fn timestamp(&self) -> i64 {
        if self.st.has_current {
            self.st.t
        } else {
            0
        }
    }

    fn at_st(&self) -> i64 {
        0
    }

    fn batch(&mut self, size: usize, value_type: ValueType) -> Batch {
        let mut batch = Batch {
            value_type,
            index: 0,
            ..Default::default()
        };
        if size == 0 || value_type == ValueType::None || self.st.err.is_some() {
            return batch;
        }
        assert!(
            matches!(
                value_type,
                ValueType::Float | ValueType::Histogram | ValueType::FloatHistogram
            ),
            "invalid chunk encoding {value_type:?}"
        );
        if !self.st.has_current {
            return batch;
        }
        assert!(
            value_type == ValueType::Float,
            "chunk encoding expected to be consistent in chunk start {:?} now {:?}",
            value_type,
            ValueType::Float
        );
        let data = xor_data(&self.chunk);
        loop {
            batch.timestamps[batch.length] = self.st.t;
            batch.values[batch.length] = self.st.val;
            batch.length += 1;
            if batch.length >= size || !self.st.advance_with_data(data) {
                break;
            }
        }
        batch
    }

    fn err(&self) -> Option<ChunkError> {
        self.st.err.clone()
    }
}

/// Error iterator matching Go `chunk.ErrorIterator`.
#[derive(Debug, Clone)]
pub struct ErrorIterator {
    message: String,
}

impl ErrorIterator {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl Iterator for ErrorIterator {
    fn scan(&mut self) -> ValueType {
        ValueType::None
    }
    fn find_at_or_after(&mut self, _time: i64) -> ValueType {
        ValueType::None
    }
    fn value(&self) -> SamplePair {
        panic!("no values")
    }
    fn at_histogram(&mut self) -> (i64, Histogram) {
        panic!("no integer histograms")
    }
    fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
        panic!("no float histograms")
    }
    fn timestamp(&self) -> i64 {
        panic!("no samples")
    }
    fn at_st(&self) -> i64 {
        panic!("no samples")
    }
    fn batch(&mut self, _size: usize, _value_type: ValueType) -> Batch {
        panic!("no values")
    }
    fn err(&self) -> Option<ChunkError> {
        Some(ChunkError::Iterator(self.message.clone()))
    }
}

fn decode_error(err: TsdbChunkError) -> Box<dyn Iterator> {
    Box::new(DecodedChunkIterator::error(ChunkError::from(err)))
}

fn decode_chunk(
    chunk: &chunkenc::EncodedChunk,
) -> Result<(DecodedValues, ValueType), TsdbChunkError> {
    use chunkenc::EncodedChunk as C;
    let cap = chunk.num_samples();
    match chunk {
        C::Xor(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, value)) = it.next_sample()? {
                values.push((timestamp, value));
            }
            Ok((DecodedValues::Float(values), ValueType::Float))
        }
        C::Xor2(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, value)) = it.next_sample()? {
                values.push((timestamp, value, it.at_st()));
            }
            Ok((DecodedValues::FloatSt(values), ValueType::Float))
        }
        C::Histogram(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_histogram()? {
                values.push((timestamp, 0, Box::new(histogram)));
            }
            Ok((DecodedValues::Histogram(values), ValueType::Histogram))
        }
        C::HistogramSt(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_histogram()? {
                values.push((timestamp, it.at_st(), Box::new(histogram)));
            }
            Ok((DecodedValues::Histogram(values), ValueType::Histogram))
        }
        C::FloatHistogram(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_float_histogram()? {
                values.push((timestamp, 0, Box::new(histogram)));
            }
            Ok((DecodedValues::FloatHistogram(values), ValueType::FloatHistogram))
        }
        C::FloatHistogramSt(c) => {
            let mut values = Vec::with_capacity(cap);
            let mut it = c.iter();
            while let Some((timestamp, histogram)) = it.next_float_histogram()? {
                values.push((timestamp, it.at_st(), Box::new(histogram)));
            }
            Ok((DecodedValues::FloatHistogram(values), ValueType::FloatHistogram))
        }
    }
}

pub(crate) fn decoded_iterator(chunk: &chunkenc::EncodedChunk) -> Box<dyn Iterator> {
    match decode_chunk(chunk) {
        Ok((values, value_type)) => Box::new(DecodedChunkIterator::new(values, value_type, None)),
        Err(err) => decode_error(err),
    }
}

pub(crate) fn new_decoded_iterator(chunk: &chunkenc::EncodedChunk) -> Box<dyn Iterator> {
    decoded_iterator(chunk)
}

#[cfg(test)]
mod streaming_xor_tests {
    use super::*;
    use std::sync::Arc;

    const STALE_NAN: u64 = 0x7ff0_0000_0000_0002;

    fn build(samples: &[(i64, f64)]) -> Arc<chunkenc::EncodedChunk> {
        let mut c = chunkenc::XorChunk::new();
        {
            let mut app = c.appender().unwrap();
            for &(t, v) in samples {
                app.append(0, t, v).unwrap();
            }
        }
        Arc::new(chunkenc::EncodedChunk::Xor(c))
    }

    fn truncated(full: &chunkenc::EncodedChunk, len: usize) -> Arc<chunkenc::EncodedChunk> {
        Arc::new(chunkenc::EncodedChunk::Xor(chunkenc::XorChunk::from_bytes(
            full.as_bytes()[..len].to_vec(),
        )))
    }

    fn datasets() -> Vec<Vec<(i64, f64)>> {
        let mut out = vec![
            vec![],
            vec![(1000, 1.5)],
            vec![(1000, 1.5), (2000, 2.5)],
            (0..120).map(|i| (i * 15_000, i as f64)).collect(),
            (0..120)
                .map(|i| (1_700_000_000_000 + i * 1000 + (i * i) % 7, (i as f64).sin()))
                .collect(),
            vec![
                (-5_000_000_000, 1.0),
                (-4_999_999_999, 1.0),
                (-4_000_000_000, 2.0),
                (10, 3.0),
                (3_000_000_000_000, 4.0),
                (3_000_000_000_001, 4.0),
                (i64::MAX / 4, 5.0),
            ],
            vec![
                (1, f64::NAN),
                (2, f64::from_bits(STALE_NAN)),
                (3, 0.0),
                (4, f64::INFINITY),
                (5, f64::NEG_INFINITY),
                (6, -0.0),
                (7, f64::MIN_POSITIVE),
            ],
        ];
        out.push(
            (0..50)
                .map(|i| (i * 10 + if i % 9 == 0 { 100_000 } else { 0 }, (i % 3) as f64))
                .scan(i64::MIN, |last, (t, v)| {
                    let t = t.max(last.saturating_add(1));
                    *last = t;
                    Some((t, v))
                })
                .collect(),
        );
        out
    }

    fn bits(sp: SamplePair) -> (i64, u64) {
        (sp.timestamp, sp.value.to_bits())
    }

    #[test]
    fn scan_matches_xor_iterator_and_decoded() {
        for samples in datasets() {
            let chunk = build(&samples);
            let mut s = StreamingXorIterator::new(Arc::clone(&chunk));
            let mut d = decoded_iterator(&chunk);
            let mut got = Vec::new();
            while s.scan() == ValueType::Float {
                assert_eq!(d.scan(), ValueType::Float);
                assert_eq!(bits(s.value()), bits(d.value()));
                assert_eq!(s.timestamp(), d.timestamp());
                assert_eq!(s.at_st(), 0);
                got.push(bits(s.value()));
            }
            assert_eq!(d.scan(), ValueType::None);
            assert!(s.err().is_none());
            let want: Vec<_> = samples.iter().map(|&(t, v)| (t, v.to_bits())).collect();
            assert_eq!(got, want);
            assert_eq!(s.scan(), ValueType::None);
        }
    }

    #[test]
    fn find_at_or_after_matches_decoded() {
        for samples in datasets() {
            let chunk = build(&samples);
            let mut times: Vec<i64> = vec![i64::MIN, -1, 0, i64::MAX];
            for &(t, _) in &samples {
                times.extend([t - 1, t, t + 1]);
            }
            // Fresh iterator per time.
            for &t in &times {
                let mut s = StreamingXorIterator::new(Arc::clone(&chunk));
                let mut d = decoded_iterator(&chunk);
                assert_eq!(s.find_at_or_after(t), d.find_at_or_after(t), "t={t}");
                assert_eq!(s.timestamp(), d.timestamp(), "t={t}");
                assert_eq!(bits(s.value()), bits(d.value()), "t={t}");
            }
            // Same iterator, increasing then decreasing seeks, mixed with scans.
            let mut s = StreamingXorIterator::new(Arc::clone(&chunk));
            let mut d = decoded_iterator(&chunk);
            let mut seq = times.clone();
            seq.sort();
            let mut rev = seq.clone();
            rev.reverse();
            seq.extend(rev);
            for (i, &t) in seq.iter().enumerate() {
                assert_eq!(s.find_at_or_after(t), d.find_at_or_after(t), "t={t}");
                assert_eq!(s.timestamp(), d.timestamp(), "t={t}");
                assert_eq!(bits(s.value()), bits(d.value()), "t={t}");
                if i % 3 == 0 {
                    assert_eq!(s.scan(), d.scan());
                    assert_eq!(s.timestamp(), d.timestamp());
                    assert_eq!(bits(s.value()), bits(d.value()));
                }
            }
        }
    }

    #[test]
    fn batch_matches_decoded() {
        for samples in datasets() {
            let chunk = build(&samples);
            for size in [1usize, 5, BATCH_SIZE] {
                let mut s = StreamingXorIterator::new(Arc::clone(&chunk));
                let mut d = decoded_iterator(&chunk);
                loop {
                    let (vs, vd) = (s.scan(), d.scan());
                    assert_eq!(vs, vd);
                    if vs == ValueType::None {
                        break;
                    }
                    let bs = s.batch(size, vs);
                    let bd = d.batch(size, vd);
                    assert_eq!(bs.length, bd.length);
                    assert_eq!(bs.index, bd.index);
                    for i in 0..bs.length {
                        assert_eq!(bs.timestamps[i], bd.timestamps[i]);
                        assert_eq!(bs.values[i].to_bits(), bd.values[i].to_bits());
                    }
                    assert_eq!(s.timestamp(), d.timestamp());
                }
            }
        }
        let mut s = StreamingXorIterator::new(build(&[(1, 1.0)]));
        assert_eq!(s.batch(0, ValueType::Float).length, 0);
        assert_eq!(s.batch(4, ValueType::None).length, 0);
        assert_eq!(s.batch(4, ValueType::Float).length, 0);
    }

    #[test]
    fn truncated_chunks_match_tsdb_iterator_error_behaviour() {
        for samples in datasets() {
            let full = build(&samples);
            let len = full.as_bytes().len();
            for cut in 0..len {
                let chunk = truncated(&full, cut);
                let chunkenc::EncodedChunk::Xor(x) = &*chunk else {
                    unreachable!()
                };
                let mut want = Vec::new();
                let mut want_err = None;
                let mut it = x.iter();
                loop {
                    match it.next_sample() {
                        Ok(Some((t, v))) => want.push((t, v.to_bits())),
                        Ok(None) => break,
                        Err(e) => {
                            want_err = Some(ChunkError::from(e));
                            break;
                        }
                    }
                }
                let mut s = StreamingXorIterator::new(Arc::clone(&chunk));
                let mut got = Vec::new();
                while s.scan() == ValueType::Float {
                    got.push(bits(s.value()));
                }
                assert_eq!(got, want, "cut={cut}");
                assert_eq!(s.err(), want_err, "cut={cut}");
                assert_eq!(s.find_at_or_after(0), ValueType::None);
            }
        }
    }

    #[test]
    fn not_set_and_wrapper_use_streaming_iterator() {
        use crate::chunk::PrometheusXorChunk;
        let mut c = PrometheusXorChunk::new();
        assert!(c.new_iterator(None).err().is_some());
        for i in 0..120 {
            c.add(SamplePair {
                timestamp: i * 1000,
                value: i as f64,
            })
            .unwrap();
        }
        let mut it = c.new_iterator(None);
        let mut n = 0;
        while it.scan() == ValueType::Float {
            assert_eq!(it.value().timestamp, n * 1000);
            n += 1;
        }
        assert_eq!(n, 120);
        assert!(it.err().is_none());
    }

    #[test]
    fn fill_float_samples_matches_scan() {
        for samples in datasets() {
            let chunk = build(&samples);
            for cap in [1usize, 3, 12, 500] {
                for stop in [i64::MIN, 15_000 * 5, i64::MAX] {
                    let mut a = StreamingXorIterator::new(Arc::clone(&chunk));
                    let mut want = Vec::new();
                    while a.scan() == ValueType::Float {
                        let v = a.value();
                        want.push((v.timestamp, v.value.to_bits()));
                        if v.timestamp >= stop && want.len() % cap == 0 {
                            break;
                        }
                    }
                    let mut b = StreamingXorIterator::new(Arc::clone(&chunk));
                    let mut got = Vec::new();
                    let mut dst = vec![(0i64, 0f64); cap];
                    loop {
                        let n = b.fill_float_samples(&mut dst, stop);
                        if n == 0 {
                            break;
                        }
                        got.extend(dst[..n].iter().map(|&(t, v)| (t, v.to_bits())));
                        if n < cap || dst[n - 1].0 >= stop {
                            break;
                        }
                    }
                    assert!(got.len() <= samples.len());
                    for (g, s) in got.iter().zip(samples.iter()) {
                        assert_eq!(*g, (s.0, s.1.to_bits()));
                    }
                    if stop == i64::MAX {
                        assert_eq!(got.len(), samples.len(), "cap={cap}");
                        assert!(b.err().is_none());
                    }
                    let _ = want;
                }
            }
        }
    }

    #[test]
    fn fill_float_samples_truncated_sets_error() {
        let full = build(&(0..50).map(|i| (i * 1000, i as f64 * 1.1)).collect::<Vec<_>>());
        let cut = truncated(&full, full.as_bytes().len() - 3);
        let mut it = StreamingXorIterator::new(cut);
        let mut dst = [(0i64, 0f64); 64];
        let n = it.fill_float_samples(&mut dst, i64::MAX);
        assert!(n < 50);
        assert!(it.err().is_some());
    }

    #[test]
    fn new_from_encoding_id_and_bytes_roundtrip() {
        use crate::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
        let chunk = build(&[(1, 1.0), (2, 2.0)]);
        let c = new_from_encoding_id_and_bytes(4, chunk.as_bytes()).unwrap();
        assert_eq!(c.len(), 2);
        assert_eq!(c.as_bytes(), chunk.as_bytes());
        assert_eq!(
            new_from_encoding_id_and_bytes(99, &[]).unwrap_err().to_string(),
            "unknown chunk encoding: 99"
        );
    }
}
