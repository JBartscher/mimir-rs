//! Ported from github.com/grafana/mimir/pkg/storegateway/snappy_gob_codec.go
//!
//! Cache entries use Go's encoding/gob wire format so Go and Rust
//! store-gateways can share the same Memcached entries. The "gob:" prefix and
//! snappy framing match the upstream implementation.

use std::collections::BTreeMap;
use std::sync::RwLock;

use serde::de::{
    self, DeserializeOwned, DeserializeSeed, EnumAccess, IntoDeserializer, MapAccess, SeqAccess,
    VariantAccess, Visitor,
};
use serde::ser::{
    self, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant, SerializeTuple,
    SerializeTupleStruct, SerializeTupleVariant,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const GOB_CODEC_PREFIX: &[u8] = b"gob:";
#[allow(non_upper_case_globals)]
pub const gobCodecPrefix: &[u8] = GOB_CODEC_PREFIX;

#[derive(Debug, Error)]
pub enum SnappyGobError {
    #[error("snappy decode: {0}")]
    SnappyDecode(#[from] snap::Error),
    #[error("no gob codec prefix")]
    NoGobCodecPrefix,
    #[error("gob encode: {0}")]
    GobEncode(String),
    #[error("gob decode: {0}")]
    GobDecode(String),
    #[error("data too large")]
    DataTooLarge,
}

impl ser::Error for SnappyGobError {
    fn custom<T: std::fmt::Display>(msg: T) -> Self {
        SnappyGobError::GobEncode(msg.to_string())
    }
}

impl de::Error for SnappyGobError {
    fn custom<T: std::fmt::Display>(msg: T) -> Self {
        SnappyGobError::GobDecode(msg.to_string())
    }
}

pub type SnappyGobResult<T> = Result<T, SnappyGobError>;

/// Go snappy.MaxEncodedLen equivalent. Kept separate so tests can force the
/// oversized-input path deterministically.
pub fn snappy_max_encoded_len(src_len: usize) -> isize {
    let n = src_len as u64;
    if n > 0xffff_ffff {
        return -1;
    }
    let n = 32 + n + n / 6;
    if n > 0xffff_ffff {
        -1
    } else {
        n as isize
    }
}

pub fn snappy_encoding_check_fn(src_len: usize) -> isize {
    snappy_max_encoded_len(src_len)
}

fn default_snappy_encoding_check(src_len: usize) -> isize {
    snappy_encoding_check_fn(src_len)
}

static SNAPPY_ENCODING_CHECK: RwLock<Option<fn(usize) -> isize>> = RwLock::new(None);

fn read_encoding_check() -> Option<fn(usize) -> isize> {
    match SNAPPY_ENCODING_CHECK.read() {
        Ok(guard) => *guard,
        Err(poisoned) => *poisoned.into_inner(),
    }
}

pub fn set_snappy_encoding_check_fn(check: fn(usize) -> isize) -> fn(usize) -> isize {
    let previous = {
        let mut guard = match SNAPPY_ENCODING_CHECK.write() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.replace(check)
    };
    previous.unwrap_or(default_snappy_encoding_check)
}

fn encoding_check(src_len: usize) -> isize {
    read_encoding_check().unwrap_or(default_snappy_encoding_check)(src_len)
}

pub fn encode_snappy_gob<T: Serialize + ?Sized>(value: &T) -> SnappyGobResult<Vec<u8>> {
    encode_snappy_gob_with_check(value, encoding_check)
}

pub fn encode_snappy_gob_with_check<T: Serialize + ?Sized>(
    value: &T,
    check: impl FnOnce(usize) -> isize,
) -> SnappyGobResult<Vec<u8>> {
    let value = value.serialize(GobSerializer)?;
    let mut raw = Vec::from(GOB_CODEC_PREFIX);
    encode_gob_stream(&value, &mut raw)?;
    if check(raw.len()) == -1 {
        return Err(SnappyGobError::DataTooLarge);
    }
    Ok(snap::raw::Encoder::new().compress_vec(&raw)?)
}

pub fn decode_snappy_gob<T: DeserializeOwned>(input: &[u8], value: &mut T) -> SnappyGobResult<()> {
    let decoded = snap::raw::Decoder::new().decompress_vec(input)?;
    let payload = decoded
        .strip_prefix(GOB_CODEC_PREFIX)
        .ok_or(SnappyGobError::NoGobCodecPrefix)?;
    let gob_value = decode_gob_stream(payload)?;
    *value = T::deserialize(GobDeserializer { value: gob_value })?;
    Ok(())
}

#[allow(non_snake_case)]
pub fn encodeSnappyGob<T: Serialize + ?Sized>(value: &T) -> SnappyGobResult<Vec<u8>> {
    encode_snappy_gob(value)
}

#[allow(non_snake_case)]
pub fn decodeSnappyGob<T: DeserializeOwned>(input: &[u8], value: &mut T) -> SnappyGobResult<()> {
    decode_snappy_gob(input, value)
}

// Go gob builtin type ids.
const ID_BOOL: u64 = 1;
const ID_INT: u64 = 2;
const ID_UINT: u64 = 3;
const ID_FLOAT: u64 = 4;
const ID_BYTES: u64 = 5;
const ID_STRING: u64 = 6;
const ID_INTERFACE: u64 = 8;
const FIRST_USER_ID: u64 = 64;

#[derive(Clone, Debug, PartialEq)]
enum GobValue {
    Nil,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Bytes(Vec<u8>),
    String(String),
    Struct {
        name: String,
        fields: Vec<(String, GobValue)>,
    },
    Seq(Vec<GobValue>),
    Map(Vec<(GobValue, GobValue)>),
}

#[derive(Clone, Debug)]
struct StructField {
    name: String,
    type_id: u64,
}

#[derive(Clone, Debug)]
enum GobType {
    Array {
        name: String,
        elem: u64,
        len: u64,
    },
    Slice {
        name: String,
        elem: u64,
    },
    Struct {
        name: String,
        fields: Vec<StructField>,
    },
    Map {
        name: String,
        key: u64,
        elem: u64,
    },
}

#[derive(Default)]
struct TypeRegistry {
    types: BTreeMap<u64, GobType>,
    ids: BTreeMap<String, u64>,
    next_id: u64,
}

impl TypeRegistry {
    fn new() -> Self {
        Self {
            types: BTreeMap::new(),
            ids: BTreeMap::new(),
            next_id: FIRST_USER_ID,
        }
    }

    fn reserve(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    fn insert(&mut self, id: u64, key: String, ty: GobType) {
        self.ids.insert(key, id);
        self.types.insert(id, ty);
    }

    fn id_for_key(&self, key: &str) -> Option<u64> {
        self.ids.get(key).copied()
    }
}

fn type_key_for_value(value: &GobValue) -> String {
    match value {
        GobValue::Nil => "nil".to_string(),
        GobValue::Bool(_) => "bool".to_string(),
        GobValue::Int(_) => "int".to_string(),
        GobValue::Uint(_) => "uint".to_string(),
        GobValue::Float(_) => "float".to_string(),
        GobValue::Bytes(_) => "bytes".to_string(),
        GobValue::String(_) => "string".to_string(),
        GobValue::Struct { name, fields } => {
            let mut key = format!("struct:{name}{{");
            for (field_name, value) in fields {
                key.push_str(field_name);
                key.push(':');
                key.push_str(&type_key_for_value(value));
                key.push(';');
            }
            key.push('}');
            key
        }
        GobValue::Seq(values) => {
            let elem = values.first().map(type_key_for_value).unwrap_or_default();
            format!("slice[{elem}]")
        }
        GobValue::Map(entries) => {
            let (key, value) = entries
                .first()
                .map(|(k, v)| (type_key_for_value(k), type_key_for_value(v)))
                .unwrap_or_default();
            format!("map[{key}]{value}")
        }
    }
}

fn ensure_type(value: &GobValue, registry: &mut TypeRegistry) -> u64 {
    match value {
        GobValue::Nil => ID_INTERFACE,
        GobValue::Bool(_) => ID_BOOL,
        GobValue::Int(_) => ID_INT,
        GobValue::Uint(_) => ID_UINT,
        GobValue::Float(_) => ID_FLOAT,
        GobValue::Bytes(_) => ID_BYTES,
        GobValue::String(_) => ID_STRING,
        GobValue::Struct { name, fields } => {
            let key = type_key_for_value(value);
            if let Some(id) = registry.id_for_key(&key) {
                return id;
            }
            let id = registry.reserve();
            let mut struct_fields = Vec::with_capacity(fields.len());
            for (field_name, field_value) in fields {
                let type_id = ensure_type(field_value, registry);
                struct_fields.push(StructField {
                    name: field_name.clone(),
                    type_id,
                });
            }
            registry.insert(
                id,
                key,
                GobType::Struct {
                    name: name.clone(),
                    fields: struct_fields,
                },
            );
            id
        }
        GobValue::Seq(values) => {
            let elem = values
                .first()
                .map(|value| ensure_type(value, registry))
                .unwrap_or(ID_INTERFACE);
            let key = format!("slice:{elem}");
            if let Some(existing) = registry.id_for_key(&key) {
                return existing;
            }
            let id = registry.reserve();
            registry.insert(
                id,
                key,
                GobType::Slice {
                    name: String::new(),
                    elem,
                },
            );
            id
        }
        GobValue::Map(entries) => {
            let (key_type, elem_type) = entries
                .first()
                .map(|(key, value)| (ensure_type(key, registry), ensure_type(value, registry)))
                .unwrap_or((ID_INTERFACE, ID_INTERFACE));
            let key = format!("map:{key_type}:{elem_type}");
            if let Some(existing) = registry.id_for_key(&key) {
                return existing;
            }
            let id = registry.reserve();
            registry.insert(
                id,
                key,
                GobType::Map {
                    name: String::new(),
                    key: key_type,
                    elem: elem_type,
                },
            );
            id
        }
    }
}

fn emit_type(id: u64, registry: &TypeRegistry, out: &mut Vec<u8>) -> SnappyGobResult<()> {
    if id < FIRST_USER_ID {
        return Ok(());
    }
    let ty = registry
        .types
        .get(&id)
        .ok_or_else(|| SnappyGobError::GobEncode(format!("missing type {id}")))?;
    let mut payload = Vec::new();
    put_int(&mut payload, -(id as i64));
    encode_wire_type(&mut payload, id, ty)?;
    put_message(out, &payload);
    Ok(())
}

fn emit_type_and_children(
    id: u64,
    registry: &TypeRegistry,
    out: &mut Vec<u8>,
    seen: &mut BTreeMap<u64, bool>,
) -> SnappyGobResult<()> {
    if id < FIRST_USER_ID || seen.get(&id).copied().unwrap_or(false) {
        return Ok(());
    }
    seen.insert(id, true);
    emit_type(id, registry, out)?;
    match registry.types.get(&id) {
        Some(GobType::Struct { fields, .. }) => {
            for field in fields {
                emit_type_and_children(field.type_id, registry, out, seen)?;
            }
        }
        Some(GobType::Slice { elem, .. }) | Some(GobType::Array { elem, .. }) => {
            emit_type_and_children(*elem, registry, out, seen)?;
        }
        Some(GobType::Map { key, elem, .. }) => {
            emit_type_and_children(*key, registry, out, seen)?;
            emit_type_and_children(*elem, registry, out, seen)?;
        }
        _ => {}
    }
    Ok(())
}

fn encode_gob_stream(value: &GobValue, out: &mut Vec<u8>) -> SnappyGobResult<()> {
    let mut registry = TypeRegistry::new();
    let root = ensure_type(value, &mut registry);
    let mut seen = BTreeMap::new();
    emit_type_and_children(root, &registry, out, &mut seen)?;

    let mut payload = Vec::new();
    put_int(&mut payload, root as i64);
    encode_value(&mut payload, value, true)?;
    put_message(out, &payload);
    Ok(())
}

fn encode_wire_type(out: &mut Vec<u8>, id: u64, ty: &GobType) -> SnappyGobResult<()> {
    match ty {
        GobType::Array { name, elem, len } => {
            put_uint(out, 1);
            put_uint(out, 1);
            encode_common_type(out, name, id);
            put_uint(out, 1);
            put_int(out, *elem as i64);
            put_uint(out, 1);
            put_int(out, *len as i64);
            put_uint(out, 0);
        }
        GobType::Slice { name, elem } => {
            put_uint(out, 2);
            put_uint(out, 1);
            encode_common_type(out, name, id);
            put_uint(out, 1);
            put_int(out, *elem as i64);
            put_uint(out, 0);
        }
        GobType::Struct { name, fields } => {
            put_uint(out, 3);
            put_uint(out, 1);
            encode_common_type(out, name, id);
            put_uint(out, 1);
            put_uint(out, fields.len() as u64);
            for field in fields {
                put_uint(out, 1);
                put_uint(out, field.name.len() as u64);
                out.extend_from_slice(field.name.as_bytes());
                put_uint(out, 1);
                put_int(out, field.type_id as i64);
                put_uint(out, 0);
            }
            put_uint(out, 0);
        }
        GobType::Map { name, key, elem } => {
            put_uint(out, 4);
            put_uint(out, 1);
            encode_common_type(out, name, id);
            put_uint(out, 1);
            put_int(out, *key as i64);
            put_uint(out, 1);
            put_int(out, *elem as i64);
            put_uint(out, 0);
        }
    }
    // Terminate the outer wireType struct.
    put_uint(out, 0);
    Ok(())
}

fn encode_common_type(out: &mut Vec<u8>, name: &str, id: u64) {
    if name.is_empty() {
        // Skip the empty Name field (delta 2 reaches Id from -1).
        put_uint(out, 2);
        put_int(out, id as i64);
        put_uint(out, 0);
        return;
    }
    put_uint(out, 1);
    put_uint(out, name.len() as u64);
    out.extend_from_slice(name.as_bytes());
    put_uint(out, 1);
    put_int(out, id as i64);
    put_uint(out, 0);
}

fn encode_value(out: &mut Vec<u8>, value: &GobValue, send_zero: bool) -> SnappyGobResult<()> {
    match value {
        GobValue::Nil => {}
        GobValue::Bool(v) => {
            if *v || send_zero {
                put_uint(out, u64::from(*v));
            }
        }
        GobValue::Int(v) => {
            if *v != 0 || send_zero {
                put_int(out, *v);
            }
        }
        GobValue::Uint(v) => {
            if *v != 0 || send_zero {
                put_uint(out, *v);
            }
        }
        GobValue::Float(v) => {
            if *v != 0.0 || send_zero {
                put_uint(out, v.to_bits().swap_bytes());
            }
        }
        GobValue::Bytes(v) => {
            if !v.is_empty() || send_zero {
                put_uint(out, v.len() as u64);
                out.extend_from_slice(v);
            }
        }
        GobValue::String(v) => {
            if !v.is_empty() || send_zero {
                put_uint(out, v.len() as u64);
                out.extend_from_slice(v.as_bytes());
            }
        }
        GobValue::Seq(values) => {
            if values.is_empty() && !send_zero {
                return Ok(());
            }
            put_uint(out, values.len() as u64);
            for value in values {
                encode_value(out, value, true)?;
            }
        }
        GobValue::Map(entries) => {
            if entries.is_empty() && !send_zero {
                return Ok(());
            }
            put_uint(out, entries.len() as u64);
            for (key, value) in entries {
                encode_value(out, key, true)?;
                encode_value(out, value, true)?;
            }
        }
        GobValue::Struct { fields, .. } => {
            let mut previous: i64 = -1;
            for (index, (_, value)) in fields.iter().enumerate() {
                let is_zero = match value {
                    GobValue::Nil => true,
                    GobValue::Bool(v) => !*v,
                    GobValue::Int(v) => *v == 0,
                    GobValue::Uint(v) => *v == 0,
                    GobValue::Float(v) => *v == 0.0,
                    GobValue::Bytes(v) => v.is_empty(),
                    GobValue::String(v) => v.is_empty(),
                    GobValue::Seq(v) => v.is_empty(),
                    GobValue::Map(v) => v.is_empty(),
                    GobValue::Struct { .. } => false,
                };
                if is_zero {
                    continue;
                }
                put_uint(out, (index as i64 - previous) as u64);
                encode_value(out, value, false)?;
                previous = index as i64;
            }
            put_uint(out, 0);
        }
    }
    Ok(())
}

fn put_uint(out: &mut Vec<u8>, x: u64) {
    if x <= 0x7f {
        out.push(x as u8);
        return;
    }
    let mut buf = [0u8; 9];
    buf[1..].copy_from_slice(&x.to_be_bytes());
    let leading = x.leading_zeros() as usize / 8;
    buf[leading] = (leading as u8).wrapping_sub(8);
    out.extend_from_slice(&buf[leading..]);
}

fn put_int(out: &mut Vec<u8>, i: i64) {
    let x = if i < 0 {
        (!(i as u64) << 1) | 1
    } else {
        (i as u64) << 1
    };
    put_uint(out, x);
}

fn put_message(out: &mut Vec<u8>, payload: &[u8]) {
    put_uint(out, payload.len() as u64);
    out.extend_from_slice(payload);
}

fn get_uint(data: &[u8], pos: &mut usize) -> SnappyGobResult<u64> {
    let Some(&first) = data.get(*pos) else {
        return Err(SnappyGobError::GobDecode("unexpected EOF".into()));
    };
    *pos += 1;
    if first <= 0x7f {
        return Ok(first as u64);
    }
    let n = (first as i8).unsigned_abs() as usize;
    if n > 8 || *pos + n > data.len() {
        return Err(SnappyGobError::GobDecode("invalid uint length".into()));
    }
    let mut x = 0u64;
    for &b in &data[*pos..*pos + n] {
        x = (x << 8) | b as u64;
    }
    *pos += n;
    Ok(x)
}

fn get_int(data: &[u8], pos: &mut usize) -> SnappyGobResult<i64> {
    let x = get_uint(data, pos)?;
    Ok(if x & 1 != 0 {
        !((x >> 1) as i64)
    } else {
        (x >> 1) as i64
    })
}

fn decode_gob_stream(mut data: &[u8]) -> SnappyGobResult<GobValue> {
    let mut types: BTreeMap<u64, GobType> = BTreeMap::new();
    loop {
        if data.is_empty() {
            return Err(SnappyGobError::GobDecode("empty gob stream".into()));
        }
        let mut pos = 0;
        let len = get_uint(data, &mut pos)? as usize;
        let payload = data
            .get(pos..pos + len)
            .ok_or_else(|| SnappyGobError::GobDecode("truncated gob message".into()))?;
        data = &data[pos + len..];

        let mut pos = 0;
        let type_id = get_int(payload, &mut pos)?;
        if type_id < 0 {
            let (id, ty) = decode_wire_type(payload, &mut pos, (-type_id) as u64)?;
            types.insert(id, ty);
            continue;
        }
        let mut value_pos = pos;
        return decode_value(payload, &mut value_pos, type_id as u64, &types);
    }
}

fn decode_wire_type(data: &[u8], pos: &mut usize, id: u64) -> SnappyGobResult<(u64, GobType)> {
    let mut field_num: i64 = -1;
    let mut result: Option<GobType> = None;
    loop {
        let delta = get_uint(data, pos)? as i64;
        if delta == 0 {
            break;
        }
        field_num += delta;
        match field_num {
            0 => {
                let (name, elem, len) = decode_array_type(data, pos)?;
                result = Some(GobType::Array { name, elem, len });
            }
            1 => {
                let (name, elem) = decode_slice_type(data, pos)?;
                result = Some(GobType::Slice { name, elem });
            }
            2 => {
                let (name, fields) = decode_struct_type(data, pos)?;
                result = Some(GobType::Struct { name, fields });
            }
            3 => {
                let (name, key, elem) = decode_map_type(data, pos)?;
                result = Some(GobType::Map { name, key, elem });
            }
            4..=6 => {
                let (name, _) = decode_common_type(data, pos)?;
                result = Some(GobType::Struct {
                    name,
                    fields: Vec::new(),
                });
            }
            _ => {
                return Err(SnappyGobError::GobDecode(format!(
                    "unknown wireType field {field_num}"
                )));
            }
        }
    }
    let ty = result.ok_or_else(|| SnappyGobError::GobDecode("empty wireType".into()))?;
    Ok((id, ty))
}

fn decode_common_type(data: &[u8], pos: &mut usize) -> SnappyGobResult<(String, i64)> {
    let mut field_num: i64 = -1;
    let mut name = String::new();
    let mut id = 0;
    loop {
        let delta = get_uint(data, pos)? as i64;
        if delta == 0 {
            break;
        }
        field_num += delta;
        match field_num {
            0 => {
                let len = get_uint(data, pos)? as usize;
                let bytes = data
                    .get(*pos..*pos + len)
                    .ok_or_else(|| SnappyGobError::GobDecode("short type name".into()))?;
                name = String::from_utf8_lossy(bytes).into_owned();
                *pos += len;
            }
            1 => id = get_int(data, pos)?,
            _ => {
                return Err(SnappyGobError::GobDecode(format!(
                    "unknown CommonType field {field_num}"
                )));
            }
        }
    }
    Ok((name, id))
}

fn decode_struct_type(data: &[u8], pos: &mut usize) -> SnappyGobResult<(String, Vec<StructField>)> {
    let mut field_num: i64 = -1;
    let mut name = String::new();
    let mut fields = Vec::new();
    loop {
        let delta = get_uint(data, pos)? as i64;
        if delta == 0 {
            break;
        }
        field_num += delta;
        match field_num {
            0 => {
                let (common_name, _) = decode_common_type(data, pos)?;
                name = common_name;
            }
            1 => {
                let count = get_uint(data, pos)? as usize;
                for _ in 0..count {
                    let (field_name, type_id) = decode_struct_type_field(data, pos)?;
                    fields.push(StructField {
                        name: field_name,
                        type_id: type_id as u64,
                    });
                }
            }
            _ => {
                return Err(SnappyGobError::GobDecode(format!(
                    "unknown structType field {field_num}"
                )));
            }
        }
    }
    Ok((name, fields))
}

fn decode_struct_type_field(data: &[u8], pos: &mut usize) -> SnappyGobResult<(String, i64)> {
    let mut field_num: i64 = -1;
    let mut name = String::new();
    let mut id = 0;
    loop {
        let delta = get_uint(data, pos)? as i64;
        if delta == 0 {
            break;
        }
        field_num += delta;
        match field_num {
            0 => {
                let len = get_uint(data, pos)? as usize;
                let bytes = data
                    .get(*pos..*pos + len)
                    .ok_or_else(|| SnappyGobError::GobDecode("short field name".into()))?;
                name = String::from_utf8_lossy(bytes).into_owned();
                *pos += len;
            }
            1 => id = get_int(data, pos)?,
            _ => {
                return Err(SnappyGobError::GobDecode(format!(
                    "unknown fieldType field {field_num}"
                )));
            }
        }
    }
    Ok((name, id))
}

fn decode_slice_type(data: &[u8], pos: &mut usize) -> SnappyGobResult<(String, u64)> {
    let mut field_num: i64 = -1;
    let mut name = String::new();
    let mut elem = 0;
    loop {
        let delta = get_uint(data, pos)? as i64;
        if delta == 0 {
            break;
        }
        field_num += delta;
        match field_num {
            0 => {
                let (common_name, _) = decode_common_type(data, pos)?;
                name = common_name;
            }
            1 => elem = get_int(data, pos)? as u64,
            _ => {
                return Err(SnappyGobError::GobDecode(format!(
                    "unknown sliceType field {field_num}"
                )));
            }
        }
    }
    Ok((name, elem))
}

fn decode_array_type(data: &[u8], pos: &mut usize) -> SnappyGobResult<(String, u64, u64)> {
    let mut field_num: i64 = -1;
    let mut name = String::new();
    let mut elem = 0;
    let mut len = 0;
    loop {
        let delta = get_uint(data, pos)? as i64;
        if delta == 0 {
            break;
        }
        field_num += delta;
        match field_num {
            0 => {
                let (common_name, _) = decode_common_type(data, pos)?;
                name = common_name;
            }
            1 => elem = get_int(data, pos)? as u64,
            2 => len = get_int(data, pos)? as u64,
            _ => {
                return Err(SnappyGobError::GobDecode(format!(
                    "unknown arrayType field {field_num}"
                )));
            }
        }
    }
    Ok((name, elem, len))
}

fn decode_map_type(data: &[u8], pos: &mut usize) -> SnappyGobResult<(String, u64, u64)> {
    let mut field_num: i64 = -1;
    let mut name = String::new();
    let mut key = 0;
    let mut elem = 0;
    loop {
        let delta = get_uint(data, pos)? as i64;
        if delta == 0 {
            break;
        }
        field_num += delta;
        match field_num {
            0 => {
                let (common_name, _) = decode_common_type(data, pos)?;
                name = common_name;
            }
            1 => key = get_int(data, pos)? as u64,
            2 => elem = get_int(data, pos)? as u64,
            _ => {
                return Err(SnappyGobError::GobDecode(format!(
                    "unknown mapType field {field_num}"
                )));
            }
        }
    }
    Ok((name, key, elem))
}

fn zero_for_type(type_id: u64, types: &BTreeMap<u64, GobType>) -> SnappyGobResult<GobValue> {
    match type_id {
        ID_BOOL => Ok(GobValue::Bool(false)),
        ID_INT => Ok(GobValue::Int(0)),
        ID_UINT => Ok(GobValue::Uint(0)),
        ID_FLOAT => Ok(GobValue::Float(0.0)),
        ID_BYTES => Ok(GobValue::Bytes(Vec::new())),
        ID_STRING => Ok(GobValue::String(String::new())),
        ID_INTERFACE => Ok(GobValue::Nil),
        _ => match types.get(&type_id) {
            Some(GobType::Struct { name, fields }) => Ok(GobValue::Struct {
                name: name.clone(),
                fields: fields
                    .iter()
                    .map(|field| Ok((field.name.clone(), zero_for_type(field.type_id, types)?)))
                    .collect::<SnappyGobResult<Vec<_>>>()?,
            }),
            Some(GobType::Slice { .. }) => Ok(GobValue::Seq(Vec::new())),
            Some(GobType::Map { .. }) => Ok(GobValue::Map(Vec::new())),
            Some(GobType::Array { elem, len, .. }) => {
                let mut values = Vec::with_capacity(*len as usize);
                for _ in 0..*len {
                    values.push(zero_for_type(*elem, types)?);
                }
                Ok(GobValue::Seq(values))
            }
            None => Err(SnappyGobError::GobDecode(format!(
                "unknown type id {type_id}"
            ))),
        },
    }
}

fn decode_value(
    data: &[u8],
    pos: &mut usize,
    type_id: u64,
    types: &BTreeMap<u64, GobType>,
) -> SnappyGobResult<GobValue> {
    match type_id {
        ID_BOOL => Ok(GobValue::Bool(get_uint(data, pos)? != 0)),
        ID_INT => Ok(GobValue::Int(get_int(data, pos)?)),
        ID_UINT => Ok(GobValue::Uint(get_uint(data, pos)?)),
        ID_FLOAT => Ok(GobValue::Float(f64::from_bits(
            get_uint(data, pos)?.swap_bytes(),
        ))),
        ID_BYTES => {
            let len = get_uint(data, pos)? as usize;
            let bytes = data
                .get(*pos..*pos + len)
                .ok_or_else(|| SnappyGobError::GobDecode("short byte slice".into()))?;
            *pos += len;
            Ok(GobValue::Bytes(bytes.to_vec()))
        }
        ID_STRING => {
            let len = get_uint(data, pos)? as usize;
            let bytes = data
                .get(*pos..*pos + len)
                .ok_or_else(|| SnappyGobError::GobDecode("short string".into()))?;
            *pos += len;
            Ok(GobValue::String(
                String::from_utf8_lossy(bytes).into_owned(),
            ))
        }
        ID_INTERFACE => Err(SnappyGobError::GobDecode(
            "interface values are not supported".into(),
        )),
        _ => {
            let ty = types
                .get(&type_id)
                .ok_or_else(|| SnappyGobError::GobDecode(format!("unknown type id {type_id}")))?;
            match ty {
                GobType::Struct { name, fields } => {
                    let mut values: BTreeMap<usize, GobValue> = BTreeMap::new();
                    let mut field_num: i64 = -1;
                    loop {
                        let delta = get_uint(data, pos)? as i64;
                        if delta == 0 {
                            break;
                        }
                        field_num += delta;
                        if field_num < 0 || field_num as usize >= fields.len() {
                            return Err(SnappyGobError::GobDecode(
                                "struct field out of range".into(),
                            ));
                        }
                        let field = &fields[field_num as usize];
                        values.insert(
                            field_num as usize,
                            decode_value(data, pos, field.type_id, types)?,
                        );
                    }
                    let mut out = Vec::with_capacity(fields.len());
                    for (index, field) in fields.iter().enumerate() {
                        let value = match values.remove(&index) {
                            Some(value) => value,
                            None => zero_for_type(field.type_id, types)?,
                        };
                        out.push((field.name.clone(), value));
                    }
                    Ok(GobValue::Struct {
                        name: name.clone(),
                        fields: out,
                    })
                }
                GobType::Slice { elem, .. } => {
                    let count = get_uint(data, pos)? as usize;
                    let mut values = Vec::with_capacity(count);
                    for _ in 0..count {
                        values.push(decode_value(data, pos, *elem, types)?);
                    }
                    Ok(GobValue::Seq(values))
                }
                GobType::Array { elem, len, .. } => {
                    let count = get_uint(data, pos)? as usize;
                    if count != *len as usize {
                        return Err(SnappyGobError::GobDecode("array length mismatch".into()));
                    }
                    let mut values = Vec::with_capacity(count);
                    for _ in 0..count {
                        values.push(decode_value(data, pos, *elem, types)?);
                    }
                    Ok(GobValue::Seq(values))
                }
                GobType::Map { key, elem, .. } => {
                    let count = get_uint(data, pos)? as usize;
                    let mut values = Vec::with_capacity(count);
                    for _ in 0..count {
                        let k = decode_value(data, pos, *key, types)?;
                        let v = decode_value(data, pos, *elem, types)?;
                        values.push((k, v));
                    }
                    Ok(GobValue::Map(values))
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// serde Serializer
// ---------------------------------------------------------------------------

struct GobSerializer;

fn gob_type_name(name: &'static str) -> String {
    if name.ends_with("LabelMatchersKey") {
        "LabelMatchersKey".to_string()
    } else if name.ends_with("LabelSet") {
        "LabelSet".to_string()
    } else {
        name.to_string()
    }
}

impl ser::Serializer for GobSerializer {
    type Ok = GobValue;
    type Error = SnappyGobError;
    type SerializeSeq = GobSeqSerializer;
    type SerializeTuple = GobSeqSerializer;
    type SerializeTupleStruct = GobSeqSerializer;
    type SerializeTupleVariant = GobTupleVariantSerializer;
    type SerializeMap = GobMapSerializer;
    type SerializeStruct = GobStructSerializer;
    type SerializeStructVariant = GobStructVariantSerializer;

    fn serialize_bool(self, v: bool) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Bool(v))
    }

    fn serialize_i8(self, v: i8) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Int(v as i64))
    }

    fn serialize_i16(self, v: i16) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Int(v as i64))
    }

    fn serialize_i32(self, v: i32) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Int(v as i64))
    }

    fn serialize_i64(self, v: i64) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Int(v))
    }

    fn serialize_u8(self, v: u8) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Uint(v as u64))
    }

    fn serialize_u16(self, v: u16) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Uint(v as u64))
    }

    fn serialize_u32(self, v: u32) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Uint(v as u64))
    }

    fn serialize_u64(self, v: u64) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Uint(v))
    }

    fn serialize_f32(self, v: f32) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Float(v as f64))
    }

    fn serialize_f64(self, v: f64) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Float(v))
    }

    fn serialize_char(self, v: char) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::String(v.to_string()))
    }

    fn serialize_str(self, v: &str) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::String(v.to_string()))
    }

    fn serialize_bytes(self, v: &[u8]) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Bytes(v.to_vec()))
    }

    fn serialize_none(self) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Nil)
    }

    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Nil)
    }

    fn serialize_unit_struct(self, name: &'static str) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Struct {
            name: gob_type_name(name),
            fields: Vec::new(),
        })
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
    ) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::String(variant.to_string()))
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        let mut value = value.serialize(self)?;
        if let GobValue::Struct {
            name: ref mut value_name,
            ..
        } = value
        {
            if value_name.is_empty() {
                *value_name = gob_type_name(name);
            }
        } else if let GobValue::Seq(ref mut values) = value {
            let _ = values;
        } else if let GobValue::String(ref mut _s) = value {
            // Named string types are represented by their value; the name is
            // applied by the enclosing struct field type descriptor.
        }
        Ok(value)
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Struct {
            name: String::new(),
            fields: vec![(variant.to_string(), value.serialize(GobSerializer)?)],
        })
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        Ok(GobSeqSerializer {
            values: Vec::with_capacity(len.unwrap_or(0)),
        })
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, Self::Error> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        Ok(GobTupleVariantSerializer {
            variant: variant.to_string(),
            values: Vec::with_capacity(len),
        })
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        Ok(GobMapSerializer {
            entries: Vec::with_capacity(len.unwrap_or(0)),
            next_key: None,
        })
    }

    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        Ok(GobStructSerializer {
            name: gob_type_name(name),
            fields: Vec::with_capacity(len),
        })
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        Ok(GobStructVariantSerializer {
            variant: variant.to_string(),
            fields: Vec::with_capacity(len),
        })
    }
}

struct GobSeqSerializer {
    values: Vec<GobValue>,
}

impl SerializeSeq for GobSeqSerializer {
    type Ok = GobValue;
    type Error = SnappyGobError;

    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.values.push(value.serialize(GobSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Seq(self.values))
    }
}

impl SerializeTuple for GobSeqSerializer {
    type Ok = GobValue;
    type Error = SnappyGobError;

    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.values.push(value.serialize(GobSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Seq(self.values))
    }
}

impl SerializeTupleStruct for GobSeqSerializer {
    type Ok = GobValue;
    type Error = SnappyGobError;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.values.push(value.serialize(GobSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Seq(self.values))
    }
}

struct GobTupleVariantSerializer {
    variant: String,
    values: Vec<GobValue>,
}

impl SerializeTupleVariant for GobTupleVariantSerializer {
    type Ok = GobValue;
    type Error = SnappyGobError;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.values.push(value.serialize(GobSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Struct {
            name: String::new(),
            fields: vec![(self.variant, GobValue::Seq(self.values))],
        })
    }
}

struct GobMapSerializer {
    entries: Vec<(GobValue, GobValue)>,
    next_key: Option<GobValue>,
}

impl SerializeMap for GobMapSerializer {
    type Ok = GobValue;
    type Error = SnappyGobError;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Self::Error> {
        self.next_key = Some(key.serialize(GobSerializer)?);
        Ok(())
    }

    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        let key = self.next_key.take().ok_or_else(|| {
            SnappyGobError::GobEncode("serialize_value called before serialize_key".into())
        })?;
        self.entries.push((key, value.serialize(GobSerializer)?));
        Ok(())
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Map(self.entries))
    }
}

struct GobStructSerializer {
    name: String,
    fields: Vec<(String, GobValue)>,
}

impl SerializeStruct for GobStructSerializer {
    type Ok = GobValue;
    type Error = SnappyGobError;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        self.fields
            .push((key.to_string(), value.serialize(GobSerializer)?));
        Ok(())
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Struct {
            name: self.name,
            fields: self.fields,
        })
    }
}

struct GobStructVariantSerializer {
    variant: String,
    fields: Vec<(String, GobValue)>,
}

impl SerializeStructVariant for GobStructVariantSerializer {
    type Ok = GobValue;
    type Error = SnappyGobError;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        self.fields
            .push((key.to_string(), value.serialize(GobSerializer)?));
        Ok(())
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(GobValue::Struct {
            name: String::new(),
            fields: vec![(
                self.variant,
                GobValue::Struct {
                    name: String::new(),
                    fields: self.fields,
                },
            )],
        })
    }
}

// ---------------------------------------------------------------------------
// serde Deserializer
// ---------------------------------------------------------------------------

struct GobDeserializer {
    value: GobValue,
}

impl<'de> serde::Deserializer<'de> for GobDeserializer {
    type Error = SnappyGobError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.value {
            GobValue::Nil => visitor.visit_unit(),
            GobValue::Bool(v) => visitor.visit_bool(v),
            GobValue::Int(v) => visitor.visit_i64(v),
            GobValue::Uint(v) => visitor.visit_u64(v),
            GobValue::Float(v) => visitor.visit_f64(v),
            GobValue::Bytes(v) => visitor.visit_byte_buf(v),
            GobValue::String(v) => visitor.visit_string(v),
            GobValue::Seq(values) => visitor.visit_seq(GobSeqDeserializer {
                values: values.into_iter(),
            }),
            GobValue::Map(entries) => visitor.visit_map(GobMapDeserializer {
                entries: entries.into_iter(),
                pending_value: None,
            }),
            GobValue::Struct { fields, .. } => visitor.visit_map(GobMapDeserializer {
                entries: fields
                    .into_iter()
                    .map(|(key, value)| (GobValue::String(key), value))
                    .collect::<Vec<_>>()
                    .into_iter(),
                pending_value: None,
            }),
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.value {
            GobValue::Bool(v) => visitor.visit_bool(v),
            _ => Err(SnappyGobError::GobDecode("expected bool".into())),
        }
    }

    fn deserialize_i8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_i64(visitor)
    }

    fn deserialize_i16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_i64(visitor)
    }

    fn deserialize_i32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_i64(visitor)
    }

    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.value {
            GobValue::Int(v) => visitor.visit_i64(v),
            GobValue::Uint(v) => visitor.visit_u64(v),
            _ => Err(SnappyGobError::GobDecode("expected int".into())),
        }
    }

    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_u64(visitor)
    }

    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_u64(visitor)
    }

    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_u64(visitor)
    }

    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.value {
            GobValue::Uint(v) => visitor.visit_u64(v),
            GobValue::Int(v) if v >= 0 => visitor.visit_u64(v as u64),
            _ => Err(SnappyGobError::GobDecode("expected uint".into())),
        }
    }

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_f64(visitor)
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.value {
            GobValue::Float(v) => visitor.visit_f64(v),
            _ => Err(SnappyGobError::GobDecode("expected float".into())),
        }
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.value {
            GobValue::String(v) => visitor.visit_string(v),
            _ => Err(SnappyGobError::GobDecode("expected string".into())),
        }
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.value {
            GobValue::Bytes(v) => visitor.visit_byte_buf(v),
            _ => Err(SnappyGobError::GobDecode("expected bytes".into())),
        }
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.value {
            GobValue::Nil => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_unit()
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_unit()
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.value {
            GobValue::Seq(values) => visitor.visit_seq(GobSeqDeserializer {
                values: values.into_iter(),
            }),
            GobValue::Bytes(bytes) => visitor.visit_seq(GobSeqDeserializer {
                values: bytes
                    .into_iter()
                    .map(|b| GobValue::Uint(b as u64))
                    .collect::<Vec<_>>()
                    .into_iter(),
            }),
            _ => Err(SnappyGobError::GobDecode("expected sequence".into())),
        }
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.value {
            GobValue::Map(entries) => visitor.visit_map(GobMapDeserializer {
                entries: entries.into_iter(),
                pending_value: None,
            }),
            GobValue::Struct { fields, .. } => visitor.visit_map(GobMapDeserializer {
                entries: fields
                    .into_iter()
                    .map(|(key, value)| (GobValue::String(key), value))
                    .collect::<Vec<_>>()
                    .into_iter(),
                pending_value: None,
            }),
            _ => Err(SnappyGobError::GobDecode("expected map".into())),
        }
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_map(visitor)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        match self.value {
            GobValue::String(variant) => visitor.visit_enum(variant.into_deserializer()),
            GobValue::Struct { mut fields, .. } if fields.len() == 1 => {
                let (variant, value) = fields.pop().expect("one field");
                visitor.visit_enum(GobEnumDeserializer {
                    variant,
                    value: Some(value),
                })
            }
            _ => Err(SnappyGobError::GobDecode("expected enum".into())),
        }
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_unit()
    }
}

struct GobSeqDeserializer {
    values: std::vec::IntoIter<GobValue>,
}

impl<'de> SeqAccess<'de> for GobSeqDeserializer {
    type Error = SnappyGobError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Self::Error> {
        match self.values.next() {
            Some(value) => seed.deserialize(GobDeserializer { value }).map(Some),
            None => Ok(None),
        }
    }
}

struct GobMapDeserializer {
    entries: std::vec::IntoIter<(GobValue, GobValue)>,
    pending_value: Option<GobValue>,
}

impl<'de> MapAccess<'de> for GobMapDeserializer {
    type Error = SnappyGobError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        match self.entries.next() {
            Some((key, value)) => {
                self.pending_value = Some(value);
                seed.deserialize(GobDeserializer { value: key }).map(Some)
            }
            None => Ok(None),
        }
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        let value = self.pending_value.take().ok_or_else(|| {
            SnappyGobError::GobDecode("next_value_seed called before next_key_seed".into())
        })?;
        seed.deserialize(GobDeserializer { value })
    }
}

struct GobEnumDeserializer {
    variant: String,
    value: Option<GobValue>,
}

impl<'de> EnumAccess<'de> for GobEnumDeserializer {
    type Error = SnappyGobError;
    type Variant = GobVariantDeserializer;

    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), Self::Error> {
        let variant = seed.deserialize::<serde::de::value::StringDeserializer<SnappyGobError>>(
            self.variant.into_deserializer(),
        )?;
        Ok((variant, GobVariantDeserializer { value: self.value }))
    }
}

struct GobVariantDeserializer {
    value: Option<GobValue>,
}

impl<'de> VariantAccess<'de> for GobVariantDeserializer {
    type Error = SnappyGobError;

    fn unit_variant(self) -> Result<(), Self::Error> {
        Ok(())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> Result<T::Value, Self::Error> {
        match self.value {
            Some(value) => seed.deserialize(GobDeserializer { value }),
            None => Err(SnappyGobError::GobDecode("missing newtype variant".into())),
        }
    }

    fn tuple_variant<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        match self.value {
            Some(GobValue::Seq(values)) => visitor.visit_seq(GobSeqDeserializer {
                values: values.into_iter(),
            }),
            _ => Err(SnappyGobError::GobDecode("expected tuple variant".into())),
        }
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        match self.value {
            Some(GobValue::Struct { fields, .. }) => visitor.visit_map(GobMapDeserializer {
                entries: fields
                    .into_iter()
                    .map(|(key, value)| (GobValue::String(key), value))
                    .collect::<Vec<_>>()
                    .into_iter(),
                pending_value: None,
            }),
            _ => Err(SnappyGobError::GobDecode("expected struct variant".into())),
        }
    }
}

// ---------------------------------------------------------------------------
// Cache entries used by bucket.go
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelNamesCacheEntry {
    #[serde(rename = "Names")]
    pub names: Vec<String>,
    #[serde(rename = "MatchersKey")]
    pub matchers_key: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelValuesCacheEntry {
    #[serde(rename = "Values")]
    pub values: Vec<String>,
    #[serde(rename = "LabelName")]
    pub label_name: String,
    #[serde(rename = "MatchersKey")]
    pub matchers_key: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static ENCODING_CHECK_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn lock_encoding_check() -> std::sync::MutexGuard<'static, ()> {
        ENCODING_CHECK_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct TestLabel {
        name: String,
        value: String,
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct TestSeriesCacheEntry {
        label_sets: Vec<Vec<TestLabel>>,
        matchers_key: String,
    }

    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    fn decode_go_gob<T: DeserializeOwned>(payload: &[u8]) -> SnappyGobResult<T> {
        let gob_value = decode_gob_stream(payload)?;
        T::deserialize(GobDeserializer { value: gob_value })
    }

    #[test]
    fn gob_round_trip_uses_real_gob_wire_format() {
        let _guard = lock_encoding_check();
        let entry = TestSeriesCacheEntry {
            label_sets: vec![
                vec![TestLabel {
                    name: "foo".into(),
                    value: "bar".into(),
                }],
                vec![TestLabel {
                    name: "baz".into(),
                    value: "boo".into(),
                }],
            ],
            matchers_key: "{foo=~\"bar\"}".into(),
        };
        let data = encode_snappy_gob(&entry).unwrap();
        let raw = snap::raw::Decoder::new().decompress_vec(&data).unwrap();
        let payload = raw.strip_prefix(GOB_CODEC_PREFIX).unwrap();
        assert!(!payload.is_empty());
        assert_ne!(payload[0], b'{');

        let mut decoded = TestSeriesCacheEntry {
            label_sets: vec![],
            matchers_key: String::new(),
        };
        decode_snappy_gob(&data, &mut decoded).unwrap();
        assert_eq!(entry, decoded);
    }

    #[test]
    fn gob_decodes_go_label_names_cache_entry() {
        let _guard = lock_encoding_check();
        // Go encoding/gob output for:
        // type labelNamesCacheEntry struct { Names []string; MatchersKey indexcache.LabelMatchersKey }
        let payload = unhex(
            "3c7f030101146c6162656c4e616d65734361636865456e74727901ff8000010201054e616d657301ff8200010b4d617463686572734b6579010c00000016ff81020101085b5d737472696e6701ff8200010c00001fff800102085f5f6e616d655f5f036a6f62010b7b6a6f623d22617069227d00",
        );
        let decoded: LabelNamesCacheEntry = decode_go_gob(&payload).unwrap();
        assert_eq!(
            decoded,
            LabelNamesCacheEntry {
                names: vec!["__name__".into(), "job".into()],
                matchers_key: "{job=\"api\"}".into(),
            }
        );
    }

    #[test]
    fn gob_decodes_go_label_values_cache_entry() {
        let _guard = lock_encoding_check();
        // Go encoding/gob output for:
        // type labelValuesCacheEntry struct { Values []string; LabelName string; MatchersKey indexcache.LabelMatchersKey }
        let payload = unhex(
            "4c7f030101156c6162656c56616c7565734361636865456e74727901ff80000103010656616c75657301ff820001094c6162656c4e616d65010c00010b4d617463686572734b6579010c00000016ff81020101085b5d737472696e6701ff8200010c000017ff800102036170690377656201036a6f6201036b657900",
        );
        let decoded: LabelValuesCacheEntry = decode_go_gob(&payload).unwrap();
        assert_eq!(
            decoded,
            LabelValuesCacheEntry {
                values: vec!["api".into(), "web".into()],
                label_name: "job".into(),
                matchers_key: "key".into(),
            }
        );
    }

    #[test]
    fn gob_decodes_go_series_cache_entry() {
        let _guard = lock_encoding_check();
        // Go encoding/gob output for a struct with fields
        // LabelSets [][]Label and MatchersKey LabelMatchersKey.
        let payload = unhex(
            "347f03010108746573745479706501ff8000010201094c6162656c5365747301ff8600010b4d617463686572734b6579010c0000001dff850201010e5b5d5b5d6d61696e2e4c6162656c01ff860001ff8400000dff83020102ff840001ff82000026ff81030101054c6162656c01ff8200010201044e616d65010c00010556616c7565010c0000002bff800102010103666f6f01036261720001010362617a0103626f6f00010c7b666f6f3d7e22626172227d00",
        );
        let decoded: TestSeriesCacheEntry = decode_go_gob(&payload).unwrap();
        assert_eq!(
            decoded,
            TestSeriesCacheEntry {
                label_sets: vec![
                    vec![TestLabel {
                        name: "foo".into(),
                        value: "bar".into(),
                    }],
                    vec![TestLabel {
                        name: "baz".into(),
                        value: "boo".into(),
                    }],
                ],
                matchers_key: "{foo=~\"bar\"}".into(),
            }
        );
    }

    #[test]
    fn snappy_encoding_check_is_safe_and_restorable() {
        let _guard = lock_encoding_check();
        let old = set_snappy_encoding_check_fn(|_| -1);
        let entry = LabelNamesCacheEntry::default();
        assert!(matches!(
            encode_snappy_gob(&entry),
            Err(SnappyGobError::DataTooLarge)
        ));
        let _ = set_snappy_encoding_check_fn(old);
        assert!(encode_snappy_gob(&entry).is_ok());
    }
}
