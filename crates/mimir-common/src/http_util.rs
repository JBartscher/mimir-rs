//! HTTP response and request helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/util/http.go

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::mpsc::Receiver;

use bytes::Bytes;
use prost::Message;

pub const CONTENT_TYPE_JSON: &str = "application/json";
pub const CONTENT_TYPE_TEXT: &str = "text/plain";
pub const CONTENT_TYPE_HTML: &str = "text/html; charset=utf-8";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionType {
    NoCompression,
    RawSnappy,
    Gzip,
    Lz4,
    Zstd,
}

#[derive(Default)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
    pub body_stream: Option<Box<dyn std::io::Read + Send>>,
}

impl std::fmt::Debug for HttpResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpResponse")
            .field("status", &self.status)
            .field("headers", &self.headers)
            .field("body", &self.body)
            .field("has_body_stream", &self.body_stream.is_some())
            .finish()
    }
}

impl Clone for HttpResponse {
    fn clone(&self) -> Self {
        Self {
            status: self.status,
            headers: self.headers.clone(),
            body: self.body.clone(),
            body_stream: None,
        }
    }
}

impl HttpResponse {
    pub fn new() -> Self {
        Self {
            status: 200,
            headers: BTreeMap::new(),
            body: Vec::new(),
            body_stream: None,
        }
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn body_string(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

pub fn write_text_response(w: &mut HttpResponse, message: &str) {
    w.headers
        .insert("Content-Type".to_string(), CONTENT_TYPE_TEXT.to_string());
    w.body.extend_from_slice(message.as_bytes());
}

pub fn write_html_response(w: &mut HttpResponse, message: &str) {
    w.headers
        .insert("Content-Type".to_string(), "text/html".to_string());
    w.body.extend_from_slice(message.as_bytes());
}

pub fn write_json_response(w: &mut HttpResponse, json: &str) {
    w.headers
        .insert("Content-Type".to_string(), CONTENT_TYPE_JSON.to_string());
    w.body.extend_from_slice(json.as_bytes());
}

/// Renders JSON when Accept contains application/json, otherwise substitutes
/// {{ .Field }} placeholders in tmpl from values.
pub fn render_http_response(
    w: &mut HttpResponse,
    accept: &str,
    values: &[(&str, &str)],
    tmpl: &str,
) {
    if accept.contains("application/json") {
        let body = values
            .iter()
            .map(|(k, v)| format!("\"{k}\":\"{v}\""))
            .collect::<Vec<_>>()
            .join(",");
        write_json_response(w, &format!("{{{body}}}"));
        return;
    }
    w.headers
        .insert("Content-Type".to_string(), CONTENT_TYPE_HTML.to_string());
    let mut out = tmpl.to_string();
    for (k, v) in values {
        out = out.replace(&format!("{{{{ .{k} }}}}"), v);
    }
    w.body.extend_from_slice(out.as_bytes());
}

pub fn stream_write_yaml_response(
    w: &mut HttpResponse,
    iter: Receiver<serde_yaml::Value>,
) -> Result<(), String> {
    w.headers
        .insert("Content-Type".to_string(), "application/yaml".to_string());
    for value in iter {
        let data = serde_yaml::to_string(&value).map_err(|e| e.to_string())?;
        w.body.extend_from_slice(data.as_bytes());
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MsgSizeTooLargeErr {
    pub compressed: usize,
    pub actual: usize,
    pub limit: usize,
}

impl std::fmt::Display for MsgSizeTooLargeErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut desc = String::new();
        if self.actual > 0 {
            desc = format!(" of {} bytes (uncompressed)", self.actual);
        } else if self.compressed > 0 {
            desc = format!(" of {} bytes (compressed)", self.compressed);
        }
        write!(
            f,
            "the request has been rejected because its size{desc} exceeds the limit of {} bytes",
            self.limit
        )
    }
}

impl std::error::Error for MsgSizeTooLargeErr {}

impl MsgSizeTooLargeErr {
    pub fn is_same_type(other: &(dyn std::error::Error + 'static)) -> bool {
        other.downcast_ref::<Self>().is_some()
    }
}

pub fn new_msg_compressed_size_too_large_err(size: usize, limit: usize) -> MsgSizeTooLargeErr {
    MsgSizeTooLargeErr {
        compressed: size,
        actual: 0,
        limit,
    }
}

pub fn new_msg_uncompressed_size_too_large_err(size: usize, limit: usize) -> MsgSizeTooLargeErr {
    MsgSizeTooLargeErr {
        compressed: 0,
        actual: size,
        limit,
    }
}

pub fn new_msg_unknown_size_too_large_err(limit: usize) -> MsgSizeTooLargeErr {
    MsgSizeTooLargeErr {
        compressed: 0,
        actual: 0,
        limit,
    }
}

pub fn parse_proto_reader<M: Message + Default>(
    reader: &mut dyn Read,
    expected_size: usize,
    max_size: usize,
    compression: CompressionType,
) -> Result<(usize, M), String> {
    let body = decompress_request(reader, expected_size, max_size, compression)?;
    let decoded = M::decode(body.as_slice()).map_err(|e| e.to_string())?;
    Ok((body.len(), decoded))
}

fn decompress_request(
    reader: &mut dyn Read,
    expected_size: usize,
    max_size: usize,
    compression: CompressionType,
) -> Result<Vec<u8>, String> {
    if expected_size > max_size {
        return Err(if compression == CompressionType::NoCompression {
            new_msg_uncompressed_size_too_large_err(expected_size, max_size).to_string()
        } else {
            new_msg_compressed_size_too_large_err(expected_size, max_size).to_string()
        });
    }
    if matches!(
        compression,
        CompressionType::NoCompression | CompressionType::RawSnappy
    ) {
        let mut buf = Vec::new();
        reader.read_to_end(&mut buf).map_err(|e| e.to_string())?;
        if compression == CompressionType::NoCompression {
            if buf.len() > max_size {
                return Err(MsgSizeTooLargeErr {
                    compressed: 0,
                    actual: buf.len(),
                    limit: max_size,
                }
                .to_string());
            }
            return Ok(buf);
        }
        return decompress_snappy(&buf, max_size);
    }
    let mut decoded = Vec::new();
    match compression {
        CompressionType::Gzip => {
            let mut decoder = flate2::read::MultiGzDecoder::new(reader);
            decoder
                .read_to_end(&mut decoded)
                .map_err(|e| format!("decompress gzip: {e}"))?;
        }
        CompressionType::Lz4 => {
            let mut decoder = lz4_flex::frame::FrameDecoder::new(reader);
            decoder
                .read_to_end(&mut decoded)
                .map_err(|e| format!("decompress lz4: {e}"))?;
        }
        CompressionType::Zstd => {
            let mut decoder = zstd::stream::read::Decoder::new(reader)
                .map_err(|e| format!("unable to create zstd reader: {e}"))?;
            decoder
                .read_to_end(&mut decoded)
                .map_err(|e| format!("decompress zstd: {e}"))?;
        }
        _ => return Err(format!("unrecognized compression type {compression:?}")),
    }
    if decoded.len() > max_size {
        return Err(new_msg_unknown_size_too_large_err(max_size).to_string());
    }
    Ok(decoded)
}

fn decompress_snappy(buf: &[u8], max_size: usize) -> Result<Vec<u8>, String> {
    let size = snap::raw::decompress_len(buf).map_err(|e| e.to_string())?;
    if size > max_size {
        return Err(MsgSizeTooLargeErr {
            compressed: 0,
            actual: size,
            limit: max_size,
        }
        .to_string());
    }
    snap::raw::Decoder::new()
        .decompress_vec(buf)
        .map_err(|e| format!("decompress snappy: {e}"))
}

pub fn serialize_proto_response<M: Message>(
    w: &mut HttpResponse,
    resp: &M,
    compression: CompressionType,
) -> Result<(), String> {
    let data = resp.encode_to_vec();
    let data = match compression {
        CompressionType::NoCompression => data,
        CompressionType::RawSnappy => {
            if snap::raw::max_compress_len(data.len()) == 0 {
                return Err("data too large to encode".to_string());
            }
            snap::raw::Encoder::new()
                .compress_vec(&data)
                .map_err(|e| format!("snappy encoding: {e}"))?
        }
        CompressionType::Gzip => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder
                .write_all(&data)
                .map_err(|e| format!("write gzip: {e}"))?;
            encoder
                .finish()
                .map_err(|e| format!("close gzip writer: {e}"))?
        }
        _ => return Err(format!("unrecognized compression format {compression:?}")),
    };
    w.body.extend_from_slice(&data);
    Ok(())
}

pub fn is_request_body_too_large(err: &str) -> bool {
    err.contains("http: request body too large")
}

pub fn is_valid_url(endpoint: &str) -> bool {
    let Ok(url) = url::Url::parse(endpoint) else {
        return false;
    };
    if url.scheme().is_empty() || url.host_str().is_none() {
        return false;
    }
    let Some((scheme, rest)) = endpoint.split_once("://") else {
        return false;
    };
    !scheme.is_empty() && !rest.is_empty() && !rest.starts_with('/')
}

pub fn read_request_body_without_consuming(
    body: &mut Option<Bytes>,
) -> Result<Option<Vec<u8>>, String> {
    let Some(bytes) = body.take() else {
        return Ok(None);
    };
    let out = bytes.to_vec();
    *body = Some(Bytes::from(out.clone()));
    Ok(Some(out))
}

pub fn parse_request_form_without_consuming_body(
    method: &str,
    url_query: &str,
    body: &mut Option<Bytes>,
    content_type: &str,
) -> Result<Vec<(String, Vec<String>)>, String> {
    let body_bytes = read_request_body_without_consuming(body)?;
    let mut values: Vec<(String, Vec<String>)> = Vec::new();
    for (k, v) in url::form_urlencoded::parse(url_query.as_bytes()) {
        push_value(&mut values, k.into_owned(), v.into_owned());
    }
    if method == "POST" && content_type == "application/x-www-form-urlencoded" {
        if let Some(body_bytes) = body_bytes {
            for (k, v) in url::form_urlencoded::parse(&body_bytes) {
                push_value(&mut values, k.into_owned(), v.into_owned());
            }
        }
    }
    Ok(values)
}

fn push_value(values: &mut Vec<(String, Vec<String>)>, key: String, value: String) {
    if let Some(existing) = values.iter_mut().find(|(k, _)| *k == key) {
        existing.1.push(value);
    } else {
        values.push((key, vec![value]));
    }
}
