//! Active series sharding middleware.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/shard_active_series.go.

use std::collections::BTreeMap;
use std::io::{self, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Receiver;
use std::sync::Arc;

use super::limits::Limits;
use super::roundtrip::{Context, MiddlewareError, RoundTripper};
use super::shard_active_series_response_decoder::ShardActiveSeriesResponseDecoder;
use super::shard_by_series_base::{
    dispatch_sharded_requests, ShardBySeriesBase, ShardStats, CONTENT_TYPE_ACTIVE_SERIES_FRAMED,
    TOTAL_SHARDS_CONTROL_HEADER,
};

pub const ENCODING_TYPE_SNAPPY_FRAMED: &str = "x-snappy-framed";

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ActiveSeriesResponse {
    #[serde(default)]
    pub data: Vec<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

pub struct ShardActiveSeriesMiddleware {
    pub base: ShardBySeriesBase,
}

impl ShardActiveSeriesMiddleware {
    pub fn new(
        upstream: Arc<dyn RoundTripper>,
        max_concurrency: usize,
        request_framed_responses: bool,
        limits: Arc<dyn Limits>,
    ) -> Self {
        Self {
            base: ShardBySeriesBase {
                upstream,
                limits,
                max_concurrency,
                request_framed_responses,
            },
        }
    }

    pub fn round_trip(
        &self,
        ctx: &Context,
        req: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        let Some(reqs) = self.base.sharded_requests(ctx, req)? else {
            return self.base.upstream.round_trip(req);
        };
        let encoding = req
            .headers()
            .get("Accept-Encoding")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        self.merge_responses_with_context(ctx, reqs, &encoding)
    }

    pub fn merge_responses(
        &self,
        reqs: Vec<http::Request<Vec<u8>>>,
        encoding: &str,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        self.merge_responses_with_context(&Context::background(), reqs, encoding)
    }

    pub fn merge_responses_with_context(
        &self,
        ctx: &Context,
        reqs: Vec<http::Request<Vec<u8>>>,
        encoding: &str,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        let mut stream = self.merge_responses_stream(ctx, reqs);
        let mut body = Vec::new();
        let mut builder = http::Response::builder()
            .status(http::StatusCode::OK)
            .header("Content-Type", "application/json");
        if encoding == ENCODING_TYPE_SNAPPY_FRAMED {
            builder = builder.header("Content-Encoding", ENCODING_TYPE_SNAPPY_FRAMED);
            let mut encoder = snap::write::FrameEncoder::new(&mut body);
            io::copy(&mut stream, &mut encoder)
                .map_err(|err| MiddlewareError::internal(err.to_string()))?;
            encoder
                .into_inner()
                .map_err(|err| MiddlewareError::internal(err.to_string()))?;
        } else {
            stream
                .read_to_end(&mut body)
                .map_err(|err| MiddlewareError::internal(err.to_string()))?;
        }
        builder
            .body(body)
            .map_err(|err| MiddlewareError::internal(err.to_string()))
    }

    /// Returns a response whose body is produced lazily as it is read, matching
    /// Go's mergeResponses: shard requests are dispatched while the caller drains
    /// the body, and cancellation is observed mid-stream.
    pub fn merge_responses_stream(
        &self,
        ctx: &Context,
        reqs: Vec<http::Request<Vec<u8>>>,
    ) -> ActiveSeriesResponseStream {
        ActiveSeriesResponseStream {
            upstream: self.base.upstream.clone(),
            reqs: Some(reqs),
            max_concurrency: self.base.max_concurrency,
            results: None,
            stop: Arc::new(AtomicBool::new(false)),
            ctx: ctx.clone(),
            state: StreamState::Start,
            buffer: Vec::new(),
            offset: 0,
        }
    }
}

type ShardResult = Result<Vec<Vec<u8>>, String>;

fn round_trip_shard(upstream: &dyn RoundTripper, req: &mut http::Request<Vec<u8>>) -> ShardResult {
    let stats = ShardStats::start(req);
    match upstream.round_trip(req) {
        Ok(response) if response.status() == http::StatusCode::OK => {
            let chunks = decode_partial(&response)?;
            stats.merge();
            Ok(chunks)
        }
        Ok(response) if response.status() == http::StatusCode::PAYLOAD_TOO_LARGE => {
            Err(super::shard_by_series_base::SHARD_COUNT_TOO_LOW.to_string())
        }
        Ok(response) => Err(format!(
            "received unexpected response from upstream: status {}, body: {}",
            response.status().as_u16(),
            String::from_utf8_lossy(response.body())
        )),
        Err(err) => Err(err.to_string()),
    }
}

enum StreamState {
    Start,
    Data { first_item: bool },
    Done,
}

pub struct ActiveSeriesResponseStream {
    upstream: Arc<dyn RoundTripper>,
    reqs: Option<Vec<http::Request<Vec<u8>>>>,
    max_concurrency: usize,
    results: Option<Receiver<ShardResult>>,
    stop: Arc<AtomicBool>,
    ctx: Context,
    state: StreamState,
    buffer: Vec<u8>,
    offset: usize,
}

impl ActiveSeriesResponseStream {
    fn next_chunk(&mut self) -> io::Result<Vec<u8>> {
        loop {
            match std::mem::replace(&mut self.state, StreamState::Done) {
                StreamState::Start => {
                    self.state = StreamState::Data { first_item: true };
                    return Ok(b"{\"data\":[".to_vec());
                }
                StreamState::Data { mut first_item } => {
                    if let Some(cause) = self.ctx.cancel_cause() {
                        self.stop.store(true, Ordering::Release);
                        return Ok(error_suffix(&format!("context canceled: {cause}")));
                    }
                    if let Some(reqs) = self.reqs.take() {
                        self.results = Some(dispatch_sharded_requests(
                            self.upstream.clone(),
                            reqs,
                            self.max_concurrency,
                            self.stop.clone(),
                            round_trip_shard,
                        ));
                    }
                    let next = self.results.as_ref().and_then(|rx| rx.recv().ok());
                    let chunks = match next {
                        None => return Ok(b"]}".to_vec()),
                        Some(Ok(chunks)) => chunks,
                        Some(Err(err)) => {
                            self.stop.store(true, Ordering::Release);
                            return Ok(error_suffix(&err));
                        }
                    };
                    let mut chunk = Vec::new();
                    for raw in chunks {
                        if first_item {
                            first_item = false;
                        } else {
                            chunk.push(b',');
                        }
                        chunk.extend_from_slice(&raw);
                    }
                    self.state = StreamState::Data { first_item };
                    if !chunk.is_empty() {
                        return Ok(chunk);
                    }
                }
                StreamState::Done => return Ok(Vec::new()),
            }
        }
    }
}

impl Drop for ActiveSeriesResponseStream {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

impl Read for ActiveSeriesResponseStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.offset >= self.buffer.len() {
            self.buffer = self.next_chunk()?;
            self.offset = 0;
            if self.buffer.is_empty() {
                return Ok(0);
            }
        }
        let n = buf.len().min(self.buffer.len() - self.offset);
        buf[..n].copy_from_slice(&self.buffer[self.offset..self.offset + n]);
        self.offset += n;
        Ok(n)
    }
}

fn error_suffix(err: &str) -> Vec<u8> {
    let message = serde_json::to_string(&format!("error merging partial responses: {err}"))
        .unwrap_or_else(|_| "\"error merging partial responses\"".to_string());
    format!("],\"status\":\"error\",\"error\":{message}}}").into_bytes()
}

fn decode_partial(response: &http::Response<Vec<u8>>) -> Result<Vec<Vec<u8>>, String> {
    let is_framed = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        == Some(CONTENT_TYPE_ACTIVE_SERIES_FRAMED);
    let mut decoder = ShardActiveSeriesResponseDecoder::new(response.body().clone());
    if is_framed {
        decoder.stream_framed_data()
    } else {
        decoder.decode()?;
        decoder.stream_data()
    }
}

pub fn total_shards_control_header() -> &'static str {
    TOTAL_SHARDS_CONTROL_HEADER
}
