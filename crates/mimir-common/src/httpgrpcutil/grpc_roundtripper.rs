//! httpgrpc round-tripper adapters.
//!
//! Ported from github.com/grafana/mimir/pkg/util/httpgrpcutil/grpc_roundtripper.go

use std::error::Error as StdError;
use std::io::{self, Read};

use mimir_proto::httpgrpcpb::{Header, HttpRequest, HttpResponse};

use crate::errors::extract_status_from_error_chain;
use crate::propagation::Context;

/// A body whose bytes are already materialized.
pub trait Buffer {
    fn bytes(&self) -> &[u8];

    /// Go-style name for Bytes.
    #[allow(non_snake_case)]
    fn Bytes(&self) -> &[u8] {
        self.bytes()
    }
}

/// Equivalent of Go's io.ReadCloser for the round-tripper interface.
pub trait ReadCloser: Read {
    fn close(&mut self) -> io::Result<()> {
        Ok(())
    }

    /// Returns this reader as a Buffer when it is memory-backed.
    fn as_buffer(&self) -> Option<&dyn Buffer> {
        None
    }
}

/// A memory-backed ReadCloser.
#[derive(Clone, Debug, Default)]
pub struct BytesBuffer {
    data: Vec<u8>,
    position: usize,
}

impl BytesBuffer {
    pub fn new(data: Vec<u8>) -> Self {
        Self { data, position: 0 }
    }
}

impl Buffer for BytesBuffer {
    fn bytes(&self) -> &[u8] {
        &self.data
    }
}

impl Read for BytesBuffer {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.position >= self.data.len() {
            return Ok(0);
        }
        let count = buf.len().min(self.data.len() - self.position);
        buf[..count].copy_from_slice(&self.data[self.position..self.position + count]);
        self.position += count;
        Ok(count)
    }
}

impl ReadCloser for BytesBuffer {
    fn as_buffer(&self) -> Option<&dyn Buffer> {
        Some(self)
    }
}

/// Returns the bytes of a buffered body without copying the buffer contents, or reads to EOF.
pub fn read_all(reader: &mut dyn ReadCloser) -> io::Result<Vec<u8>> {
    if let Some(buffer) = reader.as_buffer() {
        return Ok(buffer.bytes().to_vec());
    }
    let mut data = Vec::new();
    reader.read_to_end(&mut data)?;
    Ok(data)
}

/// Reads all bytes from any std::io::Read.
pub fn read_all_reader(reader: &mut dyn Read) -> io::Result<Vec<u8>> {
    let mut data = Vec::new();
    reader.read_to_end(&mut data)?;
    Ok(data)
}

/// Go-style alias for read_all.
#[allow(non_snake_case)]
pub fn ReadAll(reader: &mut dyn ReadCloser) -> io::Result<Vec<u8>> {
    read_all(reader)
}

/// A gRPC-level HTTP round tripper.
pub trait GrpcRoundTripper: Send + Sync {
    fn round_trip_grpc(
        &self,
        ctx: &Context,
        request: &HttpRequest,
    ) -> std::result::Result<(HttpResponse, Option<Box<dyn ReadCloser + Send>>), BoxError>;
}

/// A synchronous httpgrpc HTTPClient.
pub trait HttpGrpcClient: Send + Sync {
    fn handle(
        &self,
        ctx: &Context,
        request: &HttpRequest,
    ) -> std::result::Result<HttpResponse, BoxError>;
}

pub type BoxError = Box<dyn StdError + Send + Sync + 'static>;

/// HTTP request representation used by the adapter.
#[derive(Clone, Debug, Default)]
pub struct HttpRequestParts {
    pub method: String,
    pub uri: String,
    pub headers: Vec<Header>,
    pub body: Vec<u8>,
}

/// Response body owned by the caller. A supplied reader is closed exactly once.
#[derive(Default)]
pub struct ResponseBody {
    inner: Option<Box<dyn ReadCloser + Send>>,
}

impl std::fmt::Debug for ResponseBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResponseBody").finish_non_exhaustive()
    }
}

impl Read for ResponseBody {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.inner.as_mut() {
            Some(body) => body.read(buf),
            None => Ok(0),
        }
    }
}

impl ReadCloser for ResponseBody {
    fn close(&mut self) -> io::Result<()> {
        match self.inner.take() {
            Some(mut body) => body.close(),
            None => Ok(()),
        }
    }

    fn as_buffer(&self) -> Option<&dyn Buffer> {
        self.inner.as_ref()?.as_buffer()
    }
}

impl Drop for ResponseBody {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

impl Buffer for io::Cursor<bytes::Bytes> {
    fn bytes(&self) -> &[u8] {
        self.get_ref()
    }
}

impl ReadCloser for io::Cursor<bytes::Bytes> {
    fn as_buffer(&self) -> Option<&dyn Buffer> {
        Some(self)
    }
}

/// HTTP response representation returned by the adapter.
#[derive(Debug, Default)]
pub struct HttpRoundTripResponse {
    pub status_code: i32,
    pub headers: hyper::HeaderMap,
    pub body: ResponseBody,
    pub content_length: i64,
}

/// Converts an httpgrpc request into the parts needed to construct a hyper request.
pub fn http_request_from_http_grpc(request: &HttpRequest) -> HttpRequestParts {
    HttpRequestParts {
        method: request.method.clone(),
        uri: request.url.clone(),
        headers: request.headers.clone(),
        body: request.body.to_vec(),
    }
}

/// Converts a hyper request into an httpgrpc request, matching httpgrpc.FromHTTPRequest.
pub fn from_http_request(
    request: &hyper::Request<Vec<u8>>,
) -> std::result::Result<HttpRequest, BoxError> {
    let mut headers = Vec::new();
    let mut current_name: Option<String> = None;
    let mut current_values: Vec<String> = Vec::new();

    for (name, value) in request.headers() {
        let Ok(value) = value.to_str() else {
            continue;
        };
        if current_name.as_deref() == Some(name.as_str()) {
            current_values.push(value.to_string());
            continue;
        }
        if let Some(key) = current_name.take() {
            headers.push(Header {
                key,
                values: std::mem::take(&mut current_values),
            });
        }
        current_name = Some(name.as_str().to_string());
        current_values.push(value.to_string());
    }
    if let Some(key) = current_name {
        headers.push(Header {
            key,
            values: current_values,
        });
    }

    Ok(HttpRequest {
        method: request.method().as_str().to_string(),
        url: request.uri().to_string(),
        headers,
        body: request.body().clone().into(),
    })
}

/// Copies httpgrpc response headers into a hyper HeaderMap, matching httpgrpc.ToHeader.
pub fn to_header(headers: &[Header], out: &mut hyper::HeaderMap) {
    for header in headers {
        let Ok(name) = hyper::header::HeaderName::from_bytes(header.key.as_bytes()) else {
            continue;
        };
        out.remove(&name);
        for value in &header.values {
            if let Ok(value) = hyper::header::HeaderValue::from_str(value) {
                out.append(name.clone(), value);
            }
        }
    }
}

/// Extracts an httpgrpc response from a tonic Status carried in an error chain.
pub fn http_response_from_error(err: &(dyn StdError + 'static)) -> Option<HttpResponse> {
    let status = extract_status_from_error_chain(err)?;
    mimir_proto::grpcutilpb::extract_http_response(&status)
}

/// Sets the Go-equivalent content length on http_resp.
///
/// Go's http.Response carries ContentLength as a separate field; the Rust counterpart keeps it in
/// HttpRoundTripResponse.
pub fn set_content_length(resp: &HttpResponse, http_resp: &mut HttpRoundTripResponse) {
    http_resp.content_length = content_length(resp, &http_resp.headers);
}

fn content_length(resp: &HttpResponse, headers: &hyper::HeaderMap) -> i64 {
    if !resp.body.is_empty() {
        return resp.body.len() as i64;
    }
    if let Some(value) = headers.get(hyper::header::CONTENT_LENGTH) {
        if let Ok(raw) = value.to_str() {
            if let Ok(content_length) = raw.parse::<i64>() {
                if content_length >= 0 {
                    return content_length;
                }
            }
        }
    }
    -1
}

/// Go-style alias for set_content_length.
#[allow(non_snake_case)]
pub fn setContentLength(resp: &HttpResponse, http_resp: &mut HttpRoundTripResponse) {
    set_content_length(resp, http_resp);
}

/// Adapter implementing the local HTTP round-tripper shape.
pub trait HttpRoundTripper: Send + Sync {
    fn round_trip(
        &self,
        request: &hyper::Request<Vec<u8>>,
    ) -> std::result::Result<HttpRoundTripResponse, BoxError>;
}

/// Adapts a GrpcRoundTripper to an HTTP round tripper.
pub struct GrpcRoundTripperAdapter {
    round_tripper: Box<dyn GrpcRoundTripper>,
}

impl GrpcRoundTripperAdapter {
    pub fn new(round_tripper: Box<dyn GrpcRoundTripper>) -> Self {
        Self { round_tripper }
    }

    pub fn round_trip(
        &self,
        request: &hyper::Request<Vec<u8>>,
    ) -> std::result::Result<HttpRoundTripResponse, BoxError> {
        let mut req = from_http_request(request)?;

        // For client requests, use the request path as the gRPC URL, as RequestURI is not set.
        let is_client_request = request.extensions().get::<ServerRequestMarker>().is_none();
        if is_client_request {
            let path = request.uri().path();
            if path.is_empty() {
                return Err("error mapping HTTP to GRPC (missing URL or URL.Path)".into());
            }
            req.url = path.to_string();
        }

        let ctx = request
            .extensions()
            .get::<Context>()
            .cloned()
            .unwrap_or_default();
        let response = self.round_tripper.round_trip_grpc(&ctx, &req);
        let (resp, body) = match response {
            Ok(values) => values,
            Err(err) => {
                if is_client_request {
                    return Err(err);
                }
                match http_response_from_error(err.as_ref()) {
                    Some(resp) => (resp, None),
                    None => return Err(err),
                }
            }
        };

        let mut headers = hyper::HeaderMap::new();
        to_header(&resp.headers, &mut headers);
        let content_length = content_length(&resp, &headers);
        Ok(HttpRoundTripResponse {
            status_code: resp.code,
            headers,
            body: ResponseBody {
                inner: Some(body.unwrap_or_else(|| Box::new(io::Cursor::new(resp.body)))),
            },
            content_length,
        })
    }
}

impl HttpRoundTripper for GrpcRoundTripperAdapter {
    fn round_trip(
        &self,
        request: &hyper::Request<Vec<u8>>,
    ) -> std::result::Result<HttpRoundTripResponse, BoxError> {
        GrpcRoundTripperAdapter::round_trip(self, request)
    }
}

/// Marker extension indicating a server-side request (RequestURI is set).
#[derive(Clone, Copy, Debug, Default)]
pub struct ServerRequestMarker;

/// Adapts an HttpGrpcClient to a GrpcRoundTripper.
pub struct HttpClientAdapter<C> {
    client: C,
}

impl<C> HttpClientAdapter<C>
where
    C: HttpGrpcClient,
{
    pub fn new(client: C) -> Self {
        Self { client }
    }
}

impl<C> GrpcRoundTripper for HttpClientAdapter<C>
where
    C: HttpGrpcClient,
{
    fn round_trip_grpc(
        &self,
        ctx: &Context,
        request: &HttpRequest,
    ) -> std::result::Result<(HttpResponse, Option<Box<dyn ReadCloser + Send>>), BoxError> {
        Ok((self.client.handle(ctx, request)?, None))
    }
}

/// Convenience constructor matching AdaptGrpcRoundTripperToHTTPRoundTripper.
pub fn adapt_grpc_round_tripper_to_http_round_tripper(
    round_tripper: Box<dyn GrpcRoundTripper>,
) -> GrpcRoundTripperAdapter {
    GrpcRoundTripperAdapter::new(round_tripper)
}

/// Convenience constructor matching AdaptHTTPGrpcClientToHTTPRoundTripper.
pub fn adapt_http_grpc_client_to_http_round_tripper<C>(client: C) -> GrpcRoundTripperAdapter
where
    C: HttpGrpcClient + 'static,
{
    GrpcRoundTripperAdapter::new(Box::new(HttpClientAdapter::new(client)))
}

/// Go-style constructor alias.
#[allow(non_snake_case)]
pub fn AdaptGrpcRoundTripperToHTTPRoundTripper(
    round_tripper: Box<dyn GrpcRoundTripper>,
) -> GrpcRoundTripperAdapter {
    adapt_grpc_round_tripper_to_http_round_tripper(round_tripper)
}

/// Go-style constructor alias.
#[allow(non_snake_case)]
pub fn AdaptHTTPGrpcClientToHTTPRoundTripper<C>(client: C) -> GrpcRoundTripperAdapter
where
    C: HttpGrpcClient + 'static,
{
    adapt_http_grpc_client_to_http_round_tripper(client)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_uses_request_context_and_buffer_fallback() {
        struct Client;
        impl HttpGrpcClient for Client {
            fn handle(&self, ctx: &Context, _: &HttpRequest) -> Result<HttpResponse, BoxError> {
                assert_eq!(ctx.typed_value::<Client, u32>("id"), Some(&42));
                Ok(HttpResponse {
                    body: "buffer".into(),
                    ..Default::default()
                })
            }
        }
        let mut req = hyper::Request::new(Vec::new());
        req.extensions_mut()
            .insert(Context::background().with_typed_value::<Client, _>("id", 42u32));
        let adapter = adapt_http_grpc_client_to_http_round_tripper(Client);
        let mut resp = adapter.round_trip(&req).unwrap();
        assert_eq!(resp.content_length, 6);
        assert_eq!(read_all(&mut resp.body).unwrap(), b"buffer");
    }

    #[test]
    fn stream_read_errors_reach_caller_and_drop_closes_reader() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        struct Reader(Arc<AtomicUsize>);
        impl Read for Reader {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("late error"))
            }
        }
        impl ReadCloser for Reader {
            fn close(&mut self) -> io::Result<()> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
        struct Streaming(Arc<AtomicUsize>);
        impl GrpcRoundTripper for Streaming {
            fn round_trip_grpc(
                &self,
                _: &Context,
                _: &HttpRequest,
            ) -> Result<(HttpResponse, Option<Box<dyn ReadCloser + Send>>), BoxError> {
                Ok((
                    HttpResponse::default(),
                    Some(Box::new(Reader(self.0.clone()))),
                ))
            }
        }

        let closes = Arc::new(AtomicUsize::new(0));
        let adapter = GrpcRoundTripperAdapter::new(Box::new(Streaming(closes.clone())));
        for explicit_close in [false, true] {
            let mut resp = adapter
                .round_trip(&hyper::Request::new(Vec::new()))
                .unwrap();
            assert_eq!(
                resp.body.read(&mut [0u8]).unwrap_err().to_string(),
                "late error"
            );
            if explicit_close {
                resp.body.close().unwrap();
            }
        }
        assert_eq!(closes.load(Ordering::SeqCst), 2);
    }

    // Upstream: pkg/util/httpgrpcutil/grpc_roundtripper_test.go::TestSetContentLength
    #[test]
    fn test_set_content_length() {
        struct Case {
            name: &'static str,
            grpc_body: Option<&'static [u8]>,
            response_headers: Vec<Header>,
            expected_content_len: i64,
        }

        let tests = vec![
            Case {
                name: "non-empty gRPC body uses body length",
                grpc_body: Some(b"hello"),
                response_headers: Vec::new(),
                expected_content_len: 5,
            },
            Case {
                name: "empty gRPC body with valid Content-Length header uses header value",
                grpc_body: None,
                response_headers: vec![Header {
                    key: "Content-Length".to_string(),
                    values: vec!["42".to_string()],
                }],
                expected_content_len: 42,
            },
            Case {
                name: "empty gRPC body with zero Content-Length header",
                grpc_body: None,
                response_headers: vec![Header {
                    key: "Content-Length".to_string(),
                    values: vec!["0".to_string()],
                }],
                expected_content_len: 0,
            },
            Case {
                name: "empty gRPC body with invalid Content-Length header falls back to -1",
                grpc_body: None,
                response_headers: vec![Header {
                    key: "Content-Length".to_string(),
                    values: vec!["not-a-number".to_string()],
                }],
                expected_content_len: -1,
            },
            Case {
                name: "empty gRPC body with negative Content-Length header falls back to -1",
                grpc_body: None,
                response_headers: vec![Header {
                    key: "Content-Length".to_string(),
                    values: vec!["-1000".to_string()],
                }],
                expected_content_len: -1,
            },
            Case {
                name: "empty gRPC body with no Content-Length header falls back to -1",
                grpc_body: None,
                response_headers: Vec::new(),
                expected_content_len: -1,
            },
        ];

        for case in tests {
            let grpc_resp = HttpResponse {
                code: 200,
                headers: case.response_headers,
                body: case.grpc_body.unwrap_or_default().to_vec().into(),
            };

            let mut http_resp = HttpRoundTripResponse::default();
            to_header(&grpc_resp.headers, &mut http_resp.headers);
            set_content_length(&grpc_resp, &mut http_resp);

            assert_eq!(
                case.expected_content_len, http_resp.content_length,
                "{}: unexpected ContentLength",
                case.name
            );
        }
    }

    #[test]
    fn test_read_all_buffer() {
        let mut buffer = BytesBuffer::new(b"hello".to_vec());
        assert_eq!(b"hello".to_vec(), read_all(&mut buffer).unwrap());
    }
}
