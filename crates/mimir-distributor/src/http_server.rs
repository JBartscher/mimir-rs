//! Distributor HTTP handler wiring.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/http_server.go.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, Request};
use axum::response::Response;
use http_body_util::BodyExt as _;
use axum::routing::{get, post};
use axum::Router;
use mimir_proto::cortexpb::WriteRequest;

use crate::distributor::Distributor;
use crate::errors::DistributorMaxWriteMessageSizeError;
use crate::push::{PushLimits, PushMetrics, RetryConfig};

pub const DEFAULT_MAX_REQUEST_SIZE: usize = 100 * 1024 * 1024;

#[derive(Clone)]
pub struct HttpPushHandler {
    pub distributor: Arc<Distributor>,
    pub metrics: Arc<PushMetrics>,
    pub retry: RetryConfig,
    pub max_request_size: usize,
    pub allow_skip_label_name_validation: bool,
    pub allow_skip_label_count_validation: bool,
}

impl HttpPushHandler {
    pub async fn push(&self, req: Request<Body>) -> Response {
        let (parts, body) = req.into_parts();
        // Go writes a 400 for a malformed Content-Type but does not return: it
        // pushes the body as RW1 and appends any later error to the same body.
        let (is_rw2, content_type_error) = match is_remote_write_2(&parts.headers) {
            Ok(is_rw2) => (is_rw2, None),
            Err(err) => (false, Some(err)),
        };
        let response = self.push_parsed(&parts.headers, body, is_rw2).await;
        let Some(message) = content_type_error else {
            return response;
        };
        let later_body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap_or_default();
        let mut first = crate::push::go_http_error(400, &message);
        first.body_mut().extend_from_slice(&later_body);
        first.map(Body::from)
    }

    async fn push_parsed(&self, headers: &HeaderMap, body: Body, is_rw2: bool) -> Response {
        // Go always reports the written counts for RW2, so every pre-admission
        // rejection (size, Snappy, protobuf, in-flight) carries explicit zeros.
        let rejected = |mut response: Response| {
            if is_rw2 {
                add_write_response_stats(&mut response, &Default::default());
            }
            response
        };
        let content_length = headers
            .get(axum::http::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<usize>().ok());
        if let Some(content_length) = content_length {
            if content_length > self.max_request_size {
                return rejected(go_http_error(
                    400,
                    &DistributorMaxWriteMessageSizeError {
                        compressed: content_length,
                        actual: 0,
                        limit: self.max_request_size,
                    }
                    .to_string(),
                ));
            }
        }
        let body = match read_limited(body, self.max_request_size.saturating_add(1)).await {
            Ok(body) => body,
            Err(err) => return rejected(go_http_error(400, &format!("read body: {err}"))),
        };
        let user_id = mimir_common::tenant::extract_org_id_from_http_headers(headers)
            .unwrap_or_default();
        let mut write_request = match decode_body(is_rw2, &body, self.max_request_size) {
            Ok(request) => request,
            Err(response) => return rejected(*response),
        };
        let skip_label_name = self.allow_skip_label_name_validation
            && write_request.skip_label_validation
            && header_str(headers, crate::push::SKIP_LABEL_NAME_VALIDATION_HEADER) == Some("true");
        let skip_label_count = self.allow_skip_label_count_validation
            && write_request.skip_label_count_validation
            && header_str(headers, crate::push::SKIP_LABEL_COUNT_VALIDATION_HEADER) == Some("true");
        write_request.skip_label_validation = skip_label_name;
        write_request.skip_label_count_validation = skip_label_count;
        let initial_state = crate::distributor::RequestState {
            unmarshal_from_rw2: is_rw2,
            ..Default::default()
        };
        let (result, state) = self
            .distributor
            .push_request_with_initial_state(&user_id, write_request, initial_state)
            .await;
        let mut response = match &result {
            Ok(_) => Response::new(Body::empty()),
            Err(err) => {
                if mimir_common::errors::error_has_context_error(
                    err,
                    mimir_common::errors::ContextError::Canceled,
                ) {
                    return go_http_error(
                        crate::push::STATUS_CLIENT_CLOSED_REQUEST,
                        &err.to_string(),
                    );
                }
                go_http_error(
                    crate::push::to_http_status(err),
                    &crate::push::valid_utf8_message(&err.to_string()),
                )
            }
        };
        // RW2 reports the samples/histograms/exemplars received in the
        // request once it passes admission, regardless of whether the push
        // succeeds. Decode failures and pre-admission rejections stay at zero.
        if is_rw2 {
            add_write_response_stats(
                &mut response,
                &state.write_response_stats.unwrap_or_default(),
            );
        }
        match result {
            Ok(_) => {
                crate::push::add_success_headers(response.headers_mut(), state.artificial_delay);
            }
            Err(err) => {
                crate::push::add_error_headers(
                    response.headers_mut(),
                    &err,
                    header_str(headers, "retry-attempt"),
                    crate::push::to_http_status(&err),
                    &self.retry,
                );
            }
        }
        response
    }
}

/// Go `http.Error`: plain-text body terminated by a newline plus nosniff.
fn go_http_error(status: u16, message: &str) -> Response {
    crate::push::go_http_error(status, message).map(Body::from)
}

/// Reads at most `limit` bytes, like Go's `io.LimitReader(body, maxSize+1)`.
async fn read_limited(body: Body, limit: usize) -> Result<bytes::Bytes, axum::Error> {
    let mut body = body;
    let mut out = bytes::BytesMut::new();
    while out.len() < limit {
        let Some(frame) = body.frame().await else {
            break;
        };
        if let Ok(data) = frame?.into_data() {
            let take = data.len().min(limit - out.len());
            out.extend_from_slice(&data[..take]);
        }
    }
    Ok(out.freeze())
}

/// Go `addWriteResponseStats`.
fn add_write_response_stats(
    response: &mut Response,
    stats: &crate::push::WriteResponseStats,
) {
    for (name, value) in [
        (crate::push::RW20_WRITTEN_SAMPLES_HEADER, stats.samples),
        (crate::push::RW20_WRITTEN_HISTOGRAMS_HEADER, stats.histograms),
        (crate::push::RW20_WRITTEN_EXEMPLARS_HEADER, stats.exemplars),
    ] {
        if let Ok(value) = value.to_string().parse() {
            response
                .headers_mut()
                .insert(axum::http::HeaderName::from_static(name), value);
        }
    }
}

fn bad_request(message: impl Into<String>) -> Box<Response> {
    Box::new(go_http_error(400, &message.into()))
}

pub type DecodeWriteRequestResult = Result<WriteRequest, Box<Response>>;

pub fn is_remote_write_2(headers: &HeaderMap) -> Result<bool, String> {
    crate::push::is_remote_write_2(headers)
}

fn decode_body(is_rw2: bool, body: &[u8], max_request_size: usize) -> DecodeWriteRequestResult {
    let body = crate::push::decompress_snappy_from_buffer(body, max_request_size)
        .map_err(|err| bad_request(err.to_string()))?;
    let mut req = mimir_proto::timeseries::PreallocWriteRequest {
        unmarshal_from_rw2: is_rw2,
        ..Default::default()
    };
    req.unmarshal(&body)
        .map(|()| req.write_request)
        .map_err(|err| bad_request(err.to_string()))
}

pub fn decode_write_request(headers: &HeaderMap, body: &[u8]) -> DecodeWriteRequestResult {
    decode_write_request_with_limit(headers, body, DEFAULT_MAX_REQUEST_SIZE)
}

pub fn decode_write_request_with_limit(
    headers: &HeaderMap,
    body: &[u8],
    max_request_size: usize,
) -> DecodeWriteRequestResult {
    let is_rw2 = is_remote_write_2(headers).map_err(bad_request)?;
    if body.len() > max_request_size {
        return Err(bad_request(
            DistributorMaxWriteMessageSizeError {
                compressed: body.len(),
                actual: 0,
                limit: max_request_size,
            }
            .to_string(),
        ));
    }
    decode_body(is_rw2, body, max_request_size)
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

pub fn router(handler: HttpPushHandler) -> Router {
    Router::new()
        .route(
            "/api/v1/push",
            post(
                move |State(handler): State<HttpPushHandler>, request: Request<Body>| {
                    let handler = handler.clone();
                    async move { handler.push(request).await }
                },
            ),
        )
        .route("/distributor/health", get(|| async { "healthy" }))
        .layer(DefaultBodyLimit::disable())
        .with_state(handler)
}

pub async fn handle_push(distributor: &Distributor, request: WriteRequest) -> Result<(), String> {
    distributor
        .push_request("", request)
        .await
        .map(|_| ())
        .map_err(|err| err.to_string())
}

pub fn push_limits(limits: &dyn PushLimits, tenant: &str) -> i64 {
    limits.max_global_exemplars_per_user(tenant)
}
