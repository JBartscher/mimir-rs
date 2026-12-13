//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/request_validation.go.

use std::sync::Arc;

use super::roundtrip::{is_cardinality_query, MiddlewareError, RoundTripper};

pub const REQUEST_VALIDATION_FAILED_FMT: &str = "request validation failed for ";
pub const ERR_METRICS_QUERY_REQUEST_VALIDATION_FAILED: &str =
    "request validation failed for metrics query";
pub const ERR_LABELS_QUERY_REQUEST_VALIDATION_FAILED: &str =
    "request validation failed for labels query";
pub const ERR_CARDINALITY_QUERY_REQUEST_VALIDATION_FAILED: &str =
    "request validation failed for cardinality query";

pub struct MetricsQueryRequestValidationRoundTripper {
    pub next: Arc<dyn RoundTripper>,
}

impl MetricsQueryRequestValidationRoundTripper {
    pub fn new(next: Arc<dyn RoundTripper>) -> Self {
        Self { next }
    }

    pub fn round_trip(
        &self,
        req: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        decode_metrics_query_request(req)?;
        self.next.round_trip(req)
    }
}

pub struct LabelsQueryRequestValidationRoundTripper {
    pub next: Arc<dyn RoundTripper>,
}

impl LabelsQueryRequestValidationRoundTripper {
    pub fn new(next: Arc<dyn RoundTripper>) -> Self {
        Self { next }
    }

    pub fn round_trip(
        &self,
        req: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        decode_labels_series_query_request(req)?;
        self.next.round_trip(req)
    }
}

pub struct CardinalityQueryRequestValidationRoundTripper {
    pub next: Arc<dyn RoundTripper>,
}

impl CardinalityQueryRequestValidationRoundTripper {
    pub fn new(next: Arc<dyn RoundTripper>) -> Self {
        Self { next }
    }

    pub fn round_trip(
        &self,
        req: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        decode_cardinality_query_params(req)?;
        self.next.round_trip(req)
    }
}

pub fn decode_metrics_query_request(req: &http::Request<Vec<u8>>) -> Result<(), MiddlewareError> {
    super::codec::Codec::default()
        .decode_metrics_query_request(req)
        .map(|_| ())
}

pub fn decode_labels_series_query_request(
    req: &http::Request<Vec<u8>>,
) -> Result<(), MiddlewareError> {
    super::codec::decode_labels_series_query_request(req).map(|_| ())
}

pub fn decode_cardinality_query_params(
    req: &http::Request<Vec<u8>>,
) -> Result<(), MiddlewareError> {
    use super::roundtrip::{is_active_series_query, CARDINALITY_LABEL_VALUES_PATH_SUFFIX};
    let path = req.uri().path();
    let form = cardinality_form(req)?;
    let values = |name: &[u8]| form.get(name).map(Vec::as_slice).unwrap_or_default();
    if !is_cardinality_query(path) && !is_active_series_query(path) {
        return Err(MiddlewareError::bad_data(
            "unknown cardinality API endpoint",
        ));
    }
    if path.ends_with(CARDINALITY_LABEL_VALUES_PATH_SUFFIX) {
        let names = values(b"label_names[]");
        if names.is_empty() {
            return Err(MiddlewareError::bad_data(
                "'label_names[]' param is required",
            ));
        }
        for name in names {
            if name.is_empty() || std::str::from_utf8(name).is_err() {
                return Err(MiddlewareError::bad_data(format!(
                    "invalid 'label_names' param '{}'",
                    String::from_utf8_lossy(name)
                )));
            }
        }
    }
    match values(b"selector") {
        [] if is_active_series_query(path) => {
            return Err(MiddlewareError::bad_data("missing 'selector' parameter"))
        }
        [] => {}
        [selector] => {
            let selector = std::str::from_utf8(selector).map_err(|err| {
                MiddlewareError::bad_data(format!("failed to parse selector: {err}"))
            })?;
            mimir_promql::parse_metric_selector(selector)
                .1
                .map_err(|err| {
                    MiddlewareError::bad_data(format!("failed to parse selector: {err}"))
                })?;
        }
        _ => {
            return Err(MiddlewareError::bad_data(
                "multiple 'selector' params are not allowed",
            ))
        }
    }
    if is_active_series_query(path) {
        return Ok(());
    }
    match values(b"limit") {
        [] => {}
        [value] => {
            let value = String::from_utf8_lossy(value);
            let limit = value.parse::<i64>().map_err(|err| {
                let reason = match err.kind() {
                    std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                        "value out of range"
                    }
                    _ => "invalid syntax",
                };
                MiddlewareError::bad_data(format!("strconv.Atoi: parsing {value:?}: {reason}"))
            })?;
            if limit < 0 {
                return Err(MiddlewareError::bad_data(
                    "'limit' param cannot be less than '0'",
                ));
            }
        }
        _ => {
            return Err(MiddlewareError::bad_data(
                "multiple 'limit' params are not allowed",
            ))
        }
    }
    if let Some(method) = values(b"count_method").first() {
        if method != b"active" && method != b"inmemory" {
            return Err(MiddlewareError::bad_data(format!(
                "invalid 'count_method' param '{}'. valid options are: [active,inmemory]",
                String::from_utf8_lossy(method)
            )));
        }
    }
    Ok(())
}

type FormValues = std::collections::BTreeMap<Vec<u8>, Vec<Vec<u8>>>;

// Go's url.Values stores arbitrary bytes: don't lose invalid UTF-8 before label-name validation.
fn cardinality_form(req: &http::Request<Vec<u8>>) -> Result<FormValues, MiddlewareError> {
    let mut values = FormValues::new();
    let mut append = |input: &[u8]| -> Result<(), MiddlewareError> {
        // net/url.ParseQuery's default 10,000-parameter limit applies per input.
        if input.iter().filter(|&&b| b == b'&').nth(9_999).is_some() {
            return Err(MiddlewareError::bad_data(
                "number of URL query parameters exceeded limit",
            ));
        }
        for pair in input.split(|&b| b == b'&').filter(|s| !s.is_empty()) {
            if pair.contains(&b';') {
                return Err(MiddlewareError::bad_data(
                    "invalid semicolon separator in query",
                ));
            }
            let split = pair.iter().position(|&b| b == b'=').unwrap_or(pair.len());
            let key = unescape(&pair[..split])?;
            let value = unescape(pair.get(split + 1..).unwrap_or_default())?;
            values.entry(key).or_default().push(value);
        }
        Ok(())
    };
    if matches!(
        *req.method(),
        http::Method::POST | http::Method::PUT | http::Method::PATCH
    ) && req
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| {
            v.trim()
                .eq_ignore_ascii_case("application/x-www-form-urlencoded")
        })
    {
        if req.body().len() > 10 << 20 {
            return Err(MiddlewareError::bad_data("http: POST too large"));
        }
        append(req.body())?;
    }
    if let Some(query) = req.uri().query() {
        append(query.as_bytes())?;
    }
    Ok(values)
}

fn unescape(input: &[u8]) -> Result<Vec<u8>, MiddlewareError> {
    let mut bytes = Vec::with_capacity(input.len());
    let mut s = input;
    while let Some((&first, tail)) = s.split_first() {
        match first {
            b'%' => {
                let byte = tail
                    .get(..2)
                    .filter(|v| v.iter().all(u8::is_ascii_hexdigit))
                    .and_then(|v| std::str::from_utf8(v).ok())
                    .and_then(|v| u8::from_str_radix(v, 16).ok())
                    .ok_or_else(|| {
                        MiddlewareError::bad_data(format!(
                            "invalid URL escape {:?}",
                            String::from_utf8_lossy(&s[..s.len().min(3)])
                        ))
                    })?;
                bytes.push(byte);
                s = &tail[2..];
                continue;
            }
            b'+' => bytes.push(b' '),
            byte => bytes.push(byte),
        }
        s = tail;
    }
    Ok(bytes)
}
