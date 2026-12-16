//! Ported from github.com/grafana/dskit/middleware/http_tracing.go and
//! github.com/grafana/mimir/cmd/query-tee/main.go (`initTracing`).

use std::collections::HashSet;

use axum::http::HeaderMap;
use mimir_common::tracing::{
    export_span, extract_from_http_headers, global_tracing, now_unix_nanos,
    start_server_span_context, ExportedSpan, SpanAttrValue, SpanAttribute, TraceContext,
};

const MAX_HEADERS_AS_SPAN_ATTRIBUTES: usize = 100;
const ALWAYS_EXCLUDED_HEADERS: [&str; 5] = [
    "Cookie",
    "X-Csrf-Token",
    "Authorization",
    "X-Grafana-Id",
    "X-Access-Token",
];

pub fn service_name() -> String {
    for key in ["OTEL_SERVICE_NAME", "JAEGER_SERVICE_NAME"] {
        if let Ok(name) = std::env::var(key) {
            if !name.is_empty() {
                return name;
            }
        }
    }
    "query-tee".to_string()
}

#[derive(Clone, Debug, Default)]
pub struct TraceOptions {
    pub create_new_traces: bool,
    pub trace_headers: bool,
    pub excluded_headers: HashSet<String>,
}

impl TraceOptions {
    pub fn new(create_new_traces: bool, trace_headers: bool, exclude_list: &str) -> Self {
        let mut excluded_headers: HashSet<String> = ALWAYS_EXCLUDED_HEADERS
            .iter()
            .map(|h| (*h).to_string())
            .collect();
        excluded_headers.extend(
            exclude_list
                .split(',')
                .map(str::trim)
                .filter(|h| !h.is_empty())
                .map(canonical_header_key),
        );
        Self {
            create_new_traces,
            trace_headers,
            excluded_headers,
        }
    }
}

fn canonical_header_key(key: &str) -> String {
    key.split('-')
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => {
                    first.to_ascii_uppercase().to_string() + &chars.as_str().to_ascii_lowercase()
                }
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join("-")
}

/// A server span that has been started for one request and is exported when it ends.
pub struct ActiveSpan {
    pub context: TraceContext,
    parent_span_id: Option<[u8; 8]>,
    name: String,
    start_unix_nano: u64,
    attributes: Vec<SpanAttribute>,
}

impl ActiveSpan {
    pub fn start(
        opts: &TraceOptions,
        method: &str,
        route: &str,
        path: &str,
        headers: &HeaderMap,
    ) -> Option<Self> {
        let extracted = extract_from_http_headers(headers);
        let (context, parent_span_id) =
            start_server_span_context(&extracted, opts.create_new_traces);
        if !context.is_valid() {
            return None;
        }
        let exporting =
            context.is_sampled() && global_tracing().is_some_and(|t| t.exporter.is_some());
        let mut attributes = Vec::new();
        if exporting {
            attributes.push(string_attr("http.request.method", method));
            attributes.push(string_attr("url.path", path));
            if route != "other" {
                attributes.push(string_attr("http.route", route));
            }
            if opts.trace_headers {
                attributes.extend(header_attributes(headers, &opts.excluded_headers));
            }
        }
        Some(Self {
            context,
            parent_span_id,
            name: format!("HTTP {method} - {route}"),
            start_unix_nano: now_unix_nanos(),
            attributes: if exporting { attributes } else { Vec::new() },
        })
    }

    pub fn finish(self, status: u16) {
        if !self.context.is_sampled() {
            return;
        }
        let Some(rt) = global_tracing() else {
            return;
        };
        let mut attributes = self.attributes;
        attributes.push(SpanAttribute {
            key: "http.response.status_code".to_string(),
            value: SpanAttrValue::Int(i64::from(status)),
        });
        export_span(ExportedSpan {
            service_name: rt.service_name.clone(),
            trace_id: self.context.trace_id,
            span_id: self.context.span_id,
            parent_span_id: self.parent_span_id,
            name: self.name,
            kind: 2,
            start_time_unix_nano: self.start_unix_nano,
            end_time_unix_nano: now_unix_nanos(),
            attributes,
            status_error: status >= 500,
        });
    }
}

fn string_attr(key: &str, value: &str) -> SpanAttribute {
    SpanAttribute {
        key: key.to_string(),
        value: SpanAttrValue::String(value.to_string()),
    }
}

pub fn header_attributes(headers: &HeaderMap, excluded: &HashSet<String>) -> Vec<SpanAttribute> {
    let mut out = Vec::new();
    for (i, name) in headers.keys().enumerate() {
        if i >= MAX_HEADERS_AS_SPAN_ATTRIBUTES {
            break;
        }
        let canonical = canonical_header_key(name.as_str());
        if excluded.contains(&canonical) {
            out.push(string_attr(
                &format!("http.header.{canonical}.present"),
                "true",
            ));
            continue;
        }
        let values: Vec<String> = headers
            .get_all(name)
            .iter()
            .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
            .collect();
        out.push(SpanAttribute {
            key: format!("http.header.{canonical}"),
            value: SpanAttrValue::StringArray(values),
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn service_name_prefers_otel_then_jaeger_then_default() {
        std::env::remove_var("OTEL_SERVICE_NAME");
        std::env::remove_var("JAEGER_SERVICE_NAME");
        assert_eq!("query-tee", service_name());
        std::env::set_var("JAEGER_SERVICE_NAME", "jaeger-name");
        assert_eq!("jaeger-name", service_name());
        std::env::set_var("OTEL_SERVICE_NAME", "otel-name");
        assert_eq!("otel-name", service_name());
        std::env::remove_var("OTEL_SERVICE_NAME");
        std::env::remove_var("JAEGER_SERVICE_NAME");
    }

    #[test]
    fn header_attributes_redact_always_excluded_and_configured_headers() {
        let opts = TraceOptions::new(false, true, "x-secret, user-agent");
        let mut headers = HeaderMap::new();
        headers.insert("authorization", HeaderValue::from_static("Bearer token"));
        headers.insert("x-secret", HeaderValue::from_static("hidden"));
        headers.insert("x-public", HeaderValue::from_static("shown"));
        let attrs = header_attributes(&headers, &opts.excluded_headers);
        let find = |key: &str| attrs.iter().find(|a| a.key == key).map(|a| a.value.clone());
        assert_eq!(
            Some(SpanAttrValue::String("true".to_string())),
            find("http.header.Authorization.present")
        );
        assert_eq!(
            Some(SpanAttrValue::String("true".to_string())),
            find("http.header.X-Secret.present")
        );
        assert_eq!(
            Some(SpanAttrValue::StringArray(vec!["shown".to_string()])),
            find("http.header.X-Public")
        );
        assert!(find("http.header.Authorization").is_none());
    }

    #[test]
    fn mandatory_excluded_headers_never_export_raw_values() {
        let opts = TraceOptions::new(false, true, "");
        let mut headers = HeaderMap::new();
        for name in [
            "x-access-token",
            "x-grafana-id",
            "x-csrf-token",
            "cookie",
            "authorization",
        ] {
            headers.insert(name, HeaderValue::from_static("raw-secret-value"));
        }
        let attrs = header_attributes(&headers, &opts.excluded_headers);
        assert_eq!(attrs.len(), 5);
        for attr in &attrs {
            assert!(attr.key.ends_with(".present"), "{}", attr.key);
            assert_eq!(attr.value, SpanAttrValue::String("true".to_string()));
        }
        assert!(attrs
            .iter()
            .any(|a| a.key == "http.header.X-Access-Token.present"));
        assert!(attrs
            .iter()
            .any(|a| a.key == "http.header.X-Grafana-Id.present"));
        assert!(!format!("{attrs:?}").contains("raw-secret-value"));
    }

    #[test]
    fn span_is_not_started_when_tracing_is_disabled() {
        let opts = TraceOptions::new(true, true, "");
        let headers = HeaderMap::new();
        if global_tracing().is_none() {
            assert!(ActiveSpan::start(&opts, "GET", "r", "/p", &headers).is_none());
        }
    }
}
