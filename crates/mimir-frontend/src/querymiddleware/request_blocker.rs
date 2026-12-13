//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/request_blocker.go.

use std::collections::BTreeMap;

use mimir_common::errors::REQUEST_BLOCKED;
use regex::Regex;

use crate::querymiddleware::block_internal_functions::ApiError;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlockedRequest {
    pub path: String,
    pub method: String,
    pub query_params: BTreeMap<String, BlockedRequestQueryParam>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlockedRequestQueryParam {
    pub value: String,
    pub is_regexp: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HttpRequest<'a> {
    pub path: &'a str,
    pub method: &'a str,
    pub query_params: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl<'a> HttpRequest<'a> {
    pub fn from_url(method: &'a str, url: &'a str) -> Self {
        let (path, query) = url.split_once('?').unwrap_or((url, ""));
        let mut query_params = BTreeMap::new();
        for pair in query
            .split('&')
            .filter(|p| !p.is_empty() && !p.contains(';'))
        {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            if let (Some(key), Some(value)) = (query_unescape(key), query_unescape(value)) {
                query_params.entry(key).or_insert(value);
            }
        }
        Self {
            path,
            method,
            query_params,
        }
    }
}

fn query_unescape(input: &str) -> Option<Vec<u8>> {
    let mut bytes = input.bytes();
    let mut out = Vec::with_capacity(input.len());
    while let Some(b) = bytes.next() {
        out.push(match b {
            b'+' => b' ',
            b'%' => {
                let hi = char::from(bytes.next()?).to_digit(16)?;
                let lo = char::from(bytes.next()?).to_digit(16)?;
                (hi * 16 + lo) as u8
            }
            b => b,
        });
    }
    Some(out)
}

pub fn new_request_blocked_error() -> ApiError {
    ApiError::new(
        "bad_data",
        REQUEST_BLOCKED.message("the request has been blocked by the cluster administrator"),
    )
}

pub fn is_blocked(rules: &[BlockedRequest], request: &HttpRequest<'_>) -> Option<ApiError> {
    for blocked in rules {
        if !blocked.path.is_empty() && blocked.path != request.path {
            continue;
        }
        if !blocked.method.is_empty() && blocked.method != request.method {
            continue;
        }
        if !blocked.query_params.is_empty() {
            let mut matched = false;
            for (key, expected) in &blocked.query_params {
                let actual = request
                    .query_params
                    .get(key.as_bytes())
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                if expected.is_regexp {
                    match Regex::new(&expected.value) {
                        Ok(regex) => {
                            if regex.is_match(&String::from_utf8_lossy(actual)) {
                                matched = true;
                                break;
                            }
                        }
                        Err(_) => continue,
                    }
                } else if actual == expected.value.as_bytes() {
                    matched = true;
                    break;
                }
            }
            if !matched {
                continue;
            }
        }
        return Some(new_request_blocked_error());
    }
    None
}

pub struct RequestBlocker {
    pub rules: Vec<BlockedRequest>,
    pub blocked_count: u64,
}

impl RequestBlocker {
    pub fn new(rules: Vec<BlockedRequest>) -> Self {
        Self {
            rules,
            blocked_count: 0,
        }
    }

    pub fn is_blocked(&mut self, request: &HttpRequest<'_>) -> Option<ApiError> {
        let result = is_blocked(&self.rules, request);
        if result.is_some() {
            self.blocked_count += 1;
        }
        result
    }
}
