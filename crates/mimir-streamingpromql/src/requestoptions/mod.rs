//! Per-request option decoding and propagation.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/requestoptions.

use std::collections::BTreeMap;
use std::sync::Arc;

pub const CACHE_CONTROL_HEADER: &str = "Cache-Control";
pub const NO_STORE_VALUE: &str = "no-store";
pub const TOTAL_SHARDS_CONTROL_HEADER: &str = "Sharding-Control";

/// HTTP header values, keyed by canonical header name.
///
/// This keeps request options independent of a specific HTTP implementation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeaderMap {
    values: BTreeMap<String, Vec<String>>,
}

impl HeaderMap {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, name: impl AsRef<str>, value: impl Into<String>) {
        self.values
            .insert(canonical_header_name(name.as_ref()), vec![value.into()]);
    }

    pub fn append(&mut self, name: impl AsRef<str>, value: impl Into<String>) {
        self.values
            .entry(canonical_header_name(name.as_ref()))
            .or_default()
            .push(value.into());
    }

    pub fn values(&self, name: &str) -> &[String] {
        self.values
            .get(&canonical_header_name(name))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.values(name).first().map(String::as_str)
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &[String])> {
        self.values
            .iter()
            .map(|(name, values)| (name.as_str(), values.as_slice()))
    }

    fn set(&mut self, name: &str, value: String) {
        self.insert(name, value);
    }
}

fn canonical_header_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut uppercase = true;
    for ch in name.chars() {
        if ch == '-' {
            out.push(ch);
            uppercase = true;
        } else if uppercase {
            out.extend(ch.to_uppercase());
            uppercase = false;
        } else {
            out.extend(ch.to_lowercase());
        }
    }
    out
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Options {
    pub cache_disabled: bool,
    pub sharding_disabled: bool,
    pub total_shards: i32,
    pub propagated_headers: HeaderMap,
}

impl Options {
    pub fn cache_disabled(&self) -> bool {
        self.cache_disabled
    }

    pub fn sharding_disabled(&self) -> bool {
        self.sharding_disabled
    }

    pub fn total_shards(&self) -> i32 {
        self.total_shards
    }

    pub fn propagated_headers(&self) -> &HeaderMap {
        &self.propagated_headers
    }
}

#[derive(Clone, Debug, Default)]
pub struct OptionDecoder {
    pub propagated_headers: Vec<String>,
}

impl OptionDecoder {
    pub fn new(propagated_headers: Vec<String>) -> Self {
        Self { propagated_headers }
    }

    pub fn decode_options(&self, headers: &HeaderMap) -> Result<Options, String> {
        let mut opts = Options {
            cache_disabled: decode_cache_disabled_option(headers),
            ..Options::default()
        };

        for value in headers.values(TOTAL_SHARDS_CONTROL_HEADER) {
            let shards = value
                .parse::<i32>()
                .map_err(|err| format!("invalid {TOTAL_SHARDS_CONTROL_HEADER} header: {err}"))?;
            opts.total_shards = shards;
            if opts.total_shards < 1 {
                opts.sharding_disabled = true;
            }
        }

        for name in &self.propagated_headers {
            let values = headers.values(name);
            if !values.is_empty() {
                for value in values {
                    opts.propagated_headers.append(name, value.clone());
                }
            }
        }

        Ok(opts)
    }
}

pub fn decode_cache_disabled_option(headers: &HeaderMap) -> bool {
    headers
        .values(CACHE_CONTROL_HEADER)
        .iter()
        .any(|value| value.contains(NO_STORE_VALUE))
}

pub fn encode_options(headers: &mut HeaderMap, opts: &Options) {
    if opts.cache_disabled {
        headers.set(CACHE_CONTROL_HEADER, NO_STORE_VALUE.to_string());
    }
    if opts.sharding_disabled {
        headers.set(TOTAL_SHARDS_CONTROL_HEADER, "0".to_string());
    }
    if opts.total_shards > 0 {
        headers.set(TOTAL_SHARDS_CONTROL_HEADER, opts.total_shards.to_string());
    }
}

#[derive(Clone, Default)]
pub struct RequestContext {
    options: Option<Arc<Options>>,
}

impl RequestContext {
    pub fn background() -> Self {
        Self::default()
    }

    pub fn with_options(options: Options) -> Self {
        Self {
            options: Some(Arc::new(options)),
        }
    }

    pub fn options_from_context(&self) -> Options {
        self.options
            .as_ref()
            .map(|options| options.as_ref().clone())
            .unwrap_or_default()
    }
}

pub fn context_with_options(ctx: &RequestContext, opts: Options) -> RequestContext {
    let _ = ctx;
    RequestContext::with_options(opts)
}

pub fn options_from_context(ctx: &RequestContext) -> Options {
    ctx.options_from_context()
}
