//! Ported from github.com/grafana/mimir/pkg/labelaccess/propagation.go

use std::collections::BTreeMap;
use std::fmt;

use mimir_promql::parse::parse_metric_selector;
use mimir_tsdb::matcher::LabelMatcher;
use thiserror::Error;

pub const HTTP_HEADER_KEY: &str = "X-Prom-Label-Policy";
const CONTEXT_KEY: &str = "mimir.labelaccess.matchers";

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum LabelAccessError {
    #[error("no label matcher source")]
    NoMatcherSource,
    #[error("invalid label policy header value, unable to parse tenant and selector")]
    InvalidHeaderParse,
    #[error("invalid label policy header value unable to url escape selector string")]
    InvalidHeaderEscape,
    #[error("invalid label policy header value unable to parse selector string")]
    InvalidSelector,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LabelPolicy {
    pub selector: Vec<LabelMatcher>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LabelPolicySet {
    policies: BTreeMap<String, Vec<LabelPolicy>>,
}

impl LabelPolicySet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, instance: impl Into<String>, policies: Vec<LabelPolicy>) {
        self.policies.insert(instance.into(), policies);
    }

    pub fn get(&self, instance: &str) -> Option<&[LabelPolicy]> {
        self.policies.get(instance).map(Vec::as_slice)
    }

    pub fn len(&self) -> usize {
        self.policies.len()
    }
    pub fn is_empty(&self) -> bool {
        self.policies.is_empty()
    }
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Vec<LabelPolicy>)> {
        self.policies.iter()
    }

    pub fn hash(&self) -> String {
        let mut bytes = Vec::new();
        for (tenant, policies) in &self.policies {
            bytes.extend_from_slice(tenant.as_bytes());
            for policy in policies {
                for matcher in &policy.selector {
                    bytes.extend_from_slice(matcher.to_string().as_bytes());
                }
            }
        }
        base32_sha1(&bytes)
    }
}

impl From<BTreeMap<String, Vec<LabelPolicy>>> for LabelPolicySet {
    fn from(policies: BTreeMap<String, Vec<LabelPolicy>>) -> Self {
        Self { policies }
    }
}

pub fn policy_to_header_value(
    instance_name: &str,
    policy: &LabelPolicy,
) -> Result<String, LabelAccessError> {
    let matchers: Vec<String> = policy.selector.iter().map(ToString::to_string).collect();
    Ok(format!(
        "{instance_name}:{}",
        path_escape(&format!("{{{}}}", matchers.join(", ")))
    ))
}

pub fn policy_from_header_value(header: &str) -> Result<(String, LabelPolicy), LabelAccessError> {
    let Some((instance, escaped)) = header.split_once(':') else {
        return Err(LabelAccessError::InvalidHeaderParse);
    };
    let selector = path_unescape(escaped).map_err(|_| LabelAccessError::InvalidHeaderEscape)?;
    let (matchers, result) = parse_metric_selector(&selector);
    result.map_err(|_| LabelAccessError::InvalidSelector)?;
    let matchers = matchers.unwrap_or_default();
    if matchers.iter().any(|matcher| matcher.name.is_empty()) {
        return Err(LabelAccessError::InvalidSelector);
    }
    Ok((instance.to_string(), LabelPolicy { selector: matchers }))
}

pub fn inject_label_matchers_slice(
    policies: &LabelPolicySet,
) -> Result<Vec<String>, LabelAccessError> {
    let mut values = Vec::new();
    for (instance, policies) in policies.iter() {
        for policy in policies {
            values.push(policy_to_header_value(instance, policy)?);
        }
    }
    Ok(values)
}

pub fn extract_label_matchers_slice(values: &[String]) -> Result<LabelPolicySet, LabelAccessError> {
    let mut result = LabelPolicySet::new();
    for header in values {
        for value in header.split(',') {
            let (instance, policy) = policy_from_header_value(value)?;
            result.policies.entry(instance).or_default().push(policy);
        }
    }
    Ok(result)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LabelAccessContext {
    pub tenant_id: Option<String>,
    pub policies: LabelPolicySet,
}

pub fn inject_label_access_context(policies: LabelPolicySet) -> LabelAccessContext {
    LabelAccessContext {
        policies,
        ..Default::default()
    }
}

pub fn extract_label_matchers_context(
    ctx: &LabelAccessContext,
) -> Result<LabelPolicySet, LabelAccessError> {
    if ctx.policies.is_empty() && ctx.tenant_id.is_none() {
        return Err(LabelAccessError::NoMatcherSource);
    }
    Ok(ctx.policies.clone())
}

pub fn context_key() -> &'static str {
    CONTEXT_KEY
}

/// Port of `InjectLabelMatchersContext` onto the request-scoped propagation context.
pub fn inject_label_matchers_propagation(
    ctx: &mimir_common::propagation::Context,
    matchers: LabelPolicySet,
) -> mimir_common::propagation::Context {
    ctx.with_typed_value::<LabelPolicySet, _>(CONTEXT_KEY, matchers)
}

/// Port of `ExtractLabelMatchersContext` from the request-scoped propagation context.
pub fn extract_label_matchers_propagation(
    ctx: &mimir_common::propagation::Context,
) -> Result<LabelPolicySet, LabelAccessError> {
    ctx.typed_value::<LabelPolicySet, LabelPolicySet>(CONTEXT_KEY)
        .cloned()
        .ok_or(LabelAccessError::NoMatcherSource)
}

pub fn path_escape(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

pub fn path_unescape(value: &str) -> Result<String, String> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes[idx] == b'%' {
            if idx + 2 >= bytes.len() {
                return Err("invalid URL escape".into());
            }
            let hex =
                std::str::from_utf8(&bytes[idx + 1..idx + 3]).map_err(|err| err.to_string())?;
            let byte = u8::from_str_radix(hex, 16).map_err(|err| err.to_string())?;
            out.push(byte);
            idx += 3;
        } else {
            out.push(bytes[idx]);
            idx += 1;
        }
    }
    String::from_utf8(out).map_err(|err| err.to_string())
}

fn base32_sha1(input: &[u8]) -> String {
    let digest = sha1_digest(input);
    const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let mut out = String::new();
    let mut buffer = 0_u32;
    let mut bits = 0_u8;
    for byte in digest {
        buffer = (buffer << 8) | byte as u32;
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(ALPHABET[((buffer >> bits) & 31) as usize] as char);
        }
    }
    if bits > 0 {
        out.push(ALPHABET[((buffer << (5 - bits)) & 31) as usize] as char);
    }
    while !out.len().is_multiple_of(8) {
        out.push('=');
    }
    out
}

fn sha1_digest(input: &[u8]) -> [u8; 20] {
    let mut h = [
        0x67452301_u32,
        0xefcdab89,
        0x98badcfe,
        0x10325476,
        0xc3d2e1f0,
    ];
    let bit_len = (input.len() as u64) * 8;
    let mut data = input.to_vec();
    data.push(0x80);
    while data.len() % 64 != 56 {
        data.push(0);
    }
    data.extend_from_slice(&bit_len.to_be_bytes());
    for block in data.as_chunks::<64>().0 {
        let mut w = [0_u32; 80];
        for (idx, word) in block.as_chunks::<4>().0.iter().enumerate() {
            w[idx] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for idx in 16..80 {
            w[idx] = (w[idx - 3] ^ w[idx - 8] ^ w[idx - 14] ^ w[idx - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for (idx, word) in w.iter().enumerate() {
            let (f, k) = match idx {
                0..=19 => ((b & c) | ((!b) & d), 0x5a827999),
                20..=39 => (b ^ c ^ d, 0x6ed9eba1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1bbcdc),
                _ => (b ^ c ^ d, 0xca62c1d6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0_u8; 20];
    for (idx, word) in h.iter().enumerate() {
        out[idx * 4..idx * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[allow(dead_code)]
fn _assert_error_display(err: LabelAccessError) -> String {
    format!("{err}")
}

#[allow(dead_code)]
fn _assert_fmt(value: impl fmt::Display) -> String {
    value.to_string()
}
