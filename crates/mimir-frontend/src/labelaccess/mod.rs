//! Label-based access control (LBAC) parsing and enforcement.
//!
//! Ported from github.com/grafana/mimir/pkg/labelaccess/propagation.go and
//! pkg/querier/labelaccess/middleware.go.

pub mod tripperware;

use std::collections::BTreeMap;

use mimir_promql::labels::LabelMatcher;

/// Header carrying LBAC policies.
pub const HTTP_HEADER_KEY: &str = "X-Prom-Label-Policy";
/// Separator used when mixing the policy hash into cache keys (GEM extension).
pub const LABEL_POLICY_SEPARATOR: &str = "!";

pub const ERR_INVALID_HEADER_PARSE: &str =
    "invalid label policy header value, unable to parse tenant and selector";
pub const ERR_INVALID_HEADER_ESCAPE: &str =
    "invalid label policy header value unable to url escape selector string";
pub const ERR_INVALID_SELECTOR: &str =
    "invalid label policy header value unable to parse selector string";
pub const ERR_NO_MATCHER_SOURCE: &str = "no label matcher source";

/// Value stored in request extensions after the LBAC HTTP middleware runs.
pub const LABEL_POLICY_CONTEXT_KEY: &str = "labelaccess.label_policy_set";
/// Value stored in request extensions by the LBAC tripperware for cache-key separation.
pub const LABEL_POLICY_HASH_CONTEXT_KEY: &str = "labelaccess.label_policy_hash";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LabelPolicy {
    pub selector: Vec<LabelMatcher>,
}

pub type LabelPolicySet = BTreeMap<String, Vec<LabelPolicy>>;

pub fn policy_hash(policies: &LabelPolicySet) -> String {
    let mut hasher = Sha1::new();
    for (tenant, policies) in policies {
        hasher.update(tenant.as_bytes());
        for policy in policies {
            for matcher in &policy.selector {
                hasher.update(matcher.to_string().as_bytes());
            }
        }
    }
    base32_encode(&hasher.finish())
}

pub fn inject_label_matchers_slice(policies: &LabelPolicySet) -> Result<Vec<String>, String> {
    let mut values = Vec::new();
    for (instance, policies) in policies {
        for policy in policies {
            values.push(policy_to_header_value(instance, policy)?);
        }
    }
    Ok(values)
}

pub fn extract_label_matchers_slice(values: &[String]) -> Result<LabelPolicySet, String> {
    let mut out = LabelPolicySet::new();
    for header in values {
        for value in header.split(',') {
            let (instance, policy) = policy_from_header_value(value)?;
            out.entry(instance).or_default().push(policy);
        }
    }
    Ok(out)
}

pub fn extract_label_matchers_http(headers: &http::HeaderMap) -> Result<LabelPolicySet, String> {
    let values = headers
        .get_all(HTTP_HEADER_KEY)
        .iter()
        .map(|value| {
            value
                .to_str()
                .map(str::to_owned)
                .map_err(|_| ERR_INVALID_HEADER_PARSE.to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    extract_label_matchers_slice(&values)
}

pub fn inject_label_matchers_http(
    headers: &mut http::HeaderMap,
    policies: &LabelPolicySet,
) -> Result<(), String> {
    headers.remove(HTTP_HEADER_KEY);
    for value in inject_label_matchers_slice(policies)? {
        let value = http::HeaderValue::from_str(&value).map_err(|err| err.to_string())?;
        headers.append(HTTP_HEADER_KEY, value);
    }
    Ok(())
}

fn policy_to_header_value(instance: &str, policy: &LabelPolicy) -> Result<String, String> {
    let matchers = policy
        .selector
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!(
        "{}:{}",
        instance,
        go_path_escape(&format!("{{{matchers}}}"))
    ))
}

fn policy_from_header_value(value: &str) -> Result<(String, LabelPolicy), String> {
    let (tenant, selector) = value
        .split_once(':')
        .ok_or_else(|| ERR_INVALID_HEADER_PARSE.to_string())?;
    let selector = go_path_unescape(selector)
        .map_err(|err| format!("{ERR_INVALID_HEADER_ESCAPE}, '{err}'"))?;
    let (matchers, result) = mimir_promql::parse_metric_selector(&selector);
    let matchers = match (matchers, result) {
        (Some(matchers), Ok(())) => matchers,
        (_, Err(err)) => {
            return Err(format!(
                "{ERR_INVALID_SELECTOR} '{selector}', error: '{err}'"
            ))
        }
        (None, Ok(())) => {
            return Err(format!(
                "{ERR_INVALID_SELECTOR} '{selector}', error: 'no selector found'"
            ))
        }
    };
    if matchers.iter().any(|matcher| matcher.name.is_empty()) {
        return Err(format!(
            "{ERR_INVALID_SELECTOR} '{selector}', error: 'a label name was empty'"
        ));
    }
    Ok((tenant.to_string(), LabelPolicy { selector: matchers }))
}

/// Go url.PathEscape for a path segment: keeps path pchars except '/', ';', ',' and '?'.
fn go_path_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        let keep = matches!(
            byte,
            b'A'..=b'Z'
                | b'a'..=b'z'
                | b'0'..=b'9'
                | b'-'
                | b'_'
                | b'.'
                | b'~'
                | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'+'
                | b'='
                | b':'
                | b'@'
        );
        if keep {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn go_path_unescape(value: &str) -> Result<String, String> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("invalid URL escape".to_string());
            }
            let hi = hex(bytes[i + 1]).ok_or_else(|| "invalid URL escape".to_string())?;
            let lo = hex(bytes[i + 2]).ok_or_else(|| "invalid URL escape".to_string())?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|err| err.to_string())
}

fn hex(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        b'A'..=b'F' => Some(value - b'A' + 10),
        _ => None,
    }
}

/// Minimal SHA-1 for LBAC cache keys. Upstream uses SHA-1 as a non-cryptographic
/// cache-key hash, so this only needs to match its bytes exactly.
struct Sha1 {
    state: [u32; 5],
    len: u64,
    buffer: Vec<u8>,
}

impl Sha1 {
    fn new() -> Self {
        Self {
            state: [
                0x6745_2301,
                0xEFCD_AB89,
                0x98BA_DCFE,
                0x1032_5476,
                0xC3D2_E1F0,
            ],
            len: 0,
            buffer: Vec::new(),
        }
    }

    fn update(&mut self, mut bytes: &[u8]) {
        self.len = self.len.wrapping_add(bytes.len() as u64);
        if !self.buffer.is_empty() {
            let needed = 64 - self.buffer.len();
            let take = needed.min(bytes.len());
            self.buffer.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.buffer.len() == 64 {
                let block = std::mem::take(&mut self.buffer);
                self.compress(&block);
            }
        }
        while bytes.len() >= 64 {
            self.compress(&bytes[..64]);
            bytes = &bytes[64..];
        }
        self.buffer.extend_from_slice(bytes);
    }

    fn finish(mut self) -> [u8; 20] {
        let bit_len = self.len.wrapping_mul(8);
        self.buffer.push(0x80);
        while self.buffer.len() % 64 != 56 {
            self.buffer.push(0);
        }
        self.buffer.extend_from_slice(&bit_len.to_be_bytes());
        let blocks = std::mem::take(&mut self.buffer);
        for i in 0..blocks.len() / 64 {
            self.compress(&blocks[i * 64..i * 64 + 64]);
        }
        let mut out = [0u8; 20];
        for (i, word) in self.state.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    fn compress(&mut self, block: &[u8]) {
        let mut w = [0u32; 80];
        for (i, slot) in w.iter_mut().take(16).enumerate() {
            let chunk = &block[i * 4..i * 4 + 4];
            *slot = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = self.state;
        for (i, word) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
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
        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
        self.state[4] = self.state[4].wrapping_add(e);
    }
}

fn base32_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let mut out = String::new();
    let mut buffer = 0u32;
    let mut bits = 0u8;
    for byte in bytes {
        buffer = (buffer << 8) | u32::from(*byte);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_upstream_header_examples() {
        let policies = extract_label_matchers_slice(&[
            "user-1:%7Bfoo=%22bar%22%7D,user-2:%7Bfoo=%22bar%22%7D,user-1:%7Bfoo=%22car%22%7D"
                .to_string(),
            "user-2:%7Bfoo=%22car%22%7D".to_string(),
        ])
        .unwrap();
        assert_eq!(policies["user-1"].len(), 2);
        assert_eq!(policies["user-2"].len(), 2);
        assert_eq!(policies["user-1"][0].selector[0].to_string(), "foo=\"bar\"");
    }

    #[test]
    fn rejects_malformed_headers() {
        assert_eq!(
            extract_label_matchers_slice(&["%7Bfoo=%22bar%22%7D".to_string()]).unwrap_err(),
            ERR_INVALID_HEADER_PARSE
        );
        assert!(
            extract_label_matchers_slice(&["user-1:%%7Bfoo=%22bar%22%7D".to_string()])
                .unwrap_err()
                .contains(ERR_INVALID_HEADER_ESCAPE)
        );
        assert!(
            extract_label_matchers_slice(&["user-1:{foo==\"bar\"}".to_string()])
                .unwrap_err()
                .contains(ERR_INVALID_SELECTOR)
        );
    }

    #[test]
    fn policy_hash_is_stable_and_order_independent_across_tenants() {
        let mut a = LabelPolicySet::new();
        a.insert(
            "b".to_string(),
            vec![LabelPolicy {
                selector: vec![LabelMatcher::new(
                    mimir_promql::labels::MatchType::Equal,
                    "foo",
                    "bar",
                )
                .unwrap()],
            }],
        );
        a.insert("a".to_string(), vec![LabelPolicy { selector: vec![] }]);
        let mut b = LabelPolicySet::new();
        b.insert("a".to_string(), vec![LabelPolicy { selector: vec![] }]);
        b.insert(
            "b".to_string(),
            vec![LabelPolicy {
                selector: vec![LabelMatcher::new(
                    mimir_promql::labels::MatchType::Equal,
                    "foo",
                    "bar",
                )
                .unwrap()],
            }],
        );
        assert_eq!(policy_hash(&a), policy_hash(&b));
        assert!(!policy_hash(&a).is_empty());
    }

    #[test]
    fn hash_matches_go_sha1_base32_for_single_policy() {
        let mut policies = LabelPolicySet::new();
        policies.insert(
            "tenant".to_string(),
            vec![LabelPolicy {
                selector: vec![LabelMatcher::new(
                    mimir_promql::labels::MatchType::Equal,
                    "foo",
                    "bar",
                )
                .unwrap()],
            }],
        );
        // sha1(tenant + "foo=\"bar\"") via Go's LabelPolicySet.Hash, base32.StdEncoding.
        assert_eq!(policy_hash(&policies), "DNHBC3IN2BIJFOTHJWPDTM4727KEADEJ");
    }

    #[test]
    fn malformed_policy_header_is_not_treated_as_an_unrestricted_request() {
        let mut headers = http::HeaderMap::new();
        headers.append(
            HTTP_HEADER_KEY,
            http::HeaderValue::from_bytes(&[0xff]).unwrap(),
        );
        assert_eq!(
            extract_label_matchers_http(&headers),
            Err(ERR_INVALID_HEADER_PARSE.into())
        );
    }

    #[test]
    fn round_trips_header_injection() {
        let mut headers = http::HeaderMap::new();
        let mut policies = LabelPolicySet::new();
        policies.insert(
            "tenant".to_string(),
            vec![LabelPolicy {
                selector: vec![LabelMatcher::new(
                    mimir_promql::labels::MatchType::Equal,
                    "foo",
                    "bar",
                )
                .unwrap()],
            }],
        );
        inject_label_matchers_http(&mut headers, &policies).unwrap();
        let decoded = extract_label_matchers_http(&headers).unwrap();
        assert_eq!(decoded, policies);
    }
}
