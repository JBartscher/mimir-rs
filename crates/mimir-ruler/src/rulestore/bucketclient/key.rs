//! Rule object key encoding/decoding.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rulestore/bucketclient/bucket_client.go.

use base64::engine::general_purpose::URL_SAFE;
use base64::Engine;

use crate::rulestore::store::RuleStoreError;

pub const RULES_PREFIX: &str = "rules";
pub const DIR_DELIM: &str = "/";

pub fn encode_base64_url(value: &[u8]) -> String {
    URL_SAFE.encode(value)
}

/// Reproduces Go's base64.URLEncoding.DecodeString error text, which the
/// upstream tests assert verbatim.
pub fn go_base64_url_decode(input: &str) -> Result<Vec<u8>, String> {
    let bytes = input.as_bytes();
    // Go ignores newline/CR and validates the quantum structure itself.
    let mut cleaned = Vec::with_capacity(bytes.len());
    for &b in bytes {
        if b != b'\n' && b != b'\r' {
            cleaned.push(b);
        }
    }
    let mut out = Vec::with_capacity(cleaned.len() * 3 / 4 + 3);
    let mut index = 0usize;
    while index < cleaned.len() {
        let mut dbuf = [0u8; 4];
        let mut dlen = 4usize;
        let mut j = 0usize;
        while j < 4 {
            if index == cleaned.len() {
                if j == 0 {
                    return Ok(out);
                }
                return Err(format!("illegal base64 data at input byte {}", index - j));
            }
            let byte = cleaned[index];
            let at = index;
            index += 1;
            let decoded = decode_symbol(byte);
            if let Some(decoded) = decoded {
                dbuf[j] = decoded;
                j += 1;
                continue;
            }
            if byte != b'=' {
                return Err(format!("illegal base64 data at input byte {at}"));
            }
            // Padding reached.
            match j {
                0 | 1 => {
                    return Err(format!("illegal base64 data at input byte {}", index - 1));
                }
                2 => {
                    if index == cleaned.len() {
                        return Err(format!("illegal base64 data at input byte {}", index));
                    }
                    if cleaned[index] != b'=' {
                        return Err(format!("illegal base64 data at input byte {}", index - 1));
                    }
                    index += 1;
                }
                _ => {}
            }
            dlen = j;
            if index < cleaned.len() {
                return Err(format!("illegal base64 data at input byte {index}"));
            }
            break;
        }
        if dlen < 2 {
            if cleaned.is_empty() {
                return Ok(out);
            }
            return Err(format!("illegal base64 data at input byte {index}"));
        }
        let value = ((dbuf[0] as u32) << 18)
            | ((dbuf[1] as u32) << 12)
            | ((dbuf[2] as u32) << 6)
            | dbuf[3] as u32;
        out.push((value >> 16) as u8);
        if dlen > 2 {
            out.push((value >> 8) as u8);
        }
        if dlen > 3 {
            out.push(value as u8);
        }
    }
    Ok(out)
}

fn decode_symbol(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'-' => Some(62),
        b'_' => Some(63),
        _ => None,
    }
}

pub fn get_namespace_prefix(namespace: &str) -> String {
    format!("{}{DIR_DELIM}", encode_base64_url(namespace.as_bytes()))
}

pub fn get_rule_group_object_key(namespace: &str, group: &str) -> String {
    format!(
        "{}{}",
        get_namespace_prefix(namespace),
        encode_base64_url(group.as_bytes())
    )
}

/// Parses an object key in the format "<namespace>/<rules group>".
pub fn parse_rule_group_object_key(
    key: &str,
) -> std::result::Result<(String, String), RuleStoreError> {
    let parts: Vec<&str> = key.split(DIR_DELIM).collect();
    if parts.len() != 2 {
        return Err(RuleStoreError::InvalidRuleGroupKey);
    }
    let decoded_namespace = go_base64_url_decode(parts[0]).map_err(RuleStoreError::Other)?;
    if decoded_namespace.is_empty() {
        return Err(RuleStoreError::EmptyNamespace);
    }
    let decoded_group = go_base64_url_decode(parts[1]).map_err(RuleStoreError::Other)?;
    if decoded_group.is_empty() {
        return Err(RuleStoreError::EmptyGroupName);
    }
    Ok((
        String::from_utf8_lossy(&decoded_namespace).into_owned(),
        String::from_utf8_lossy(&decoded_group).into_owned(),
    ))
}

/// Parses an object key in the format "<user>/<namespace>/<rules group>".
pub fn parse_rule_group_object_key_with_user(
    key: &str,
) -> std::result::Result<(String, String, String), RuleStoreError> {
    let Some((user, rest)) = key.split_once(DIR_DELIM) else {
        return Err(RuleStoreError::InvalidRuleGroupKey);
    };
    if user.is_empty() {
        return Err(RuleStoreError::EmptyUser);
    }
    let (namespace, group) = parse_rule_group_object_key(rest)?;
    Ok((user.to_string(), namespace, group))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_errors_match_go() {
        let cases = [
            ("invalid", 4usize),
            ("a", 0),
            ("abcde", 4),
            ("!!!!", 0),
            ("aGVsbG8=", usize::MAX),
            ("my-namespace", usize::MAX),
        ];
        for (input, byte) in cases {
            match go_base64_url_decode(input) {
                Ok(_) => assert_eq!(byte, usize::MAX, "{input}"),
                Err(e) => assert_eq!(
                    e,
                    format!("illegal base64 data at input byte {byte}"),
                    "{input}"
                ),
            }
        }
    }

    #[test]
    fn key_round_trip() {
        let key = get_rule_group_object_key("my-namespace", "my-group");
        assert_eq!(key, "bXktbmFtZXNwYWNl/bXktZ3JvdXA=");
        let (ns, group) = match parse_rule_group_object_key(&key) {
            Ok(parsed) => parsed,
            Err(error) => panic!("{error}"),
        };
        assert_eq!(ns, "my-namespace");
        assert_eq!(group, "my-group");
        let (user, ns, group) =
            match parse_rule_group_object_key_with_user(&format!("user-1/{key}")) {
                Ok(parsed) => parsed,
                Err(error) => panic!("{error}"),
            };
        assert_eq!(user, "user-1");
        assert_eq!(ns, "my-namespace");
        assert_eq!(group, "my-group");
    }
}
