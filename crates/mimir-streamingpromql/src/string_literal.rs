//! Raw-byte preservation for PromQL string literals.
//!
//! Prometheus string literals are byte strings: ÿ denotes the single byte 0xFF,
//! which is not valid UTF-8. The PromQL parser exposes literals as Rust Strings,
//! so non-UTF-8 literals are kept in a private-use marker encoding and recovered
//! here by callers that need the original bytes.

const MARKER_START: char = '';
const MARKER_END: char = '';

fn encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2 + 2);
    out.push(MARKER_START);
    for &byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0xf) as usize] as char);
    }
    out.push(MARKER_END);
    out
}

/// Recovers the original bytes of a string literal value.
pub(crate) fn decode_value(value: &str) -> Vec<u8> {
    let mut chars = value.chars();
    if chars.next() != Some(MARKER_START) {
        return value.as_bytes().to_vec();
    }
    let mut out = Vec::new();
    while let Some(high) = chars.next() {
        if high == MARKER_END {
            return out;
        }
        let Some(low) = chars.next() else {
            return value.as_bytes().to_vec();
        };
        let (Some(high), Some(low)) = (high.to_digit(16), low.to_digit(16)) else {
            return value.as_bytes().to_vec();
        };
        out.push((high * 16 + low) as u8);
    }
    value.as_bytes().to_vec()
}

fn hex_digit(c: char) -> Option<u32> {
    match c {
        '0'..='9' => Some(c as u32 - '0' as u32),
        'a'..='f' => Some(c as u32 - 'a' as u32 + 10),
        'A'..='F' => Some(c as u32 - 'A' as u32 + 10),
        _ => None,
    }
}

fn unescape_bytes(token: &str) -> Option<Vec<u8>> {
    let bytes = token.as_bytes();
    if bytes.len() < 2 {
        return None;
    }
    let quote = bytes[0];
    if bytes[bytes.len() - 1] != quote {
        return None;
    }
    let inner = &token[1..token.len() - 1];
    if quote == b'`' {
        return Some(inner.as_bytes().to_vec());
    }
    if quote != b'"' && quote != b'\'' {
        return None;
    }
    let mut out = Vec::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            let mut buf = [0u8; 4];
            out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            continue;
        }
        let esc = chars.next()?;
        match esc {
            'a' => out.push(0x07),
            'b' => out.push(0x08),
            'f' => out.push(0x0c),
            'n' => out.push(b'\n'),
            'r' => out.push(b'\r'),
            't' => out.push(b'\t'),
            'v' => out.push(0x0b),
            '\\' => out.push(b'\\'),
            '\'' => out.push(b'\''),
            '"' => out.push(b'"'),
            '0'..='7' => {
                let mut value = esc as u32 - '0' as u32;
                for _ in 0..2 {
                    match chars.next() {
                        Some(d @ '0'..='7') => value = value * 8 + (d as u32 - '0' as u32),
                        _ => return None,
                    }
                }
                if value > 255 {
                    return None;
                }
                out.push(value as u8);
            }
            'x' => {
                let mut value = 0u32;
                for _ in 0..2 {
                    value = value * 16 + hex_digit(chars.next()?)?;
                }
                out.push(value as u8);
            }
            'u' => {
                let mut value = 0u32;
                for _ in 0..4 {
                    value = value * 16 + hex_digit(chars.next()?)?;
                }
                let mut buf = [0u8; 4];
                out.extend_from_slice(char::from_u32(value)?.encode_utf8(&mut buf).as_bytes());
            }
            'U' => {
                let mut value = 0u32;
                for _ in 0..8 {
                    value = value * 16 + hex_digit(chars.next()?)?;
                }
                let mut buf = [0u8; 4];
                out.extend_from_slice(char::from_u32(value)?.encode_utf8(&mut buf).as_bytes());
            }
            _ => return None,
        }
    }
    Some(out)
}

/// Replaces each string literal's value with the private marker encoding when
/// its source token represents bytes that are not valid UTF-8.
pub(crate) fn preserve_raw_string_literals(expr: &mut mimir_promql::Expr, query: &str) {
    use mimir_promql::Expr;
    match expr {
        Expr::StringLiteral(s) => {
            let start = usize::try_from(s.pos_range.start).ok();
            let end = usize::try_from(s.pos_range.end).ok();
            let (Some(start), Some(end)) = (start, end) else {
                return;
            };
            let Some(token) = query.get(start..end) else {
                return;
            };
            let Some(bytes) = unescape_bytes(token) else {
                return;
            };
            if std::str::from_utf8(&bytes).is_err() {
                s.val = encode(&bytes);
            }
        }
        Expr::Aggregate(a) => {
            if let Some(inner) = &mut a.expr {
                preserve_raw_string_literals(inner, query);
            }
            if let Some(param) = &mut a.param {
                preserve_raw_string_literals(param, query);
            }
        }
        Expr::Binary(b) => {
            preserve_raw_string_literals(&mut b.lhs, query);
            preserve_raw_string_literals(&mut b.rhs, query);
        }
        Expr::Call(c) => {
            for arg in &mut c.args.0 {
                preserve_raw_string_literals(arg, query);
            }
        }
        Expr::MatrixSelector(m) => preserve_raw_string_literals(&mut m.vector_selector, query),
        Expr::Subquery(s) => preserve_raw_string_literals(&mut s.expr, query),
        Expr::Paren(p) => preserve_raw_string_literals(&mut p.expr, query),
        Expr::Unary(u) => preserve_raw_string_literals(&mut u.expr, query),
        Expr::StepInvariant(s) => preserve_raw_string_literals(&mut s.expr, query),
        Expr::NumberLiteral(_) | Expr::VectorSelector(_) | Expr::Duration(_) => {}
    }
}
