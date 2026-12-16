//! Ported from github.com/grafana/mimir/pkg/storegateway/gateway_tenants_http.go

use std::fmt::Write as _;
use std::time::SystemTime;

pub struct TenantsPageContents {
    pub now: SystemTime,
    pub tenants: Vec<String>,
}

pub fn tenants_page(tenants: &[String], now: SystemTime) -> String {
    let mut out = String::new();
    out.push_str("<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Store-gateway: bucket tenants</title>\n</head>\n<body>\n<h1>Store-gateway: bucket tenants</h1>\n");
    let _ = writeln!(
        out,
        "<p>Current time: {}</p>",
        html_escape(&go_time_string(now))
    );
    out.push_str("<table border=\"1\" cellpadding=\"5\" style=\"border-collapse: collapse\">\n    <thead>\n    <tr>\n        <th>Tenant</th>\n    </tr>\n    </thead>\n    <tbody style=\"font-family: monospace;\">\n");
    for tenant in tenants {
        let _ = writeln!(
            out,
            "    <tr>\n        <td><a href=\"tenant/{}/blocks\">{}</a></td>\n    </tr>",
            html_escape(&url_normalize(tenant)),
            html_escape(tenant),
        );
    }
    out.push_str("    </tbody>\n</table>\n</body>\n</html>");
    out
}

pub fn tenants_json(tenants: &[String], now: SystemTime) -> String {
    #[derive(serde::Serialize)]
    struct Out<'a> {
        now: String,
        #[serde(skip_serializing_if = "<[String]>::is_empty")]
        tenants: &'a [String],
    }
    serde_json::to_string(&Out {
        now: go_rfc3339_nano(now),
        tenants,
    })
    .unwrap_or_else(|_| "{}".to_string())
}

fn utc_parts(now: SystemTime) -> (chrono::DateTime<chrono::Utc>, String) {
    let now: chrono::DateTime<chrono::Utc> = now.into();
    let nanos = format!("{:09}", now.timestamp_subsec_nanos());
    let trimmed = nanos.trim_end_matches('0');
    let frac = if trimmed.is_empty() {
        String::new()
    } else {
        format!(".{trimmed}")
    };
    (now, frac)
}

/// Go `time.Time.MarshalJSON` (RFC3339Nano, trailing zeros trimmed) for a UTC time.
pub fn go_rfc3339_nano(now: SystemTime) -> String {
    let (now, frac) = utc_parts(now);
    format!("{}{frac}Z", now.format("%Y-%m-%dT%H:%M:%S"))
}

/// Go `time.Time.String()` for a UTC time (without the monotonic clock reading).
pub fn go_time_string(now: SystemTime) -> String {
    let (now, frac) = utc_parts(now);
    format!("{}{frac} +0000 UTC", now.format("%Y-%m-%d %H:%M:%S"))
}

/// html/template text escaping.
pub fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            '+' => out.push_str("&#43;"),
            '\0' => out.push('\u{FFFD}'),
            c => out.push(c),
        }
    }
    out
}

/// html/template `urlNormalizer` used inside `href` attributes.
pub fn url_normalize(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            b'!' | b'#' | b'$' | b'&' | b'*' | b'+' | b',' | b'/' | b':' | b';' | b'=' | b'?'
            | b'@' | b'[' | b']' => out.push(b as char),
            b'%' if i + 2 < bytes.len()
                && bytes[i + 1].is_ascii_hexdigit()
                && bytes[i + 2].is_ascii_hexdigit() =>
            {
                out.push('%')
            }
            b => out.push_str(&format!("%{b:02x}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn times_render_like_go() {
        let t = UNIX_EPOCH + Duration::new(1_797_099_215, 698_286_196);
        assert_eq!("2026-12-12T18:13:35.698286196Z", go_rfc3339_nano(t));
        assert_eq!("2026-12-12 18:13:35.698286196 +0000 UTC", go_time_string(t));
        let t = UNIX_EPOCH + Duration::new(1_797_099_215, 500_000_000);
        assert_eq!("2026-12-12T18:13:35.5Z", go_rfc3339_nano(t));
        let t = UNIX_EPOCH + Duration::new(1_797_099_215, 0);
        assert_eq!("2026-12-12T18:13:35Z", go_rfc3339_nano(t));
    }

    #[test]
    fn tenants_are_escaped_like_html_template() {
        let page = tenants_page(&["a<b>'(c)".to_string()], UNIX_EPOCH);
        assert!(
            page.contains(r#"<a href="tenant/a%3cb%3e%27%28c%29/blocks">a&lt;b&gt;&#39;(c)</a>"#),
            "{page}"
        );
        assert!(
            page.contains("<p>Current time: 1970-01-01 00:00:00 &#43;0000 UTC</p>"),
            "{page}"
        );
        assert!(!page.contains("SystemTime"));
    }
}
