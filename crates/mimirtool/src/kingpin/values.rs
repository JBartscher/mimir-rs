//! `Value.Set` semantics of the flag/argument types mimirtool registers.
//!
//! Ported from github.com/alecthomas/kingpin/v2/{values.go,values_generated.go}, Go's `flag`
//! package values (registered through kingpin by the blocks commands), github.com/xhit/go-str2duration,
//! github.com/grafana/dskit/flagext/{secret,time,stringslicecsv}.go,
//! github.com/grafana/mimir/pkg/storage/bucket/s3/config.go (`bucketLookupTypeValue`) and
//! github.com/grafana/mimir/pkg/mimirtool/commands/{remote_read,backfill,analyse_grafana}.go.

use mimir_config::ConfigError;
use mimir_promql::Parser;

/// Validates `value` for a value of Go type `ty` and returns the value to record.
pub fn set(
    ty: &str,
    enum_options: &[String],
    stat: Option<&str>,
    value: &str,
) -> Result<String, String> {
    let elem = ty.strip_prefix("[]").unwrap_or(ty);
    match elem {
        "*kingpin.boolValue" => go_parse_bool(value).map(|b| b.to_string()).ok_or_else(|| {
            format!(
                "strconv.ParseBool: parsing {}: invalid syntax",
                go_quote(value)
            )
        }),
        "*flag.boolValue" => go_parse_bool(value)
            .map(|b| b.to_string())
            .ok_or_else(|| "parse error".to_string()),
        "*kingpin.intValue" => match mimir_config::flags::go_parse_float(value) {
            Ok(f) => Ok((f as i64).to_string()),
            Err(e) => Err(strconv_error("ParseFloat", value, &e)),
        },
        "*flag.intValue" => mimir_config::flags::go_parse_int(value)
            .map(|v| v.to_string())
            .map_err(|e| flag_error(&e)),
        "*flag.uint64Value" => mimir_config::flags::go_parse_uint(value)
            .map(|v| v.to_string())
            .map_err(|e| flag_error(&e)),
        "*kingpin.uint64Value" => mimir_config::flags::go_parse_uint(value)
            .map(|v| v.to_string())
            .map_err(|e| strconv_error("ParseUint", value, &e)),
        "*flag.durationValue" => mimir_config::parse_go_duration(value)
            .map(mimir_config::format_go_duration)
            .map_err(|_| "parse error".to_string()),
        "*kingpin.durationValue" => str2duration(value).map(mimir_config::format_go_duration),
        "*kingpin.enumValue" => {
            if enum_options.iter().any(|o| o == value) {
                Ok(value.to_string())
            } else {
                Err(format!(
                    "enum value must be one of {}, got '{value}'",
                    enum_options.join(",")
                ))
            }
        }
        "*kingpin.stringMapValue" => match value.find([':', '=']) {
            Some(i) => Ok(format!("{}={}", &value[..i], &value[i + 1..])),
            None => Err(format!("expected KEY=VALUE got '{value}'")),
        },
        "*kingpin.fileStatValue" => file_stat(value, stat.unwrap_or("any")),
        "*kingpin.fileValue" => std::fs::File::open(value)
            .map(|_| value.to_string())
            .map_err(|e| mimir_config::error::go_path_error("open", value, &e)),
        "*kingpin.regexpValue" => match go_regexp_error(value) {
            Some(e) => Err(e),
            None => regex::Regex::new(value)
                .map(|_| value.to_string())
                .map_err(|_| {
                    format!("error parsing regexp: invalid or unsupported Perl syntax: `{value}`")
                }),
        },
        "*kingpin.urlValue" => url_check(value).map(|_| value.to_string()),
        "*flagext.Time" => flagext_time(value).map(|_| value.to_string()),
        "*s3.bucketLookupTypeValue" => match value {
            "auto" | "virtual-hosted" | "path" => Ok(value.to_string()),
            _ => Err(format!("unsupported bucket lookup type: {value}")),
        },
        "*commands.selectorFlag" => {
            let (_, res) = crate::util::create_promql_parser(false).parse_metric_selector(value);
            res.map(|_| value.to_string())
                .map_err(|e| format!("error parsing selector '{value}': {e}"))
        }
        "*commands.blockList" => match std::fs::metadata(value) {
            Err(_) => Err(format!("directory {} doesn't exist", go_quote(value))),
            Ok(m) if !m.is_dir() => Err(format!("{} must be a directory", go_quote(value))),
            Ok(_) => Ok(clean_path(value)),
        },
        _ => Ok(value.to_string()),
    }
}

/// Go `regexp/syntax` errors for unbalanced groups/classes, stray repetition operators and a
/// trailing backslash (`error parsing regexp: <code>: \`<expr>\``).
fn go_regexp_error(re: &str) -> Option<String> {
    let err = |code: &str, expr: &str| Some(format!("error parsing regexp: {code}: `{expr}`"));
    let chars: Vec<(usize, char)> = re.char_indices().collect();
    let mut depth = 0usize;
    let mut prev_repeatable = false;
    let mut prev_was_repeat = false;
    let mut i = 0;
    while i < chars.len() {
        let (pos, c) = chars[i];
        match c {
            '\\' => {
                if i + 1 >= chars.len() {
                    return err("trailing backslash at end of expression", "");
                }
                i += 2;
                prev_repeatable = true;
                prev_was_repeat = false;
                continue;
            }
            '[' => {
                let mut j = i + 1;
                if j < chars.len() && chars[j].1 == '^' {
                    j += 1;
                }
                if j < chars.len() && chars[j].1 == ']' {
                    j += 1;
                }
                while j < chars.len() && chars[j].1 != ']' {
                    if chars[j].1 == '\\' {
                        j += 1;
                    }
                    j += 1;
                }
                if j >= chars.len() {
                    return err("missing closing ]", &re[pos..]);
                }
                i = j + 1;
                prev_repeatable = true;
                prev_was_repeat = false;
                continue;
            }
            '(' => {
                depth += 1;
                prev_repeatable = false;
                prev_was_repeat = false;
            }
            ')' => {
                if depth == 0 {
                    return err("unexpected )", re);
                }
                depth -= 1;
                prev_repeatable = true;
                prev_was_repeat = false;
            }
            '*' | '+' | '?' => {
                if prev_was_repeat && c != '?' {
                    let start = chars[i - 1].0;
                    return err(
                        "invalid nested repetition operator",
                        &re[start..pos + c.len_utf8()],
                    );
                }
                if !prev_repeatable && !prev_was_repeat {
                    return err(
                        "missing argument to repetition operator",
                        &re[pos..pos + c.len_utf8()],
                    );
                }
                prev_was_repeat = c != '?' || !prev_was_repeat;
                prev_repeatable = false;
            }
            '|' => {
                prev_repeatable = false;
                prev_was_repeat = false;
            }
            _ => {
                prev_repeatable = true;
                prev_was_repeat = false;
            }
        }
        i += 1;
    }
    if depth > 0 {
        return err("missing closing )", re);
    }
    None
}

/// Go `strconv.ParseBool`.
fn go_parse_bool(s: &str) -> Option<bool> {
    match s {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

fn go_quote(s: &str) -> String {
    format!("{s:?}")
}

fn config_msg(e: &ConfigError) -> String {
    match e {
        ConfigError::Flag(m) | ConfigError::Validation(m) => m.clone(),
        other => other.to_string(),
    }
}

/// Go `flag` package `numError`: `parse error` / `value out of range`.
fn flag_error(e: &ConfigError) -> String {
    config_msg(e)
}

/// `*strconv.NumError`: `strconv.ParseX: parsing "v": invalid syntax|value out of range`.
fn strconv_error(func: &str, value: &str, e: &ConfigError) -> String {
    let reason = if config_msg(e) == "value out of range" {
        "value out of range"
    } else {
        "invalid syntax"
    };
    format!("strconv.{func}: parsing {}: {reason}", go_quote(value))
}

fn file_stat(value: &str, kind: &str) -> Result<String, String> {
    let meta = match std::fs::metadata(value) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(format!("path '{value}' does not exist"))
        }
        Err(e) => return Err(mimir_config::error::go_path_error("stat", value, &e)),
    };
    let name = std::path::Path::new(value)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| value.to_string());
    match kind {
        "file" if meta.is_dir() => Err(format!("'{name}' is a directory")),
        "dir" if !meta.is_dir() => Err(format!("'{name}' is a file")),
        _ => Ok(value.to_string()),
    }
}

/// dskit `flagext.Time.Set`.
fn flagext_time(s: &str) -> Result<(), String> {
    if s == "0"
        || chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok()
        || chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M").is_ok()
        || chrono::DateTime::parse_from_rfc3339(s).is_ok()
    {
        return Ok(());
    }
    Err(format!("failed to parse time: {}", go_quote(s)))
}

/// Go `url.Parse` failure modes: control characters and malformed percent escapes.
fn url_check(s: &str) -> Result<(), String> {
    if s.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(format!(
            "invalid URL: parse {}: net/url: invalid control character in URL",
            go_quote(s)
        ));
    }
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let ok = b.get(i + 1).is_some_and(u8::is_ascii_hexdigit)
                && b.get(i + 2).is_some_and(u8::is_ascii_hexdigit);
            if !ok {
                let end = (i + 3).min(b.len());
                return Err(format!(
                    "invalid URL: parse {}: invalid URL escape {}",
                    go_quote(s),
                    go_quote(&s[i..end])
                ));
            }
            i += 3;
        } else {
            i += 1;
        }
    }
    Ok(())
}

/// Go `filepath.Clean`.
pub fn clean_path(p: &str) -> String {
    if p.is_empty() {
        return ".".to_string();
    }
    let rooted = p.starts_with('/');
    let mut out: Vec<&str> = Vec::new();
    for part in p.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if out.last().is_some_and(|l| *l != "..") {
                    out.pop();
                } else if !rooted {
                    out.push("..");
                }
            }
            other => out.push(other),
        }
    }
    let joined = out.join("/");
    match (rooted, joined.is_empty()) {
        (true, _) => format!("/{joined}"),
        (false, true) => ".".to_string(),
        (false, false) => joined,
    }
}

/// github.com/xhit/go-str2duration/v2 `ParseDuration` (Go durations plus `d` and `w`).
pub fn str2duration(orig: &str) -> Result<i64, String> {
    let invalid = || format!("time: invalid duration \"{orig}\"");
    let mut s = orig;
    let mut d: i64 = 0;
    let mut neg = false;
    if let Some(c) = s.chars().next() {
        if c == '-' || c == '+' {
            neg = c == '-';
            s = &s[1..];
        }
    }
    if s == "0" {
        return Ok(0);
    }
    if s.is_empty() {
        return Err(invalid());
    }
    while !s.is_empty() {
        let b = s.as_bytes();
        if !(b[0] == b'.' || b[0].is_ascii_digit()) {
            return Err(invalid());
        }
        let pl = s.len();
        let digits = s.bytes().take_while(u8::is_ascii_digit).count();
        let mut v: i64 = 0;
        for c in s[..digits].bytes() {
            if v > (i64::MAX - 9) / 10 {
                return Err(invalid());
            }
            v = v * 10 + i64::from(c - b'0');
        }
        s = &s[digits..];
        let pre = pl != s.len();
        let (mut f, mut scale, mut post) = (0i64, 1f64, false);
        if s.starts_with('.') {
            s = &s[1..];
            let pl = s.len();
            let mut overflow = false;
            let n = s.bytes().take_while(u8::is_ascii_digit).count();
            for c in s[..n].bytes() {
                if overflow {
                    continue;
                }
                if f > (i64::MAX - 1) / 10 {
                    overflow = true;
                    continue;
                }
                let y = f * 10 + i64::from(c - b'0');
                if y < 0 {
                    overflow = true;
                    continue;
                }
                f = y;
                scale *= 10.0;
            }
            s = &s[n..];
            post = pl != s.len();
        }
        if !pre && !post {
            return Err(invalid());
        }
        let i = s
            .bytes()
            .position(|c| c == b'.' || c.is_ascii_digit())
            .unwrap_or(s.len());
        if i == 0 {
            return Err(format!("time: missing unit in duration \"{orig}\""));
        }
        let u = &s[..i];
        s = &s[i..];
        let unit: i64 = match u {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            "d" => 86_400_000_000_000,
            "w" => 604_800_000_000_000,
            _ => return Err(format!("time: unknown unit \"{u}\" in duration \"{orig}\"")),
        };
        if v > i64::MAX / unit {
            return Err(invalid());
        }
        v *= unit;
        if f > 0 {
            v += (f as f64 * (unit as f64 / scale)) as i64;
            if v < 0 {
                return Err(invalid());
            }
        }
        d += v;
        if d < 0 {
            return Err(invalid());
        }
    }
    Ok(if neg { -d } else { d })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn str2duration_matches_go() {
        assert_eq!(str2duration("1d2h").unwrap(), 26 * 3_600_000_000_000);
        assert_eq!(str2duration("1w").unwrap(), 168 * 3_600_000_000_000);
        assert_eq!(str2duration("-1.5s").unwrap(), -1_500_000_000);
        assert_eq!(
            str2duration("x").unwrap_err(),
            "time: invalid duration \"x\""
        );
        assert_eq!(
            str2duration("1").unwrap_err(),
            "time: missing unit in duration \"1\""
        );
        assert_eq!(
            str2duration("1y").unwrap_err(),
            "time: unknown unit \"y\" in duration \"1y\""
        );
    }

    #[test]
    fn value_errors_match_go() {
        assert_eq!(
            set("*kingpin.intValue", &[], None, "x").unwrap_err(),
            "strconv.ParseFloat: parsing \"x\": invalid syntax"
        );
        assert_eq!(set("*kingpin.intValue", &[], None, "1.9").unwrap(), "1");
        assert_eq!(
            set("*flag.intValue", &[], None, "x").unwrap_err(),
            "parse error"
        );
        assert_eq!(
            set("*kingpin.boolValue", &[], None, "y").unwrap_err(),
            "strconv.ParseBool: parsing \"y\": invalid syntax"
        );
        assert_eq!(
            set("*kingpin.stringMapValue", &[], None, "a:b=c").unwrap(),
            "a=b=c"
        );
        assert_eq!(
            set("*kingpin.stringMapValue", &[], None, "ab").unwrap_err(),
            "expected KEY=VALUE got 'ab'"
        );
        let opts = vec!["a".to_string(), "b".to_string()];
        assert_eq!(
            set("*kingpin.enumValue", &opts, None, "c").unwrap_err(),
            "enum value must be one of a,b, got 'c'"
        );
        assert_eq!(clean_path("a//b/../c/"), "a/c");
    }
}
