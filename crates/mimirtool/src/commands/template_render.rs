//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/template_render.go.

use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};

use anyhow::Result;
use chrono::{DateTime, Utc};
use mimir_alertmanager::alertspb::TemplateDesc;
use mimir_alertmanager::template::{load_templates, Alert, Alerts, Data, KV};
use serde::Deserialize;

use crate::env_var::EnvVarNames;

#[derive(Clone, Debug, Default)]
pub struct TemplateRenderCmd {
    pub template_files_globs: Vec<String>,
    pub template_type: String,
    pub template_text: String,
    pub template_data: Option<Vec<u8>>,
    pub tenant_id: String,
}

#[derive(Debug, Deserialize)]
struct JsonData {
    #[serde(default)]
    receiver: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    alerts: Vec<JsonAlert>,
    #[serde(default, rename = "notification_reason")]
    notification_reason: String,
    #[serde(default, rename = "groupLabels")]
    group_labels: KV,
    #[serde(default, rename = "commonLabels")]
    common_labels: KV,
    #[serde(default, rename = "commonAnnotations")]
    common_annotations: KV,
    #[serde(default, rename = "routeLabels")]
    route_labels: KV,
    #[serde(default, rename = "externalURL")]
    external_url: String,
}

#[derive(Debug, Deserialize)]
struct JsonAlert {
    #[serde(default)]
    status: String,
    #[serde(default)]
    labels: KV,
    #[serde(default)]
    annotations: KV,
    #[serde(default, rename = "startsAt")]
    starts_at: Option<DateTime<Utc>>,
    #[serde(default, rename = "endsAt")]
    ends_at: Option<DateTime<Utc>>,
    #[serde(default, rename = "generatorURL")]
    generator_url: String,
    #[serde(default)]
    fingerprint: String,
}

impl From<JsonData> for Data {
    fn from(value: JsonData) -> Self {
        Data {
            receiver: value.receiver,
            status: value.status,
            alerts: Alerts(
                value
                    .alerts
                    .into_iter()
                    .map(|alert| Alert {
                        status: alert.status,
                        labels: alert.labels,
                        annotations: alert.annotations,
                        starts_at: alert.starts_at.unwrap_or(DateTime::<Utc>::UNIX_EPOCH),
                        ends_at: alert.ends_at.unwrap_or(DateTime::<Utc>::UNIX_EPOCH),
                        generator_url: alert.generator_url,
                        fingerprint: alert.fingerprint,
                    })
                    .collect(),
            ),
            notification_reason: value.notification_reason,
            group_labels: value.group_labels,
            common_labels: value.common_labels,
            common_annotations: value.common_annotations,
            route_labels: value.route_labels,
            external_url: value.external_url,
            route_labels_rendered: false,
        }
    }
}

#[allow(non_snake_case)]
pub fn TemplateRender(cmd: &TemplateRenderCmd) -> Result<String, String> {
    let mut desc = Vec::new();
    for path in expand_globs(&cmd.template_files_globs)? {
        let body = read_template_file(&path)?;
        desc.push(TemplateDesc {
            filename: path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default(),
            body,
        });
    }
    let template = load_templates(&desc, &cmd.tenant_id).map_err(|err| err.to_string())?;
    let data: Data = match &cmd.template_data {
        Some(bytes) => serde_json::from_slice::<JsonData>(bytes)
            .map_err(|err| err.to_string())?
            .into(),
        None => default_data(),
    };
    if cmd.template_type == "html" {
        template
            .execute_html_string(&cmd.template_text, &data)
            .map_err(|err| err.to_string())
    } else {
        template
            .execute_text_string(&cmd.template_text, &data)
            .map_err(|err| err.to_string())
    }
}

fn default_data() -> Data {
    let now = Utc::now();
    let labels = |entries: &[(&str, &str)]| {
        KV(entries
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect())
    };
    Data {
        receiver: "receiver".into(),
        status: "alertstatus".into(),
        alerts: Alerts(vec![
            Alert {
                status: "alertstatus".into(),
                labels: labels(&[
                    ("label1", "value1"),
                    ("label2", "value2"),
                    ("instance", "foo.bar:1234"),
                    ("commonlabelkey1", "commonlabelvalue1"),
                    ("commonlabelkey2", "commonlabelvalue2"),
                ]),
                annotations: labels(&[
                    ("annotation1", "value1"),
                    ("annotation2", "value2"),
                    ("commonannotationkey1", "commonannotationvalue1"),
                    ("commonannotationkey2", "commonannotationvalue2"),
                ]),
                starts_at: now - chrono::Duration::minutes(5),
                ends_at: now,
                generator_url: "https://example.com".into(),
                fingerprint: "fingerprint1".into(),
            },
            Alert {
                status: "alertstatus".into(),
                labels: labels(&[
                    ("foo", "bar"),
                    ("baz", "qux"),
                    ("commonlabelkey1", "commonlabelvalue1"),
                    ("commonlabelkey2", "commonlabelvalue2"),
                ]),
                annotations: labels(&[
                    ("aaa", "bbb"),
                    ("ccc", "ddd"),
                    ("commonannotationkey1", "commonannotationvalue1"),
                    ("commonannotationkey2", "commonannotationvalue2"),
                ]),
                starts_at: now - chrono::Duration::minutes(10),
                ends_at: now,
                generator_url: "https://example.com".into(),
                fingerprint: "fingerprint2".into(),
            },
        ]),
        notification_reason: String::new(),
        group_labels: labels(&[
            ("grouplabelkey1", "grouplabelvalue1"),
            ("grouplabelkey2", "grouplabelvalue2"),
        ]),
        common_labels: labels(&[
            ("alertname", "AlertNameExample"),
            ("customer", "testing_purpose"),
            ("environment", "lab"),
            ("commonlabelkey1", "commonlabelvalue1"),
            ("commonlabelkey2", "commonlabelvalue2"),
        ]),
        common_annotations: labels(&[
            ("commonannotationkey1", "commonannotationvalue1"),
            ("commonannotationkey2", "commonannotationvalue2"),
        ]),
        route_labels: KV::default(),
        external_url: "https://example.com".into(),
        route_labels_rendered: false,
    }
}

fn go_io_error(err: &std::io::Error) -> String {
    let text = err.to_string();
    let text = text.split(" (os error").next().unwrap_or(&text);
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_lowercase().chain(chars).collect(),
        None => String::new(),
    }
}

fn read_template_file(path: &Path) -> Result<String, String> {
    let bytes = std::fs::File::open(path)
        .map_err(|err| format!("open {}: {}", path.display(), go_io_error(&err)))
        .and_then(|mut file| {
            let mut buf = Vec::new();
            std::io::Read::read_to_end(&mut file, &mut buf)
                .map(|_| buf)
                .map_err(|err| format!("read {}: {}", path.display(), go_io_error(&err)))
        })?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn expand_globs(patterns: &[String]) -> Result<Vec<PathBuf>, String> {
    let mut paths = Vec::new();
    for pattern in patterns {
        let matches = go_glob(pattern.as_bytes())?;
        paths.extend(
            matches
                .into_iter()
                .map(|m| PathBuf::from(OsString::from_vec(m))),
        );
    }
    Ok(paths)
}

const BAD_PATTERN: &str = "syntax error in pattern";

fn decode_rune(s: &[u8]) -> (u32, usize) {
    let Some(&b) = s.first() else {
        return (0xFFFD, 0);
    };
    if b < 0x80 {
        return (u32::from(b), 1);
    }
    let n = if b >= 0xF0 {
        4
    } else if b >= 0xE0 {
        3
    } else if b >= 0xC0 {
        2
    } else {
        return (0xFFFD, 1);
    };
    if s.len() < n {
        return (0xFFFD, 1);
    }
    match std::str::from_utf8(&s[..n]) {
        Ok(text) => (text.chars().next().map_or(0xFFFD, u32::from), n),
        Err(_) => (0xFFFD, 1),
    }
}

fn scan_chunk(mut pattern: &[u8]) -> (bool, &[u8], &[u8]) {
    let mut star = false;
    while pattern.first() == Some(&b'*') {
        pattern = &pattern[1..];
        star = true;
    }
    let mut inrange = false;
    let mut i = 0;
    while i < pattern.len() {
        match pattern[i] {
            b'\\' => {
                if i + 1 < pattern.len() {
                    i += 1;
                }
            }
            b'[' => inrange = true,
            b']' => inrange = false,
            b'*' if !inrange => return (star, &pattern[..i], &pattern[i..]),
            _ => {}
        }
        i += 1;
    }
    (star, pattern, &[])
}

fn get_esc(mut chunk: &[u8]) -> Result<(u32, &[u8]), &'static str> {
    if chunk.is_empty() || chunk[0] == b'-' || chunk[0] == b']' {
        return Err(BAD_PATTERN);
    }
    if chunk[0] == b'\\' {
        chunk = &chunk[1..];
        if chunk.is_empty() {
            return Err(BAD_PATTERN);
        }
    }
    let (r, n) = decode_rune(chunk);
    let rest = &chunk[n..];
    if (r == 0xFFFD && n == 1) || rest.is_empty() {
        return Err(BAD_PATTERN);
    }
    Ok((r, rest))
}

fn match_chunk<'a>(mut chunk: &[u8], mut s: &'a [u8]) -> Result<(&'a [u8], bool), &'static str> {
    let mut failed = false;
    while !chunk.is_empty() {
        failed = failed || s.is_empty();
        match chunk[0] {
            b'[' => {
                let mut r = 0u32;
                if !failed {
                    let (rr, n) = decode_rune(s);
                    r = rr;
                    s = &s[n..];
                }
                chunk = &chunk[1..];
                let mut negated = false;
                if chunk.first() == Some(&b'^') {
                    negated = true;
                    chunk = &chunk[1..];
                }
                let mut matched = false;
                let mut nrange = 0;
                loop {
                    if chunk.first() == Some(&b']') && nrange > 0 {
                        chunk = &chunk[1..];
                        break;
                    }
                    let (lo, rest) = get_esc(chunk)?;
                    chunk = rest;
                    let mut hi = lo;
                    if chunk[0] == b'-' {
                        let (h, rest) = get_esc(&chunk[1..])?;
                        hi = h;
                        chunk = rest;
                    }
                    matched = matched || (lo <= r && r <= hi);
                    nrange += 1;
                }
                failed = failed || matched == negated;
            }
            b'?' => {
                if !failed {
                    failed = s[0] == b'/';
                    let (_, n) = decode_rune(s);
                    s = &s[n..];
                }
                chunk = &chunk[1..];
            }
            _ => {
                if chunk[0] == b'\\' {
                    chunk = &chunk[1..];
                    if chunk.is_empty() {
                        return Err(BAD_PATTERN);
                    }
                }
                if !failed {
                    failed = chunk[0] != s[0];
                    s = &s[1..];
                }
                chunk = &chunk[1..];
            }
        }
    }
    if failed {
        return Ok((&[], false));
    }
    Ok((s, true))
}

fn go_match(mut pattern: &[u8], mut name: &[u8]) -> Result<bool, &'static str> {
    'pattern: while !pattern.is_empty() {
        let (star, chunk, rest) = scan_chunk(pattern);
        pattern = rest;
        if star && chunk.is_empty() {
            return Ok(!name.contains(&b'/'));
        }
        let (t, ok) = match_chunk(chunk, name)?;
        if ok && (t.is_empty() || !pattern.is_empty()) {
            name = t;
            continue;
        }
        if star {
            let mut i = 0;
            while i < name.len() && name[i] != b'/' {
                let (t, ok) = match_chunk(chunk, &name[i + 1..])?;
                if ok {
                    if pattern.is_empty() && !t.is_empty() {
                        i += 1;
                        continue;
                    }
                    name = t;
                    continue 'pattern;
                }
                i += 1;
            }
        }
        return Ok(false);
    }
    Ok(name.is_empty())
}

fn has_meta(path: &[u8]) -> bool {
    path.iter().any(|b| matches!(b, b'*' | b'?' | b'[' | b'\\'))
}

fn go_clean(path: &[u8]) -> Vec<u8> {
    if path.is_empty() {
        return b".".to_vec();
    }
    let rooted = path[0] == b'/';
    let mut out: Vec<&[u8]> = Vec::new();
    for part in path.split(|b| *b == b'/') {
        match part {
            b"" | b"." => {}
            b".." => {
                if out.last().is_some_and(|last| *last != b"..") {
                    out.pop();
                } else if !rooted {
                    out.push(part);
                }
            }
            _ => out.push(part),
        }
    }
    let mut cleaned = Vec::new();
    if rooted {
        cleaned.push(b'/');
    }
    cleaned.extend(out.join(&b'/'));
    if cleaned.is_empty() {
        cleaned.push(b'.');
    }
    cleaned
}

fn go_join(dir: &[u8], name: &[u8]) -> Vec<u8> {
    let mut joined = dir.to_vec();
    joined.push(b'/');
    joined.extend_from_slice(name);
    go_clean(&joined)
}

fn go_glob(pattern: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    go_glob_with_limit(pattern, 0)
}

fn go_glob_with_limit(pattern: &[u8], depth: usize) -> Result<Vec<Vec<u8>>, String> {
    if depth == 10000 {
        return Err(BAD_PATTERN.into());
    }
    go_match(pattern, b"").map_err(str::to_string)?;
    if !has_meta(pattern) {
        let exists = std::fs::symlink_metadata(Path::new(OsStr::from_bytes(pattern))).is_ok();
        return Ok(if exists {
            vec![pattern.to_vec()]
        } else {
            Vec::new()
        });
    }
    let split = pattern
        .iter()
        .rposition(|b| *b == b'/')
        .map_or(0, |i| i + 1);
    let (dir, file) = pattern.split_at(split);
    let dir: Vec<u8> = match dir {
        b"" => b".".to_vec(),
        b"/" => dir.to_vec(),
        _ => dir[..dir.len() - 1].to_vec(),
    };
    if !has_meta(&dir) {
        return glob_dir(&dir, file, Vec::new());
    }
    if dir == pattern {
        return Err(BAD_PATTERN.into());
    }
    let mut matches = Vec::new();
    for d in go_glob_with_limit(&dir, depth + 1)? {
        matches = glob_dir(&d, file, matches)?;
    }
    Ok(matches)
}

fn glob_dir(dir: &[u8], pattern: &[u8], mut matches: Vec<Vec<u8>>) -> Result<Vec<Vec<u8>>, String> {
    let dir_path = Path::new(OsStr::from_bytes(dir));
    if !std::fs::metadata(dir_path).is_ok_and(|m| m.is_dir()) {
        return Ok(matches);
    }
    let Ok(entries) = std::fs::read_dir(dir_path) else {
        return Ok(matches);
    };
    let mut names: Vec<Vec<u8>> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().into_vec())
        .collect();
    names.sort();
    for name in names {
        if go_match(pattern, &name).map_err(str::to_string)? {
            matches.push(go_join(dir, &name));
        }
    }
    Ok(matches)
}

pub fn run(ctx: &crate::kingpin::Context, _env: &EnvVarNames) -> Result<()> {
    let cmd = TemplateRenderCmd {
        template_files_globs: ctx.flags("template.glob").to_vec(),
        template_type: ctx.flag("template.type").to_string(),
        template_text: ctx.flag("template.text").to_string(),
        template_data: if ctx.has("template.data") {
            Some(std::fs::read(ctx.flag("template.data"))?)
        } else {
            None
        },
        tenant_id: ctx.flag("id").to_string(),
    };
    print!("{}", TemplateRender(&cmd).map_err(anyhow::Error::msg)?);
    Ok(())
}
