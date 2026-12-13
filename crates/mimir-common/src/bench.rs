//! Query-log loader used by benchmarks.
//!
//! Ported from github.com/grafana/mimir/pkg/util/bench/query_loader.go

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const NUM_SEGMENTS: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MatchType {
    Equal,
    NotEqual,
    RegexMatch,
    RegexNotMatch,
}

impl MatchType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "!=",
            Self::RegexMatch => "=~",
            Self::RegexNotMatch => "!~",
        }
    }
}

impl fmt::Display for MatchType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LabelMatcher {
    pub match_type: MatchType,
    pub name: String,
    pub value: String,
}

impl LabelMatcher {
    pub fn new(match_type: MatchType, name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            match_type,
            name: name.into(),
            value: value.into(),
        }
    }
}

impl fmt::Display for LabelMatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}{:?}", self.name, self.match_type, self.value)
    }
}

#[derive(Debug, Clone, Default)]
pub struct ParsingStats {
    pub malformed_lines: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Query {
    pub query_id: usize,
    pub query: String,
    pub vector_selectors: Vec<Vec<LabelMatcher>>,
    pub start: Option<SystemTime>,
    pub end: Option<SystemTime>,
    pub step: Duration,
    pub timestamp: SystemTime,
    pub user: String,
}

impl Default for Query {
    fn default() -> Self {
        Self {
            query_id: 0,
            query: String::new(),
            vector_selectors: Vec::new(),
            start: None,
            end: None,
            step: Duration::ZERO,
            timestamp: UNIX_EPOCH,
            user: String::new(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct QueryLoaderConfig {
    pub filepath: String,
    pub tenant_id: String,
    pub query_ids: Vec<usize>,
    pub sample_fraction: f64,
    pub seed: i64,
}

#[derive(Default)]
pub struct QueryLoader {
    cache: Mutex<HashMap<String, Vec<Query>>>,
}

impl QueryLoader {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn prepare_queries(
        &self,
        config: &QueryLoaderConfig,
    ) -> Result<(Vec<Query>, ParsingStats), String> {
        if !config.query_ids.is_empty() && config.sample_fraction < 1.0 {
            return Err("QueryIDs and SampleFraction < 1.0 are mutually exclusive".to_string());
        }
        let cache_key = format!(
            "{}|{}|{:?}|{}|{}",
            config.filepath,
            config.tenant_id,
            config.query_ids,
            config.sample_fraction,
            config.seed
        );
        if let Some(cached) = self
            .cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&cache_key)
        {
            return Ok((cached.clone(), ParsingStats::default()));
        }
        let (mut queries, stats) = load_query_logs_from_file(&config.filepath, &config.query_ids)?;
        if !config.tenant_id.is_empty() {
            queries.retain(|q| q.user == config.tenant_id);
        }
        if config.query_ids.is_empty() {
            queries = sample_queries(&queries, config.sample_fraction, config.seed);
        }
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(cache_key, queries.clone());
        Ok((queries, stats))
    }
}

pub fn extract_label_matchers(query: &str) -> Result<Vec<Vec<LabelMatcher>>, String> {
    let tokens =
        tokenize_promql(query).map_err(|e| format!("failed to parse PromQL query: {e}"))?;
    let mut parser = SelectorParser {
        tokens,
        pos: 0,
        selectors: Vec::new(),
    };
    parser
        .parse_expression(false, false)
        .map_err(|e| format!("failed to parse PromQL query: {e}"))?;
    Ok(parser.selectors)
}

fn tokenize_promql(query: &str) -> Result<Vec<PromToken>, String> {
    let chars: Vec<char> = query.chars().collect();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            c if c.is_whitespace() => i += 1,
            '{' => {
                tokens.push(PromToken::LBrace);
                i += 1;
            }
            '}' => {
                tokens.push(PromToken::RBrace);
                i += 1;
            }
            '(' => {
                tokens.push(PromToken::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(PromToken::RParen);
                i += 1;
            }
            '[' => {
                tokens.push(PromToken::LBracket);
                i += 1;
            }
            ']' => {
                tokens.push(PromToken::RBracket);
                i += 1;
            }
            ',' => {
                tokens.push(PromToken::Comma);
                i += 1;
            }
            '@' => {
                tokens.push(PromToken::At);
                i += 1;
            }
            '"' | '\'' => {
                let quote = chars[i];
                i += 1;
                let mut value = String::new();
                let mut closed = false;
                while i < chars.len() {
                    match chars[i] {
                        c if c == quote => {
                            i += 1;
                            closed = true;
                            break;
                        }
                        '\\' if quote == '"' && i + 1 < chars.len() => {
                            i += 1;
                            value.push(match chars[i] {
                                'n' => '\n',
                                't' => '\t',
                                'r' => '\r',
                                other => other,
                            });
                            i += 1;
                        }
                        c => {
                            value.push(c);
                            i += 1;
                        }
                    }
                }
                if !closed {
                    return Err("unterminated string".to_string());
                }
                tokens.push(PromToken::Str(value));
            }
            '=' => {
                i += 1;
                if chars.get(i) == Some(&'~') {
                    i += 1;
                    tokens.push(PromToken::Regex);
                } else {
                    tokens.push(PromToken::Eq);
                }
            }
            '!' => {
                i += 1;
                match chars.get(i) {
                    Some('=') => {
                        i += 1;
                        tokens.push(PromToken::NotEq);
                    }
                    Some('~') => {
                        i += 1;
                        tokens.push(PromToken::NotRegex);
                    }
                    _ => return Err("unexpected '!'".to_string()),
                }
            }
            c if c.is_ascii_digit() || c == '.' || c == ':' => {
                i += 1;
                while chars
                    .get(i)
                    .is_some_and(|c| c.is_alphanumeric() || "._:+-%".contains(*c))
                {
                    i += 1;
                }
                tokens.push(PromToken::Number);
            }
            c if c.is_alphabetic() || c == '_' => {
                let start = i;
                i += 1;
                while chars
                    .get(i)
                    .is_some_and(|c| c.is_alphanumeric() || *c == '_' || *c == ':')
                {
                    i += 1;
                }
                tokens.push(PromToken::Ident(chars[start..i].iter().collect()));
            }
            _ => {
                i += 1;
                tokens.push(PromToken::Op);
            }
        }
    }
    Ok(tokens)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PromToken {
    Ident(String),
    Number,
    Str(String),
    LBrace,
    RBrace,
    LParen,
    RParen,
    LBracket,
    RBracket,
    Comma,
    Eq,
    NotEq,
    Regex,
    NotRegex,
    Op,
    At,
}

struct SelectorParser {
    tokens: Vec<PromToken>,
    pos: usize,
    selectors: Vec<Vec<LabelMatcher>>,
}

impl SelectorParser {
    fn parse_expression(&mut self, nested_paren: bool, nested_bracket: bool) -> Result<(), String> {
        while self.pos < self.tokens.len() {
            match self.tokens[self.pos].clone() {
                PromToken::RParen if nested_paren => {
                    self.pos += 1;
                    return Ok(());
                }
                PromToken::RBracket if nested_bracket => {
                    self.pos += 1;
                    return Ok(());
                }
                PromToken::RParen | PromToken::RBracket => {
                    return Err("unbalanced closing delimiter".to_string());
                }
                PromToken::LParen => {
                    self.pos += 1;
                    self.parse_expression(true, false)?;
                }
                PromToken::LBracket => {
                    self.pos += 1;
                    self.parse_expression(false, true)?;
                }
                PromToken::LBrace => {
                    let matchers = self.parse_label_matchers()?;
                    if !matchers.is_empty() {
                        self.selectors.push(matchers);
                    }
                }
                PromToken::Ident(name) => {
                    self.pos += 1;
                    if self.tokens.get(self.pos) == Some(&PromToken::LParen)
                        && is_label_group_keyword(&name)
                    {
                        self.skip_balanced(PromToken::LParen, PromToken::RParen)?;
                        continue;
                    }
                    if self.tokens.get(self.pos) == Some(&PromToken::LParen) {
                        continue;
                    }
                    if is_non_selector_keyword(&name) || is_aggregation_keyword(&name) {
                        continue;
                    }
                    let mut matchers = vec![LabelMatcher::new(MatchType::Equal, "__name__", name)];
                    if self.tokens.get(self.pos) == Some(&PromToken::LBrace) {
                        matchers.extend(self.parse_label_matchers()?);
                    }
                    self.selectors.push(matchers);
                }
                _ => self.pos += 1,
            }
        }
        if nested_paren {
            return Err("unclosed parenthesis".to_string());
        }
        if nested_bracket {
            return Err("unclosed bracket".to_string());
        }
        Ok(())
    }

    fn skip_balanced(&mut self, open: PromToken, close: PromToken) -> Result<(), String> {
        if self.tokens.get(self.pos) != Some(&open) {
            return Err("expected opening delimiter".to_string());
        }
        let mut depth = 0usize;
        while self.pos < self.tokens.len() {
            let token = &self.tokens[self.pos];
            self.pos += 1;
            if token == &open {
                depth += 1;
            } else if token == &close {
                depth -= 1;
                if depth == 0 {
                    return Ok(());
                }
            }
        }
        Err("unclosed delimiter".to_string())
    }

    fn parse_label_matchers(&mut self) -> Result<Vec<LabelMatcher>, String> {
        if self.tokens.get(self.pos) != Some(&PromToken::LBrace) {
            return Err("expected '{'".to_string());
        }
        self.pos += 1;
        let mut matchers = Vec::new();
        loop {
            match self.tokens.get(self.pos) {
                Some(PromToken::RBrace) => {
                    self.pos += 1;
                    return Ok(matchers);
                }
                Some(PromToken::Ident(_)) => {}
                _ => return Err("expected label name".to_string()),
            }
            let name = match &self.tokens[self.pos] {
                PromToken::Ident(name) => name.clone(),
                _ => unreachable!(),
            };
            self.pos += 1;
            let match_type = match self.tokens.get(self.pos) {
                Some(PromToken::Eq) => MatchType::Equal,
                Some(PromToken::NotEq) => MatchType::NotEqual,
                Some(PromToken::Regex) => MatchType::RegexMatch,
                Some(PromToken::NotRegex) => MatchType::RegexNotMatch,
                _ => return Err("expected label match operator".to_string()),
            };
            self.pos += 1;
            let value = match self.tokens.get(self.pos) {
                Some(PromToken::Str(value)) => value.clone(),
                _ => return Err("expected label value string".to_string()),
            };
            self.pos += 1;
            matchers.push(LabelMatcher::new(match_type, name, value));
            match self.tokens.get(self.pos) {
                Some(PromToken::Comma) => {
                    self.pos += 1;
                }
                Some(PromToken::RBrace) => {}
                _ => return Err("expected ',' or '}'".to_string()),
            }
        }
    }
}

fn is_label_group_keyword(name: &str) -> bool {
    matches!(
        name,
        "by" | "without" | "on" | "ignoring" | "group_left" | "group_right"
    )
}

fn is_non_selector_keyword(name: &str) -> bool {
    matches!(
        name,
        "bool" | "offset" | "and" | "or" | "unless" | "atan2" | "inf" | "nan"
    )
}

fn is_aggregation_keyword(name: &str) -> bool {
    matches!(
        name,
        "sum"
            | "avg"
            | "count"
            | "min"
            | "max"
            | "group"
            | "stddev"
            | "stdvar"
            | "topk"
            | "bottomk"
            | "count_values"
            | "quantile"
            | "limitk"
            | "limit_ratio"
    )
}

pub fn load_query_logs_from_file(
    filepath: impl AsRef<Path>,
    query_ids: &[usize],
) -> Result<(Vec<Query>, ParsingStats), String> {
    let contents = std::fs::read_to_string(filepath.as_ref())
        .map_err(|e| format!("failed to open query file {:?}: {e}", filepath.as_ref()))?;
    let id_set: HashSet<usize> = query_ids.iter().copied().collect();
    let mut queries = Vec::new();
    let mut stats = ParsingStats::default();
    for (idx, line) in contents.lines().enumerate() {
        let line_num = idx + 1;
        if line.is_empty() {
            continue;
        }
        if !id_set.is_empty() && !id_set.contains(&line_num) {
            continue;
        }
        match parse_query_line(line) {
            Ok(mut q) => {
                q.query_id = line_num;
                queries.push(q);
            }
            Err(_) => stats.malformed_lines += 1,
        }
    }
    Ok((queries, stats))
}

fn parse_query_line(line: &str) -> Result<Query, String> {
    #[derive(serde::Deserialize)]
    struct Entry {
        labels: Labels,
        timestamp: String,
    }
    #[derive(serde::Deserialize, Default)]
    struct Labels {
        #[serde(default)]
        param_query: String,
        #[serde(default)]
        param_start: String,
        #[serde(default)]
        param_step: String,
        #[serde(default)]
        param_end: String,
        #[serde(default)]
        #[allow(dead_code)]
        method: String,
        #[serde(default)]
        user: String,
    }

    let entry: Entry = serde_json::from_str(line).map_err(|e| e.to_string())?;
    if entry.labels.param_query.is_empty() {
        return Err("no query present in log entry".to_string());
    }
    let vector_selectors = extract_label_matchers(&entry.labels.param_query)?;
    let timestamp = parse_time(&entry.timestamp)?;
    let start = if entry.labels.param_start.is_empty() {
        None
    } else {
        Some(parse_time(&entry.labels.param_start)?)
    };
    let end = if entry.labels.param_end.is_empty() {
        None
    } else {
        Some(parse_time(&entry.labels.param_end)?)
    };
    let step = if entry.labels.param_step.is_empty() {
        Duration::ZERO
    } else {
        parse_duration(&entry.labels.param_step)?
    };
    Ok(Query {
        query_id: 0,
        query: entry.labels.param_query,
        vector_selectors,
        start,
        end,
        step,
        timestamp,
        user: entry.labels.user,
    })
}

fn parse_time(s: &str) -> Result<SystemTime, String> {
    let dt = chrono::DateTime::parse_from_rfc3339(s).map_err(|e| e.to_string())?;
    let ms = dt.timestamp_millis();
    if ms >= 0 {
        Ok(UNIX_EPOCH + Duration::from_millis(ms as u64))
    } else {
        Ok(UNIX_EPOCH - Duration::from_millis(ms.unsigned_abs()))
    }
}

fn parse_duration(s: &str) -> Result<Duration, String> {
    if let Ok(seconds) = s.parse::<f64>() {
        return Ok(Duration::from_secs_f64(seconds));
    }
    let mut rest = s;
    let mut total_ms = 0u64;
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return Err(format!("invalid duration {s:?}"));
        }
        let value: u64 = rest[..digits]
            .parse()
            .map_err(|_| format!("invalid duration {s:?}"))?;
        rest = &rest[digits..];
        let unit_end = rest
            .find(|c: char| c.is_ascii_digit())
            .unwrap_or(rest.len());
        let unit = &rest[..unit_end];
        rest = &rest[unit_end..];
        let multiplier = match unit {
            "ms" => 1,
            "s" => 1000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            "w" => 604_800_000,
            "y" => 31_536_000_000,
            _ => return Err(format!("invalid duration {s:?}")),
        };
        total_ms = total_ms
            .checked_add(value.saturating_mul(multiplier))
            .ok_or_else(|| format!("invalid duration {s:?}"))?;
    }
    Ok(Duration::from_millis(total_ms))
}

pub fn sample_queries(queries: &[Query], sample_fraction: f64, seed: i64) -> Vec<Query> {
    if sample_fraction >= 1.0 {
        return queries.to_vec();
    }
    if sample_fraction <= 0.0 {
        return Vec::new();
    }
    let total = queries.len();
    if total == 0 {
        return queries.to_vec();
    }
    let mut rng = GoRand::new(seed);
    let mut segment_size = total / NUM_SEGMENTS;
    if segment_size == 0 {
        segment_size = 1;
    }
    let mut sample_size = (segment_size as f64 * sample_fraction).ceil() as usize;
    if sample_size < 1 {
        sample_size = 1;
    }
    let mut sampled = Vec::new();
    for seg in 0..NUM_SEGMENTS {
        let segment_start = seg * segment_size;
        let segment_end = (segment_start + segment_size).min(total);
        let current_size = segment_end.saturating_sub(segment_start);
        if current_size == 0 {
            break;
        }
        let current_sample_size = sample_size.min(current_size);
        let max_start_offset = current_size - current_sample_size;
        let start_offset = if max_start_offset > 0 {
            rng.intn(max_start_offset + 1)
        } else {
            0
        };
        let sample_start = segment_start + start_offset;
        sampled.extend_from_slice(&queries[sample_start..sample_start + current_sample_size]);
    }
    sampled
}

/// Go math/rand Source (seed -> Intn), enough for deterministic sampling.
struct GoRand {
    src: GoRng,
}

impl GoRand {
    fn new(seed: i64) -> Self {
        let mut src = GoRng {
            tap: 0,
            feed: 607 - 1,
            vec: [0i64; 607],
        };
        let mut seed = seed;
        if seed < 0 {
            seed = -seed;
        }
        if seed == 0 {
            seed = 89482311;
        }
        src.vec[0] = seed;
        for i in 1..607 {
            src.vec[i] = (6364136223846793005i64)
                .wrapping_mul(src.vec[i - 1])
                .wrapping_add(1);
        }
        for _ in 0..10 {
            src.gen();
        }
        Self { src }
    }

    fn intn(&mut self, n: usize) -> usize {
        (self.src.gen().unsigned_abs() as usize) % n
    }
}

struct GoRng {
    tap: usize,
    feed: usize,
    vec: [i64; 607],
}

impl GoRng {
    fn gen(&mut self) -> i64 {
        self.tap = (self.tap + 1) % 607;
        self.feed = (self.feed + 1) % 607;
        let x = self.vec[self.tap].wrapping_add(self.vec[self.feed]);
        self.vec[self.tap] = x;
        x
    }
}
