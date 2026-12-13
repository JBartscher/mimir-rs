//! Formatting helpers for Prometheus label matchers.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/util/labels.go
//! - github.com/grafana/mimir/pkg/util/matchers.go

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchType {
    Equal,
    NotEqual,
    RegexMatch,
    RegexNotMatch,
}

impl MatchType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "!=",
            Self::RegexMatch => "=~",
            Self::RegexNotMatch => "!~",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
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

impl std::fmt::Display for LabelMatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}{}{:?}",
            self.name,
            self.match_type.as_str(),
            self.value
        )
    }
}

pub fn label_matchers_to_string(matchers: &[LabelMatcher]) -> String {
    let mut out = String::from("{");
    for (idx, m) in matchers.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&m.to_string());
    }
    out.push('}');
    out
}

#[derive(Debug, Clone, Default)]
pub struct MatchersStringer(pub Vec<LabelMatcher>);

impl std::fmt::Display for MatchersStringer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (idx, m) in self.0.iter().enumerate() {
            if idx > 0 {
                f.write_str(",")?;
            }
            write!(f, "{m}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub struct MultiMatchersStringer(pub Vec<Vec<LabelMatcher>>);

impl std::fmt::Display for MultiMatchersStringer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (idx, group) in self.0.iter().enumerate() {
            if idx > 0 {
                f.write_str(",")?;
            }
            write!(f, "{{{}}}", MatchersStringer(group.clone()))?;
        }
        Ok(())
    }
}
