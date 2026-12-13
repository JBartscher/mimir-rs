//! Ported from github.com/grafana/mimir/pkg/streaminglabelvalues/filters.go

#![allow(non_upper_case_globals)]

use std::any::Any;

use mimir_tsdb::search::{jaro_winkler_score, subsequence_score};

use super::params::{
    FuzzAlgJaroWinkler, FuzzAlgSubstring, FuzzAlgSubstringLeft, Params,
};

pub trait Filter: Any {
    fn accept(&self, value: &str) -> (bool, f64);
    fn as_any(&self) -> &dyn Any;
}

pub struct FilterContains {
    term: String,
    case_sensitive: bool,
    any_position: bool,
}

impl FilterContains {
    pub fn new(term: &str, case_sensitive: bool, any_position: bool) -> Result<Self, String> {
        if term.is_empty() {
            return Err("FilterContains: empty term".into());
        }
        let term = if case_sensitive {
            term.to_string()
        } else {
            term.to_lowercase()
        };
        Ok(Self {
            term,
            case_sensitive,
            any_position,
        })
    }
}

impl Filter for FilterContains {
    fn accept(&self, value: &str) -> (bool, f64) {
        let folded;
        let value = if self.case_sensitive {
            value
        } else {
            folded = value.to_lowercase();
            folded.as_str()
        };
        let Some(idx) = value.find(&self.term) else {
            return (false, 0.0);
        };
        if self.any_position || idx == 0 {
            return (true, 1.0);
        }
        let max_idx = value.len() - self.term.len();
        (true, 1.0 - 0.9 * idx as f64 / max_idx as f64)
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

pub struct FilterJaro {
    term: String,
    threshold: f64,
    case_sensitive: bool,
}

impl FilterJaro {
    pub fn new(term: &str, threshold: f64, case_sensitive: bool) -> Result<Self, String> {
        if term.is_empty() {
            return Err("FilterJaro: empty term".into());
        }
        if !(0.0..=1.0).contains(&threshold) {
            return Err(format!("FilterJaro: threshold {threshold} out of [0,1]"));
        }
        let term = if case_sensitive {
            term.to_string()
        } else {
            term.to_lowercase()
        };
        Ok(Self {
            term,
            threshold,
            case_sensitive,
        })
    }
}

impl Filter for FilterJaro {
    fn accept(&self, value: &str) -> (bool, f64) {
        let folded;
        let value = if self.case_sensitive {
            value
        } else {
            folded = value.to_lowercase();
            folded.as_str()
        };
        let score = jaro_winkler_score(&self.term, value);
        (score >= self.threshold, score)
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

pub struct FilterSubsequence {
    pattern: String,
    threshold: f64,
    case_sensitive: bool,
}

impl FilterSubsequence {
    pub fn new(pattern: &str, threshold: f64, case_sensitive: bool) -> Result<Self, String> {
        if pattern.is_empty() {
            return Err("FilterSubsequence: empty pattern".into());
        }
        if !(0.0..=1.0).contains(&threshold) {
            return Err(format!(
                "FilterSubsequence: threshold {threshold} out of [0,1]"
            ));
        }
        let pattern = if case_sensitive {
            pattern.to_string()
        } else {
            pattern.to_lowercase()
        };
        Ok(Self {
            pattern,
            threshold,
            case_sensitive,
        })
    }
}

impl Filter for FilterSubsequence {
    fn accept(&self, value: &str) -> (bool, f64) {
        let folded;
        let value = if self.case_sensitive {
            value
        } else {
            folded = value.to_lowercase();
            folded.as_str()
        };
        if value.starts_with(&self.pattern) {
            return (true, 1.0);
        }
        let score = subsequence_score(&self.pattern, value);
        (score > 0.0 && score >= self.threshold, score)
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

pub struct FilterOr {
    filters: Vec<Box<dyn Filter>>,
}

impl FilterOr {
    pub fn new(filters: Vec<Box<dyn Filter>>) -> Self {
        Self { filters }
    }
}

impl Filter for FilterOr {
    fn accept(&self, value: &str) -> (bool, f64) {
        let mut any = false;
        let mut best = 0.0_f64;
        for filter in &self.filters {
            let (accepted, score) = filter.accept(value);
            if !accepted {
                continue;
            }
            any = true;
            if score > best {
                best = score;
            }
            if score >= 1.0 {
                return (true, 1.0);
            }
        }
        (any, best)
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

pub struct FilterFallback {
    substring: Box<dyn Filter>,
    fuzzy: Box<dyn Filter>,
}

impl Filter for FilterFallback {
    fn accept(&self, value: &str) -> (bool, f64) {
        let (accepted, score) = self.substring.accept(value);
        if accepted {
            return (true, score);
        }
        self.fuzzy.accept(value)
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

pub struct CaseFoldingFilter {
    inner: Box<dyn Filter>,
}

impl CaseFoldingFilter {
    pub fn new(inner: Box<dyn Filter>) -> Self {
        Self { inner }
    }
}

impl Filter for CaseFoldingFilter {
    fn accept(&self, value: &str) -> (bool, f64) {
        self.inner.accept(&value.to_lowercase())
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn build_per_term(
    term: &str,
    case_sensitive: bool,
    alg: super::params::FuzzAlg,
    raw_threshold: i32,
) -> Result<Box<dyn Filter>, String> {
    let threshold = raw_threshold as f64 / 100.0;
    match alg {
        FuzzAlgJaroWinkler => {
            let substring = Box::new(FilterContains::new(term, case_sensitive, false)?);
            if raw_threshold == 0 {
                return Ok(substring);
            }
            let fuzzy = Box::new(FilterJaro::new(term, threshold, case_sensitive)?);
            Ok(Box::new(FilterFallback { substring, fuzzy }))
        }
        FuzzAlgSubstringLeft => Ok(Box::new(FilterContains::new(term, case_sensitive, false)?)),
        FuzzAlgSubstring => Ok(Box::new(FilterContains::new(term, case_sensitive, true)?)),
        _ => Ok(Box::new(FilterSubsequence::new(
            term,
            threshold,
            case_sensitive,
        )?)),
    }
}

pub fn build_filter(params: Option<&Params>) -> Result<Option<Box<dyn Filter>>, String> {
    let Some(params) = params else {
        return Ok(None);
    };
    if params.Terms.is_empty() {
        return Ok(None);
    }
    let mut per_term = Vec::with_capacity(params.Terms.len());
    for term in &params.Terms {
        let lowered;
        let term = if params.CaseSensitive {
            term.as_str()
        } else {
            lowered = term.to_lowercase();
            lowered.as_str()
        };
        per_term.push(build_per_term(
            term,
            true,
            params.FuzzAlg,
            params.FuzzThreshold,
        )?);
    }
    let inner: Box<dyn Filter> = if per_term.len() == 1 {
        per_term.pop().unwrap_or_else(|| {
            Box::new(FilterOr {
                filters: Vec::new(),
            })
        })
    } else {
        Box::new(FilterOr { filters: per_term })
    };
    if params.CaseSensitive {
        Ok(Some(inner))
    } else {
        Ok(Some(Box::new(CaseFoldingFilter::new(inner))))
    }
}

pub fn build_filter_or(filters: Vec<Box<dyn Filter>>) -> Box<dyn Filter> {
    Box::new(FilterOr::new(filters))
}

pub fn new_filter_contains(
    term: &str,
    case_sensitive: bool,
    any_position: bool,
) -> Result<FilterContains, String> {
    FilterContains::new(term, case_sensitive, any_position)
}

pub fn new_filter_jaro(
    term: &str,
    threshold: f64,
    case_sensitive: bool,
) -> Result<FilterJaro, String> {
    FilterJaro::new(term, threshold, case_sensitive)
}

pub fn new_filter_subsequence(
    pattern: &str,
    threshold: f64,
    case_sensitive: bool,
) -> Result<FilterSubsequence, String> {
    FilterSubsequence::new(pattern, threshold, case_sensitive)
}
