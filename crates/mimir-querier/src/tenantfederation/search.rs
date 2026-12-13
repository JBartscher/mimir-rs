use std::collections::BTreeSet;

use mimir_tsdb::search::{SearchOrdering, SearchResult};

use crate::streaminglabelvalues::filters::{build_filter, Filter};
use crate::streaminglabelvalues::params::Params;

/// Search hints matching the storage.SearchHints fields used by federation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchHints {
    pub order_by: SearchOrdering,
    pub limit: usize,
}

/// Iterator over per-tenant label search results.
pub trait SearchResultSet: Send {
    fn next(&mut self) -> bool;
    fn at(&self) -> SearchResult;
    fn warnings(&self) -> Vec<String> {
        Vec::new()
    }
    fn err(&self) -> Option<String> {
        None
    }
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// SearchResultSet backed by a pre-built slice.
pub struct VecSearchResultSet {
    results: Vec<SearchResult>,
    warnings: Vec<String>,
    err: Option<String>,
    idx: isize,
}

impl VecSearchResultSet {
    pub fn new(results: Vec<SearchResult>, warnings: Vec<String>, err: Option<String>) -> Self {
        Self {
            results,
            warnings,
            err,
            idx: -1,
        }
    }
}

impl SearchResultSet for VecSearchResultSet {
    fn next(&mut self) -> bool {
        self.idx += 1;
        self.idx < self.results.len() as isize
    }

    fn at(&self) -> SearchResult {
        if self.idx < 0 || self.idx >= self.results.len() as isize {
            return SearchResult {
                value: String::new(),
                score: 0.0,
            };
        }
        self.results[self.idx as usize].clone()
    }

    fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }
}

pub fn err_search_result_set(err: impl Into<String>) -> Box<dyn SearchResultSet> {
    Box::new(VecSearchResultSet::new(
        Vec::new(),
        Vec::new(),
        Some(err.into()),
    ))
}

pub fn empty_search_result_set() -> Box<dyn SearchResultSet> {
    Box::new(VecSearchResultSet::new(Vec::new(), Vec::new(), None))
}

pub fn search_synthetic_ids(
    ids: &[String],
    matched_ids: &BTreeSet<String>,
    params: Option<&Params>,
    hints: &SearchHints,
) -> Box<dyn SearchResultSet> {
    let filter = match build_filter(params) {
        Ok(filter) => filter,
        Err(err) => return err_search_result_set(err),
    };
    let mut values: Vec<String> = ids
        .iter()
        .filter(|id| matched_ids.contains(*id))
        .cloned()
        .collect();
    values.sort();
    Box::new(VecSearchResultSet::new(
        apply_filter_order_limit(values, filter.as_deref(), hints),
        Vec::new(),
        None,
    ))
}

pub(crate) fn apply_filter_order_limit(
    values: Vec<String>,
    filter: Option<&dyn Filter>,
    hints: &SearchHints,
) -> Vec<SearchResult> {
    let matches = |value: &str| match filter {
        Some(filter) => {
            let (accepted, score) = filter.accept(value);
            accepted.then_some(score)
        }
        None => Some(1.0),
    };

    let mut out = Vec::new();
    match hints.order_by {
        SearchOrdering::ValueDesc => {
            for value in values.iter().rev() {
                let Some(score) = matches(value) else {
                    continue;
                };
                out.push(SearchResult {
                    value: value.clone(),
                    score,
                });
                if hints.limit > 0 && out.len() >= hints.limit {
                    break;
                }
            }
        }
        SearchOrdering::ValueAsc => {
            for value in &values {
                let Some(score) = matches(value) else {
                    continue;
                };
                out.push(SearchResult {
                    value: value.clone(),
                    score,
                });
                if hints.limit > 0 && out.len() >= hints.limit {
                    break;
                }
            }
        }
        SearchOrdering::ScoreDesc => {
            for value in &values {
                if let Some(score) = matches(value) {
                    out.push(SearchResult {
                        value: value.clone(),
                        score,
                    });
                }
            }
            out.sort_by(|a, b| {
                b.score
                    .total_cmp(&a.score)
                    .then_with(|| a.value.cmp(&b.value))
            });
            if hints.limit > 0 {
                out.truncate(hints.limit);
            }
        }
    }
    out
}

/// Merges per-tenant result sets, deduplicating by value and keeping the
/// highest score under value ordering, matching storage.MergeSearchResultSets.
pub fn merge_search_result_sets(
    sets: Vec<Box<dyn SearchResultSet>>,
    hints: &SearchHints,
) -> Box<dyn SearchResultSet> {
    let mut merged: std::collections::BTreeMap<String, SearchResult> =
        std::collections::BTreeMap::new();
    let mut warnings = Vec::new();
    let mut errs = Vec::new();
    for mut set in sets {
        while set.next() {
            let result = set.at();
            match merged.get(&result.value) {
                Some(existing) if existing.score >= result.score => {}
                _ => {
                    merged.insert(result.value.clone(), result);
                }
            }
        }
        warnings.extend(set.warnings());
        if let Some(err) = set.err() {
            errs.push(err);
        }
        let _ = set.close();
    }

    let values: Vec<SearchResult> = match hints.order_by {
        SearchOrdering::ValueDesc => merged.into_values().rev().collect(),
        SearchOrdering::ValueAsc => merged.into_values().collect(),
        SearchOrdering::ScoreDesc => {
            let mut values: Vec<SearchResult> = merged.into_values().collect();
            values.sort_by(|a, b| {
                b.score
                    .total_cmp(&a.score)
                    .then_with(|| a.value.cmp(&b.value))
            });
            values
        }
    };
    let mut values = values;
    if hints.limit > 0 {
        values.truncate(hints.limit);
    }
    let err = (!errs.is_empty()).then(|| errs.join("; "));
    Box::new(VecSearchResultSet::new(values, warnings, err))
}
