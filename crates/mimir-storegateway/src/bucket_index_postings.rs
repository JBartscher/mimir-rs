//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_index_postings.go

use mimir_tsdb::labels::{Label, METRIC_NAME};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

/// Mimir constants used by posting selection heuristics.
pub const ESTIMATED_SERIES_P99_SIZE: i64 = 512;
pub const BYTES_PER_POSTING_IN_A_POSTING_LIST: i64 = 4;
pub const ESTIMATED_MAX_CHUNK_SIZE: u32 = 16_000;

pub const ALL_POSTINGS_NAME: &str = "";
pub const ALL_POSTINGS_VALUE: &str = "";

#[inline]
pub fn all_postings_key() -> Label {
    Label::new(ALL_POSTINGS_NAME, ALL_POSTINGS_VALUE)
}

/// Raw posting group for a single matcher.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawPostingGroup {
    pub is_subtract: bool,
    pub label_name: String,
    pub keys: Vec<Label>,
    pub is_lazy: bool,
    pub matcher: Option<LabelMatcher>,
    pub prefix: String,
}

pub fn new_raw_intersecting_posting_group(m: &LabelMatcher, keys: Vec<Label>) -> RawPostingGroup {
    RawPostingGroup {
        is_subtract: false,
        label_name: m.name.clone(),
        keys,
        is_lazy: false,
        matcher: Some(m.clone()),
        prefix: String::new(),
    }
}

pub fn new_raw_subtracting_posting_group(m: &LabelMatcher, keys: Vec<Label>) -> RawPostingGroup {
    RawPostingGroup {
        is_subtract: true,
        label_name: m.name.clone(),
        keys,
        is_lazy: false,
        matcher: Some(m.clone()),
        prefix: String::new(),
    }
}

pub fn new_lazy_intersecting_posting_group(m: &LabelMatcher) -> RawPostingGroup {
    RawPostingGroup {
        is_subtract: false,
        label_name: m.name.clone(),
        keys: Vec::new(),
        is_lazy: true,
        matcher: Some(m.clone()),
        prefix: m.prefix().to_string(),
    }
}

pub fn new_lazy_subtracting_posting_group(m: &LabelMatcher) -> RawPostingGroup {
    RawPostingGroup {
        is_subtract: true,
        label_name: m.name.clone(),
        keys: Vec::new(),
        is_lazy: true,
        matcher: Some(m.clone()),
        prefix: m.prefix().to_string(),
    }
}

pub fn to_raw_posting_group(m: &LabelMatcher) -> RawPostingGroup {
    if let Some(set_matches) = m.set_matches() {
        if !set_matches.is_empty()
            && matches!(
                m.match_type,
                MatchType::RegexMatch | MatchType::RegexNotMatch
            )
        {
            let keys: Vec<Label> = set_matches
                .iter()
                .map(|v| Label::new(m.name.clone(), v.clone()))
                .collect();
            if m.match_type == MatchType::RegexNotMatch {
                if m.matches("") {
                    return new_raw_subtracting_posting_group(m, keys);
                }
            } else if !m.matches("") {
                return new_raw_intersecting_posting_group(m, keys);
            }
        }
    }

    if !m.value.is_empty() {
        if m.match_type == MatchType::Equal {
            return new_raw_intersecting_posting_group(m, vec![Label::new(&m.name, &m.value)]);
        }
        if m.match_type == MatchType::NotEqual {
            return new_raw_subtracting_posting_group(m, vec![Label::new(&m.name, &m.value)]);
        }
    }

    if m.matches("") {
        return new_lazy_subtracting_posting_group(m);
    }
    new_lazy_intersecting_posting_group(m)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PostingGroup {
    pub is_subtract: bool,
    pub matcher: Option<LabelMatcher>,
    pub keys: Vec<Label>,
    pub offsets: Vec<mimir_storage::indexheader::index::Range>,
    pub total_size: i64,
}

pub trait PostingsSelectionStrategy: Send + Sync {
    fn name(&self) -> String;
    fn select_postings(
        &self,
        groups: &mut [PostingGroup],
    ) -> (Vec<PostingGroup>, Vec<PostingGroup>);
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct WorstCaseFetchedDataStrategy {
    pub posting_list_actual_size_factor: f64,
}

impl PostingsSelectionStrategy for WorstCaseFetchedDataStrategy {
    fn name(&self) -> String {
        format!("worst-case{:.1}", self.posting_list_actual_size_factor)
    }

    fn select_postings(
        &self,
        groups: &mut [PostingGroup],
    ) -> (Vec<PostingGroup>, Vec<PostingGroup>) {
        groups.sort_by_key(|g| g.total_size);

        let max_selected_series_count = num_series_in_smallest_intersecting_posting_group(groups);
        if max_selected_series_count == 0 {
            return (groups.to_vec(), Vec::new());
        }

        let mut selected_size = 0i64;
        let mut at_least_one_intersecting_selected = false;
        let max_selected_size = max_selected_series_count * ESTIMATED_SERIES_P99_SIZE;
        let mut split = groups.len();

        for (i, g) in groups.iter().enumerate() {
            let posting_list_size =
                (g.total_size as f64 * self.posting_list_actual_size_factor) as i64;
            if at_least_one_intersecting_selected
                && selected_size + posting_list_size > max_selected_size
            {
                split = i;
                break;
            }
            selected_size += posting_list_size;
            at_least_one_intersecting_selected |= !g.is_subtract;
        }

        let mut selected = groups[..split].to_vec();
        let mut omitted = groups[split..].to_vec();

        if let Some(i) = omitted.iter().position(|g| {
            g.keys.first().is_some_and(|k| k.name == METRIC_NAME) && !g.keys.is_empty()
        }) {
            omitted.swap(0, i);
            let name_group = omitted.remove(0);
            selected.push(name_group);
        }
        (selected, omitted)
    }
}

pub fn num_series_in_smallest_intersecting_posting_group(groups: &[PostingGroup]) -> i64 {
    let mut min_group_size = 0i64;
    for g in groups {
        if !g.is_subtract && !(g.keys.len() == 1 && g.keys[0] == all_postings_key()) {
            let group_size = g.total_size - (g.keys.len() as i64 * 4);
            if min_group_size == 0 || min_group_size > group_size {
                min_group_size = group_size;
            }
        }
    }
    min_group_size / BYTES_PER_POSTING_IN_A_POSTING_LIST
}

#[derive(Clone, Debug)]
pub struct LabelValuesPostingsStrategy {
    pub matchers_strategy: WorstCaseFetchedDataStrategy,
    pub all_label_values: Vec<mimir_storage::indexheader::index::PostingListOffset>,
}

impl LabelValuesPostingsStrategy {
    pub fn name(&self) -> String {
        format!("lv-{}", self.matchers_strategy.name())
    }

    pub fn select_postings(
        &self,
        matchers_groups: &mut [PostingGroup],
    ) -> (Vec<PostingGroup>, Vec<PostingGroup>) {
        let (partial, omitted) = self.matchers_strategy.select_postings(matchers_groups);

        let max_possible_series_size =
            num_series_in_smallest_intersecting_posting_group(&partial) * ESTIMATED_SERIES_P99_SIZE;
        let complete_matchers_size = posting_groups_total_size(matchers_groups);
        let complete_matchers_plus_label_values_size =
            complete_matchers_size + postings_lists_total_size(&self.all_label_values);
        let complete_matchers_plus_series_size = complete_matchers_size + max_possible_series_size;
        let partial_matchers_plus_series_size =
            posting_groups_total_size(&partial) + max_possible_series_size;

        if complete_matchers_plus_series_size.min(complete_matchers_plus_label_values_size)
            < partial_matchers_plus_series_size
        {
            return (matchers_groups.to_vec(), Vec::new());
        }
        (partial, omitted)
    }

    pub fn prefer_series_to_postings(&self, postings: &[u64]) -> bool {
        (postings.len() as i64 * ESTIMATED_SERIES_P99_SIZE)
            < postings_lists_total_size(&self.all_label_values)
    }
}

pub fn posting_groups_total_size(groups: &[PostingGroup]) -> i64 {
    groups.iter().map(|g| g.total_size).sum()
}

pub fn postings_lists_total_size(
    posting_lists: &[mimir_storage::indexheader::index::PostingListOffset],
) -> i64 {
    posting_lists.iter().map(|l| l.off.end - l.off.start).sum()
}

/// Raw big-endian uint32 postings list.
#[derive(Clone, Debug, Default)]
pub struct BigEndianPostings {
    list: Vec<u8>,
    cur: u32,
}

impl BigEndianPostings {
    pub fn new(list: Vec<u8>) -> Self {
        Self { list, cur: 0 }
    }

    pub fn at(&self) -> u32 {
        self.cur
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> bool {
        if self.list.len() < 4 {
            return false;
        }
        self.cur = u32::from_be_bytes([self.list[0], self.list[1], self.list[2], self.list[3]]);
        self.list.drain(..4);
        true
    }

    pub fn seek(&mut self, x: u32) -> bool {
        if self.cur >= x {
            return true;
        }
        let num = self.list.len() / 4;
        let i = (0..num).find(|i| {
            let at = i * 4;
            u32::from_be_bytes([
                self.list[at],
                self.list[at + 1],
                self.list[at + 2],
                self.list[at + 3],
            ]) >= x
        });
        if let Some(i) = i {
            let at = i * 4;
            self.cur = u32::from_be_bytes([
                self.list[at],
                self.list[at + 1],
                self.list[at + 2],
                self.list[at + 3],
            ]);
            self.list.drain(..at + 4);
            true
        } else {
            self.list.clear();
            false
        }
    }

    pub fn length(&self) -> usize {
        self.list.len() / 4
    }
}
