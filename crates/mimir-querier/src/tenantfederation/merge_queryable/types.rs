use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_promql::engine::storage::{SelectHints, SeriesSet};
use mimir_tsdb::matcher::LabelMatcher;
use mimir_tsdb::postings::LabelHints;

use crate::distributor_queryable::MetricMetadata;
use crate::streaminglabelvalues::params::Params;

use super::super::search::{SearchHints, SearchResultSet};
use super::super::TenantContext;

pub type LabelQueryResult = (Vec<String>, Vec<String>);
pub type MetricMetadataMap = BTreeMap<String, MetricMetadata>;
pub type SearchResultSetBox = Box<dyn SearchResultSet>;
pub type MultiTenantSelectFunc = Arc<
    dyn Fn(
            &TenantContext,
            &[String],
            &dyn SelectMergeQuerier,
            &str,
            usize,
            bool,
            &SelectHints,
            &[LabelMatcher],
        ) -> Box<dyn SeriesSet>
        + Send
        + Sync,
>;

pub trait UpstreamQuerier: Send + Sync {
    fn select(
        &self,
        ctx: &TenantContext,
        sort_series: bool,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet>;
    fn label_values(
        &self,
        ctx: &TenantContext,
        name: &str,
        hints: &LabelHints,
        matchers: &[LabelMatcher],
    ) -> LabelQueryResult;
    fn label_names(
        &self,
        ctx: &TenantContext,
        hints: &LabelHints,
        matchers: &[LabelMatcher],
    ) -> LabelQueryResult;
    fn search_label_names(
        &self,
        _ctx: &TenantContext,
        _params: Option<&Params>,
        _hints: &SearchHints,
        _matchers: &[LabelMatcher],
    ) -> SearchResultSetBox {
        super::super::search::err_search_result_set("upstream does not support search")
    }
    fn search_label_values(
        &self,
        _ctx: &TenantContext,
        _name: &str,
        _params: Option<&Params>,
        _hints: &SearchHints,
        _matchers: &[LabelMatcher],
    ) -> SearchResultSetBox {
        super::super::search::err_search_result_set("upstream does not support search")
    }
    fn fetch_metric_metadata(
        &self,
        _ctx: &TenantContext,
        _names: &[String],
    ) -> Result<MetricMetadataMap, String> {
        Err("upstream does not support metric metadata fetch".to_string())
    }
    fn close(&self) -> Result<(), String> {
        Ok(())
    }
}

pub trait UpstreamQueryable: Send + Sync {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn UpstreamQuerier>, String>;
}

pub trait MergeQuerierUpstream: Send + Sync {
    fn select(
        &self,
        ctx: &TenantContext,
        id: &str,
        sort_series: bool,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet>;
    fn label_values(
        &self,
        ctx: &TenantContext,
        id: &str,
        name: &str,
        hints: &LabelHints,
        matchers: &[LabelMatcher],
    ) -> Result<LabelQueryResult, String>;
    fn label_names(
        &self,
        ctx: &TenantContext,
        id: &str,
        hints: &LabelHints,
        matchers: &[LabelMatcher],
    ) -> Result<LabelQueryResult, String>;
    fn search_label_names(
        &self,
        ctx: &TenantContext,
        id: &str,
        params: Option<&Params>,
        hints: &SearchHints,
        matchers: &[LabelMatcher],
    ) -> SearchResultSetBox;
    fn search_label_values(
        &self,
        ctx: &TenantContext,
        id: &str,
        name: &str,
        params: Option<&Params>,
        hints: &SearchHints,
        matchers: &[LabelMatcher],
    ) -> SearchResultSetBox;
    fn fetch_metric_metadata(
        &self,
        ctx: &TenantContext,
        id: &str,
        names: &[String],
    ) -> Result<MetricMetadataMap, String>;
    fn close(&self) -> Result<(), String>;
}

pub trait MergeQuerier: Send + Sync {
    fn select(
        &self,
        ctx: &TenantContext,
        sort_series: bool,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet>;
    fn label_values(
        &self,
        ctx: &TenantContext,
        name: &str,
        hints: &LabelHints,
        matchers: &[LabelMatcher],
    ) -> Result<LabelQueryResult, String>;
    fn label_names(
        &self,
        ctx: &TenantContext,
        hints: &LabelHints,
        matchers: &[LabelMatcher],
    ) -> Result<LabelQueryResult, String>;
    fn search_label_names(
        &self,
        ctx: &TenantContext,
        params: Option<&Params>,
        hints: &SearchHints,
        matchers: &[LabelMatcher],
    ) -> SearchResultSetBox;
    fn search_label_values(
        &self,
        ctx: &TenantContext,
        name: &str,
        params: Option<&Params>,
        hints: &SearchHints,
        matchers: &[LabelMatcher],
    ) -> SearchResultSetBox;
    fn fetch_metric_metadata(
        &self,
        ctx: &TenantContext,
        names: &[String],
        matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<MetricMetadataMap, String>;
    fn close(&self) -> Result<(), String>;
}

pub trait SelectMergeQuerier: Send + Sync {
    fn select(
        &self,
        ctx: &TenantContext,
        id: &str,
        sort_series: bool,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet>;
}
