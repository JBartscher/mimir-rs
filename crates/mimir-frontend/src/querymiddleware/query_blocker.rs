//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/query_blocker.go.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::errors::QUERY_BLOCKED;
use mimir_promql::Expr;
use regex::Regex;

use crate::querymiddleware::block_internal_functions::{ApiError, BlockableRequest};
use crate::querymiddleware::results_cache::{is_request_step_aligned, Response};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlockedQuery {
    pub pattern: String,
    pub regex: bool,
    pub reason: String,
    pub unaligned_range_queries: bool,
    pub time_range_longer_than: Duration,
    pub step_size_shorter_than: Duration,
    pub id: String,
    pub note: String,
    pub created_by: String,
    pub expires_at_ms: i64,
}

impl BlockedQuery {
    pub fn is_expired(&self, now_ms: i64) -> bool {
        self.expires_at_ms != 0 && now_ms > self.expires_at_ms
    }
}

pub trait QueryBlockerLimits {
    fn blocked_queries(&self, tenant_id: &str) -> Vec<BlockedQuery>;
}

impl<F> QueryBlockerLimits for F
where
    F: Fn(&str) -> Vec<BlockedQuery>,
{
    fn blocked_queries(&self, tenant_id: &str) -> Vec<BlockedQuery> {
        self(tenant_id)
    }
}

#[derive(Clone, Debug)]
pub enum QueryRequestKind {
    Range {
        query: String,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        parsed_query: Option<Expr>,
    },
    Instant {
        query: String,
        time_ms: i64,
        parsed_query: Option<Expr>,
    },
    RemoteRead {
        query: String,
        start_ms: i64,
        end_ms: i64,
    },
}

impl QueryRequestKind {
    pub fn query(&self) -> String {
        match self {
            Self::Range { query, .. }
            | Self::Instant { query, .. }
            | Self::RemoteRead { query, .. } => query.clone(),
        }
    }

    pub fn start(&self) -> i64 {
        match self {
            Self::Range { start_ms, .. } | Self::RemoteRead { start_ms, .. } => *start_ms,
            Self::Instant { time_ms, .. } => *time_ms,
        }
    }

    pub fn end(&self) -> i64 {
        match self {
            Self::Range { end_ms, .. } | Self::RemoteRead { end_ms, .. } => *end_ms,
            Self::Instant { time_ms, .. } => *time_ms,
        }
    }

    pub fn step(&self) -> i64 {
        match self {
            Self::Range { step_ms, .. } => *step_ms,
            Self::Instant { .. } | Self::RemoteRead { .. } => 0,
        }
    }

    fn as_range_request(&self) -> Option<RangeShape<'_>> {
        match self {
            Self::Range {
                start_ms,
                end_ms,
                step_ms,
                ..
            } => Some(RangeShape {
                start: *start_ms,
                end: *end_ms,
                step: *step_ms,
                _marker: std::marker::PhantomData,
            }),
            _ => None,
        }
    }
}

struct RangeShape<'a> {
    start: i64,
    end: i64,
    step: i64,
    _marker: std::marker::PhantomData<&'a ()>,
}
impl crate::querymiddleware::results_cache::CacheRequest for RangeShape<'_> {
    fn get_start(&self) -> i64 {
        self.start
    }
    fn get_end(&self) -> i64 {
        self.end
    }
    fn get_step(&self) -> i64 {
        self.step
    }
    fn get_query(&self) -> String {
        String::new()
    }
    fn get_lookback_delta(&self) -> Duration {
        Duration::ZERO
    }
    fn get_headers(&self) -> Vec<mimir_proto::queryrangepb::PrometheusHeader> {
        Vec::new()
    }
    fn get_options(&self) -> crate::querymiddleware::model_extra::RequestOptions {
        Default::default()
    }
    fn with_start_end(&self, _: i64, _: i64) -> Result<Self, String> {
        Err("not implemented".to_string())
    }
    fn with_estimated_series_count_hint(&self, _count: u64) -> Self {
        Self {
            start: self.start,
            end: self.end,
            step: self.step,
            _marker: std::marker::PhantomData,
        }
    }
}

impl QueryRequestKind {
    pub fn range(query: impl Into<String>, start_ms: i64, end_ms: i64, step_ms: i64) -> Self {
        Self::Range {
            query: query.into(),
            start_ms,
            end_ms,
            step_ms,
            parsed_query: None,
        }
    }

    pub fn instant(query: impl Into<String>, time_ms: i64) -> Self {
        Self::Instant {
            query: query.into(),
            time_ms,
            parsed_query: None,
        }
    }

    pub fn remote_read(query: impl Into<String>, start_ms: i64, end_ms: i64) -> Self {
        Self::RemoteRead {
            query: query.into(),
            start_ms,
            end_ms,
        }
    }
}

#[derive(Clone, Debug)]
pub struct QueryBlockRuleMatch {
    pub blocked: bool,
    pub reason: String,
}

pub fn is_blocked(rules: &[BlockedQuery], request: &QueryRequestKind) -> QueryBlockRuleMatch {
    if rules.is_empty() {
        return QueryBlockRuleMatch {
            blocked: false,
            reason: String::new(),
        };
    }
    let query = request.query();
    let query_duration_ms = request.end() - request.start();
    let is_instant_query = query_duration_ms == 0;
    let step_ms = request.step();

    for block in rules {
        let pattern = block.pattern.trim();
        if pattern.is_empty() {
            continue;
        }
        let mut matches = pattern == query.trim();
        if block.regex {
            match Regex::new(&format!(r"\A(?s:{})\z", block.pattern)) {
                Ok(regex) => matches |= regex.is_match(&query),
                Err(_) => continue,
            }
        }
        if !matches {
            continue;
        }
        if block.unaligned_range_queries {
            let Some(range) = request.as_range_request() else {
                continue;
            };
            if is_request_step_aligned(&range) {
                continue;
            }
        }
        if !block.time_range_longer_than.is_zero()
            && (is_instant_query
                || Duration::from_millis(query_duration_ms.max(0) as u64)
                    <= block.time_range_longer_than)
        {
            continue;
        }
        if !block.step_size_shorter_than.is_zero()
            && (step_ms == 0
                || Duration::from_millis(step_ms.max(0) as u64) >= block.step_size_shorter_than)
        {
            continue;
        }
        return QueryBlockRuleMatch {
            blocked: true,
            reason: block.reason.clone(),
        };
    }
    QueryBlockRuleMatch {
        blocked: false,
        reason: String::new(),
    }
}

pub fn new_query_blocked_error(reason: &str) -> ApiError {
    let suffix = if reason.is_empty() {
        String::new()
    } else {
        format!(" {reason}")
    };
    let message = QUERY_BLOCKED.message(&format!(
        "the request has been blocked by the cluster administrator{suffix}"
    ));
    ApiError::new("bad_data", message)
}

type BlockedQueriesFn = dyn Fn(&str) -> Vec<BlockedQuery>;

pub struct QueryBlocker<R> {
    tenant_id: String,
    limits: Box<BlockedQueriesFn>,
    next: Box<dyn Fn(R) -> Result<Response, ApiError>>,
    pub blocked_count: u64,
    pub blocked_log: Vec<String>,
}

impl<R> QueryBlocker<R> {
    pub fn new(
        tenant_id: impl Into<String>,
        limits: impl Fn(&str) -> Vec<BlockedQuery> + 'static,
        next: impl Fn(R) -> Result<Response, ApiError> + 'static,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            limits: Box::new(limits),
            next: Box::new(next),
            blocked_count: 0,
            blocked_log: Vec::new(),
        }
    }

    pub fn do_request(&mut self, request: R) -> Result<Response, ApiError>
    where
        R: Clone + Into<QueryRequestKind>,
    {
        let request_kind = request.clone().into();
        let result = is_blocked(&(self.limits)(&self.tenant_id), &request_kind);
        if result.blocked {
            self.blocked_count += 1;
            self.blocked_log.push(format!(
                "msg=\"query blocked\" query={:?} reason={:?} expired={}",
                request_kind.query(),
                result.reason,
                (self.limits)(&self.tenant_id)
                    .first()
                    .map(|rule| rule.is_expired(now_ms()))
                    .unwrap_or(false)
            ));
            return Err(new_query_blocked_error(&result.reason));
        }
        (self.next)(request)
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

impl From<&crate::querymiddleware::model_extra::PrometheusRangeQueryRequest> for QueryRequestKind {
    fn from(request: &crate::querymiddleware::model_extra::PrometheusRangeQueryRequest) -> Self {
        Self::Range {
            query: request.get_query(),
            start_ms: request.start,
            end_ms: request.end,
            step_ms: request.step,
            parsed_query: request.query_expr.clone(),
        }
    }
}

impl From<crate::querymiddleware::model_extra::PrometheusRangeQueryRequest> for QueryRequestKind {
    fn from(request: crate::querymiddleware::model_extra::PrometheusRangeQueryRequest) -> Self {
        (&request).into()
    }
}

impl From<&crate::querymiddleware::model_extra::PrometheusInstantQueryRequest>
    for QueryRequestKind
{
    fn from(request: &crate::querymiddleware::model_extra::PrometheusInstantQueryRequest) -> Self {
        Self::Instant {
            query: request.get_query(),
            time_ms: request.time,
            parsed_query: request.query_expr.clone(),
        }
    }
}

impl From<crate::querymiddleware::model_extra::PrometheusInstantQueryRequest> for QueryRequestKind {
    fn from(request: crate::querymiddleware::model_extra::PrometheusInstantQueryRequest) -> Self {
        (&request).into()
    }
}

impl BlockableRequest for QueryRequestKind {
    fn parsed_query(&self) -> Option<&Expr> {
        match self {
            Self::Range { parsed_query, .. } | Self::Instant { parsed_query, .. } => {
                parsed_query.as_ref()
            }
            Self::RemoteRead { .. } => None,
        }
    }
}
