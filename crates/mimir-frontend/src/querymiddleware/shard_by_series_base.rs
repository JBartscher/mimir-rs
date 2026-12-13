//! Shared sharding logic for active-series and active-native-histogram requests.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/shard_by_series_base.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_promql::promqlext::parse_expr;
use mimir_promql::{Expr, VectorSelector};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use super::limits::Limits;
use super::querysharding::SHARD_LABEL;
use super::roundtrip::{Context, MiddlewareError, RoundTripper};

pub(super) const SHARD_COUNT_TOO_LOW: &str = "shard count too low";
pub const TOTAL_SHARDS_CONTROL_HEADER: &str = "Sharding-Control";
pub const CONTENT_TYPE_ACTIVE_SERIES_FRAMED: &str = "application/vnd.mimir.active-series-framed";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardSelector {
    pub shard_index: u64,
    pub shard_count: u64,
}

impl ShardSelector {
    pub fn label_value(&self) -> String {
        format!("{}_of_{}", self.shard_index + 1, self.shard_count)
    }
}

pub fn set_shard_count_from_header(orig_shard_count: usize, req: &http::Request<Vec<u8>>) -> usize {
    for value in req.headers().get_all(TOTAL_SHARDS_CONTROL_HEADER) {
        let Ok(value) = value.to_str() else {
            continue;
        };
        let Ok(shards) = value.parse::<i32>() else {
            continue;
        };
        if shards >= 0 {
            return shards as usize;
        }
    }
    orig_shard_count
}

pub fn request_values(
    req: &http::Request<Vec<u8>>,
) -> Result<BTreeMap<String, String>, MiddlewareError> {
    let mut values = BTreeMap::new();
    let form_method = matches!(
        *req.method(),
        http::Method::POST | http::Method::PUT | http::Method::PATCH
    );
    let form_body = req
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| {
            media
                .trim()
                .eq_ignore_ascii_case("application/x-www-form-urlencoded")
        });
    let body = (form_method && form_body).then_some(req.body().as_slice());
    let query = req.uri().query().map(str::as_bytes);
    for source in body.into_iter().chain(query) {
        for (key, value) in url::form_urlencoded::parse(source) {
            values
                .entry(key.into_owned())
                .or_insert_with(|| value.into_owned());
        }
    }
    Ok(values)
}

pub fn parse_selector(req: &http::Request<Vec<u8>>) -> Result<VectorSelector, MiddlewareError> {
    let values = request_values(req)?;
    let selector = values.get("selector").cloned().unwrap_or_default();
    if selector.is_empty() {
        return Err(MiddlewareError::bad_data("selector parameter is required"));
    }
    let (expr, result) = parse_expr(&selector);
    result.map_err(|err| MiddlewareError::bad_data(format!("invalid selector: {err}")))?;
    match expr {
        Some(Expr::VectorSelector(selector)) => Ok(*selector),
        _ => Err(MiddlewareError::bad_data(format!(
            "invalid selector: {selector}"
        ))),
    }
}

pub fn sharded_selector(
    shard_count: usize,
    current_shard: usize,
    selector: &VectorSelector,
) -> Result<VectorSelector, MiddlewareError> {
    let shard_matcher = LabelMatcher::new(
        MatchType::Equal,
        SHARD_LABEL,
        ShardSelector {
            shard_index: current_shard as u64,
            shard_count: shard_count as u64,
        }
        .label_value(),
    )
    .map_err(|err| MiddlewareError::from(err.to_string()))?;
    let mut matchers = Vec::with_capacity(selector.label_matchers.len() + 1);
    matchers.push(shard_matcher);
    matchers.extend(selector.label_matchers.clone());
    Ok(VectorSelector {
        label_matchers: matchers,
        ..selector.clone()
    })
}

pub fn build_sharded_requests(
    req: &http::Request<Vec<u8>>,
    num_requests: usize,
    selector: &VectorSelector,
    request_framed_responses: bool,
    tenant_id: &str,
) -> Result<Vec<http::Request<Vec<u8>>>, MiddlewareError> {
    let mut reqs = Vec::with_capacity(num_requests);
    for i in 0..num_requests {
        let sharded = sharded_selector(num_requests, i, selector)?;
        let mut values = BTreeMap::new();
        values.insert("selector".to_string(), sharded.to_string());
        let query = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(values.iter())
            .finish();
        let (builder, body) = super::codec::query_request_builder(req.uri().path(), &query);
        let mut builder = builder.header("X-Scope-OrgID", tenant_id);
        for header in [
            super::codec::READ_CONSISTENCY_HEADER,
            super::codec::READ_CONSISTENCY_OFFSETS_HEADER,
            super::codec::READ_CONSISTENCY_MAX_DELAY_HEADER,
        ] {
            for value in req.headers().get_all(header) {
                builder = builder.header(header, value);
            }
        }
        if request_framed_responses {
            builder = builder.header("Accept", CONTENT_TYPE_ACTIVE_SERIES_FRAMED);
        }
        let mut child = builder
            .body(body)
            .map_err(|err| MiddlewareError::bad_data(err.to_string()))?;
        *child.extensions_mut() = req.extensions().clone();
        if let Some(policies) = req.extensions().get::<crate::labelaccess::LabelPolicySet>() {
            crate::labelaccess::inject_label_matchers_http(child.headers_mut(), policies)
                .map_err(MiddlewareError::internal)?;
        }
        reqs.push(child);
    }
    Ok(reqs)
}

pub(super) struct ShardStats {
    parent: Option<mimir_proto::statspb::SafeStats>,
    partial: mimir_proto::statspb::SafeStats,
}

impl ShardStats {
    pub(super) fn start(request: &mut http::Request<Vec<u8>>) -> Self {
        let partial = mimir_proto::statspb::SafeStats::new();
        partial.add_sharded_queries(1);
        let parent = request.extensions_mut().insert(partial.clone());
        Self { parent, partial }
    }

    pub(super) fn merge(self) {
        if let Some(parent) = self.parent {
            parent.merge(&self.partial);
        }
    }
}

/// Go processShardedRequests: an errgroup limited to `max_concurrency` (0 = unlimited) runs
/// `handle` for every shard request, and each result is handed to the consumer as soon as it is
/// ready. Workers stop taking requests once `stop` is set or the receiver is dropped.
pub(super) fn dispatch_sharded_requests<T, F>(
    upstream: Arc<dyn RoundTripper>,
    reqs: Vec<http::Request<Vec<u8>>>,
    max_concurrency: usize,
    stop: Arc<std::sync::atomic::AtomicBool>,
    handle: F,
) -> std::sync::mpsc::Receiver<T>
where
    T: Send + 'static,
    F: Fn(&dyn RoundTripper, &mut http::Request<Vec<u8>>) -> T + Send + Sync + 'static,
{
    use std::sync::atomic::Ordering;
    let workers = if max_concurrency > 0 {
        max_concurrency.min(reqs.len())
    } else {
        reqs.len()
    };
    let queue = Arc::new(std::sync::Mutex::new(reqs.into_iter()));
    let (tx, rx) = std::sync::mpsc::sync_channel::<T>(0);
    let runtime = tokio::runtime::Handle::try_current().ok();
    let handle = Arc::new(handle);
    for _ in 0..workers {
        let (upstream, queue, stop, tx, runtime, handle) = (
            upstream.clone(),
            queue.clone(),
            stop.clone(),
            tx.clone(),
            runtime.clone(),
            handle.clone(),
        );
        std::thread::spawn(move || {
            let _runtime = runtime.as_ref().map(tokio::runtime::Handle::enter);
            loop {
                if stop.load(Ordering::Acquire) {
                    return;
                }
                let next = queue.lock().ok().and_then(|mut reqs| reqs.next());
                let Some(mut req) = next else {
                    return;
                };
                let result = handle(upstream.as_ref(), &mut req);
                if tx.send(result).is_err() {
                    return;
                }
            }
        });
    }
    rx
}

pub struct ShardBySeriesBase {
    pub upstream: Arc<dyn RoundTripper>,
    pub limits: Arc<dyn Limits>,
    pub max_concurrency: usize,
    pub request_framed_responses: bool,
}

fn single_tenant(ctx: &Context) -> Result<(String, String), MiddlewareError> {
    if ctx.tenant_ids.is_empty() {
        return Err(MiddlewareError::bad_data("no org id"));
    }
    let org_id = ctx.tenant_ids.join("|");
    let tenant_id = mimir_common::tenant::parse_single_tenant_id(&org_id)
        .map_err(|err| MiddlewareError::bad_data(err.to_string()))?;
    Ok((org_id, tenant_id))
}

impl ShardBySeriesBase {
    pub fn shard_count_for(
        &self,
        ctx: &super::roundtrip::Context,
        req: &http::Request<Vec<u8>>,
    ) -> Result<usize, MiddlewareError> {
        let (_, tenant_id) = single_tenant(ctx)?;
        Ok(set_shard_count_from_header(
            self.limits.query_sharding_total_shards(&tenant_id),
            req,
        ))
    }

    pub fn sharded_requests(
        &self,
        ctx: &super::roundtrip::Context,
        req: &http::Request<Vec<u8>>,
    ) -> Result<Option<Vec<http::Request<Vec<u8>>>>, MiddlewareError> {
        let (org_id, tenant_id) = single_tenant(ctx)?;
        let shard_count =
            set_shard_count_from_header(self.limits.query_sharding_total_shards(&tenant_id), req);
        if shard_count < 2 {
            return Ok(None);
        }
        let mut max_shards = self.limits.query_sharding_max_sharded_queries(&tenant_id);
        let cardinality_max_shards = self
            .limits
            .cardinality_sharding_max_sharded_queries(&tenant_id);
        if cardinality_max_shards > 0 {
            max_shards = cardinality_max_shards;
        }
        if max_shards > 0 && shard_count > max_shards {
            return Err(MiddlewareError::bad_data(format!(
                "shard count {shard_count} exceeds allowed maximum ({max_shards})"
            )));
        }
        let selector = parse_selector(req)?;
        build_sharded_requests(
            req,
            shard_count,
            &selector,
            self.request_framed_responses,
            &org_id,
        )
        .map(Some)
    }
}
