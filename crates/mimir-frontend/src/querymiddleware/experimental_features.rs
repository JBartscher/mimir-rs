//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/experimental_features.go.

use std::collections::BTreeMap;

use mimir_promql::Expr;

use crate::querymiddleware::block_internal_functions::{
    walk, ApiError, BlockableRequest, MetricsQueryHandler,
};
use crate::querymiddleware::results_cache::Response;

pub const ALL_EXPERIMENTAL_FEATURES: &str = "all";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ExperimentalFeatureType {
    Function,
    Aggregation,
    BinopFillModifier,
}

impl std::fmt::Display for ExperimentalFeatureType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Function => "function",
            Self::Aggregation => "aggregation",
            Self::BinopFillModifier => "binary operation fill modifier",
        })
    }
}

pub trait ExperimentalLimits {
    fn enabled_promql_experimental_functions(&self, tenant_id: &str) -> Vec<String>;
    fn enabled_promql_binop_fill_modifiers(&self, tenant_id: &str) -> Vec<String>;
}

#[derive(Clone, Debug, Default)]
pub struct StaticExperimentalLimits {
    pub functions: Vec<String>,
    pub binop_fill_modifiers: Vec<String>,
}

impl ExperimentalLimits for StaticExperimentalLimits {
    fn enabled_promql_experimental_functions(&self, _tenant_id: &str) -> Vec<String> {
        self.functions.clone()
    }
    fn enabled_promql_binop_fill_modifiers(&self, _tenant_id: &str) -> Vec<String> {
        self.binop_fill_modifiers.clone()
    }
}

pub fn create_experimental_feature_error(
    feature_type: ExperimentalFeatureType,
    feature: &str,
) -> ApiError {
    ApiError::new(
        "bad_data",
        format!(
            "invalid parameter \"query\": experimental {} {:?} is not enabled for tenant",
            feature_type, feature
        ),
    )
}

pub fn contained_experimental_features(expr: &Expr) -> BTreeMap<String, ExperimentalFeatureType> {
    let mut features = BTreeMap::new();
    walk(expr, &mut |node| {
        match node {
            Expr::Call(call) => {
                if call.func.experimental {
                    features.insert(call.func.name.clone(), ExperimentalFeatureType::Function);
                }
            }
            Expr::Aggregate(aggregate) => {
                if aggregate.op.is_experimental_aggregator() {
                    features.insert(
                        aggregate.op.to_string(),
                        ExperimentalFeatureType::Aggregation,
                    );
                }
            }
            Expr::Binary(binary) => {
                if let Some(matching) = &binary.vector_matching {
                    let lhs = matching.fill_values.lhs;
                    let rhs = matching.fill_values.rhs;
                    match (lhs, rhs) {
                        (Some(lhs), Some(rhs)) if lhs == rhs || (lhs.is_nan() && rhs.is_nan()) => {
                            features.insert(
                                "fill".to_string(),
                                ExperimentalFeatureType::BinopFillModifier,
                            );
                        }
                        (Some(_), Some(_)) => {
                            features.insert(
                                "fill_left".to_string(),
                                ExperimentalFeatureType::BinopFillModifier,
                            );
                            features.insert(
                                "fill_right".to_string(),
                                ExperimentalFeatureType::BinopFillModifier,
                            );
                        }
                        (Some(_), None) => {
                            features.insert(
                                "fill_left".to_string(),
                                ExperimentalFeatureType::BinopFillModifier,
                            );
                        }
                        (None, Some(_)) => {
                            features.insert(
                                "fill_right".to_string(),
                                ExperimentalFeatureType::BinopFillModifier,
                            );
                        }
                        (None, None) => {}
                    }
                }
            }
            _ => {}
        }
        false
    });
    features
}

pub struct ExperimentalFeaturesMiddleware<R> {
    tenant_ids: Vec<String>,
    limits: Box<dyn ExperimentalLimits>,
    next: Box<dyn Fn(R) -> Result<Response, ApiError>>,
}

impl<R> ExperimentalFeaturesMiddleware<R>
where
    R: BlockableRequest,
{
    pub fn new(
        tenant_ids: Vec<String>,
        limits: impl ExperimentalLimits + 'static,
        next: impl Fn(R) -> Result<Response, ApiError> + 'static,
    ) -> Self {
        Self {
            tenant_ids,
            limits: Box::new(limits),
            next: Box::new(next),
        }
    }

    pub fn do_request(&self, request: R) -> Result<Response, ApiError> {
        if self.tenant_ids.is_empty() {
            return Err(ApiError::new("bad_data", "no org id"));
        }
        let mut all_functions_enabled = true;
        let mut all_fill_enabled = true;
        for tenant in &self.tenant_ids {
            let enabled = self.limits.enabled_promql_experimental_functions(tenant);
            if enabled.first().map(String::as_str) != Some(ALL_EXPERIMENTAL_FEATURES) {
                all_functions_enabled = false;
            }
            let enabled = self.limits.enabled_promql_binop_fill_modifiers(tenant);
            if enabled.first().map(String::as_str) != Some(ALL_EXPERIMENTAL_FEATURES) {
                all_fill_enabled = false;
            }
        }
        if all_functions_enabled && all_fill_enabled {
            return (self.next)(request);
        }

        let expr = request
            .parsed_query()
            .ok_or_else(|| ApiError::new("internal", "request does not contain a query"))?;
        let features = contained_experimental_features(expr);
        if features.is_empty() {
            return (self.next)(request);
        }

        for (feature, feature_type) in features {
            let enabled_for_tenants = match feature_type {
                ExperimentalFeatureType::Function | ExperimentalFeatureType::Aggregation => self
                    .tenant_ids
                    .iter()
                    .map(|tenant| self.limits.enabled_promql_experimental_functions(tenant))
                    .collect::<Vec<_>>(),
                ExperimentalFeatureType::BinopFillModifier => self
                    .tenant_ids
                    .iter()
                    .map(|tenant| self.limits.enabled_promql_binop_fill_modifiers(tenant))
                    .collect::<Vec<_>>(),
            };
            for enabled in enabled_for_tenants {
                if enabled.first().map(String::as_str) == Some(ALL_EXPERIMENTAL_FEATURES) {
                    continue;
                }
                if !enabled.contains(&feature) {
                    return Err(create_experimental_feature_error(feature_type, &feature));
                }
            }
        }
        (self.next)(request)
    }
}

pub fn new_experimental_features_middleware<R>(
    tenant_ids: Vec<String>,
    limits: impl ExperimentalLimits + 'static,
    next: impl Fn(R) -> Result<Response, ApiError> + 'static,
) -> ExperimentalFeaturesMiddleware<R>
where
    R: BlockableRequest,
{
    ExperimentalFeaturesMiddleware::new(tenant_ids, limits, next)
}

#[allow(dead_code)]
fn _assert_handler<R: BlockableRequest, H: MetricsQueryHandler<R>>() {}
