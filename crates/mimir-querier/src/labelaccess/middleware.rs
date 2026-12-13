//! Ported from github.com/grafana/mimir/pkg/querier/labelaccess/middleware.go

use super::propagation::{
    extract_label_matchers_slice, inject_label_matchers_propagation, LabelPolicySet,
    HTTP_HEADER_KEY,
};

pub const UNSUPPORTED_ENDPOINTS: [&str; 3] = [
    "/cardinality/label_values",
    "/cardinality/label_names",
    "/cardinality/active_series",
];

pub fn extract_from_header_values(
    values: &[String],
) -> Result<LabelPolicySet, super::propagation::LabelAccessError> {
    extract_label_matchers_slice(values)
}

pub fn check_endpoint(path: &str, policies: &LabelPolicySet) -> Result<(), String> {
    if policies.is_empty() {
        return Ok(());
    }
    for endpoint in UNSUPPORTED_ENDPOINTS {
        if path.ends_with(endpoint) {
            return Err(format!(
                "{path} endpoint doesn't support access policies with label-based access control"
            ));
        }
    }
    Ok(())
}

pub fn header_name() -> &'static str {
    HTTP_HEADER_KEY
}

/// Request checks of `labelAccessMiddleware.Wrap`: parses every `X-Prom-Label-Policy` value
/// and rejects unsupported endpoints. The error is the `http.StatusBadRequest` body text.
pub fn label_access_middleware(
    path: &str,
    header_values: &[String],
) -> Result<LabelPolicySet, String> {
    let matchers = extract_from_header_values(header_values).map_err(|err| err.to_string())?;
    check_endpoint(path, &matchers)?;
    Ok(matchers)
}

/// Port of `labelAccessExtractor` (`NewExtractor`).
#[derive(Clone, Copy, Debug, Default)]
pub struct LabelAccessExtractor;

pub fn new_extractor() -> LabelAccessExtractor {
    LabelAccessExtractor
}

impl mimir_common::propagation::Extractor for LabelAccessExtractor {
    fn extract_from_carrier(
        &self,
        ctx: &mimir_common::propagation::Context,
        carrier: &dyn mimir_common::propagation::Carrier,
    ) -> mimir_common::propagation::Result<mimir_common::propagation::Context> {
        let matchers = extract_label_matchers_slice(&carrier.get_all(HTTP_HEADER_KEY))?;
        Ok(inject_label_matchers_propagation(ctx, matchers))
    }
}
