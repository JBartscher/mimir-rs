#![allow(clippy::unwrap_used)]
use mimir_streamingpromql::compat::{
    CompatContext, EngineFallbackExtractor, HttpHeaderCarrier, MimirEngineFallbackExtractor,
};

fn extract(headers: &[(&str, &str)]) -> Result<CompatContext, String> {
    let mut carrier = HttpHeaderCarrier::new();
    for (name, value) in headers {
        carrier.insert(*name, *value);
    }
    MimirEngineFallbackExtractor.extract_from_carrier(CompatContext::background(), carrier.as_map())
}

// Upstream: pkg/streamingpromql/compat/fallback_header_test.go::TestEngineFallbackExtractor
#[test]
fn test_engine_fallback_extractor() {
    assert!(!extract(&[]).unwrap().is_force_fallback_enabled());
    assert!(!extract(&[("Content-Type", "application/blah")])
        .unwrap()
        .is_force_fallback_enabled());
    assert_eq!(
        "invalid value 'blah' for 'X-Mimir-Force-Prometheus-Engine' header, must be exactly 'true' or not set",
        extract(&[("X-Mimir-Force-Prometheus-Engine", "blah")]).unwrap_err()
    );
    assert!(extract(&[("X-Mimir-Force-Prometheus-Engine", "true")])
        .unwrap()
        .is_force_fallback_enabled());
}
