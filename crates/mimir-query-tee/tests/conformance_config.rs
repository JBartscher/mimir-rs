#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/cmd/query-tee/main.go (SkipSamplesBefore wiring)

use chrono::Utc;
use mimir_query_tee::comparator::SamplesComparator;
use mimir_query_tee::{ComparisonResult, ProxyConfig};

// Go: model.Time(time.Time(flagext.Time{}).UnixMilli()) is the zero time.Time, not 0.
#[test]
fn unset_skip_samples_before_is_go_zero_time() {
    let cfg = ProxyConfig::default();
    assert_eq!(
        cfg.sample_comparison_options().skip_samples_before.0,
        -62_135_596_800_000
    );
}

#[test]
fn pre_1970_samples_are_compared_with_default_skip_samples_before() {
    let cfg = ProxyConfig {
        skip_recent_samples: mimir_config::GoDuration::from_secs(0),
        ..Default::default()
    };
    let comparator = SamplesComparator::new(cfg.sample_comparison_options());
    let vector = |v: &str| {
        format!(
            r#"{{"status":"success","data":{{"resultType":"vector","result":[{{"metric":{{"a":"b"}},"value":[-100,"{v}"]}}]}}}}"#
        )
    };
    let (result, err) =
        comparator.compare(vector("1").as_bytes(), vector("2").as_bytes(), Utc::now());
    assert_eq!(result, ComparisonResult::Failed, "{err:?}");
}
