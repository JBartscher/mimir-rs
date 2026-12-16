#![allow(clippy::unwrap_used)]
use std::collections::BTreeSet;

use mimirtool::config::convert::{
    changed_cortex_defaults, changed_gem_defaults, convert_with, not_in_yaml, ConversionNotices,
};
use mimirtool::config::cortex::cortex_to_mimir_mapper;
use mimirtool::config::cortex_tables::REMOVED_CLI_OPTIONS;
use mimirtool::config::gem::gem_170_to_gem_mapper;
use mimirtool::config::inspect::{
    default_cortex_config, default_gem_170_config, default_gem_config, default_mimir_config,
    inspect_config_from_serializable, InspectedEntry,
};
use mimirtool::config::value::Value;
use serde::Serialize;

const TESTDATA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/testdata");

fn load_file(name: &str) -> Option<Vec<u8>> {
    if name.is_empty() {
        return None;
    }
    Some(std::fs::read(format!("{TESTDATA}/{name}")).unwrap())
}

fn load_flags(name: &str) -> Option<Vec<String>> {
    if name.is_empty() {
        return None;
    }
    Some(
        std::fs::read_to_string(format!("{TESTDATA}/{name}"))
            .unwrap()
            .split('\n')
            .map(str::to_string)
            .collect(),
    )
}

fn normalize_yaml(raw: &[u8]) -> serde_yaml::Value {
    if raw.is_empty() {
        serde_yaml::Value::Null
    } else {
        serde_yaml::from_slice(raw).unwrap()
    }
}

fn assert_yaml_eq(expected: &[u8], actual: &[u8]) {
    assert_eq!(normalize_yaml(expected), normalize_yaml(actual));
}

#[derive(Clone, Default)]
struct ConversionInput {
    use_new_defaults: bool,
    output_defaults: bool,
    yaml: Option<Vec<u8>>,
    flags: Option<Vec<String>>,
    dont_load_common_opts: bool,
}

fn load_common_opts(
    input: &mut ConversionInput,
    gem: bool,
) -> (Option<Vec<u8>>, Option<Vec<String>>) {
    if input.dont_load_common_opts {
        return (None, None);
    }
    let mut common_yaml = None;
    let mut common_flags = None;
    if input.yaml.is_none() {
        let (old, new) = if gem {
            ("gem/common-options-old.yaml", "gem/common-options-new.yaml")
        } else {
            ("common-options-old.yaml", "common-options-new.yaml")
        };
        input.yaml = load_file(old);
        common_yaml = load_file(new);
    }
    if input.flags.is_none() {
        let (old, new) = if gem {
            ("gem/common-flags-old.txt", "gem/common-flags-new.txt")
        } else {
            ("common-flags-old.txt", "common-flags-new.txt")
        };
        input.flags = load_flags(old);
        common_flags = load_flags(new);
    }
    (common_yaml, common_flags)
}

fn sort_flags(flags: &[String]) -> Vec<String> {
    let mut flags = flags.to_vec();
    flags.sort();
    flags
}

fn run_convert(
    input: ConversionInput,
    gem: bool,
) -> (Vec<u8>, Vec<String>, ConversionNotices, Option<String>) {
    let yaml = input.yaml.unwrap_or_default();
    let flags = input.flags.unwrap_or_default();
    let result = if gem {
        convert_with(
            &yaml,
            &flags,
            &gem_170_to_gem_mapper(),
            default_gem_170_config,
            default_gem_config,
            input.use_new_defaults,
            input.output_defaults,
        )
    } else {
        convert_with(
            &yaml,
            &flags,
            &cortex_to_mimir_mapper(),
            default_cortex_config,
            default_mimir_config,
            input.use_new_defaults,
            input.output_defaults,
        )
    };
    match result {
        Ok((yaml, flags, notices)) => (yaml.into_bytes(), flags, notices, None),
        Err(err) => (
            Vec::new(),
            Vec::new(),
            ConversionNotices::default(),
            Some(err.to_string()),
        ),
    }
}

fn test_convert(
    mut input: ConversionInput,
    gem: bool,
    test: impl Fn(&[u8], &[String], &ConversionNotices, Option<&str>) + Copy,
) {
    let (common_yaml, common_flags) = load_common_opts(&mut input, gem);
    let (mut out_yaml, mut out_flags, notices, err) = run_convert(input, gem);
    if let Some(expected) = common_yaml {
        assert_yaml_eq(&expected, &out_yaml);
        out_yaml = Vec::new();
    }
    if let Some(expected) = common_flags {
        assert_eq!(
            sort_flags(&expected),
            sort_flags(&out_flags),
            "common config options did not map correctly"
        );
        out_flags = Vec::new();
    }
    test(&out_yaml, &out_flags, &notices, err.as_deref());
}

fn test_convert_both(
    input: ConversionInput,
    test: impl Fn(&[u8], &[String], &ConversionNotices, Option<&str>) + Copy,
) {
    test_convert(input.clone(), false, test);
    test_convert(input, true, test);
}

fn assert_contains_changed(
    notices: &[mimirtool::config::convert::ChangedDefault],
    expected: &mimirtool::config::convert::ChangedDefault,
) {
    assert!(
        notices.iter().any(|notice| notice == expected),
        "missing {expected:?} in {notices:?}"
    );
}

fn assert_not_contains_changed(
    notices: &[mimirtool::config::convert::ChangedDefault],
    expected: &mimirtool::config::convert::ChangedDefault,
) {
    assert!(
        !notices.iter().any(|notice| notice == expected),
        "unexpected {expected:?} in {notices:?}"
    );
}

fn all_paths(config: &InspectedEntry) -> BTreeSet<String> {
    config.walk().into_iter().map(|(path, _)| path).collect()
}

fn all_flags(config: &InspectedEntry) -> BTreeSet<String> {
    config
        .walk()
        .into_iter()
        .filter_map(|(path, _)| config.get_flag(&path).ok())
        .collect()
}

fn list_fields(config: &InspectedEntry) -> Vec<String> {
    config.walk().into_iter().map(|(path, _)| path).collect()
}

#[derive(Clone, Debug, Default)]
struct ConvertCase {
    name: &'static str,
    use_new_defaults: bool,
    in_file: &'static str,
    out_file: &'static str,
    in_flags_file: &'static str,
    out_flags_file: &'static str,
    skip_gem_test: bool,
    dont_add_common_opts: bool,
}

impl ConvertCase {
    fn yaml(name: &'static str, in_file: &'static str, out_file: &'static str) -> Self {
        Self {
            name,
            in_file,
            out_file,
            ..Self::default()
        }
    }

    fn flags(
        name: &'static str,
        in_flags_file: &'static str,
        out_flags_file: &'static str,
    ) -> Self {
        Self {
            name,
            in_flags_file,
            out_flags_file,
            ..Self::default()
        }
    }
}

fn run_convert_case(tc: ConvertCase) {
    let expected_out = load_file(tc.out_file).unwrap_or_default();
    let expected_out_flags = load_flags(tc.out_flags_file).unwrap_or_default();
    let input = ConversionInput {
        use_new_defaults: tc.use_new_defaults,
        output_defaults: false,
        dont_load_common_opts: tc.dont_add_common_opts,
        yaml: load_file(tc.in_file),
        flags: load_flags(tc.in_flags_file),
    };

    let assertion =
        |out_yaml: &[u8], out_flags: &[String], _notices: &ConversionNotices, err: Option<&str>| {
            assert_eq!(err, None, "{}", tc.name);
            assert_eq!(
                sort_flags(&expected_out_flags),
                sort_flags(out_flags),
                "{}",
                tc.name
            );
            assert_yaml_eq(&expected_out, out_yaml);
        };

    test_convert(input.clone(), false, assertion);
    if !tc.skip_gem_test {
        test_convert(input, true, assertion);
    }
}
#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/convert_test.go::TestConvert_Cortex
#[test]
fn TestConvert_Cortex() {
    let cases = vec![
        ConvertCase::yaml("shouldn't need any conversion", "noop-old.yaml", "noop-new.yaml"),
        ConvertCase::flags("shouldn't need any conversion with flags", "noop-flags-old.flags.txt", "noop-flags-new.flags.txt"),
        ConvertCase::yaml("simple rename", "rename-old.yaml", "rename-new.yaml"),
        ConvertCase::yaml("alertmanager URL has dnssrvnoa+ prepended if alertmanager discovery ", "alertmanager-url-old.yaml", "alertmanager-url-new.yaml"),
        ConvertCase::yaml("query_range cache params are renamed", "query-range-old.yaml", "query-range-new.yaml"),
        ConvertCase::flags("with non-primitive flags", "value-flags-old.flags.txt", "value-flags-new.flags.txt"),
        ConvertCase::flags("with renamed flags", "renamed-flags-old.flags.txt", "renamed-flags-new.flags.txt"),
        ConvertCase {
            name: "config flags have precedence",
            in_file: "noop-old.yaml",
            in_flags_file: "flags-precedence-old.flags.txt",
            out_flags_file: "flags-precedence-new.flags.txt",
            out_file: "common-options-new.yaml",
            skip_gem_test: true,
            ..ConvertCase::default()
        },
        ConvertCase::yaml("ruler.storage maps to ruler_storage", "ruler.storage-old.yaml", "ruler_storage-new.yaml"),
        ConvertCase::yaml("ruler_storage has precedence over ruler.storage", "ruler_storage-precedence-old.yaml", "ruler_storage-new.yaml"),
        ConvertCase::yaml("alertmanager.storage has precedence over alertmanager_storage", "am-storage-precedence-old.yaml", "am-storage-precedence-new.yaml"),
        ConvertCase::yaml("ruler S3 SSE conversion work", "ruler_storage-s3-sse-old.yaml", "ruler_storage-s3-sse-new.yaml"),
        ConvertCase::yaml("alertmanager S3 SSE conversion work", "am_storage-s3-sse-old.yaml", "am_storage-s3-sse-new.yaml"),
        ConvertCase::yaml("S3 SSE conversion doesn't overwrite existing values", "am_storage-s3-sse-repeated-old.yaml", "am_storage-s3-sse-repeated-new.yaml"),
        ConvertCase::yaml("new memcached addresses is constructed from old hostname and service", "frontend.memcached.addresses-old.yaml", "frontend.memcached.addresses-new.yaml"),
        ConvertCase::yaml("old memcached addresses take precedence over hostname and service", "frontend.memcached.addresses-existing-old.yaml", "frontend.memcached.addresses-existing-new.yaml"),
        ConvertCase::flags("not-in-yaml flags don't show in output YAML", "not-in-yaml-old.flags.txt", "not-in-yaml-new.flags.txt"),
        ConvertCase::yaml("ingester ring config", "ingester-ring-old.yaml", "ingester-ring-new.yaml"),
        ConvertCase::yaml("sharding with consul enabled", "sharding-consul-old.yaml", "sharding-consul-new.yaml"),
        ConvertCase::yaml("sharding disabled", "sharding-disabled-old.yaml", "sharding-disabled-new.yaml"),
        ConvertCase::yaml("ruler S3 URL", "ruler-s3-url-old.yaml", "ruler-s3-url-new.yaml"),
        ConvertCase::yaml("ruler S3 URL: existing access_key and secret_key take precedence", "ruler-s3-url-with-secret-key-old.yaml", "ruler-s3-url-with-secret-key-new.yaml"),
        ConvertCase::yaml("ruler S3 URL: non-trivial user part, pt.1", "ruler-s3-non-trivial-1-url-old.yaml", "ruler-s3-non-trivial-1-url-new.yaml"),
        ConvertCase::yaml("ruler S3 URL: non-trivial user part, pt.2", "ruler-s3-non-trivial-2-url-old.yaml", "ruler-s3-non-trivial-2-url-new.yaml"),
        ConvertCase::yaml("ruler S3 URL: non-trivial user part, pt.3", "ruler-s3-non-trivial-3-url-old.yaml", "ruler-s3-non-trivial-3-url-new.yaml"),
        ConvertCase::yaml("alertmanager S3 URL", "am-s3-url-old.yaml", "am-s3-url-new.yaml"),
        ConvertCase::yaml("alertmanager S3 URL: existing endpoint isn't overwritten", "am-s3-url-with-endpoint-old.yaml", "am-s3-url-with-endpoint-new.yaml"),
        ConvertCase::flags("CSV string slice with single value", "string-slice-single-old.flags.txt", "string-slice-single-new.flags.txt"),
        ConvertCase::flags("CSV string slice", "string-slice-old.flags.txt", "string-slice-new.flags.txt"),
        ConvertCase {
            name: "instance_interface_names using explicit old default and useNewDefaults=true gets pruned",
            use_new_defaults: true,
            in_file: "instance-interface-names-explicit-old.yaml",
            out_file: "empty.yaml",
            ..ConvertCase::default()
        },
        ConvertCase::yaml("instance_interface_names using explicit old default and useNewDefaults=false stays", "instance-interface-names-explicit-old.yaml", "instance-interface-names-explicit-new.yaml"),
        ConvertCase {
            name: "values where the old default should be retained are printed even when implicitly using the old default",
            in_file: "empty.yaml",
            out_file: "common-options-new.yaml",
            skip_gem_test: true,
            dont_add_common_opts: true,
            ..ConvertCase::default()
        },
        ConvertCase {
            name: "values where the old default should be retained are retained even with useNewDefaults=true",
            use_new_defaults: true,
            in_file: "common-options-old.yaml",
            out_file: "common-options-new.yaml",
            skip_gem_test: true,
            dont_add_common_opts: true,
            ..ConvertCase::default()
        },
        ConvertCase {
            name: "values where the old default should be retained are retained with useNewDefaults=false",
            use_new_defaults: true,
            in_file: "common-options-old.yaml",
            out_file: "common-options-new.yaml",
            skip_gem_test: true,
            dont_add_common_opts: true,
            ..ConvertCase::default()
        },
        ConvertCase {
            name: "values where the old default should be retained but are with random values are retained with useNewDefaults=false",
            in_file: "params-with-special-old-defaults-custom-values-old.yaml",
            out_file: "params-with-special-old-defaults-custom-values-new.yaml",
            skip_gem_test: true,
            dont_add_common_opts: true,
            ..ConvertCase::default()
        },
        ConvertCase::flags("flags with quotes and JSON don't get interpreted escaped", "uncommon-flag-values.txt", "uncommon-flag-values.txt"),
        ConvertCase::flags("duration list flags", "duration-slice-old.flags.txt", "duration-slice-new.flags.txt"),
        ConvertCase::yaml("duration list YAML", "duration-list-old.yaml", "duration-list-new.yaml"),
        ConvertCase::flags("instance_id is preserved", "ring-instance-id-old.flags.txt", "ring-instance-id-new.flags.txt"),
        ConvertCase::yaml("new frontend.results_cache.backend == memcached when old query_range.cache_results == true", "query-frontend-results-cache-old.yaml", "query-frontend-results-cache-new.yaml"),
    ];

    for case in cases {
        run_convert_case(case);
    }
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/convert_test.go::TestConvert_GEM
#[test]
fn TestConvert_GEM() {
    let cases = vec![
        ConvertCase::yaml(
            "proxy_targets get translated",
            "gem/proxy-targets.yaml",
            "gem/proxy-targets.yaml",
        ),
        ConvertCase {
            name: "old default is retained even when implicitly using it",
            in_file: "empty.yaml",
            out_file: "gem/common-options-new.yaml",
            dont_add_common_opts: true,
            ..ConvertCase::default()
        },
        ConvertCase {
            name: "old default is retained with useNewDefaults=true",
            use_new_defaults: true,
            in_file: "gem/common-options-old.yaml",
            out_file: "gem/common-options-new.yaml",
            dont_add_common_opts: true,
            ..ConvertCase::default()
        },
        ConvertCase {
            name: "old default is retained with useNewDefaults=false",
            use_new_defaults: true,
            in_file: "gem/common-options-old.yaml",
            out_file: "gem/common-options-new.yaml",
            dont_add_common_opts: true,
            ..ConvertCase::default()
        },
        ConvertCase {
            name: "custom old defaults are retained",
            in_file: "gem/params-with-special-old-defaults-custom-values-old.yaml",
            out_file: "gem/params-with-special-old-defaults-custom-values-new.yaml",
            dont_add_common_opts: true,
            ..ConvertCase::default()
        },
        ConvertCase::flags(
            "instance_id is preserved",
            "gem/ring-instance-id-old.flags.txt",
            "gem/ring-instance-id-new.flags.txt",
        ),
    ];
    for case in cases {
        let expected_out = load_file(case.out_file).unwrap_or_default();
        let expected_flags = load_flags(case.out_flags_file).unwrap_or_default();
        let input = ConversionInput {
            use_new_defaults: case.use_new_defaults,
            output_defaults: false,
            dont_load_common_opts: case.dont_add_common_opts,
            yaml: load_file(case.in_file),
            flags: load_flags(case.in_flags_file),
        };
        test_convert(input, true, |out_yaml, out_flags, _, err| {
            assert_eq!(err, None, "{}", case.name);
            assert_eq!(
                sort_flags(&expected_flags),
                sort_flags(out_flags),
                "{}",
                case.name
            );
            assert_yaml_eq(&expected_out, out_yaml);
        });
    }
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/convert_test.go::TestConvert_InvalidConfigs
#[test]
fn TestConvert_InvalidConfigs() {
    let cases = [
        (
            "am-s3-invalid-url-old.yaml",
            "could not map old config to new config: alertmanager.storage.s3.s3: inmemory s3 storage is no longer supported, please provide a real s3 endpoint",
        ),
        (
            "am-s3-multiple-buckets-old.yaml",
            "could not map old config to new config: alertmanager.storage.s3.bucketnames: multiple bucket names cannot be converted, please provide only a single bucket name",
        ),
    ];
    for (file, expected) in cases {
        let input = ConversionInput {
            yaml: load_file(file),
            dont_load_common_opts: true,
            ..ConversionInput::default()
        };
        test_convert_both(input, |_, _, _, err| {
            assert_eq!(err, Some(expected));
        });
    }
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/convert_test.go::TestReportDeletedFlags
#[test]
fn TestReportDeletedFlags() {
    let cases = [
        (
            "noop-old.yaml",
            vec!["-target=10", "-auth.enabled"],
            vec![],
            vec![],
        ),
        (
            "unsupported-config.yaml",
            vec!["-target=10", "-auth.enabled"],
            vec!["storage.engine"],
            vec![],
        ),
        (
            "noop-old.yaml",
            vec!["-store.engine=chunks"],
            vec![],
            vec!["store.engine"],
        ),
        (
            "unsupported-config.yaml",
            vec!["-store.engine=chunks"],
            vec!["storage.engine"],
            vec!["store.engine"],
        ),
        (
            "noop-old.yaml",
            vec!["-schema-config-file=test.yaml"],
            vec![],
            vec!["schema-config-file"],
        ),
    ];
    for (file, flags, paths, removed_flags) in cases {
        let contents = load_file(file).unwrap_or_default();
        let flags = flags.into_iter().map(str::to_string).collect::<Vec<_>>();
        let (actual_paths, actual_flags) = mimirtool::config::convert::report_deleted_flags(
            &contents,
            &flags,
            default_cortex_config,
        )
        .unwrap();
        let mut actual_paths = actual_paths;
        let mut actual_flags = actual_flags;
        actual_paths.sort();
        actual_flags.sort();
        assert_eq!(actual_paths, paths);
        assert_eq!(actual_flags, removed_flags);
    }
}

// Upstream: pkg/mimirtool/config/convert_test.go::TestConvert_NotInYAMLIsNotPrinted
#[test]
#[allow(non_snake_case)]
fn TestConvert_NotInYAMLIsNotPrinted() {
    for use_new_defaults in [true, false] {
        for show_defaults in [true, false] {
            let input = ConversionInput {
                use_new_defaults,
                output_defaults: show_defaults,
                dont_load_common_opts: true,
                ..ConversionInput::default()
            };
            test_convert_both(input, |out_yaml, _, _, err| {
                assert_eq!(err, None);
                assert!(!String::from_utf8_lossy(out_yaml).contains(not_in_yaml()));
            });
        }
    }
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/convert_test.go::TestConvert_PassingOnlyYAMLReturnsOnlyYAML
#[test]
fn TestConvert_PassingOnlyYAMLReturnsOnlyYAML() {
    let in_yaml = b"distributor: { remote_timeout: 11s }".to_vec();
    let input = ConversionInput {
        yaml: Some(in_yaml.clone()),
        ..ConversionInput::default()
    };
    test_convert_both(input, |out_yaml, out_flags, _, err| {
        assert_eq!(err, None);
        assert_yaml_eq(&in_yaml, out_yaml);
        assert!(out_flags.is_empty());
    });
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/convert_test.go::TestConvert_PassingOnlyFlagsReturnsOnlyFlags
#[test]
fn TestConvert_PassingOnlyFlagsReturnsOnlyFlags() {
    let in_flags = vec!["-distributor.remote-timeout=11s".to_string()];
    let input = ConversionInput {
        flags: Some(in_flags.clone()),
        ..ConversionInput::default()
    };
    test_convert_both(input, |out_yaml, out_flags, _, err| {
        assert_eq!(err, None);
        assert!(out_yaml.is_empty());
        assert_eq!(sort_flags(&in_flags), sort_flags(out_flags));
    });
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/convert_test.go::TestConvert_UseNewDefaults
#[test]
fn TestConvert_UseNewDefaults() {
    let notice = mimirtool::config::convert::ChangedDefault {
        path: "blocks_storage.tsdb.close_idle_tsdb_timeout".to_string(),
        old_default: "0s".to_string(),
        new_default: "13h0m0s".to_string(),
    };
    let cases = [
        (
            "replaces explicitly set old defaults when useNewDefaults=true",
            true,
            "blocks_storage: { tsdb: { close_idle_tsdb_timeout: 0s } }",
            "blocks_storage: { tsdb: { close_idle_tsdb_timeout: 13h0m0s } }",
            true,
        ),
        (
            "keeps explicitly set old defaults useNewDefaults=false",
            false,
            "blocks_storage: { tsdb: { close_idle_tsdb_timeout: 0s } }",
            "blocks_storage: { tsdb: { close_idle_tsdb_timeout: 0s } }",
            false,
        ),
        (
            "keeps explicitly set old non-default value when useNewDefaults=true",
            true,
            "blocks_storage: { tsdb: { close_idle_tsdb_timeout: 1h0m0s } }",
            "blocks_storage: { tsdb: { close_idle_tsdb_timeout: 1h0m0s } }",
            false,
        ),
    ];

    for (name, use_new_defaults, in_yaml, expected_yaml, changed) in cases {
        let input = ConversionInput {
            use_new_defaults,
            yaml: Some(in_yaml.as_bytes().to_vec()),
            ..ConversionInput::default()
        };
        test_convert_both(input, |out_yaml, _, notices, err| {
            assert_eq!(err, None, "{name}");
            assert_yaml_eq(expected_yaml.as_bytes(), out_yaml);
            if changed {
                assert_contains_changed(&notices.changed_defaults, &notice);
                assert_not_contains_changed(&notices.skipped_changed_defaults, &notice);
            } else {
                assert_contains_changed(&notices.skipped_changed_defaults, &notice);
                assert_not_contains_changed(&notices.changed_defaults, &notice);
            }
        });
    }
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/convert_test.go::TestChangedCortexDefaults
#[test]
fn TestChangedCortexDefaults() {
    let mut params = default_cortex_config();
    let paths = params
        .walk()
        .into_iter()
        .map(|(path, _)| path)
        .collect::<Vec<_>>();
    for path in paths {
        let value = params.must_get_default_value(&path).clone();
        params.set_value(&path, value).unwrap();
    }
    let yaml = params.marshal_yaml_string().unwrap();
    let input = ConversionInput {
        use_new_defaults: true,
        yaml: Some(yaml.into_bytes()),
        ..ConversionInput::default()
    };

    let expected = changed_cortex_defaults()
        .into_iter()
        .map(
            |(path, old_default, new_default)| mimirtool::config::convert::ChangedDefault {
                path: path.to_string(),
                old_default: old_default.to_string(),
                new_default: new_default.to_string(),
            },
        )
        .collect::<Vec<_>>();

    test_convert(input, false, |_, _, notices, err| {
        assert_eq!(err, None);
        let mut actual = notices.changed_defaults.clone();
        let mut expected = expected.clone();
        actual.sort_by(|a, b| a.path.cmp(&b.path));
        expected.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(actual, expected);
    });
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/convert_test.go::TestChangedGEMDefaults
#[test]
fn TestChangedGEMDefaults() {
    let mut params = default_gem_170_config();
    let paths = params
        .walk()
        .into_iter()
        .map(|(path, _)| path)
        .collect::<Vec<_>>();
    for path in paths {
        let value = params.must_get_default_value(&path).clone();
        params.set_value(&path, value).unwrap();
    }
    let yaml = params.marshal_yaml_string().unwrap();
    let input = ConversionInput {
        use_new_defaults: true,
        yaml: Some(yaml.into_bytes()),
        ..ConversionInput::default()
    };

    let changed_defaults_only_in_cortex = [
        "frontend.query_stats_enabled",
        "ingester.instance_limits.max_inflight_push_requests",
        "ingester.ring.min_ready_duration",
    ];
    let mut expected = changed_gem_defaults()
        .into_iter()
        .map(
            |(path, old_default, new_default)| mimirtool::config::convert::ChangedDefault {
                path: path.to_string(),
                old_default: old_default.to_string(),
                new_default: new_default.to_string(),
            },
        )
        .collect::<Vec<_>>();
    expected.extend(
        changed_cortex_defaults()
            .into_iter()
            .filter(|(path, _, _)| !changed_defaults_only_in_cortex.contains(path))
            .map(
                |(path, old_default, new_default)| mimirtool::config::convert::ChangedDefault {
                    path: path.to_string(),
                    old_default: old_default.to_string(),
                    new_default: new_default.to_string(),
                },
            ),
    );

    test_convert(input, true, |_, _, notices, err| {
        assert_eq!(err, None);
        let mut actual = notices.changed_defaults.clone();
        let mut expected = expected.clone();
        actual.sort_by(|a, b| a.path.cmp(&b.path));
        expected.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(actual, expected);
    });
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/convert_test.go::TestRemovedParamsAndFlagsAreCorrect
#[test]
fn TestRemovedParamsAndFlagsAreCorrect() {
    let gem_paths = all_paths(&default_gem_config());
    let mimir_paths = all_paths(&default_mimir_config());
    for path in mimirtool::config::cortex::REMOVED_PARAMETERS {
        assert!(
            !gem_paths.contains(*path),
            "gem still has removed path {path}"
        );
        assert!(
            !mimir_paths.contains(*path),
            "mimir still has removed path {path}"
        );
    }

    let gem_flags = all_flags(&default_gem_config());
    let mimir_flags = all_flags(&default_mimir_config());
    for flag in REMOVED_CLI_OPTIONS {
        assert!(
            !mimir_flags.contains(*flag),
            "mimir still has removed flag {flag}"
        );
        assert!(
            !gem_flags.contains(*flag),
            "gem still has removed flag {flag}"
        );
    }

    let old_gem_paths = all_paths(&default_gem_170_config());
    let cortex_paths = all_paths(&default_cortex_config());
    for path in mimirtool::config::cortex::REMOVED_PARAMETERS {
        assert!(
            cortex_paths.contains(*path) || old_gem_paths.contains(*path),
            "path {path} is expected to exist in either old GEM or old Cortex config, but was found in neither"
        );
    }

    let old_gem_flags = all_flags(&default_gem_170_config());
    let cortex_flags = all_flags(&default_cortex_config());
    for flag in REMOVED_CLI_OPTIONS {
        assert!(
            cortex_flags.contains(*flag) || old_gem_flags.contains(*flag),
            "CLI flag {flag} is expected to exist in either old GEM or old Cortex config, but was found in neither"
        );
    }
}
fn inspected_from<T: serde::Serialize>(value: &T) -> InspectedEntry {
    inspect_config_from_serializable(value).unwrap()
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/inspect_test.go::TestInspectedEntry_SetThenGet
#[test]
fn TestInspectedEntry_SetThenGet() {
    #[derive(Serialize)]
    struct Simple {
        field: String,
    }
    #[derive(Serialize)]
    struct NestedOuter {
        #[serde(rename = "struct")]
        inner: NestedInner,
    }
    #[derive(Serialize)]
    struct NestedInner {
        field: String,
    }
    #[derive(Serialize)]
    struct InlineOuter {
        #[serde(flatten)]
        inner: InlineInner,
    }
    #[derive(Serialize)]
    struct InlineInner {
        field: String,
    }
    #[derive(Serialize)]
    struct Missing {
        #[allow(dead_code)]
        field: String,
    }

    let cases: Vec<(&str, InspectedEntry, &str, bool)> = vec![
        (
            "a simple field",
            inspected_from(&Simple {
                field: String::new(),
            }),
            "field",
            false,
        ),
        (
            "a field within a struct",
            inspected_from(&NestedOuter {
                inner: NestedInner {
                    field: String::new(),
                },
            }),
            "struct.field",
            false,
        ),
        (
            "fails with a non-existent field",
            inspected_from(&Missing {
                field: String::new(),
            }),
            "field_2",
            true,
        ),
        (
            "a field within an inlined struct",
            inspected_from(&InlineOuter {
                inner: InlineInner {
                    field: String::new(),
                },
            }),
            "field",
            false,
        ),
    ];

    for (name, mut inspected, path, expect_err) in cases {
        let result = inspected.set_value(path, Value::String("string".to_string()));
        if expect_err {
            assert!(result.is_err(), "{name}");
        } else {
            assert!(result.is_ok(), "{name}: {result:?}");
        }

        let actual = inspected.get_value(path);
        if expect_err {
            assert!(actual.is_err(), "{name}");
        } else {
            assert_eq!(
                actual.unwrap(),
                &Value::String("string".to_string()),
                "{name}"
            );
        }
    }
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/inspect_test.go::TestInspectedEntry_Walk
#[test]
fn TestInspectedEntry_Walk() {
    #[derive(Serialize)]
    struct Flat {
        field_a: String,
    }
    #[derive(Serialize)]
    struct InlineOuter {
        #[serde(flatten)]
        field_a: InlineInner,
    }
    #[derive(Serialize)]
    struct InlineInner {
        field_b: String,
    }
    #[derive(Serialize)]
    struct SkippedStruct {
        #[serde(skip)]
        #[allow(dead_code)]
        field_a: SkippedInner,
    }
    #[derive(Serialize)]
    struct SkippedInner {
        #[allow(dead_code)]
        field_b: String,
    }
    #[derive(Serialize)]
    struct SkippedField {
        #[allow(dead_code)]
        struct_a: SkippedFieldInner,
    }
    #[derive(Serialize)]
    struct SkippedFieldInner {
        #[serde(skip)]
        #[allow(dead_code)]
        field_b: String,
    }

    let cases: Vec<(&str, InspectedEntry, Vec<&str>)> = vec![
        (
            "no recursion",
            inspected_from(&Flat {
                field_a: String::new(),
            }),
            vec!["field_a"],
        ),
        (
            "with an inlined field",
            inspected_from(&InlineOuter {
                field_a: InlineInner {
                    field_b: String::new(),
                },
            }),
            vec!["field_b"],
        ),
        (
            "with a skipped struct",
            inspected_from(&SkippedStruct {
                field_a: SkippedInner {
                    field_b: String::new(),
                },
            }),
            vec![],
        ),
        (
            "with a skipped field",
            inspected_from(&SkippedField {
                struct_a: SkippedFieldInner {
                    field_b: String::new(),
                },
            }),
            vec![],
        ),
    ];

    for (name, inspected, expected) in cases {
        let actual = list_fields(&inspected);
        assert_eq!(actual, expected, "{name}");
    }
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/inspect_test.go::TestInspectedEntry_Delete
#[test]
fn TestInspectedEntry_Delete() {
    #[derive(Serialize)]
    struct ApiBoth {
        api: ApiBothInner,
    }
    #[derive(Serialize)]
    struct ApiBothInner {
        prefix: String,
        version: String,
    }
    #[derive(Serialize)]
    struct ApiVersion {
        api: ApiVersionInner,
    }
    #[derive(Serialize)]
    struct ApiVersionInner {
        version: String,
    }
    #[derive(Serialize)]
    struct ApiAndVersion {
        api: ApiVersionInner,
        version: String,
    }

    let cases: Vec<(&str, InspectedEntry, &str, bool, Vec<&str>)> = vec![
        (
            "deletes a path",
            inspected_from(&ApiBoth {
                api: ApiBothInner {
                    prefix: String::new(),
                    version: String::new(),
                },
            }),
            "api.version",
            false,
            vec!["api.prefix"],
        ),
        (
            "fails to delete a non-existent path",
            inspected_from(&ApiVersion {
                api: ApiVersionInner {
                    version: String::new(),
                },
            }),
            "api.something_different",
            true,
            vec![],
        ),
        (
            "cleans up empty fields",
            inspected_from(&ApiVersion {
                api: ApiVersionInner {
                    version: String::new(),
                },
            }),
            "api.version",
            false,
            vec![],
        ),
        (
            "deletes subtree",
            inspected_from(&ApiAndVersion {
                api: ApiVersionInner {
                    version: String::new(),
                },
                version: String::new(),
            }),
            "api",
            false,
            vec!["version"],
        ),
    ];

    for (name, mut inspected, path, expect_err, mut expected) in cases {
        let result = inspected.delete(path);
        if expect_err {
            assert!(result.is_err(), "{name}");
        } else {
            assert!(result.is_ok(), "{name}: {result:?}");
            let mut actual = list_fields(&inspected);
            actual.sort();
            expected.sort();
            assert_eq!(actual, expected, "{name}");
        }
    }
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/inspect_test.go::TestInspectedConfig_MarshalThenUnmarshalRetainsTypeInformation
#[test]
fn TestInspectedConfig_MarshalThenUnmarshalRetainsTypeInformation() {
    let mut inspected = default_mimir_config();
    inspected
        .set_value(
            "distributor.remote_timeout",
            Value::Duration(60 * 1_000_000_000),
        )
        .unwrap();
    let bytes = inspected.marshal_yaml_string().unwrap();

    let mut decoded = default_mimir_config();
    let yaml: serde_yaml::Value = serde_yaml::from_str(&bytes).unwrap();
    decoded.unmarshal_yaml_value(&yaml).unwrap();

    assert_eq!(
        decoded
            .must_get_value("distributor.remote_timeout")
            .as_duration(),
        60 * 1_000_000_000
    );
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/inspect_test.go::TestInspectedEntry_MarshalYAML
#[test]
fn TestInspectedEntry_MarshalYAML() {
    let mut inspected = default_mimir_config();
    let yaml: serde_yaml::Value =
        serde_yaml::from_str("\ndistributor:\n  remote_timeout: 10s\n").unwrap();
    inspected.unmarshal_yaml_value(&yaml).unwrap();
    assert_eq!(
        inspected
            .must_get_value("distributor.remote_timeout")
            .as_duration(),
        10 * 1_000_000_000
    );
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/inspect_test.go::TestInspectConfig_HasDefaultValues
#[test]
fn TestInspectConfig_HasDefaultValues() {
    let inspected = default_mimir_config();
    assert_eq!(
        inspected
            .must_get_default_value("distributor.remote_timeout")
            .as_duration(),
        2 * 1_000_000_000
    );
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/inspect_test.go::TestInspectConfig_LoadingAConfigHasCorrectTypes
#[test]
fn TestInspectConfig_LoadingAConfigHasCorrectTypes() {
    let params = default_cortex_config();
    type Case = (&'static str, &'static str, fn(&Value) -> bool);
    let cases: Vec<Case> = vec![
        ("int", "distributor.max_recv_msg_size", |v| {
            matches!(v, Value::Int(_))
        }),
        (
            "[]string",
            "distributor.ha_tracker.kvstore.etcd.endpoints",
            |v| matches!(v, Value::StringList(_)),
        ),
        ("duration", "server.graceful_shutdown_timeout", |v| {
            matches!(v, Value::Duration(_))
        }),
        (
            "bool",
            "distributor.ha_tracker.kvstore.etcd.tls_enabled",
            |v| matches!(v, Value::Bool(_)),
        ),
        (
            "float",
            "distributor.ha_tracker.kvstore.consul.watch_rate_limit",
            |v| matches!(v, Value::Float(_)),
        ),
        (
            "string",
            "distributor.ha_tracker.kvstore.etcd.tls_cert_path",
            |v| matches!(v, Value::String(_)),
        ),
        ("time", "querier.use_second_store_before_time", |v| {
            matches!(v, Value::Time(_))
        }),
        ("url", "ruler.external_url", |v| matches!(v, Value::Url(_))),
    ];

    for (name, path, type_matches) in cases {
        let value = params.must_get_default_value(path);
        assert!(type_matches(value), "{name}: unexpected value {value:?}");
    }
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/config/inspect_test.go::TestDecodeDurationInVariousFormats
#[test]
fn TestDecodeDurationInVariousFormats() {
    let cases = [
        ("number", "1000000000", "1000000000", 1_000_000_000),
        (
            "time.Duration",
            "1000000000ns",
            "\"1000000000ns\"",
            1_000_000_000,
        ),
        (
            "model.Duration",
            "1d",
            "\"1d\"",
            24 * 60 * 60 * 1_000_000_000,
        ),
    ];

    for (name, yaml_raw, json_raw, expected) in cases {
        let mut inspected = default_mimir_config();
        let yaml: serde_yaml::Value =
            serde_yaml::from_str(&format!("\ndistributor:\n  remote_timeout: {yaml_raw}\n"))
                .unwrap();
        inspected.unmarshal_yaml_value(&yaml).unwrap();
        assert_eq!(
            inspected
                .must_get_value("distributor.remote_timeout")
                .as_duration(),
            expected,
            "{name} yaml"
        );

        let json: serde_json::Value = serde_json::from_str(&format!(
            "{{ \"distributor\": {{ \"remote_timeout\": {json_raw} }}}}"
        ))
        .unwrap();
        inspected.unmarshal_json_value(&json).unwrap();
        assert_eq!(
            inspected
                .must_get_value("distributor.remote_timeout")
                .as_duration(),
            expected,
            "{name} json"
        );
    }
}
