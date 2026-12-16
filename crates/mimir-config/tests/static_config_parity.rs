#![allow(clippy::unwrap_used)]
//! Regression cases from cmd/mimir/main.go and pkg/{mimir,util/validation}.

use mimir_config::{parse_cli_and_load_config, CliAction, MimirConfig};
use std::fs;

fn print_config(args: &[&str]) -> MimirConfig {
    let mut flags = vec!["-print.config".to_owned()];
    flags.extend(args.iter().map(|arg| (*arg).to_owned()));
    let loaded = parse_cli_and_load_config("mimir", &flags).unwrap();
    assert_eq!(loaded.action, CliAction::PrintConfig);
    loaded.config
}

#[test]
fn append_flags_preserve_yaml_order_and_literal_items() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("mimir.yaml");
    fs::write(
        &file,
        "distributor:
  ring:
    kvstore:
      etcd:
        endpoints: [http://etcd-a:2379]
",
    )
    .unwrap();
    let cfg = print_config(&[
        &format!("-config.file={}", file.display()),
        "-distributor.ring.etcd.endpoints=http://etcd-b:2379",
        "-distributor.ring.etcd.endpoints=literal,comma",
        "-distributor.ring.etcd.endpoints=",
    ]);
    let distributor = cfg.effective_section_value_unmasked("distributor").unwrap();
    assert_eq!(
        distributor["ring"]["kvstore"]["etcd"]["endpoints"],
        serde_yaml::to_value([
            "http://etcd-a:2379",
            "http://etcd-b:2379",
            "literal,comma",
            ""
        ])
        .unwrap()
    );
}

#[test]
fn interface_flag_appends_to_registration_defaults() {
    let defaults = mimir_common::netutil::default_instance_interface_names();
    let cfg =
        print_config(&["-store-gateway.sharding-ring.instance-interface-names=literal,comma"]);
    let gateway = cfg
        .effective_section_value_unmasked("store_gateway")
        .unwrap();
    let mut want = defaults;
    want.push("literal,comma".into());
    assert_eq!(
        gateway["sharding_ring"]["instance_interface_names"],
        serde_yaml::to_value(want).unwrap()
    );
}

#[test]
fn print_does_not_require_a_running_vault_or_warpstream_client() {
    let mut cfg = print_config(&[
        "-target=ingester",
        "-vault.enabled",
        "-vault.url=https://vault.example",
        "-vault.mount-path=secret",
        "-vault.auth.type=token",
    ]);
    assert!(cfg
        .validate()
        .unwrap_err()
        .to_string()
        .contains("vault integration"));
    let mut cfg = print_config(&[
        "-target=ingester",
        "-ingest-storage.enabled",
        "-ingest-storage.kafka.address=kafka:9092",
        "-ingest-storage.kafka.topic=metrics",
        "-ingest-storage.kafka.backend=warpstream",
    ]);
    assert!(cfg
        .validate()
        .unwrap_err()
        .to_string()
        .contains("only \"kafka\" is implemented"));
    assert!(
        parse_cli_and_load_config("mimir", &["-print.config".into(), "-vault.enabled".into()])
            .unwrap_err()
            .to_string()
            .contains("empty vault URL")
    );
}

#[test]
fn numeric_name_validation_scheme_is_an_exportable_limit() {
    use mimir_config::types::NameValidationScheme::{Legacy, Unset, Utf8};
    let mut cfg = print_config(&["-overrides-exporter.enabled-metrics=name_validation_scheme"]);
    for scheme in [Unset, Legacy, Utf8] {
        cfg.limits.name_validation_scheme = scheme;
        cfg.validate().unwrap();
    }
}

#[test]
fn blocked_queries_use_full_expression_printer_only_for_valid_exact_rules() {
    let mut cfg = MimirConfig::default();
    cfg.load_config_from_bytes(
        br#"
limits:
  blocked_queries:
    - pattern: 'up+0'
    - pattern: 'sum(rate(up[5m]))/2'
    - pattern: 'holt_winters(up[5m],0.1,0.2)'
    - pattern: 'up+0'
      regex: true
    - pattern: 'broken up{b="2",a="1"}'
"#,
        false,
    )
    .unwrap();
    let patterns: Vec<_> = cfg
        .limits
        .blocked_queries
        .iter()
        .map(|q| q.pattern.as_str())
        .collect();
    assert_eq!(
        patterns,
        [
            "up + 0",
            "sum(rate(up[5m])) / 2",
            "double_exponential_smoothing(up[5m], 0.1, 0.2)",
            "up+0",
            r#"broken up{b="2",a="1"}"#
        ]
    );
}
