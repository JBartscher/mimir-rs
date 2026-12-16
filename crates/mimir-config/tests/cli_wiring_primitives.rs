//! Regression tests for shared CLI/config wiring primitives.

use mimir_config::{parse_cli_and_load_config, MimirConfig};

fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| s.to_string()).collect()
}

#[test]
fn eager_loading_persist_interval_is_accepted_hidden_and_not_in_yaml() {
    let flag = "blocks-storage.bucket-store.index-header.eager-loading-persist-interval";
    let default = MimirConfig::default();
    assert_eq!(
        default
            .blocks_storage
            .bucket_store
            .index_header
            .eager_loading_persist_interval
            .0,
        60_000_000_000
    );
    let loaded = parse_cli_and_load_config("mimir", &args(&[&format!("-{flag}=2m")])).unwrap();
    assert_eq!(
        loaded
            .config
            .blocks_storage
            .bucket_store
            .index_header
            .eager_loading_persist_interval
            .0,
        120_000_000_000
    );
    let yaml = serde_yaml::to_string(&default.blocks_storage).unwrap();
    assert!(!yaml.contains("eager_loading"), "{yaml}");
    for a in ["-help", "-help-all"] {
        let help = parse_cli_and_load_config("mimir", &args(&[a])).unwrap();
        assert!(!help
            .usage_text
            .unwrap()
            .contains("eager-loading-persist-interval"));
    }
}

#[test]
fn common_client_cluster_validation_label_reaches_usage_tracker_client() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("c.yaml");
    std::fs::write(
        &p,
        "common:\n  client_cluster_validation:\n    label: cluster-a\n",
    )
    .unwrap();
    let loaded =
        parse_cli_and_load_config("mimir", &args(&[&format!("-config.file={}", p.display())]))
            .unwrap();
    let v = loaded
        .config
        .effective_section_value_unmasked("distributor");
    let s = format!("{:?}", v);
    assert!(s.contains("cluster-a"), "{s}");
    let raw = format!("{:?}", loaded.config.extra_sections.get("distributor"));
    assert!(raw.contains("usage_tracker_client"), "{raw}");
    assert!(!raw.contains("grpc_client_config"), "{raw}");
}

#[test]
fn blocks_bucket_http_validation_runs_for_store_gateway_and_compactor() {
    for t in ["store-gateway", "compactor"] {
        let loaded = parse_cli_and_load_config(
            "mimir",
            &args(&[
                &format!("-target={t}"),
                "-blocks-storage.backend=gcs",
                "-blocks-storage.gcs.bucket-name=b",
                "-blocks-storage.gcs.http.tls-server-name=example.com",
            ]),
        );
        let res = loaded.and_then(|mut l| l.config.validate());
        let err = res.expect_err(t).to_string();
        assert!(err.contains("tls_server_name"), "{t}: {err}");
    }
}
