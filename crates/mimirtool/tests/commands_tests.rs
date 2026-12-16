#![allow(clippy::unwrap_used)]
use std::path::PathBuf;

fn testdata(path: &str) -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("testdata/commands")
        .join(path)
        .to_string_lossy()
        .into_owned()
}

// Upstream: pkg/mimirtool/commands/alerts_test.go::TestReadAlertmanagerConfigTemplates
#[allow(non_snake_case)]
#[test]
fn TestReadAlertmanagerConfigTemplates() {
    let cmd = mimirtool::commands::alerts::AlertmanagerCommand {
        template_files: vec![testdata("alertmanager_template.tmpl")],
        ..Default::default()
    };

    let templates = cmd.read_alertmanager_config_templates().unwrap();
    assert_eq!(templates.len(), 1);
    let key = templates.keys().next().unwrap();
    assert_eq!(key, "alertmanager_template.tmpl");
    assert!(!templates[key].is_empty());
}

// Upstream: pkg/mimirtool/commands/alerts_test.go::TestReadAlertmanagerConfigTemplates_collidingNames
#[allow(non_snake_case)]
#[test]
fn TestReadAlertmanagerConfigTemplates_collidingNames() {
    let cmd = mimirtool::commands::alerts::AlertmanagerCommand {
        template_files: vec![
            testdata("alertmanager_template.tmpl"),
            testdata("otherdir/alertmanager_template.tmpl"),
        ],
        ..Default::default()
    };

    assert!(cmd.read_alertmanager_config_templates().is_err());
}

// Upstream: pkg/mimirtool/commands/alerts_test.go::TestReadAlertmanagerValidConfigFile
#[allow(non_snake_case)]
#[test]
fn TestReadAlertmanagerValidConfigFile() {
    let cmd = mimirtool::commands::alerts::AlertmanagerCommand {
        alertmanager_config_file: testdata("alertmanager_config.yaml"),
        ..Default::default()
    };

    assert!(cmd.read_alertmanager_config().is_ok());
}

// Upstream: pkg/mimirtool/commands/alerts_test.go::TestLoadAlertmanagerConfigAndTemplateFile
#[allow(non_snake_case)]
#[test]
fn TestLoadAlertmanagerConfigAndTemplateFile() {
    let dir = tempfile::TempDir::new().unwrap();
    let cmd = mimirtool::commands::alerts::AlertmanagerCommand {
        alertmanager_config_file: testdata("alertmanager_config.yaml"),
        template_files: vec![testdata("alertmanager_template.tmpl")],
        output_dir: dir.path().to_string_lossy().into_owned(),
        ..Default::default()
    };

    let (original_cfg, original_templates) = cmd.read_alertmanager_config().unwrap();
    cmd.output_alertmanager_config_templates(&original_cfg, &original_templates)
        .unwrap();

    let cmd_load = mimirtool::commands::alerts::AlertmanagerCommand {
        alertmanager_config_file: dir
            .path()
            .join("config.yaml")
            .to_string_lossy()
            .into_owned(),
        template_files: vec![dir
            .path()
            .join("alertmanager_template.tmpl")
            .to_string_lossy()
            .into_owned()],
        ..Default::default()
    };
    let (loaded_cfg, loaded_templates) = cmd_load.read_alertmanager_config().unwrap();

    assert_eq!(original_cfg, loaded_cfg);
    assert_eq!(original_templates.len(), loaded_templates.len());
    for (file_name, file_content) in &original_templates {
        assert_eq!(&loaded_templates[file_name], file_content);
    }
}

// Upstream: pkg/mimirtool/commands/analyse_grafana_test.go::TestParseMetricsInBoard
#[allow(non_snake_case)]
#[test]
fn TestParseMetricsInBoard() {
    let dashboard_metrics = vec![
        "apiserver_request:availability30d",
        "apiserver_request_total",
        "bar_chart_metric",
        "candlestick_metric",
        "canvas_metric",
        "cluster_quantile:apiserver_request_duration_seconds:histogram_quantile",
        "code_resource:apiserver_request_total:rate5m",
        "flame_graph_metric",
        "geomap_metric",
        "go_goroutines",
        "histogram_metric",
        "kube_pod_info",
        "my_lovely_metric",
        "node_graph_metric",
        "pie_chart_metric",
        "polystat_panel_metric",
        "process_cpu_seconds_total",
        "process_resident_memory_bytes",
        "state_timeline_metric",
        "status_history_metric",
        "trend_metric",
        "workqueue_adds_total",
        "workqueue_depth",
        "workqueue_queue_duration_seconds_bucket",
        "xy_chart_metric",
    ];
    let expected_parse_errors = vec!["unsupported panel type: \"text\""];

    let board: mimirtool::minisdk::board::Board =
        serde_json::from_str(&std::fs::read_to_string(testdata("apiserver.json")).unwrap())
            .unwrap();
    let mut output = mimirtool::analyze::MetricsInGrafana::default();
    let parser = mimirtool::util::create_promql_parser(false);
    mimirtool::analyze::parse_metrics_in_board(&mut output, &board, &parser);

    assert_eq!(dashboard_metrics, output.dashboards[0].metrics);
    assert_eq!(expected_parse_errors, output.dashboards[0].parse_errors);
}

// Upstream: pkg/mimirtool/commands/analyse_rulefiles_test.go::TestAnalyzeRuleFiles
#[allow(non_snake_case)]
#[test]
fn TestAnalyzeRuleFiles() {
    let mir = mimirtool::commands::analyse_rulefiles::analyze_rule_files(
        &[testdata("prometheus_rules.yaml")],
        false,
    )
    .unwrap();
    assert_eq!(28, mir.metrics_used.len());
    let expected_metrics = vec![
        "apiserver_request_duration_seconds_bucket",
        "apiserver_request_duration_seconds_count",
        "apiserver_request_total",
        "code:apiserver_request_total:increase30d",
        "code_verb:apiserver_request_total:increase1h",
        "code_verb:apiserver_request_total:increase30d",
        "container_memory_cache",
        "container_memory_rss",
        "container_memory_swap",
        "container_memory_working_set_bytes",
        "kube_pod_container_resource_limits",
        "kube_pod_container_resource_requests",
        "kube_pod_info",
        "kube_pod_owner",
        "kube_pod_status_phase",
        "kube_replicaset_owner",
        "kubelet_node_name",
        "kubelet_pleg_relist_duration_seconds_bucket",
        "node_cpu_seconds_total",
        "node_memory_Buffers_bytes",
        "node_memory_Cached_bytes",
        "node_memory_MemAvailable_bytes",
        "node_memory_MemFree_bytes",
        "node_memory_Slab_bytes",
        "node_namespace_pod:kube_pod_info:",
        "scheduler_binding_duration_seconds_bucket",
        "scheduler_e2e_scheduling_duration_seconds_bucket",
        "scheduler_scheduling_algorithm_duration_seconds_bucket",
    ];
    assert_eq!(expected_metrics, mir.metrics_used);
}

// Upstream: pkg/mimirtool/commands/analyse_rules_test.go::TestParseMetricsInRuleFile
#[allow(non_snake_case)]
#[test]
fn TestParseMetricsInRuleFile() {
    let metrics_in_rule_group = vec![
        "apiserver_request_duration_seconds_bucket",
        "apiserver_request_duration_seconds_count",
        "apiserver_request_total",
    ];
    let all_metrics_in_rule_test = vec![
        "apiserver_request_duration_seconds_bucket",
        "apiserver_request_duration_seconds_count",
        "apiserver_request_total",
        "code:apiserver_request_total:increase30d",
        "code_verb:apiserver_request_total:increase1h",
        "code_verb:apiserver_request_total:increase30d",
        "container_memory_cache",
        "container_memory_rss",
        "container_memory_swap",
        "container_memory_working_set_bytes",
        "kube_pod_container_resource_limits",
        "kube_pod_container_resource_requests",
        "kube_pod_info",
        "kube_pod_owner",
        "kube_pod_status_phase",
        "kube_replicaset_owner",
        "kubelet_node_name",
        "kubelet_pleg_relist_duration_seconds_bucket",
        "node_cpu_seconds_total",
        "node_memory_Buffers_bytes",
        "node_memory_Cached_bytes",
        "node_memory_MemAvailable_bytes",
        "node_memory_MemFree_bytes",
        "node_memory_Slab_bytes",
        "node_namespace_pod:kube_pod_info:",
        "scheduler_binding_duration_seconds_bucket",
        "scheduler_e2e_scheduling_duration_seconds_bucket",
        "scheduler_scheduling_algorithm_duration_seconds_bucket",
    ];

    let mut output = mimirtool::analyze::MetricsInRuler::default();
    let nss = mimirtool::rules::parser::parse_files("mimir", &[testdata("prometheus_rules.yaml")])
        .unwrap();
    let parser = mimirtool::util::create_promql_parser(false);
    for ns in nss.values() {
        for group in &ns.groups {
            mimirtool::analyze::parse_metrics_in_rule_group(
                &mut output,
                group,
                &ns.namespace,
                &parser,
            )
            .unwrap();
        }
    }

    assert_eq!(
        metrics_in_rule_group,
        output.rule_groups[0].metrics.clone().unwrap()
    );
    let metrics_used: Vec<String> = output.overall_metrics.into_iter().collect();
    assert_eq!(all_metrics_in_rule_test, metrics_used);
}

// Upstream: pkg/mimirtool/commands/analyse_test.go::TestAnalyzeCommand_EnableExperimentalFunctions
#[allow(non_snake_case)]
#[test]
fn TestAnalyzeCommand_EnableExperimentalFunctions() {
    let dir = tempfile::TempDir::new().unwrap();
    let rule_file = dir.path().join("test_rules.yaml");
    let rule_content = "groups:\n  - name: test_group\n    interval: 1m\n    rules:\n      - record: test_metric\n        expr: mad_over_time(some_metric[5m])\n";
    std::fs::write(&rule_file, rule_content).unwrap();
    let rule_file = rule_file.to_string_lossy().into_owned();

    let disabled = mimirtool::commands::analyse_rulefiles::analyze_rule_files(
        std::slice::from_ref(&rule_file),
        false,
    );
    assert!(disabled.is_err());

    let output =
        mimirtool::commands::analyse_rulefiles::analyze_rule_files(&[rule_file], true).unwrap();
    assert!(output.overall_metrics.contains("some_metric"));
}

// Upstream: pkg/mimirtool/commands/env_var_test.go::TestNewEnvVarsWithPrefix
#[allow(non_snake_case)]
#[test]
fn TestNewEnvVarsWithPrefix() {
    let test_cases = [
        ("PREFIX", "^PREFIX_[A-Z].+"),
        ("PREFIX_", "^PREFIX_[A-Z].+"),
        ("", "^[A-Z].+"),
    ];

    for (prefix, pattern) in test_cases {
        let vars = mimirtool::commands::env_var::new_env_vars_with_prefix(prefix);
        let re = regex::Regex::new(pattern).unwrap();
        let values = [
            &vars.address,
            &vars.api_key,
            &vars.api_user,
            &vars.tls_ca_path,
            &vars.tls_cert_path,
            &vars.tls_key_path,
            &vars.tls_insecure_skip_verify,
            &vars.tenant_id,
            &vars.use_legacy_routes,
            &vars.mimir_http_prefix,
            &vars.auth_token,
            &vars.extra_headers,
            &vars.sigv4_region,
            &vars.sigv4_access_key,
            &vars.sigv4_secret_key,
            &vars.sigv4_profile,
            &vars.sigv4_assume_role_arn,
            &vars.sigv4_external_id,
            &vars.sigv4_use_fips_sts_endpoint,
            &vars.sigv4_service_name,
        ];
        for value in values {
            assert!(re.is_match(value), "{value:?} does not match {pattern:?}");
        }
    }
}

// Upstream: pkg/mimirtool/commands/rules_test.go::TestCheckDuplicates
#[allow(non_snake_case)]
#[test]
fn TestCheckDuplicates() {
    use mimirtool::commands::rules::{check_duplicates, CompareRuleType};
    use mimirtool::rules::rwrulefmt::{Rule, RuleGroup};

    let make_group = |rules: Vec<Rule>| RuleGroup {
        name: "rulegroup".to_string(),
        rules,
        ..Default::default()
    };
    let rule = |record: &str, expr: &str| Rule {
        record: record.to_string(),
        expr: expr.to_string(),
        ..Default::default()
    };

    let cases = [
        (
            "no duplicates",
            make_group(vec![rule("up", "up==1"), rule("down", "up==0")]),
            vec![],
        ),
        (
            "with duplicates",
            make_group(vec![rule("up", "up==1"), rule("up", "up==0")]),
            vec![CompareRuleType {
                metric: "up".to_string(),
                label: None,
            }],
        ),
    ];

    for (name, group, want) in cases {
        assert_eq!(want, check_duplicates(&[group]), "{name}");
    }
}

// Upstream: pkg/mimirtool/commands/rules_test.go::TestRuleSaveToFile_NamespaceRuleGroup
#[allow(non_snake_case)]
#[test]
fn TestRuleSaveToFile_NamespaceRuleGroup() {
    use mimirtool::rules::rwrulefmt::{Rule, RuleGroup};

    let save = |namespace: &str, groups: &[RuleGroup]| {
        let dir = tempfile::TempDir::new().unwrap();
        let result = mimirtool::client::rules::save_namespace_rule_group(
            namespace,
            groups,
            &dir.path().to_string_lossy(),
        );
        (dir, result)
    };
    let group = |rule: Rule| RuleGroup {
        name: "group-1".to_string(),
        rules: vec![rule],
        ..Default::default()
    };

    let (_dir, result) = save(
        "ns1",
        &[group(Rule {
            record: "up".to_string(),
            expr: "up==1".to_string(),
            ..Default::default()
        })],
    );
    assert!(result.is_ok());

    let (dir, result) = save(
        "a/b/c",
        &[group(Rule {
            record: "up".to_string(),
            expr: "up==1".to_string(),
            ..Default::default()
        })],
    );
    assert!(result.is_ok());
    assert!(!dir.path().join("a/b/c.yaml").exists());
    assert!(dir.path().join("a_b_c.yaml").exists());

    let expected = "namespace: ns1\ngroups:\n    - name: group-1\n      rules:\n        - alert: up\n          expr: up==1\n";
    let (dir, result) = save(
        "ns1",
        &[group(Rule {
            alert: "up".to_string(),
            expr: "up==1".to_string(),
            ..Default::default()
        })],
    );
    assert!(result.is_ok());
    let content = std::fs::read_to_string(dir.path().join("ns1.yaml")).unwrap();
    assert_eq!(expected, content);
}
