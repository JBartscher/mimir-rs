#![allow(clippy::unwrap_used)]
use std::path::PathBuf;

use mimirtool::commands::{migrate, runtimeconfig, template_render, validate};
use mimirtool::rules::rwrulefmt::Rule;

fn testdata(path: &str) -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("testdata/commands")
        .join(path)
        .to_string_lossy()
        .into_owned()
}

// Upstream: pkg/mimirtool/commands/runtimeconfig_test.go::TestRuntimeConfigValidate
#[allow(non_snake_case)]
#[test]
fn TestRuntimeConfigValidate() {
    let missing = runtimeconfig::RuntimeConfigCommand::default();
    assert_eq!(
        missing.validate().unwrap_err().to_string(),
        "--config-file cannot be empty"
    );

    let valid = runtimeconfig::RuntimeConfigCommand {
        config_file: testdata("runtimeconfig/valid.yaml"),
    };
    assert!(valid.validate().is_ok());

    let invalid = runtimeconfig::RuntimeConfigCommand {
        config_file: testdata("runtimeconfig/invalid.yaml"),
    };
    let err = invalid.validate().unwrap_err().to_string();
    assert!(err.contains("failed to load runtime config"), "{err}");
    assert!(
        err.contains("field unknown_field not found in type"),
        "{err}"
    );
}

// Upstream: pkg/mimirtool/commands/template_render_test.go::TestTemplateRender
#[allow(non_snake_case)]
#[test]
fn TestTemplateRender() {
    let json1 = std::fs::read(testdata("template/alert_data1.json")).unwrap();
    let json2 = std::fs::read(testdata("template/alert_data2.json")).unwrap();
    let tmpl1 = testdata("template/alertmanager_template1.tmpl");
    let tmpl2 = testdata("template/alertmanager_template2.tmpl");
    let cases = [
        (
            "basic message",
            template_render::TemplateRenderCmd {
                template_files_globs: vec![tmpl1.clone()],
                template_type: "text".into(),
                template_text: r#"{{ template "my_message" . }}"#.into(),
                template_data: Some(json1.clone()),
                tenant_id: String::new(),
            },
            "[AlertNameExample | testing_purpose | lab]",
        ),
        (
            "basic description",
            template_render::TemplateRenderCmd {
                template_files_globs: vec![tmpl1],
                template_type: "text".into(),
                template_text: r#"{{ template "my_description" . }}"#.into(),
                template_data: Some(json1),
                tenant_id: String::new(),
            },
            "
Alertname: AlertNameExample
Severity: warning

Details:
• Customer: testing_purpose
• Environment: lab
• Description: blablablabla


",
        ),
        (
            "custom description",
            template_render::TemplateRenderCmd {
                template_files_globs: vec![tmpl2],
                template_type: "text".into(),
                template_text: r#"{{ template "my_description" . }}"#.into(),
                template_data: Some(json2),
                tenant_id: String::new(),
            },
            "
Alertname: AlertNameExample2
Severity: warning

Details:
• Customer: testing_purpose
• Environment: lab
• Description: blablablabla

<a href=\"https://example.com/explore?left=%7B%22range%22%3A%7B%22from%22%3A%22now-12h%22%2C%22to%22%3A%22now%22%7D%2C%22queries%22%3A%5B%7B%22datasource%22%3A%7B%22type%22%3A%22prometheus%22%2C%22uid%22%3A%22xyz%22%7D%2C%22expr%22%3A%22up%22%2C%22instant%22%3Afalse%2C%22range%22%3Atrue%2C%22refId%22%3A%22A%22%7D%5D%7D\">Grafana Explorer URL</a>
",
        ),
    ];
    for (name, cmd, expected) in cases {
        let actual = template_render::TemplateRender(&cmd).unwrap();
        assert_eq!(actual, expected, "{name}");
    }
}

// Upstream: pkg/mimirtool/commands/validate_test.go::TestAlertsCheckNativeVersionExists
#[allow(non_snake_case)]
#[test]
fn TestAlertsCheckNativeVersionExists() {
    type Case = (&'static str, &'static [(&'static str, &'static str)], usize);
    let cases: &[Case] = &[
        (
            "rules without any histograms",
            &[
                ("HighErrorRate", r#"rate(http_requests_total{status="500"}[5m]) > 0.1"#),
                ("HighMemoryUsage", "node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes < 0.1"),
            ],
            0,
        ),
        (
            "with missing native version, different alert name follows",
            &[
                ("HighLatency", "histogram_quantile(0.99, rate(http_request_duration_seconds_bucket[5m])) > 1"),
                ("DifferentAlert", "up == 0"),
            ],
            1,
        ),
        (
            "missing native version, same name but no native metric in expression",
            &[
                ("HighLatency", "histogram_quantile(0.99, rate(http_request_duration_seconds_bucket[5m])) > 1"),
                ("HighLatency", "some_other_metric > 1"),
            ],
            1,
        ),
        (
            "rules with valid native version",
            &[
                ("HighLatency", "histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket[5m]))) > 1"),
                ("HighLatency", "histogram_quantile(0.99, sum(rate(http_request_duration_seconds[5m]))) > 1"),
            ],
            0,
        ),
        (
            "rules with valid native version but different label matchers",
            &[
                ("HighLatency", r#"histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{job="a"}[5m]))) > 1"#),
                ("HighLatency", r#"histogram_quantile(0.99, sum(rate(http_request_duration_seconds{job="b"}[5m]))) > 1"#),
            ],
            1,
        ),
        (
            "multiple histogram metrics, all have native version",
            &[
                ("HighLatency", "histogram_quantile(0.99, rate(http_request_duration_seconds_bucket[5m])) / rate(http_request_duration_seconds_count[5m]) > 1"),
                ("HighLatency", "histogram_avg(rate(http_request_duration_seconds[5m])) > 1"),
            ],
            0,
        ),
        (
            "multiple histogram metrics, some missing native version",
            &[
                ("HighLatency", "histogram_quantile(0.99, rate(http_request_duration_seconds_bucket[5m])) / rate(other_metric_count[5m]) > 1"),
                ("HighLatency", "histogram_avg(rate(http_request_duration_seconds[5m])) > 1"),
            ],
            1,
        ),
        (
            "last rule is missing native version",
            &[
                ("HighErrorRate", r#"rate(http_requests_total{status="500"}[5m]) > 0.1"#),
                ("HighLatency", "histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket[5m]))) > 1"),
            ],
            1,
        ),
    ];
    for (name, rules, want_failures) in cases {
        let rules = rules
            .iter()
            .map(|(alert, expr)| Rule {
                alert: (*alert).into(),
                expr: (*expr).into(),
                ..Default::default()
            })
            .collect::<Vec<_>>();
        let results = validate::alertsCheckNativeVersionExists(&rules);
        let got_failures = results.iter().filter(|result| result.failure).count();
        assert_eq!(got_failures, *want_failures, "{name}: {results:?}");
    }
}

// Upstream: pkg/mimirtool/commands/migrate_test.go::TestMigrateCfg
#[allow(non_snake_case)]
#[test]
fn TestMigrateCfg() {
    let cases: &[(&str, &str, &str)] = &[
        (
            "simple case",
            r###"receivers:
  - name: default
route:
  receiver: default
  routes:
    - matchers:
      - foo=
      - bar=baz
    - routes:
      - matchers:
        - baz=qux
        - qux="corge""###,
            r###"route:
  receiver: default
  continue: false
  routes:
    - matchers:
        - bar="baz"
        - foo=""
      continue: false
    - continue: false
      routes:
        - matchers:
            - baz="qux"
            - qux="corge"
          continue: false
receivers:
  - name: default
templates: []
"###,
        ),
        (
            "advanced case with secrets",
            r###"global:
  smtp_from: test@example.com
  smtp_smarthost: smtp.example.org:587
  smtp_auth_username: admin
  smtp_auth_password: password
  slack_api_url: https://example.com/1/
  victorops_api_key: foo
  pagerduty_url: https://example.com/2/
  opsgenie_api_key: bar
  opsgenie_api_url: https://example.com/3/
  wechat_api_url: https://example.com/4/
  wechat_api_secret: baz
  wechat_api_corp_id: qux
  telegram_api_url: https://example.com/5/
  webex_api_url: https://example.com/6/
  http_config:
    basic_auth:
      username: admin
      password: password
route:
  receiver: default
  group_by:
    - foo
  group_wait: 1m
  group_interval: 5m
  repeat_interval: 4h
  routes:
    - matchers:
      - foo=
      - bar=!baz
      active_time_intervals:
       - weekdays
      routes:
      - matchers:
        - baz=[\w+]
        - qux="[corge]"
        continue: true
        mute_time_intervals:
         - weekends
inhibit_rules:
  - target_matchers:
    - foo=
    source_matchers:
    - bar=!baz
  - target_matchers:
    - baz=[\w+]
    source_matchers:
    - qux="[corge]"
receivers:
  - name: default
    email_configs:
      - to: test@example.com
  - name: webhook
    webhook_configs:
      - url: https://example.com/
        http_config:
          authorization:
            type: Bearer
            credentials: token
templates:
  - tmpl1.tmpl
  - tmpl2.tmpl
time_intervals:
  - name: weekdays
    time_intervals:
      - times:
          - start_time: 09:00
            end_time: 17:00
        weekdays:
        - monday:friday
  - name: weekends
    time_intervals:
      - weekdays:
        - saturday
        - sunday"###,
            r###"global:
  smtp_from: test@example.com
  smtp_smarthost: smtp.example.org:587
  smtp_auth_username: admin
  smtp_auth_password: password
  slack_api_url: https://example.com/1/
  victorops_api_key: foo
  pagerduty_url: https://example.com/2/
  opsgenie_api_key: bar
  opsgenie_api_url: https://example.com/3/
  wechat_api_url: https://example.com/4/
  wechat_api_secret: baz
  wechat_api_corp_id: qux
  telegram_api_url: https://example.com/5/
  webex_api_url: https://example.com/6/
  http_config:
    basic_auth:
      username: admin
      password: password
route:
  receiver: default
  group_by:
    - foo
  continue: false
  routes:
    - matchers:
        - bar="!baz"
        - foo=""
      active_time_intervals:
        - weekdays
      continue: false
      routes:
        - matchers:
            - baz="[\\w+]"
            - qux="[corge]"
          mute_time_intervals:
            - weekends
          continue: true
  group_wait: 1m
  group_interval: 5m
  repeat_interval: 4h
inhibit_rules:
  - source_matchers:
      - bar="!baz"
    target_matchers:
      - foo=""
  - source_matchers:
      - qux="[corge]"
    target_matchers:
      - baz="[\\w+]"
receivers:
  - name: default
    email_configs:
      - to: test@example.com
  - name: webhook
    webhook_configs:
      - url: https://example.com/
        http_config:
          authorization:
            type: Bearer
            credentials: token
templates:
  - tmpl1.tmpl
  - tmpl2.tmpl
time_intervals:
  - name: weekdays
    time_intervals:
      - times:
          - start_time: 09:00
            end_time: 17:00
        weekdays:
          - monday:friday
  - name: weekends
    time_intervals:
      - weekdays:
          - saturday
          - sunday
"###,
        ),
    ];
    for (name, input, expected) in cases {
        let actual = migrate::migrate_cfg(input).unwrap();
        assert_eq!(&actual, expected, "{name}");
    }
}
