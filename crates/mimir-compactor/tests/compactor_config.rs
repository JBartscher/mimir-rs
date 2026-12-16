#![allow(clippy::unwrap_used)]
#![allow(non_snake_case)]

//! Upstream compactor config tests.

use mimir_compactor::config::{Config, DurationList, COMPACTION_ORDER_OLDEST_FIRST};
use mimir_compactor::job_sorting::{get_jobs_order_function, COMPACTION_ORDER_NEWEST_FIRST};
use mimir_config::{ConfigError, FlagSet, GoDuration};

fn register_compactor_flags(flags: &mut FlagSet<Config>, defaults: &Config) {
    flags.go_duration_var(
        "compactor.compaction-interval",
        defaults.compaction_interval,
        "The frequency at which the compaction runs",
        |c| &c.compaction_interval,
        |c| &mut c.compaction_interval,
    );
    flags.i64_var(
        "compactor.block-sync-concurrency",
        defaults.block_sync_concurrency,
        "Number of goroutines to use when downloading blocks for compaction and uploading resulting blocks.",
        |c| &c.block_sync_concurrency,
        |c| &mut c.block_sync_concurrency,
    );
    flags.i64_var(
        "compactor.compaction-retries",
        defaults.compaction_retries,
        "How many times to retry a failed compaction within a single compaction run.",
        |c| &c.compaction_retries,
        |c| &mut c.compaction_retries,
    );
    flags.string_var(
        "compactor.data-dir",
        &defaults.data_dir,
        "Directory to temporarily store blocks during compaction.",
        |c| &c.data_dir,
        |c| &mut c.data_dir,
    );
    flags.register_raw(
        "compactor.block-ranges",
        false,
        "value",
        defaults.block_ranges.to_string(),
        "List of compaction time ranges.",
        |c, value| {
            c.block_ranges = DurationList::parse_csv(value).map_err(ConfigError::Flag)?;
            Ok(())
        },
        |c| c.block_ranges.to_string(),
    );
}

fn cfg() -> Config {
    Config::default()
}

// Upstream: pkg/compactor/compactor_test.go::TestConfig_ShouldSupportCliFlags
#[test]
fn TestConfig_ShouldSupportCliFlags() {
    let mut cfg = cfg();
    let mut flags = FlagSet::new();
    register_compactor_flags(&mut flags, &cfg);
    let args: Vec<String> = [
        "-compactor.block-ranges=2h,48h",
        "-compactor.block-sync-concurrency=123",
        "-compactor.data-dir=/tmp",
        "-compactor.compaction-interval=15m",
        "-compactor.compaction-retries=123",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    flags.parse(&mut cfg, &args).unwrap();

    assert_eq!(
        vec![GoDuration::from_hours(2), GoDuration::from_hours(48)],
        cfg.block_ranges.0
    );
    assert_eq!(123, cfg.block_sync_concurrency);
    assert_eq!("/tmp", cfg.data_dir);
    assert_eq!(GoDuration::from_mins(15), cfg.compaction_interval);
    assert_eq!(123, cfg.compaction_retries);
    assert!(get_jobs_order_function(COMPACTION_ORDER_OLDEST_FIRST).is_some());
    assert!(get_jobs_order_function(COMPACTION_ORDER_NEWEST_FIRST).is_some());
}

// Upstream: pkg/compactor/compactor_test.go::TestConfig_ShouldSupportYamlConfig
#[test]
fn TestConfig_ShouldSupportYamlConfig() {
    let yaml = r#"
block_ranges: [2h, 48h]
block_sync_concurrency: 123
data_dir: /tmp
compaction_interval: 15m
compaction_retries: 123
"#;
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(
        vec![GoDuration::from_hours(2), GoDuration::from_hours(48)],
        cfg.block_ranges.0
    );
    assert_eq!(123, cfg.block_sync_concurrency);
    assert_eq!("/tmp", cfg.data_dir);
    assert_eq!(GoDuration::from_mins(15), cfg.compaction_interval);
    assert_eq!(123, cfg.compaction_retries);
}

// Upstream: pkg/compactor/compactor_test.go::TestConfig_Validate
#[test]
fn TestConfig_Validate() {
    type Setup = fn(&mut Config);

    let cases: Vec<(&str, Setup, Option<&str>)> = vec![
        ("default", |_| {}, None),
        (
            "one block range",
            |cfg| cfg.block_ranges = mimir_compactor::config::DurationList(vec![GoDuration::from_hours(1)]),
            None,
        ),
        (
            "non divisible block ranges",
            |cfg| {
                cfg.block_ranges = mimir_compactor::config::DurationList(vec![
                    GoDuration::from_hours(2),
                    GoDuration::from_hours(12),
                    GoDuration::from_hours(24),
                    GoDuration::from_hours(30),
                ])
            },
            Some("compactor block range periods should be divisible by the previous one, but 30h0m0s is not divisible by 24h0m0s"),
        ),
        (
            "unknown compaction order",
            |cfg| cfg.compaction_jobs_order = "everything-is-important".to_string(),
            Some("unsupported compaction order (supported values: smallest-range-oldest-blocks-first, newest-blocks-first)"),
        ),
        (
            "zero opening concurrency",
            |cfg| cfg.max_opening_blocks_concurrency = 0,
            Some("invalid max-opening-blocks-concurrency value, must be positive"),
        ),
        (
            "zero closing concurrency",
            |cfg| cfg.max_closing_blocks_concurrency = 0,
            Some("invalid max-closing-blocks-concurrency value, must be positive"),
        ),
        (
            "zero symbols flushers",
            |cfg| cfg.symbols_flushers_concurrency = 0,
            Some("invalid symbols-flushers-concurrency value, must be positive"),
        ),
        (
            "scheduler disabled",
            |cfg| cfg.scheduler_client.enabled = false,
            None,
        ),
        (
            "scheduler with endpoint",
            |cfg| {
                cfg.scheduler_client.enabled = true;
                cfg.scheduler_client.scheduler_endpoint = "localhost:9095".to_string();
            },
            None,
        ),
        (
            "scheduler without endpoint",
            |cfg| cfg.scheduler_client.enabled = true,
            Some("invalid compactor.scheduler-client.scheduler-endpoint, required when compactor.scheduler-client.enabled is true"),
        ),
        (
            "ring cleanup disabled with scheduler",
            |cfg| {
                cfg.scheduler_client.enabled = true;
                cfg.scheduler_client.scheduler_endpoint = "localhost:9095".to_string();
                cfg.scheduler_client.enable_ring_based_cleanup = false;
            },
            None,
        ),
        (
            "ring cleanup disabled without scheduler",
            |cfg| {
                cfg.scheduler_client.enabled = false;
                cfg.scheduler_client.enable_ring_based_cleanup = false;
            },
            Some("invalid compactor.scheduler-client.enable-ring-based-cleanup, can only be disabled when compactor.scheduler-client.enabled is true"),
        ),
        (
            "zero scheduler update interval",
            |cfg| {
                cfg.scheduler_client.enabled = true;
                cfg.scheduler_client.scheduler_endpoint = "localhost:9095".to_string();
                cfg.scheduler_client.update_interval = GoDuration::ZERO;
            },
            Some("invalid compactor.scheduler-client.update-interval, interval must be positive"),
        ),
        (
            "in-range compartment",
            |cfg| {
                cfg.read_compartment_id = 1;
                cfg.compartments_enabled = true;
                cfg.compartments_read_num = 2;
            },
            None,
        ),
        (
            "out-of-range compartment",
            |cfg| {
                cfg.read_compartment_id = 2;
                cfg.compartments_enabled = true;
                cfg.compartments_read_num = 2;
            },
            Some("compactor read compartment ID 2 is out of range [0, 2)"),
        ),
        (
            "non-zero compartment while disabled",
            |cfg| cfg.read_compartment_id = 1,
            Some("compactor read compartment ID must be 0 when compartments are disabled"),
        ),
    ];

    for (name, setup, expected) in cases {
        let mut cfg = cfg();
        setup(&mut cfg);
        let actual = cfg.validate();
        match expected {
            Some(expected) => assert_eq!(Some(expected.to_string()), actual.err(), "{name}"),
            None => assert_eq!(None, actual.err(), "{name}"),
        }
    }
}
