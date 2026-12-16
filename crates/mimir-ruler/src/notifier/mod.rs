//! Ported from github.com/grafana/mimir/pkg/ruler/notifier.

pub mod alertmanager;
pub mod notifier_config;

pub use alertmanager::{
    encode_postable_alerts, format_strfmt_datetime, parse_alertmanager_urls, AlertNotifier,
    AlertmanagerNotifier, AlertmanagerTarget, ClientConfigProvider, NotifierAlert, NotifierMetrics,
    NotifierOptions, SharedNotifier,
};

pub use notifier_config::{
    AlertmanagerClientConfig, BasicAuth, Config, LimitsMap, OAuth2Config, SecretReader,
    TlsClientConfig, DEFAULT_ALERTMANAGER_CLIENT_CONFIG, DEFAULT_NOTIFIER_CONFIG,
};
