//! Ported from github.com/grafana/mimir/pkg/ruler/notifier/notifier_config.go.

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AlertmanagerClientConfig {
    pub alertmanager_url: String,
    pub notifier: Config,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Config {
    pub tls_enabled: bool,
    pub tls: TlsClientConfig,
    pub basic_auth: BasicAuth,
    pub oauth2: OAuth2Config,
    pub proxy_url: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TlsClientConfig {
    pub cert_path: String,
    pub key_path: String,
    pub ca_path: String,
    pub server_name: String,
    pub insecure_skip_verify: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BasicAuth {
    pub username: String,
    pub password: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OAuth2Config {
    pub client_id: String,
    pub client_secret: String,
    pub token_url: String,
    pub scopes: Vec<String>,
    pub endpoint_params: LimitsMap<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LimitsMap<T>(pub std::collections::BTreeMap<String, T>);

pub trait SecretReader: Send + Sync {
    fn read_secret(&self, path: &str) -> Result<Vec<u8>, String>;
}

pub const DEFAULT_ALERTMANAGER_CLIENT_CONFIG: AlertmanagerClientConfig = AlertmanagerClientConfig {
    alertmanager_url: String::new(),
    notifier: DEFAULT_NOTIFIER_CONFIG,
};
pub const DEFAULT_NOTIFIER_CONFIG: Config = Config {
    tls_enabled: true,
    tls: TlsClientConfig {
        cert_path: String::new(),
        key_path: String::new(),
        ca_path: String::new(),
        server_name: String::new(),
        insecure_skip_verify: false,
    },
    basic_auth: BasicAuth {
        username: String::new(),
        password: String::new(),
    },
    oauth2: OAuth2Config {
        client_id: String::new(),
        client_secret: String::new(),
        token_url: String::new(),
        scopes: Vec::new(),
        endpoint_params: LimitsMap(std::collections::BTreeMap::new()),
    },
    proxy_url: String::new(),
};
