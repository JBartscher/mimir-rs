//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/env_var.go.

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EnvVarNames {
    pub address: String,
    pub api_key: String,
    pub api_user: String,
    pub tls_ca_path: String,
    pub tls_cert_path: String,
    pub tls_key_path: String,
    pub tls_insecure_skip_verify: String,
    pub tenant_id: String,
    pub use_legacy_routes: String,
    pub mimir_http_prefix: String,
    pub auth_token: String,
    pub extra_headers: String,
    pub sigv4_region: String,
    pub sigv4_access_key: String,
    pub sigv4_secret_key: String,
    pub sigv4_profile: String,
    pub sigv4_assume_role_arn: String,
    pub sigv4_external_id: String,
    pub sigv4_use_fips_sts_endpoint: String,
    pub sigv4_service_name: String,
}

impl EnvVarNames {
    pub fn new(prefix: &str) -> Self {
        new_env_vars_with_prefix(prefix)
    }
}

pub fn new_env_vars_with_prefix(prefix: &str) -> EnvVarNames {
    let prefix = if !prefix.is_empty() && !prefix.ends_with('_') {
        format!("{prefix}_")
    } else {
        prefix.to_string()
    };
    let v = |suffix: &str| format!("{prefix}{suffix}");
    EnvVarNames {
        address: v("ADDRESS"),
        api_key: v("API_KEY"),
        api_user: v("API_USER"),
        tls_ca_path: v("TLS_CA_PATH"),
        tls_cert_path: v("TLS_CERT_PATH"),
        tls_key_path: v("TLS_KEY_PATH"),
        tls_insecure_skip_verify: v("TLS_INSECURE_SKIP_VERIFY"),
        tenant_id: v("TENANT_ID"),
        use_legacy_routes: v("USE_LEGACY_ROUTES"),
        mimir_http_prefix: v("HTTP_PREFIX"),
        auth_token: v("AUTH_TOKEN"),
        extra_headers: v("EXTRA_HEADERS"),
        sigv4_region: v("SIGV4_REGION"),
        sigv4_access_key: v("SIGV4_ACCESS_KEY"),
        sigv4_secret_key: v("SIGV4_SECRET_KEY"),
        sigv4_profile: v("SIGV4_PROFILE"),
        sigv4_assume_role_arn: v("SIGV4_ASSUME_ROLE_ARN"),
        sigv4_external_id: v("SIGV4_EXTERNAL_ID"),
        sigv4_use_fips_sts_endpoint: v("SIGV4_USE_FIPS_STS_ENDPOINT"),
        sigv4_service_name: v("SIGV4_SERVICE_NAME"),
    }
}
