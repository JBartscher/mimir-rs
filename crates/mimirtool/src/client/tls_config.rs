//! Ported from github.com/grafana/dskit/crypto/tls/tls.go (`ClientConfig`).

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TlsConfig {
    #[serde(default)]
    pub ca_path: String,
    #[serde(default)]
    pub cert_path: String,
    #[serde(default)]
    pub key_path: String,
    #[serde(default)]
    pub insecure_skip_verify: bool,
    #[serde(default)]
    pub server_name: String,
    #[serde(default)]
    pub cipher_suites: String,
    #[serde(default)]
    pub min_version: String,
}

impl TlsConfig {
    pub fn get_tls_config(
        &self,
    ) -> Result<Option<mimir_common::tls::ResolvedClientConfig>, mimir_common::tls::TlsConfigError>
    {
        if self.ca_path.is_empty()
            && self.cert_path.is_empty()
            && self.key_path.is_empty()
            && !self.insecure_skip_verify
            && self.server_name.is_empty()
            && self.cipher_suites.is_empty()
            && self.min_version.is_empty()
        {
            return Ok(None);
        }
        let cfg = mimir_common::tls::ClientConfig {
            cert_path: self.cert_path.clone(),
            key_path: self.key_path.clone(),
            ca_path: self.ca_path.clone(),
            insecure_skip_verify: self.insecure_skip_verify,
            server_name: self.server_name.clone(),
            cipher_suites: self.cipher_suites.clone(),
            min_version: self.min_version.clone(),
        };
        cfg.get_tls_config().map(Some)
    }
}
