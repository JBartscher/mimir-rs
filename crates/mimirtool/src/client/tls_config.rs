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
        {
            return Ok(None);
        }
        let cfg = mimir_common::tls::ClientConfig {
            cert_path: self.cert_path.clone(),
            key_path: self.key_path.clone(),
            ca_path: self.ca_path.clone(),
            insecure_skip_verify: self.insecure_skip_verify,
            ..Default::default()
        };
        cfg.get_tls_config().map(Some)
    }
}
