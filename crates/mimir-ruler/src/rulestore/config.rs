//! Ruler storage configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rulestore/config.go.

use mimir_config::{BucketConfig, MemcachedClientConfig};

use crate::rulestore::store::Result;
use serde::{Deserialize, Serialize};

pub const BACKEND_LOCAL: &str = "local";
pub const SUPPORTED_CACHE_BACKENDS: &[&str] = &["memcached"];

/// Cache backend configuration (dskit/cache.BackendConfig).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CacheConfig {
    pub backend: String,
    pub memcached: MemcachedClientConfig,
}

impl CacheConfig {
    pub fn validate(&self) -> std::result::Result<(), String> {
        if !self.backend.is_empty() && !SUPPORTED_CACHE_BACKENDS.contains(&self.backend.as_str()) {
            return Err(format!("unsupported cache backend: {}", self.backend));
        }
        if self.backend == "memcached" {
            self.memcached.validate().map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LocalStoreConfig {
    #[serde(default)]
    pub directory: String,
}

impl LocalStoreConfig {
    pub fn new(directory: impl Into<String>) -> Self {
        Self {
            directory: directory.into(),
        }
    }
}

/// Callback used to wrap a configured bucket. Upstream uses a function value;
/// the Rust equivalent is kept only so non-YAML fields can be ignored by
/// IsDefaults exactly like the Go implementation.
pub type Middleware = fn();

/// Config configures a rule store.
///
/// Ported from rulestore.Config. The bucket configuration is flattened to
/// match the inline yaml embedding.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    #[serde(flatten)]
    pub bucket: BucketConfig,
    pub local: LocalStoreConfig,
    pub cache: CacheConfig,
    #[serde(skip)]
    pub extra_backends: Vec<String>,
    #[serde(skip)]
    pub middlewares: Vec<Option<Middleware>>,
}

impl Default for Config {
    fn default() -> Self {
        Self::defaults()
    }
}

impl Config {
    /// Values installed by flag registration in Go's flagext.DefaultValues.
    ///
    /// ruler-storage uses the filesystem backend with default directory
    /// "ruler" (RegisterFlagsWithPrefixAndDefaultDirectory).
    pub fn defaults() -> Self {
        let mut bucket = BucketConfig::default();
        bucket.backend_cfg.backend = "filesystem".to_string();
        bucket.backend_cfg.filesystem.dir = "ruler".to_string();
        Self {
            bucket,
            local: LocalStoreConfig::default(),
            cache: CacheConfig::default(),
            extra_backends: vec![BACKEND_LOCAL.to_string()],
            middlewares: Vec::new(),
        }
    }

    /// A zero-valued Config (Go: Config{}). IsDefaults reports false for it.
    pub fn zero() -> Self {
        let mut bucket = BucketConfig::default();
        bucket.backend_cfg.backend = String::new();
        bucket.backend_cfg.filesystem.dir = String::new();
        bucket.storage_prefix = String::new();
        Self {
            bucket,
            local: LocalStoreConfig::default(),
            cache: CacheConfig::default(),
            extra_backends: Vec::new(),
            middlewares: Vec::new(),
        }
    }

    /// Ported from flagext.DefaultValues: reset to registered flag defaults.
    pub fn default_values(&mut self) {
        *self = Self::defaults();
    }

    pub fn validate(&self) -> Result<()> {
        self.bucket
            .validate()
            .map_err(|e| crate::rulestore::RuleStoreError::Other(e.to_string()))?;
        Ok(())
    }

    /// Ported from Config.IsDefaults.
    ///
    /// Fields tagged yaml:"-" upstream (middlewares, extra backends,
    /// registered flags) are ignored.
    pub fn is_defaults(&self) -> bool {
        let defaults = Self::defaults();
        self.bucket == defaults.bucket
            && self.local == defaults.local
            && self.cache == defaults.cache
    }

    /// Ported from Config.RegisterFlags: local and bucket defaults.
    pub fn register_flags(&mut self) {
        self.extra_backends = vec![BACKEND_LOCAL.to_string()];
        self.bucket.backend_cfg.backend = "filesystem".to_string();
        self.bucket.backend_cfg.filesystem.dir = "ruler".to_string();
        self.local.directory = String::new();
        self.cache.backend = String::new();
        self.cache.memcached = MemcachedClientConfig::default();
    }
}
