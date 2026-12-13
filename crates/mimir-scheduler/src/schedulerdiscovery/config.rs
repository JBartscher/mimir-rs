//! Query-scheduler service-discovery configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/schedulerdiscovery/config.go

use serde::{Deserialize, Serialize};

pub const MODE_FLAG_NAME: &str = "query-scheduler.service-discovery-mode";

pub const MODE_DNS: &str = "dns";
pub const MODE_RING: &str = "ring";

/// Upstream Go names for the flag and modes, kept for compatibility.
#[allow(non_upper_case_globals)]
pub const ModeFlagName: &str = MODE_FLAG_NAME;
#[allow(non_upper_case_globals)]
pub const ModeDNS: &str = MODE_DNS;
#[allow(non_upper_case_globals)]
pub const ModeRing: &str = MODE_RING;

/// Supported discovery modes in upstream order.
pub const MODES: &[&str] = &[ModeDNS, ModeRing];

pub const SHARED_OPTION_WITH_RING_CLIENT: &str =
    " When query-scheduler ring-based service discovery is enabled, this option needs be set on query-schedulers, query-frontends and queriers.";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub service_discovery_mode: String,
    pub ring: super::ring::RingConfig,
    pub max_used_instances: i64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            service_discovery_mode: MODE_DNS.to_string(),
            ring: super::ring::RingConfig::default(),
            max_used_instances: 0,
        }
    }
}

impl Config {
    pub fn mode(&self) -> &str {
        &self.service_discovery_mode
    }

    /// Matches Go Config.Validate.
    pub fn validate(&self) -> Result<(), String> {
        if !MODES.contains(&self.service_discovery_mode.as_str()) {
            return Err(format!(
                "unsupported query-scheduler service discovery mode (supported values are: {})",
                MODES.join(", ")
            ));
        }
        if self.max_used_instances > 0 && self.service_discovery_mode != MODE_RING {
            return Err(format!(
                "the query-scheduler max used instances can be set only when -{MODE_FLAG_NAME} is set to '{MODE_RING}'"
            ));
        }
        if self.max_used_instances < 0 {
            return Err("the query-scheduler max used instances can't be negative".to_string());
        }
        Ok(())
    }

    pub fn validate_for_test(&self) -> Result<(), String> {
        self.validate()
    }
}

/// Alias for the Go name used by the downstream config schema.
pub type Mode = String;
