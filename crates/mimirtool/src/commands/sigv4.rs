//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/sigv4.go.

use crate::client::sigv4::SigV4Config;
use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

pub fn register_sigv4_flags(_env: &EnvVarNames, _config: &mut SigV4Config) {}

pub fn sigv4_config(ctx: &Context) -> SigV4Config {
    SigV4Config {
        region: ctx.flag("sigv4-region").to_string(),
        access_key: ctx.flag("sigv4-access-key").to_string(),
        secret_key: ctx.flag("sigv4-secret-key").to_string(),
        profile: ctx.flag("sigv4-profile").to_string(),
        assume_role_arn: ctx.flag("sigv4-assume-role-arn").to_string(),
        external_id: ctx.flag("sigv4-external-id").to_string(),
        use_fips_sts_endpoint: ctx.bool("sigv4-use-fips-sts-endpoint"),
        service_name: ctx.flag("sigv4-service-name").to_string(),
    }
}
