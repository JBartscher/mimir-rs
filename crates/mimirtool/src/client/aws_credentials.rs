//! AWS credential provider chain behind the SigV4 signer.
//!
//! Ported from github.com/aws/aws-sdk-go-v2/config (resolve_credentials.go,
//! shared_config.go), as used by github.com/prometheus/common/sigv4. Order, like the SDK:
//! static config keys, then an explicit `profile`, then the environment keys, then
//! `AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN` (STS `AssumeRoleWithWebIdentity`), then the
//! `AWS_PROFILE`/`default` shared profile (static keys, `role_arn` + `source_profile` or
//! `credential_source`, `web_identity_token_file`), then ECS container credentials and finally
//! EC2 IMDSv2.
//!
//! The metadata endpoints are taken from the SDK's own environment variables
//! (`AWS_EC2_METADATA_SERVICE_ENDPOINT`, `AWS_CONTAINER_CREDENTIALS_FULL_URI`,
//! `AWS_ENDPOINT_URL_STS`), which is also how the tests point them at mock servers.

use std::collections::HashMap;
use std::time::Duration;

use serde::Deserialize;

use super::sigv4::{sign_at, Credentials, Env, SigV4Config};

const DEFAULT_IMDS_ENDPOINT: &str = "http://169.254.169.254";
const DEFAULT_CONTAINER_ENDPOINT: &str = "http://169.254.170.2";
const IMDS_TOKEN_TTL_SECONDS: &str = "21600";
const IMDS_ATTEMPTS: usize = 3;
const DEFAULT_REGION: &str = "us-east-1";

type Profile = HashMap<String, String>;

struct Chain<'a> {
    config: &'a SigV4Config,
    env: &'a Env,
    profiles: HashMap<String, Profile>,
    credentials_file: String,
    config_file: String,
}

/// Validates `AWS_EC2_METADATA_V1_DISABLED` per AWS SDK Go `env_config.go`
/// (`setBoolPtrFromEnvVal`): only `true` and `false` (case-insensitive) are valid.
pub(crate) fn validate_imds_v1_disabled_env(env: &Env) -> Result<Option<bool>, String> {
    let Some(value) = env("AWS_EC2_METADATA_V1_DISABLED") else {
        return Ok(None);
    };
    if value.eq_ignore_ascii_case("true") {
        Ok(Some(true))
    } else if value.eq_ignore_ascii_case("false") {
        Ok(Some(false))
    } else {
        Err(format!(
            "invalid boolean value {value:?} for AWS_EC2_METADATA_V1_DISABLED: expected true or false"
        ))
    }
}

pub(crate) fn resolve_default_chain(
    config: &SigV4Config,
    env: &Env,
) -> Result<Credentials, String> {
    validate_imds_v1_disabled_env(env)?;
    let chain = Chain::load(config, env);
    if !config.profile.is_empty() {
        return chain.resolve_profile(&config.profile, &mut Vec::new(), false);
    }
    if let Some(credentials) = environment_credentials(env) {
        return Ok(credentials);
    }
    if let Some(token_file) = env("AWS_WEB_IDENTITY_TOKEN_FILE") {
        let role_arn = env("AWS_ROLE_ARN").ok_or_else(|| {
            "AWS_WEB_IDENTITY_TOKEN_FILE is set but AWS_ROLE_ARN is missing".to_string()
        })?;
        return chain.web_identity(
            &token_file,
            &role_arn,
            env("AWS_ROLE_SESSION_NAME").as_deref(),
        );
    }
    match env("AWS_PROFILE").or_else(|| env("AWS_DEFAULT_PROFILE")) {
        Some(profile) => chain.resolve_profile(&profile, &mut Vec::new(), false),
        None if chain.profiles.contains_key("default") => {
            chain.resolve_profile("default", &mut Vec::new(), false)
        }
        None => chain.ambient_credentials(),
    }
}

fn environment_credentials(env: &Env) -> Option<Credentials> {
    let access_key_id = env("AWS_ACCESS_KEY_ID").or_else(|| env("AWS_ACCESS_KEY"))?;
    let secret_access_key = env("AWS_SECRET_ACCESS_KEY").or_else(|| env("AWS_SECRET_KEY"))?;
    Some(Credentials {
        access_key_id,
        secret_access_key,
        session_token: env("AWS_SESSION_TOKEN").unwrap_or_default(),
        expires_at: None,
    })
}

fn parse_ini(content: &str) -> HashMap<String, Profile> {
    let mut sections: HashMap<String, Profile> = HashMap::new();
    let mut current: Option<String> = None;
    for line in content.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(name) = line
            .strip_prefix('[')
            .and_then(|rest| rest.strip_suffix(']'))
        {
            let name = name.trim();
            let name = name.strip_prefix("profile ").map(str::trim).unwrap_or(name);
            sections.entry(name.to_string()).or_default();
            current = Some(name.to_string());
            continue;
        }
        if let (Some(section), Some((key, value))) = (&current, line.split_once('=')) {
            sections
                .entry(section.clone())
                .or_default()
                .insert(key.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    sections
}

impl<'a> Chain<'a> {
    fn load(config: &'a SigV4Config, env: &'a Env) -> Self {
        let home = env("HOME")
            .or_else(|| env("USERPROFILE"))
            .unwrap_or_default();
        let credentials_file = env("AWS_SHARED_CREDENTIALS_FILE")
            .unwrap_or_else(|| format!("{home}/.aws/credentials"));
        let config_file = env("AWS_CONFIG_FILE").unwrap_or_else(|| format!("{home}/.aws/config"));
        let mut profiles: HashMap<String, Profile> = HashMap::new();
        for file in [&config_file, &credentials_file] {
            let Ok(content) = std::fs::read_to_string(file) else {
                continue;
            };
            for (name, values) in parse_ini(&content) {
                profiles.entry(name).or_default().extend(values);
            }
        }
        Self {
            config,
            env,
            profiles,
            credentials_file,
            config_file,
        }
    }

    fn region(&self, profile: Option<&Profile>) -> String {
        if !self.config.region.is_empty() {
            return self.config.region.clone();
        }
        profile
            .and_then(|p| p.get("region").filter(|r| !r.is_empty()).cloned())
            .or_else(|| (self.env)("AWS_REGION"))
            .or_else(|| (self.env)("AWS_DEFAULT_REGION"))
            .unwrap_or_else(|| DEFAULT_REGION.to_string())
    }

    /// `linked` marks a profile reached through `source_profile`: it must carry credentials
    /// of its own and never falls back to the ambient providers.
    fn resolve_profile(
        &self,
        name: &str,
        stack: &mut Vec<String>,
        linked: bool,
    ) -> Result<Credentials, String> {
        if stack.iter().any(|visited| visited == name) {
            return Err(format!(
                "source_profile cycle: {} -> {name}",
                stack.join(" -> ")
            ));
        }
        stack.push(name.to_string());
        let profile = self.profiles.get(name).ok_or_else(|| {
            format!(
                "failed to get shared config profile, {name}: not found in {} or {}",
                self.credentials_file, self.config_file
            )
        })?;
        let get = |key: &str| {
            profile
                .get(key)
                .map(String::as_str)
                .filter(|v| !v.is_empty())
        };
        if get("mfa_serial").is_some() {
            return Err(format!(
                "shared config profile {name} uses mfa_serial, which is not supported"
            ));
        }
        if let Some(token_file) = get("web_identity_token_file") {
            let role_arn = get("role_arn").ok_or_else(|| {
                format!("shared config profile {name} has web_identity_token_file but no role_arn")
            })?;
            return self.web_identity(token_file, role_arn, get("role_session_name"));
        }
        let role_arn = get("role_arn");
        let source_profile = get("source_profile");
        let credential_source = get("credential_source");
        if source_profile.is_some() && credential_source.is_some() {
            return Err(format!(
                "shared config profile {name} sets both source_profile and credential_source"
            ));
        }
        if role_arn.is_none() && (source_profile.is_some() || credential_source.is_some()) {
            return Err(format!(
                "shared config profile {name} sets source_profile or credential_source without role_arn"
            ));
        }
        let base = if let (Some(_), Some(source)) = (role_arn, source_profile) {
            if source == name {
                static_profile_credentials(profile).ok_or_else(|| {
                    format!("source_profile cycle: {} -> {name}", stack.join(" -> "))
                })?
            } else {
                self.resolve_profile(source, stack, true)?
            }
        } else if let Some(credentials) = static_profile_credentials(profile) {
            credentials
        } else if let Some(source) = credential_source {
            self.credential_source(source)?
        } else if get("credential_process").is_some() {
            return Err(format!(
                "shared config profile {name} uses credential_process, which is not supported"
            ));
        } else if get("sso_session").is_some() || get("sso_start_url").is_some() {
            return Err(format!(
                "shared config profile {name} uses SSO, which is not supported"
            ));
        } else if linked {
            return Err(format!(
                "source profile {name} has no credentials and cannot fall back to ambient providers"
            ));
        } else {
            self.ambient_credentials()?
        };
        let Some(role_arn) = role_arn else {
            return Ok(base);
        };
        let params = AssumeRoleParams {
            role_arn,
            session_name: get("role_session_name"),
            external_id: get("external_id").unwrap_or_default(),
            duration_seconds: get("duration_seconds"),
        };
        assume_role(
            &self.region(Some(profile)),
            self.config.use_fips_sts_endpoint,
            self.env,
            &base,
            &params,
        )
        .map_err(|err| format!("failed to assume role {role_arn} of profile {name}: {err}"))
    }

    fn selected_profile(&self) -> Option<&Profile> {
        let name = if !self.config.profile.is_empty() {
            self.config.profile.clone()
        } else {
            (self.env)("AWS_PROFILE")
                .or_else(|| (self.env)("AWS_DEFAULT_PROFILE"))
                .unwrap_or_else(|| "default".to_string())
        };
        self.profiles.get(&name)
    }

    /// `AWS_EC2_METADATA_V1_DISABLED` wins over the selected profile's `ec2_metadata_v1_disabled`.
    /// Matches AWS SDK Go: env var requires `true`/`false` (case-insensitive) else error; profile
    /// key uses `updateBoolPtr` / `section.Bool` where only `true` (case-insensitive) resolves to
    /// `true` and any other string resolves to `false`.
    fn imds_v1_disabled(&self) -> Result<bool, String> {
        if let Some(disabled) = validate_imds_v1_disabled_env(self.env)? {
            return Ok(disabled);
        }
        Ok(self
            .selected_profile()
            .and_then(|p| p.get("ec2_metadata_v1_disabled"))
            .is_some_and(|v| v.eq_ignore_ascii_case("true")))
    }

    fn credential_source(&self, source: &str) -> Result<Credentials, String> {
        match source {
            "Environment" => environment_credentials(self.env).ok_or_else(|| {
                "credential_source Environment needs AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"
                    .to_string()
            }),
            "Ec2InstanceMetadata" => self.instance_metadata_credentials(),
            "EcsContainer" => self.container_credentials(),
            other => Err(format!("unsupported credential_source {other:?}")),
        }
    }

    /// ECS container credentials when configured, else EC2 instance metadata.
    fn ambient_credentials(&self) -> Result<Credentials, String> {
        if (self.env)("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI").is_some()
            || (self.env)("AWS_CONTAINER_CREDENTIALS_FULL_URI").is_some()
        {
            return self.container_credentials();
        }
        self.instance_metadata_credentials().map_err(|err| {
            format!(
                "no AWS credentials found in the SigV4 config, the AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY environment variables, the shared credentials files, container credentials or EC2 instance metadata ({err})"
            )
        })
    }

    fn web_identity(
        &self,
        token_file: &str,
        role_arn: &str,
        session_name: Option<&str>,
    ) -> Result<Credentials, String> {
        let token = std::fs::read_to_string(token_file)
            .map_err(|err| format!("failed to read web identity token file {token_file}: {err}"))?;
        assume_role_with_web_identity(
            &self.region(None),
            self.config.use_fips_sts_endpoint,
            self.env,
            role_arn,
            session_name,
            token.trim(),
        )
        .map_err(|err| format!("failed to assume role {role_arn} with web identity: {err}"))
    }

    fn container_credentials(&self) -> Result<Credentials, String> {
        let url = container_credentials_url(self.env)?;
        let mut request = http_client(Duration::from_secs(5))?.get(url);
        let token = match (self.env)("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") {
            Some(file) => Some(
                std::fs::read_to_string(&file)
                    .map_err(|err| {
                        format!("failed to read container authorization token file {file}: {err}")
                    })?
                    .trim()
                    .to_string(),
            ),
            None => (self.env)("AWS_CONTAINER_AUTHORIZATION_TOKEN"),
        };
        if let Some(token) = token {
            request = request.header("Authorization", token);
        }
        let (status, body) =
            send(request).map_err(|err| format!("ECS container credentials: {err}"))?;
        if status != 200 {
            return Err(format!(
                "ECS container credentials: HTTP status {status}: {}",
                body.trim()
            ));
        }
        parse_json_credentials(&body).map_err(|err| format!("ECS container credentials: {err}"))
    }

    fn instance_metadata_credentials(&self) -> Result<Credentials, String> {
        if (self.env)("AWS_EC2_METADATA_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true")) {
            return Err(
                "EC2 instance metadata is disabled by AWS_EC2_METADATA_DISABLED".to_string(),
            );
        }
        let base = (self.env)("AWS_EC2_METADATA_SERVICE_ENDPOINT")
            .unwrap_or_else(|| DEFAULT_IMDS_ENDPOINT.to_string());
        let base = base.trim_end_matches('/');
        let client = http_client(Duration::from_secs(5))?;
        let token = imds_token(&client, base, self.imds_v1_disabled()?)?;
        let get = |path: &str| -> Result<String, String> {
            let (status, body) = imds_send(|| {
                let mut request = client.get(format!("{base}{path}"));
                if let Some(token) = &token {
                    request = request.header("x-aws-ec2-metadata-token", token);
                }
                request
            })?;
            if status != 200 {
                return Err(format!("EC2 metadata {path}: HTTP status {status}"));
            }
            Ok(body)
        };
        let roles = get("/latest/meta-data/iam/security-credentials/")?;
        let role = roles
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .ok_or_else(|| "EC2 instance has no IAM role attached".to_string())?;
        let body = get(&format!(
            "/latest/meta-data/iam/security-credentials/{role}"
        ))?;
        parse_json_credentials(&body).map_err(|err| format!("EC2 metadata credentials: {err}"))
    }
}

fn static_profile_credentials(profile: &Profile) -> Option<Credentials> {
    let get = |key: &str| profile.get(key).filter(|v| !v.is_empty()).cloned();
    Some(Credentials {
        access_key_id: get("aws_access_key_id")?,
        secret_access_key: get("aws_secret_access_key")?,
        session_token: get("aws_session_token").unwrap_or_default(),
        expires_at: None,
    })
}

/// The ECS/EKS container credentials URL; plain http is limited to the hosts the SDK allows.
fn container_credentials_url(env: &Env) -> Result<reqwest::Url, String> {
    if let Some(relative) = env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") {
        return reqwest::Url::parse(&format!("{DEFAULT_CONTAINER_ENDPOINT}{relative}"))
            .map_err(|err| format!("invalid AWS_CONTAINER_CREDENTIALS_RELATIVE_URI: {err}"));
    }
    let full = env("AWS_CONTAINER_CREDENTIALS_FULL_URI")
        .ok_or_else(|| "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI or AWS_CONTAINER_CREDENTIALS_FULL_URI is not set".to_string())?;
    let url = reqwest::Url::parse(&full)
        .map_err(|err| format!("invalid AWS_CONTAINER_CREDENTIALS_FULL_URI: {err}"))?;
    if url.scheme() == "http" {
        let allowed = match url.host() {
            Some(url::Host::Ipv4(ip)) => {
                ip.is_loopback()
                    || ip.octets() == [169, 254, 170, 2]
                    || ip.octets() == [169, 254, 170, 23]
            }
            Some(url::Host::Ipv6(ip)) => {
                ip.is_loopback() || ip == "fd00:ec2::23".parse::<std::net::Ipv6Addr>().unwrap()
            }
            Some(url::Host::Domain(domain)) => domain == "localhost",
            None => false,
        };
        if !allowed {
            return Err(format!(
                "AWS_CONTAINER_CREDENTIALS_FULL_URI {full} must use https or a loopback/container host"
            ));
        }
    }
    Ok(url)
}

fn http_client(timeout: Duration) -> Result<reqwest::blocking::Client, String> {
    reqwest::blocking::Client::builder()
        .timeout(timeout)
        .connect_timeout(Duration::from_secs(1).min(timeout))
        .no_proxy()
        .build()
        .map_err(|err| err.to_string())
}

fn send(request: reqwest::blocking::RequestBuilder) -> Result<(u16, String), String> {
    let response = request.send().map_err(|err| err.to_string())?;
    let status = response.status().as_u16();
    let body = response.text().map_err(|err| err.to_string())?;
    Ok((status, body))
}

/// Connection errors and 5xx answers are retried like the SDK's IMDS client does.
fn imds_send(
    build: impl Fn() -> reqwest::blocking::RequestBuilder,
) -> Result<(u16, String), String> {
    let mut last = String::new();
    for _ in 0..IMDS_ATTEMPTS {
        match send(build()) {
            Ok((status, _)) if status >= 500 => last = format!("HTTP status {status}"),
            Ok(answer) => return Ok(answer),
            Err(err) => last = err,
        }
    }
    Err(last)
}

/// IMDSv2 session token; `None` falls back to IMDSv1 when the token endpoint is not offered.
fn imds_token(
    client: &reqwest::blocking::Client,
    base: &str,
    v1_disabled: bool,
) -> Result<Option<String>, String> {
    let (status, body) = imds_send(|| {
        client.put(format!("{base}/latest/api/token")).header(
            "x-aws-ec2-metadata-token-ttl-seconds",
            IMDS_TOKEN_TTL_SECONDS,
        )
    })
    .map_err(|err| format!("failed to get an EC2 metadata token: {err}"))?;
    match status {
        200 => Ok(Some(body.trim().to_string())),
        403..=405 if v1_disabled => Err(format!(
            "failed to get an EC2 metadata token: HTTP status {status} and IMDSv1 is disabled"
        )),
        403..=405 => Ok(None),
        other => Err(format!(
            "failed to get an EC2 metadata token: HTTP status {other}"
        )),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct JsonCredentials {
    #[serde(default)]
    code: String,
    #[serde(default)]
    access_key_id: String,
    #[serde(default)]
    secret_access_key: String,
    #[serde(default)]
    token: String,
    expiration: Option<String>,
}

fn parse_json_credentials(body: &str) -> Result<Credentials, String> {
    let parsed: JsonCredentials =
        serde_json::from_str(body).map_err(|err| format!("invalid credentials document: {err}"))?;
    if !parsed.code.is_empty() && parsed.code != "Success" {
        return Err(format!("credentials document has code {}", parsed.code));
    }
    if parsed.access_key_id.is_empty() || parsed.secret_access_key.is_empty() {
        return Err("credentials document has no AccessKeyId/SecretAccessKey".to_string());
    }
    let expires_at = parsed
        .expiration
        .filter(|expiration| !expiration.is_empty())
        .map(|expiration| {
            chrono::DateTime::parse_from_rfc3339(&expiration)
                .map(|t| t.with_timezone(&chrono::Utc))
                .map_err(|err| format!("invalid Expiration: {err}"))
        })
        .transpose()?;
    Ok(Credentials {
        access_key_id: parsed.access_key_id,
        secret_access_key: parsed.secret_access_key,
        session_token: parsed.token,
        expires_at,
    })
}

pub(crate) fn sts_endpoint(region: &str, fips: bool, env: &Env) -> String {
    if let Some(endpoint) = env("AWS_ENDPOINT_URL_STS").or_else(|| env("AWS_ENDPOINT_URL")) {
        return endpoint;
    }
    let suffix = if region.starts_with("cn-") {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    let host = if fips { "sts-fips" } else { "sts" };
    format!("https://{host}.{region}.{suffix}/")
}

pub(crate) struct AssumeRoleParams<'a> {
    pub role_arn: &'a str,
    pub session_name: Option<&'a str>,
    pub external_id: &'a str,
    pub duration_seconds: Option<&'a str>,
}

fn default_session_name() -> String {
    format!(
        "aws-go-sdk-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    )
}

/// STS `AssumeRole`, signed with `base`.
pub(crate) fn assume_role(
    region: &str,
    fips: bool,
    env: &Env,
    base: &Credentials,
    params: &AssumeRoleParams<'_>,
) -> Result<Credentials, String> {
    let session_name = params
        .session_name
        .map(str::to_string)
        .unwrap_or_else(default_session_name);
    let mut form = url::form_urlencoded::Serializer::new(String::new());
    form.append_pair("Action", "AssumeRole")
        .append_pair("Version", "2011-06-15")
        .append_pair("RoleArn", params.role_arn)
        .append_pair("RoleSessionName", &session_name);
    if !params.external_id.is_empty() {
        form.append_pair("ExternalId", params.external_id);
    }
    if let Some(duration) = params.duration_seconds {
        form.append_pair("DurationSeconds", duration);
    }
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|err| err.to_string())?;
    let mut request = client
        .post(sts_endpoint(region, fips, env))
        .header(
            "Content-Type",
            "application/x-www-form-urlencoded; charset=utf-8",
        )
        .body(form.finish())
        .build()
        .map_err(|err| err.to_string())?;
    sign_at(&mut request, base, region, "sts", chrono::Utc::now())?;
    sts_credentials(client.execute(request))
}

/// STS `AssumeRoleWithWebIdentity`; the call is authenticated by the token, not signed.
pub(crate) fn assume_role_with_web_identity(
    region: &str,
    fips: bool,
    env: &Env,
    role_arn: &str,
    session_name: Option<&str>,
    token: &str,
) -> Result<Credentials, String> {
    let session_name = session_name
        .map(str::to_string)
        .unwrap_or_else(default_session_name);
    let mut form = url::form_urlencoded::Serializer::new(String::new());
    form.append_pair("Action", "AssumeRoleWithWebIdentity")
        .append_pair("Version", "2011-06-15")
        .append_pair("RoleArn", role_arn)
        .append_pair("RoleSessionName", &session_name)
        .append_pair("WebIdentityToken", token);
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|err| err.to_string())?;
    sts_credentials(
        client
            .post(sts_endpoint(region, fips, env))
            .header(
                "Content-Type",
                "application/x-www-form-urlencoded; charset=utf-8",
            )
            .body(form.finish())
            .send(),
    )
}

fn sts_credentials(
    response: Result<reqwest::blocking::Response, reqwest::Error>,
) -> Result<Credentials, String> {
    let response = response.map_err(|err| err.to_string())?;
    let status = response.status();
    let body = response.text().map_err(|err| err.to_string())?;
    if !status.is_success() {
        return Err(format!("STS returned HTTP status {status}: {body}"));
    }
    let field = |name: &str| -> Result<String, String> {
        let open = format!("<{name}>");
        let close = format!("</{name}>");
        let start = body
            .find(&open)
            .ok_or_else(|| format!("STS response is missing {name}"))?
            + open.len();
        let end = body[start..]
            .find(&close)
            .ok_or_else(|| format!("STS response is missing {name}"))?;
        Ok(body[start..start + end].trim().to_string())
    };
    let expires_at = chrono::DateTime::parse_from_rfc3339(&field("Expiration")?)
        .map_err(|err| format!("invalid STS Expiration: {err}"))?
        .with_timezone(&chrono::Utc);
    Ok(Credentials {
        access_key_id: field("AccessKeyId")?,
        secret_access_key: field("SecretAccessKey")?,
        session_token: field("SessionToken")?,
        expires_at: Some(expires_at),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Debug, Default)]
    struct Recorded {
        method: String,
        path: String,
        headers: HashMap<String, String>,
        body: String,
    }

    struct MockServer {
        url: String,
        requests: Arc<Mutex<Vec<Recorded>>>,
    }

    impl MockServer {
        fn start(handler: impl Fn(&Recorded) -> (u16, String) + Send + Sync + 'static) -> Self {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let requests: Arc<Mutex<Vec<Recorded>>> = Arc::default();
            let handler = Arc::new(handler);
            let log = Arc::clone(&requests);
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { return };
                    let handler = Arc::clone(&handler);
                    let log = Arc::clone(&log);
                    std::thread::spawn(move || {
                        let request = read_request(&mut stream);
                        let (status, body) = handler(&request);
                        log.lock().unwrap().push(request);
                        let response = format!(
                            "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(response.as_bytes());
                    });
                }
            });
            Self { url, requests }
        }

        fn requests(&self) -> Vec<Recorded> {
            self.requests.lock().unwrap().clone()
        }
    }

    fn read_request(stream: &mut std::net::TcpStream) -> Recorded {
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let read = stream.read(&mut chunk).unwrap();
            buffer.extend_from_slice(&chunk[..read]);
            let Some(end) = buffer.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let head = String::from_utf8_lossy(&buffer[..end]).into_owned();
            let mut lines = head.split("\r\n");
            let mut first = lines.next().unwrap().split_whitespace();
            let method = first.next().unwrap().to_string();
            let path = first.next().unwrap().to_string();
            let headers: HashMap<String, String> = lines
                .filter_map(|line| line.split_once(':'))
                .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
                .collect();
            let length = headers
                .get("content-length")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(0);
            while buffer.len() < end + 4 + length {
                let read = stream.read(&mut chunk).unwrap();
                buffer.extend_from_slice(&chunk[..read]);
            }
            let body = String::from_utf8_lossy(&buffer[end + 4..end + 4 + length]).into_owned();
            return Recorded {
                method,
                path,
                headers,
                body,
            };
        }
    }

    fn env_of(pairs: &[(&str, &str)]) -> Env {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect();
        Arc::new(move |key: &str| map.get(key).cloned().filter(|value| !value.is_empty()))
    }

    fn config(region: &str) -> SigV4Config {
        SigV4Config {
            region: region.to_string(),
            ..Default::default()
        }
    }

    fn expiration() -> String {
        (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339()
    }

    fn sts_body(access_key: &str) -> String {
        format!(
            "<Response><Credentials><AccessKeyId>{access_key}</AccessKeyId><SecretAccessKey>stssecret</SecretAccessKey><SessionToken>ststoken</SessionToken><Expiration>{}</Expiration></Credentials></Response>",
            expiration()
        )
    }

    fn json_credentials(access_key: &str) -> String {
        format!(
            r#"{{"Code":"Success","AccessKeyId":"{access_key}","SecretAccessKey":"jsonsecret","Token":"jsontoken","Expiration":"{}"}}"#,
            expiration()
        )
    }

    fn form(request: &Recorded) -> HashMap<String, String> {
        url::form_urlencoded::parse(request.body.as_bytes())
            .into_owned()
            .collect()
    }

    fn imds_server() -> MockServer {
        MockServer::start(
            |request| match (request.method.as_str(), request.path.as_str()) {
                ("PUT", "/latest/api/token") => (200, "imds-token".to_string()),
                _ if request
                    .headers
                    .get("x-aws-ec2-metadata-token")
                    .map(String::as_str)
                    != Some("imds-token") =>
                {
                    (401, String::new())
                }
                ("GET", "/latest/meta-data/iam/security-credentials/") => {
                    (200, "my-role\n".to_string())
                }
                ("GET", "/latest/meta-data/iam/security-credentials/my-role") => {
                    (200, json_credentials("ASIAIMDS"))
                }
                _ => (404, String::new()),
            },
        )
    }

    struct Home(tempfile::TempDir);

    impl Home {
        fn new() -> Self {
            Self(tempfile::tempdir().unwrap())
        }

        fn path(&self, name: &str) -> String {
            self.0.path().join(name).to_str().unwrap().to_string()
        }

        fn write(&self, name: &str, content: &str) -> String {
            std::fs::write(self.0.path().join(name), content).unwrap();
            self.path(name)
        }
    }

    #[test]
    fn imds_v2_resolves_the_role_credentials_with_a_session_token() {
        let imds = imds_server();
        let home = Home::new();
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds.url),
        ]);
        let credentials = resolve_default_chain(&config("us-east-1"), &env).unwrap();
        assert_eq!("ASIAIMDS", credentials.access_key_id);
        assert_eq!("jsonsecret", credentials.secret_access_key);
        assert_eq!("jsontoken", credentials.session_token);
        assert!(credentials.expires_at.is_some());
        let requests = imds.requests();
        assert_eq!("PUT", requests[0].method);
        assert_eq!(
            Some("21600"),
            requests[0]
                .headers
                .get("x-aws-ec2-metadata-token-ttl-seconds")
                .map(String::as_str)
        );
        assert_eq!(3, requests.len(), "{requests:?}");
    }

    #[test]
    fn imds_falls_back_to_v1_when_the_token_endpoint_is_not_offered() {
        let imds =
            MockServer::start(
                |request| match (request.method.as_str(), request.path.as_str()) {
                    ("PUT", _) => (405, String::new()),
                    _ if request.headers.contains_key("x-aws-ec2-metadata-token") => {
                        (400, String::new())
                    }
                    ("GET", "/latest/meta-data/iam/security-credentials/") => {
                        (200, "role".to_string())
                    }
                    ("GET", "/latest/meta-data/iam/security-credentials/role") => {
                        (200, json_credentials("ASIAV1"))
                    }
                    _ => (404, String::new()),
                },
            );
        let home = Home::new();
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds.url),
        ]);
        let credentials = resolve_default_chain(&config("us-east-1"), &env).unwrap();
        assert_eq!("ASIAV1", credentials.access_key_id);
    }

    #[test]
    fn imds_failures_and_the_disable_switch_are_explicit_errors() {
        let home = Home::new();
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_EC2_METADATA_DISABLED", "true"),
        ]);
        let err = resolve_default_chain(&config("us-east-1"), &env).unwrap_err();
        assert!(err.starts_with("no AWS credentials found"), "{err}");
        assert!(err.contains("AWS_EC2_METADATA_DISABLED"), "{err}");

        let imds = MockServer::start(|request| {
            if request.method == "PUT" {
                (200, "t".to_string())
            } else {
                (404, String::new())
            }
        });
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds.url),
        ]);
        let err = resolve_default_chain(&config("us-east-1"), &env).unwrap_err();
        assert!(err.starts_with("no AWS credentials found"), "{err}");
        assert!(err.contains("HTTP status 404"), "{err}");
    }

    #[test]
    fn ecs_container_credentials_use_the_full_uri_and_authorization_token() {
        let ecs = MockServer::start(|request| {
            if request.path == "/creds"
                && request.headers.get("authorization").map(String::as_str) == Some("secret-token")
            {
                (200, json_credentials("ASIAECS"))
            } else {
                (403, String::new())
            }
        });
        let home = Home::new();
        let full_uri = format!("{}/creds", ecs.url);
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", &full_uri),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN", "secret-token"),
            ("AWS_EC2_METADATA_DISABLED", "true"),
        ]);
        let credentials = resolve_default_chain(&config("us-east-1"), &env).unwrap();
        assert_eq!("ASIAECS", credentials.access_key_id);
        assert_eq!("jsontoken", credentials.session_token);

        let token_file = home.write("token", "secret-token\n");
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", &full_uri),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", &token_file),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN", "ignored"),
        ]);
        assert_eq!(
            "ASIAECS",
            resolve_default_chain(&config("us-east-1"), &env)
                .unwrap()
                .access_key_id
        );

        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", &full_uri),
        ]);
        let err = resolve_default_chain(&config("us-east-1"), &env).unwrap_err();
        assert!(
            err.contains("ECS container credentials: HTTP status 403"),
            "{err}"
        );
    }

    #[test]
    fn ecs_relative_uri_targets_the_container_endpoint_and_http_hosts_are_restricted() {
        let url = container_credentials_url(&env_of(&[(
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
            "/v2/credentials/abc",
        )]))
        .unwrap();
        assert_eq!("http://169.254.170.2/v2/credentials/abc", url.as_str());
        for allowed in [
            "http://127.0.0.1:1/x",
            "http://[::1]/x",
            "http://169.254.170.23/x",
            "https://example.com/x",
        ] {
            container_credentials_url(&env_of(&[("AWS_CONTAINER_CREDENTIALS_FULL_URI", allowed)]))
                .unwrap();
        }
        let err = container_credentials_url(&env_of(&[(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            "http://example.com/x",
        )]))
        .unwrap_err();
        assert!(
            err.contains("must use https or a loopback/container host"),
            "{err}"
        );
    }

    #[test]
    fn web_identity_env_calls_sts_unsigned_with_the_token_file() {
        let sts = MockServer::start(|_| (200, sts_body("ASIAWEB")));
        let home = Home::new();
        let token_file = home.write("web-token", "jwt-token\n");
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", &token_file),
            ("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/web"),
            ("AWS_ROLE_SESSION_NAME", "my-session"),
            ("AWS_ENDPOINT_URL_STS", &sts.url),
        ]);
        let credentials = resolve_default_chain(&config("eu-west-1"), &env).unwrap();
        assert_eq!("ASIAWEB", credentials.access_key_id);
        assert_eq!("ststoken", credentials.session_token);
        assert!(credentials.expires_at.is_some());
        let request = &sts.requests()[0];
        assert!(
            !request.headers.contains_key("authorization"),
            "{request:?}"
        );
        let form = form(request);
        assert_eq!(
            Some("AssumeRoleWithWebIdentity"),
            form.get("Action").map(String::as_str)
        );
        assert_eq!(
            Some("jwt-token"),
            form.get("WebIdentityToken").map(String::as_str)
        );
        assert_eq!(
            Some("my-session"),
            form.get("RoleSessionName").map(String::as_str)
        );
        assert_eq!(
            Some("arn:aws:iam::123456789012:role/web"),
            form.get("RoleArn").map(String::as_str)
        );
    }

    #[test]
    fn web_identity_failures_are_errors() {
        let sts = MockServer::start(|_| (400, "<Error>InvalidIdentityToken</Error>".to_string()));
        let home = Home::new();
        let token_file = home.write("web-token", "jwt");
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", &token_file),
            ("AWS_ROLE_ARN", "arn:aws:iam::1:role/web"),
            ("AWS_ENDPOINT_URL_STS", &sts.url),
        ]);
        let err = resolve_default_chain(&config("us-east-1"), &env).unwrap_err();
        assert!(
            err.contains("with web identity") && err.contains("InvalidIdentityToken"),
            "{err}"
        );
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", &home.path("missing")),
            ("AWS_ROLE_ARN", "arn:aws:iam::1:role/web"),
        ]);
        let err = resolve_default_chain(&config("us-east-1"), &env).unwrap_err();
        assert!(
            err.contains("failed to read web identity token file"),
            "{err}"
        );
    }

    #[test]
    fn profile_role_arn_with_source_profile_assumes_the_role_with_the_source_keys() {
        let sts = MockServer::start(|_| (200, sts_body("ASIAPROFILE")));
        let home = Home::new();
        let credentials_file = home.write(
            "credentials",
            "[base]\naws_access_key_id = BASEKEY\naws_secret_access_key = BASESECRET\n",
        );
        let config_file = home.write(
            "config",
            "[profile admin]\nrole_arn = arn:aws:iam::123456789012:role/admin\nsource_profile = base\nexternal_id = ext\nrole_session_name = sess\nduration_seconds = 900\nregion = ap-south-1\n",
        );
        let env = env_of(&[
            ("AWS_SHARED_CREDENTIALS_FILE", &credentials_file),
            ("AWS_CONFIG_FILE", &config_file),
            ("AWS_PROFILE", "admin"),
            ("AWS_ENDPOINT_URL_STS", &sts.url),
        ]);
        let credentials = resolve_default_chain(&SigV4Config::default(), &env).unwrap();
        assert_eq!("ASIAPROFILE", credentials.access_key_id);
        let request = &sts.requests()[0];
        let authorization = request.headers.get("authorization").unwrap();
        assert!(
            authorization.contains("Credential=BASEKEY/"),
            "{authorization}"
        );
        assert!(
            authorization.contains("/ap-south-1/sts/aws4_request"),
            "{authorization}"
        );
        let form = form(request);
        assert_eq!(Some("AssumeRole"), form.get("Action").map(String::as_str));
        assert_eq!(
            Some("arn:aws:iam::123456789012:role/admin"),
            form.get("RoleArn").map(String::as_str)
        );
        assert_eq!(Some("ext"), form.get("ExternalId").map(String::as_str));
        assert_eq!(
            Some("sess"),
            form.get("RoleSessionName").map(String::as_str)
        );
        assert_eq!(Some("900"), form.get("DurationSeconds").map(String::as_str));
    }

    #[test]
    fn chained_source_profiles_assume_each_role_in_turn_and_cycles_are_rejected() {
        let sts = MockServer::start(|request| {
            let authorization = request
                .headers
                .get("authorization")
                .cloned()
                .unwrap_or_default();
            if authorization.contains("Credential=BASEKEY/") {
                (200, sts_body("ASIAHOP1"))
            } else if authorization.contains("Credential=ASIAHOP1/") {
                (200, sts_body("ASIAHOP2"))
            } else {
                (403, String::new())
            }
        });
        let home = Home::new();
        let config_file = home.write(
            "config",
            "[profile base]\naws_access_key_id = BASEKEY\naws_secret_access_key = s\n[profile hop1]\nrole_arn = arn:aws:iam::1:role/one\nsource_profile = base\n[profile hop2]\nrole_arn = arn:aws:iam::1:role/two\nsource_profile = hop1\n[profile loop-a]\nrole_arn = arn:aws:iam::1:role/a\nsource_profile = loop-b\n[profile loop-b]\nrole_arn = arn:aws:iam::1:role/b\nsource_profile = loop-a\n",
        );
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONFIG_FILE", &config_file),
            ("AWS_ENDPOINT_URL_STS", &sts.url),
        ]);
        let mut cfg = config("us-east-1");
        cfg.profile = "hop2".to_string();
        assert_eq!(
            "ASIAHOP2",
            resolve_default_chain(&cfg, &env).unwrap().access_key_id
        );
        assert_eq!(2, sts.requests().len());
        cfg.profile = "loop-a".to_string();
        let err = resolve_default_chain(&cfg, &env).unwrap_err();
        assert!(err.contains("source_profile cycle"), "{err}");
    }

    #[test]
    fn profile_credential_source_ec2_instance_metadata_feeds_assume_role() {
        let imds = imds_server();
        let sts = MockServer::start(|_| (200, sts_body("ASIAVIAIMDS")));
        let home = Home::new();
        let config_file = home.write(
            "config",
            "[default]\nrole_arn = arn:aws:iam::1:role/cross\ncredential_source = Ec2InstanceMetadata\n",
        );
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONFIG_FILE", &config_file),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds.url),
            ("AWS_ENDPOINT_URL_STS", &sts.url),
        ]);
        let credentials = resolve_default_chain(&config("us-east-1"), &env).unwrap();
        assert_eq!("ASIAVIAIMDS", credentials.access_key_id);
        let authorization = sts.requests()[0]
            .headers
            .get("authorization")
            .cloned()
            .unwrap();
        assert!(
            authorization.contains("Credential=ASIAIMDS/"),
            "{authorization}"
        );
    }

    #[test]
    fn profile_credential_source_environment_and_ecs() {
        let sts = MockServer::start(|_| (200, sts_body("ASIAFROMENV")));
        let ecs = MockServer::start(|_| (200, json_credentials("ASIAFROMECS")));
        let home = Home::new();
        let config_file = home.write(
            "config",
            "[profile from-env]\nrole_arn = arn:aws:iam::1:role/e\ncredential_source = Environment\n[profile from-ecs]\nrole_arn = arn:aws:iam::1:role/e\ncredential_source = EcsContainer\n[profile bad]\nrole_arn = arn:aws:iam::1:role/e\ncredential_source = Nope\n",
        );
        let full_uri = format!("{}/c", ecs.url);
        let base = [
            ("HOME", home.path("")),
            ("AWS_CONFIG_FILE", config_file),
            ("AWS_ENDPOINT_URL_STS", sts.url.clone()),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", full_uri),
        ];
        let env_with = |extra: &[(&str, &str)]| {
            let mut pairs: Vec<(&str, &str)> = base.iter().map(|(k, v)| (*k, v.as_str())).collect();
            pairs.extend_from_slice(extra);
            env_of(&pairs)
        };
        let mut cfg = config("us-east-1");

        cfg.profile = "from-env".to_string();
        let err = resolve_default_chain(&cfg, &env_with(&[])).unwrap_err();
        assert!(err.contains("credential_source Environment needs"), "{err}");
        let env = env_with(&[
            ("AWS_ACCESS_KEY_ID", "ENVKEY"),
            ("AWS_SECRET_ACCESS_KEY", "ENVSECRET"),
        ]);
        assert_eq!(
            "ASIAFROMENV",
            resolve_default_chain(&cfg, &env).unwrap().access_key_id
        );
        let authorization = sts.requests()[0]
            .headers
            .get("authorization")
            .cloned()
            .unwrap();
        assert!(
            authorization.contains("Credential=ENVKEY/"),
            "{authorization}"
        );

        cfg.profile = "from-ecs".to_string();
        resolve_default_chain(&cfg, &env_with(&[])).unwrap();
        let authorization = sts.requests()[1]
            .headers
            .get("authorization")
            .cloned()
            .unwrap();
        assert!(
            authorization.contains("Credential=ASIAFROMECS/"),
            "{authorization}"
        );

        cfg.profile = "bad".to_string();
        let err = resolve_default_chain(&cfg, &env_with(&[])).unwrap_err();
        assert!(err.contains("unsupported credential_source"), "{err}");
    }

    #[test]
    fn profile_web_identity_uses_the_profile_role_without_a_second_assume_role() {
        let sts = MockServer::start(|_| (200, sts_body("ASIAPROFWEB")));
        let home = Home::new();
        let token_file = home.write("jwt", "profile-jwt");
        let config_file = home.write(
            "config",
            &format!(
                "[profile eks]\nrole_arn = arn:aws:iam::1:role/eks\nweb_identity_token_file = {token_file}\nrole_session_name = pod\n"
            ),
        );
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONFIG_FILE", &config_file),
            ("AWS_PROFILE", "eks"),
            ("AWS_ENDPOINT_URL_STS", &sts.url),
        ]);
        let credentials = resolve_default_chain(&config("us-east-1"), &env).unwrap();
        assert_eq!("ASIAPROFWEB", credentials.access_key_id);
        let requests = sts.requests();
        assert_eq!(1, requests.len());
        let form = form(&requests[0]);
        assert_eq!(
            Some("AssumeRoleWithWebIdentity"),
            form.get("Action").map(String::as_str)
        );
        assert_eq!(
            Some("profile-jwt"),
            form.get("WebIdentityToken").map(String::as_str)
        );
        assert_eq!(Some("pod"), form.get("RoleSessionName").map(String::as_str));
    }

    #[test]
    fn provider_precedence_follows_the_sdk() {
        let home = Home::new();
        let credentials_file = home.write(
            "credentials",
            "[default]\naws_access_key_id = DEFKEY\naws_secret_access_key = s\n[team]\naws_access_key_id = TEAMKEY\naws_secret_access_key = s\n",
        );
        let pairs = [
            ("AWS_SHARED_CREDENTIALS_FILE", credentials_file.as_str()),
            ("AWS_CONFIG_FILE", "/nonexistent"),
            ("AWS_ACCESS_KEY_ID", "ENVKEY"),
            ("AWS_SECRET_ACCESS_KEY", "s"),
            ("AWS_PROFILE", "team"),
        ];
        let mut cfg = config("us-east-1");
        // Environment keys beat AWS_PROFILE, like the SDK's resolveCredentialChain.
        assert_eq!(
            "ENVKEY",
            resolve_default_chain(&cfg, &env_of(&pairs))
                .unwrap()
                .access_key_id
        );
        // An explicit profile in the config beats the environment keys.
        cfg.profile = "default".to_string();
        assert_eq!(
            "DEFKEY",
            resolve_default_chain(&cfg, &env_of(&pairs))
                .unwrap()
                .access_key_id
        );
        // Without environment keys AWS_PROFILE picks the profile, else "default" is used.
        cfg.profile.clear();
        let no_keys = [pairs[0], pairs[1], pairs[4]];
        assert_eq!(
            "TEAMKEY",
            resolve_default_chain(&cfg, &env_of(&no_keys))
                .unwrap()
                .access_key_id
        );
        assert_eq!(
            "DEFKEY",
            resolve_default_chain(&cfg, &env_of(&no_keys[..2]))
                .unwrap()
                .access_key_id
        );
        let err = resolve_default_chain(&cfg, &env_of(&[no_keys[0], ("AWS_PROFILE", "nope")]))
            .unwrap_err();
        assert!(
            err.contains("failed to get shared config profile, nope"),
            "{err}"
        );
    }

    #[test]
    fn unsupported_profile_sources_are_explicit_errors() {
        let home = Home::new();
        let config_file = home.write(
            "config",
            "[profile mfa]\nrole_arn = arn:aws:iam::1:role/m\nsource_profile = mfa\nmfa_serial = arn:aws:iam::1:mfa/me\n[profile proc]\ncredential_process = /bin/true\n[profile sso]\nsso_session = s\n[profile both]\nrole_arn = arn:aws:iam::1:role/b\nsource_profile = x\ncredential_source = Environment\n",
        );
        let env = env_of(&[("HOME", &home.path("")), ("AWS_CONFIG_FILE", &config_file)]);
        for (profile, needle) in [
            ("mfa", "mfa_serial"),
            ("proc", "credential_process"),
            ("sso", "SSO"),
            ("both", "both source_profile and credential_source"),
        ] {
            let mut cfg = config("us-east-1");
            cfg.profile = profile.to_string();
            let err = resolve_default_chain(&cfg, &env).unwrap_err();
            assert!(err.contains(needle), "{profile}: {err}");
        }
    }

    #[test]
    fn web_identity_token_file_without_role_arn_is_an_error_not_a_fallthrough() {
        let home = Home::new();
        let credentials_file = home.write(
            "credentials",
            "[default]\naws_access_key_id = DEFKEY\naws_secret_access_key = s\n",
        );
        let token_file = home.write("jwt", "jwt");
        let env = env_of(&[
            ("AWS_SHARED_CREDENTIALS_FILE", &credentials_file),
            ("AWS_CONFIG_FILE", "/nonexistent"),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", &token_file),
        ]);
        let err = resolve_default_chain(&config("us-east-1"), &env).unwrap_err();
        assert!(err.contains("AWS_ROLE_ARN is missing"), "{err}");
    }

    #[test]
    fn aws_default_profile_is_honored_after_aws_profile() {
        let home = Home::new();
        let credentials_file = home.write(
            "credentials",
            "[default]\naws_access_key_id = DEFKEY\naws_secret_access_key = s\n[team]\naws_access_key_id = TEAMKEY\naws_secret_access_key = s\n[other]\naws_access_key_id = OTHERKEY\naws_secret_access_key = s\n",
        );
        let base = [
            ("AWS_SHARED_CREDENTIALS_FILE", credentials_file.as_str()),
            ("AWS_CONFIG_FILE", "/nonexistent"),
        ];
        let cfg = config("us-east-1");
        let mut pairs = base.to_vec();
        pairs.push(("AWS_DEFAULT_PROFILE", "team"));
        assert_eq!(
            "TEAMKEY",
            resolve_default_chain(&cfg, &env_of(&pairs))
                .unwrap()
                .access_key_id
        );
        pairs.push(("AWS_PROFILE", "other"));
        assert_eq!(
            "OTHERKEY",
            resolve_default_chain(&cfg, &env_of(&pairs))
                .unwrap()
                .access_key_id
        );
    }

    #[test]
    fn self_linked_source_profile_terminates_on_its_own_static_keys() {
        let sts = MockServer::start(|_| (200, sts_body("ASIASELF")));
        let home = Home::new();
        let credentials_file = home.write(
            "credentials",
            "[work]\naws_access_key_id = WORKKEY\naws_secret_access_key = s\n",
        );
        let config_file = home.write(
            "config",
            "[profile work]\nrole_arn = arn:aws:iam::1:role/w\nsource_profile = work\n[profile bare]\nrole_arn = arn:aws:iam::1:role/b\nsource_profile = bare\n",
        );
        let env = env_of(&[
            ("AWS_SHARED_CREDENTIALS_FILE", &credentials_file),
            ("AWS_CONFIG_FILE", &config_file),
            ("AWS_ENDPOINT_URL_STS", &sts.url),
        ]);
        let mut cfg = config("us-east-1");
        cfg.profile = "work".to_string();
        assert_eq!(
            "ASIASELF",
            resolve_default_chain(&cfg, &env).unwrap().access_key_id
        );
        let authorization = sts.requests()[0]
            .headers
            .get("authorization")
            .cloned()
            .unwrap();
        assert!(
            authorization.contains("Credential=WORKKEY/"),
            "{authorization}"
        );
        cfg.profile = "bare".to_string();
        let err = resolve_default_chain(&cfg, &env).unwrap_err();
        assert!(err.contains("source_profile cycle"), "{err}");
        assert_eq!(1, sts.requests().len());
    }

    #[test]
    fn invalid_role_and_source_combinations_never_fall_back_to_ambient() {
        let imds = imds_server();
        let home = Home::new();
        let config_file = home.write(
            "config",
            "[profile no-role-src]\nsource_profile = base\n[profile no-role-cs]\ncredential_source = Environment\n[profile base]\naws_access_key_id = K\naws_secret_access_key = s\n[profile empty]\nregion = us-west-2\n[profile to-empty]\nrole_arn = arn:aws:iam::1:role/x\nsource_profile = empty\n",
        );
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONFIG_FILE", &config_file),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds.url),
        ]);
        for (profile, needle) in [
            ("no-role-src", "without role_arn"),
            ("no-role-cs", "without role_arn"),
            ("to-empty", "has no credentials"),
        ] {
            let mut cfg = config("us-east-1");
            cfg.profile = profile.to_string();
            let err = resolve_default_chain(&cfg, &env).unwrap_err();
            assert!(err.contains(needle), "{profile}: {err}");
        }
        assert!(imds.requests().is_empty(), "{:?}", imds.requests());
    }

    #[test]
    fn imds_v1_disabled_turns_a_token_failure_into_an_error_without_a_tokenless_get() {
        let make = || {
            MockServer::start(|request| match request.method.as_str() {
                "PUT" => (403, String::new()),
                _ => (200, "role".to_string()),
            })
        };
        let home = Home::new();
        let config_file = home.write(
            "config",
            "[profile strict]\nec2_metadata_v1_disabled = true\n",
        );

        let imds = make();
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONFIG_FILE", &config_file),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds.url),
            ("AWS_EC2_METADATA_V1_DISABLED", "true"),
        ]);
        let err = resolve_default_chain(&config("us-east-1"), &env).unwrap_err();
        assert!(err.contains("IMDSv1 is disabled"), "{err}");
        assert!(
            imds.requests().iter().all(|r| r.method == "PUT"),
            "{:?}",
            imds.requests()
        );

        let imds = make();
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONFIG_FILE", &config_file),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds.url),
            ("AWS_PROFILE", "strict"),
        ]);
        let err = resolve_default_chain(&config("us-east-1"), &env).unwrap_err();
        assert!(err.contains("IMDSv1 is disabled"), "{err}");
        assert!(
            imds.requests().iter().all(|r| r.method == "PUT"),
            "{:?}",
            imds.requests()
        );
    }

    #[test]
    fn invalid_imds_v1_disabled_values_are_errors_and_never_fall_back_to_imds_v1() {
        let make = || {
            MockServer::start(|request| match request.method.as_str() {
                "PUT" => (403, String::new()),
                _ => (200, "role".to_string()),
            })
        };
        let home = Home::new();
        let strict = home.write(
            "config",
            "[profile strict]\nec2_metadata_v1_disabled = true\n",
        );

        let imds = make();
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONFIG_FILE", &strict),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds.url),
            ("AWS_PROFILE", "strict"),
            ("AWS_EC2_METADATA_V1_DISABLED", "maybe"),
        ]);
        let err = resolve_default_chain(&config("us-east-1"), &env).unwrap_err();
        assert!(err.contains("invalid boolean value \"maybe\""), "{err}");
        assert!(
            imds.requests().iter().all(|r| r.method == "PUT"),
            "{:?}",
            imds.requests()
        );

        for invalid in ["yes", "tru", "1"] {
            let imds = make();
            let env = env_of(&[
                ("HOME", &home.path("")),
                ("AWS_CONFIG_FILE", &strict),
                ("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds.url),
                ("AWS_EC2_METADATA_V1_DISABLED", invalid),
            ]);
            let err = resolve_default_chain(&config("us-east-1"), &env).unwrap_err();
            assert!(err.contains("invalid boolean value"), "{invalid}: {err}");
            assert!(
                imds.requests().iter().all(|r| r.method == "PUT"),
                "{:?}",
                imds.requests()
            );
        }

        // AWS SDK Go config/shared_config.go updateBoolPtr resolves non-boolean profile strings
        // to false rather than failing config load; only "true" (case-insensitive) disables IMDSv1.
        let invalid_profile = home.write(
            "config-invalid",
            "[profile nonbool]\nec2_metadata_v1_disabled = nope\n",
        );
        let imds = MockServer::start(|request| match request.method.as_str() {
            "PUT" => (403, String::new()),
            "GET" if request.path.ends_with("/security-credentials/") => {
                (200, "test-role".to_string())
            }
            _ => (
                200,
                r#"{"AccessKeyId":"IMDSKEY","SecretAccessKey":"imdssecret","Token":"imdstok"}"#
                    .to_string(),
            ),
        });
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONFIG_FILE", &invalid_profile),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds.url),
            ("AWS_PROFILE", "nonbool"),
        ]);
        let creds = resolve_default_chain(&config("us-east-1"), &env).unwrap();
        assert_eq!(creds.access_key_id, "IMDSKEY");
        assert!(
            imds.requests().iter().any(|r| r.method == "GET"),
            "{:?}",
            imds.requests()
        );
    }

    #[test]
    fn invalid_imds_v1_disabled_env_is_an_error_while_nonbool_profile_allows_static_keys() {
        let home = Home::new();
        let nonbool_profile = home.write(
            "config",
            "[profile nonbool]\naws_access_key_id = AKIDP\naws_secret_access_key = secretp\nec2_metadata_v1_disabled = nope\n",
        );
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_ACCESS_KEY_ID", "AKID"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
            ("AWS_EC2_METADATA_V1_DISABLED", "maybe"),
        ]);
        let err = resolve_default_chain(&config("us-east-1"), &env).unwrap_err();
        assert!(err.contains("invalid boolean value \"maybe\""), "{err}");

        // Non-boolean profile key must not break a static-key profile (Go SDK shared_config.go).
        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_CONFIG_FILE", &nonbool_profile),
            ("AWS_PROFILE", "nonbool"),
        ]);
        assert_eq!(
            "AKIDP",
            resolve_default_chain(&config("us-east-1"), &env)
                .unwrap()
                .access_key_id
        );

        let env = env_of(&[
            ("HOME", &home.path("")),
            ("AWS_ACCESS_KEY_ID", "AKID"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
            ("AWS_EC2_METADATA_V1_DISABLED", "TRUE"),
        ]);
        assert_eq!(
            "AKID",
            resolve_default_chain(&config("us-east-1"), &env)
                .unwrap()
                .access_key_id
        );
    }
}
