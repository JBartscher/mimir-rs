//! Ported from github.com/grafana/mimir/pkg/mimirtool/client/sigv4.go.

use serde::{Deserialize, Serialize};

use mimir_storage::ingest::util::sha256;

const HMAC_SHA256_BLOCK_LEN: usize = 64;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SigV4Config {
    #[serde(default, rename = "region")]
    pub region: String,
    #[serde(default, rename = "access_key")]
    pub access_key: String,
    #[serde(default, rename = "secret_key")]
    pub secret_key: String,
    #[serde(default, rename = "profile")]
    pub profile: String,
    #[serde(default, rename = "role_arn")]
    pub assume_role_arn: String,
    #[serde(default, rename = "external_id")]
    pub external_id: String,
    #[serde(default, rename = "use_fips_sts_endpoint")]
    pub use_fips_sts_endpoint: bool,
    #[serde(default, rename = "service_name")]
    pub service_name: String,
}

impl SigV4Config {
    pub fn is_configured(&self) -> bool {
        !self.region.is_empty()
            || !self.access_key.is_empty()
            || !self.secret_key.is_empty()
            || !self.profile.is_empty()
            || !self.assume_role_arn.is_empty()
            || !self.external_id.is_empty()
            || self.use_fips_sts_endpoint
            || !self.service_name.is_empty()
    }

    pub fn validate(&self) -> Result<(), String> {
        if !self.is_configured() {
            return Ok(());
        }
        if self.region.is_empty() {
            return Err("sigv4 region must be configured".to_string());
        }
        if self.access_key.is_empty() != self.secret_key.is_empty() {
            return Err(
                "must provide a AWS SigV4 Access key and Secret Key if credentials are specified in the SigV4 config"
                    .to_string(),
            );
        }
        if !self.external_id.is_empty() && self.assume_role_arn.is_empty() {
            return Err("external_id can only be used with role_arn".to_string());
        }
        Ok(())
    }
}

/// Static or resolved AWS credentials used to sign a request.
#[derive(Clone, PartialEq, Eq)]
pub struct Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: String,
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("access_key_id", &self.access_key_id)
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

pub(crate) type Env = std::sync::Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

pub(crate) fn process_env() -> Env {
    std::sync::Arc::new(|key: &str| std::env::var(key).ok().filter(|value| !value.is_empty()))
}

const CREDENTIAL_EXPIRY_WINDOW: i64 = 60;

/// Resolves the AWS credential chain once (like `promsigv4.NewSigV4RoundTripper`) and signs
/// requests in place, refreshing assumed-role credentials shortly before they expire.
pub struct SigV4Signer {
    config: SigV4Config,
    env: Env,
    credentials: std::sync::Mutex<Credentials>,
}

impl std::fmt::Debug for SigV4Signer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SigV4Signer")
            .field("config", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl SigV4Signer {
    pub fn new(config: &SigV4Config) -> Result<Self, String> {
        Self::with_env(config, process_env())
    }

    fn with_env(config: &SigV4Config, env: Env) -> Result<Self, String> {
        let credentials = resolve_credentials(config, &env)?;
        Ok(Self {
            config: config.clone(),
            env,
            credentials: std::sync::Mutex::new(credentials),
        })
    }

    pub fn sign_request(&self, request: &mut reqwest::blocking::Request) -> Result<(), String> {
        let credentials = self.current_credentials()?;
        let service = if self.config.service_name.is_empty() {
            "aps"
        } else {
            &self.config.service_name
        };
        sign_at(
            request,
            &credentials,
            &self.config.region,
            service,
            chrono::Utc::now(),
        )
    }

    fn current_credentials(&self) -> Result<Credentials, String> {
        let mut guard = self
            .credentials
            .lock()
            .map_err(|_| "sigv4 credential cache poisoned".to_string())?;
        let stale = guard.expires_at.is_some_and(|expires_at| {
            expires_at - chrono::Duration::seconds(CREDENTIAL_EXPIRY_WINDOW) <= chrono::Utc::now()
        });
        if stale {
            *guard = resolve_credentials(&self.config, &self.env)?;
        }
        Ok(guard.clone())
    }
}

fn resolve_credentials(config: &SigV4Config, env: &Env) -> Result<Credentials, String> {
    let base = resolve_base_credentials(config, env)
        .map_err(|err| format!("could not get SigV4 credentials: {err}"))?;
    if config.assume_role_arn.is_empty() {
        return Ok(base);
    }
    assume_role(config, env, &base)
        .map_err(|err| format!("could not get SigV4 credentials: failed to assume role {}: {err}", config.assume_role_arn))
}

pub(crate) fn resolve_base_credentials(config: &SigV4Config, env: &Env) -> Result<Credentials, String> {
    if !config.access_key.is_empty() && !config.secret_key.is_empty() {
        return Ok(Credentials {
            access_key_id: config.access_key.clone(),
            secret_access_key: config.secret_key.clone(),
            session_token: String::new(),
            expires_at: None,
        });
    }
    let profile = if config.profile.is_empty() {
        env("AWS_PROFILE").unwrap_or_default()
    } else {
        config.profile.clone()
    };
    if !profile.is_empty() {
        return shared_profile_credentials(&profile, env);
    }
    let access_key_id = env("AWS_ACCESS_KEY_ID").or_else(|| env("AWS_ACCESS_KEY"));
    let secret_access_key = env("AWS_SECRET_ACCESS_KEY").or_else(|| env("AWS_SECRET_KEY"));
    if let (Some(access_key_id), Some(secret_access_key)) = (access_key_id, secret_access_key) {
        return Ok(Credentials {
            access_key_id,
            secret_access_key,
            session_token: env("AWS_SESSION_TOKEN").unwrap_or_default(),
            expires_at: None,
        });
    }
    shared_profile_credentials("default", env).map_err(|err| {
        format!(
            "no AWS credentials found in the SigV4 config, the AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY environment variables or the shared credentials files ({err}); container and instance metadata credentials are not supported"
        )
    })
}

fn parse_ini(content: &str) -> std::collections::HashMap<String, std::collections::HashMap<String, String>> {
    let mut sections: std::collections::HashMap<String, std::collections::HashMap<String, String>> =
        std::collections::HashMap::new();
    let mut current: Option<String> = None;
    for line in content.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(name) = line.strip_prefix('[').and_then(|rest| rest.strip_suffix(']')) {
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

fn shared_profile_credentials(profile: &str, env: &Env) -> Result<Credentials, String> {
    let home = env("HOME").or_else(|| env("USERPROFILE")).unwrap_or_default();
    let credentials_file = env("AWS_SHARED_CREDENTIALS_FILE")
        .unwrap_or_else(|| format!("{home}/.aws/credentials"));
    let config_file = env("AWS_CONFIG_FILE").unwrap_or_else(|| format!("{home}/.aws/config"));
    let mut found = false;
    let mut values = std::collections::HashMap::new();
    for file in [&config_file, &credentials_file] {
        let Ok(content) = std::fs::read_to_string(file) else {
            continue;
        };
        if let Some(section) = parse_ini(&content).remove(profile) {
            found = true;
            values.extend(section);
        }
    }
    if !found {
        return Err(format!(
            "failed to get shared config profile, {profile}: not found in {credentials_file} or {config_file}"
        ));
    }
    let access_key_id = values.get("aws_access_key_id").cloned().unwrap_or_default();
    let secret_access_key = values
        .get("aws_secret_access_key")
        .cloned()
        .unwrap_or_default();
    if access_key_id.is_empty() || secret_access_key.is_empty() {
        return Err(format!(
            "shared config profile {profile} has no static aws_access_key_id/aws_secret_access_key (credential_process, SSO, web identity and role_arn profiles are not supported)"
        ));
    }
    Ok(Credentials {
        access_key_id,
        secret_access_key,
        session_token: values.get("aws_session_token").cloned().unwrap_or_default(),
        expires_at: None,
    })
}

fn sts_endpoint(config: &SigV4Config, env: &Env) -> String {
    if let Some(endpoint) = env("AWS_ENDPOINT_URL_STS").or_else(|| env("AWS_ENDPOINT_URL")) {
        return endpoint;
    }
    let suffix = if config.region.starts_with("cn-") {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    let host = if config.use_fips_sts_endpoint {
        "sts-fips"
    } else {
        "sts"
    };
    format!("https://{host}.{}.{suffix}/", config.region)
}

fn assume_role(
    config: &SigV4Config,
    env: &Env,
    base: &Credentials,
) -> Result<Credentials, String> {
    let session_name = format!(
        "aws-go-sdk-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    );
    let mut form = url::form_urlencoded::Serializer::new(String::new());
    form.append_pair("Action", "AssumeRole")
        .append_pair("Version", "2011-06-15")
        .append_pair("RoleArn", &config.assume_role_arn)
        .append_pair("RoleSessionName", &session_name);
    if !config.external_id.is_empty() {
        form.append_pair("ExternalId", &config.external_id);
    }
    let client = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|err| err.to_string())?;
    let mut request = client
        .post(sts_endpoint(config, env))
        .header(
            "Content-Type",
            "application/x-www-form-urlencoded; charset=utf-8",
        )
        .body(form.finish())
        .build()
        .map_err(|err| err.to_string())?;
    sign_at(&mut request, base, &config.region, "sts", chrono::Utc::now())?;
    let response = client.execute(request).map_err(|err| err.to_string())?;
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

pub(crate) fn sign_at(
    request: &mut reqwest::blocking::Request,
    credentials: &Credentials,
    region: &str,
    service: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<(), String> {
    let payload: Vec<u8> = match request.body() {
        None => Vec::new(),
        Some(body) => body
            .as_bytes()
            .ok_or_else(|| "cannot SigV4-sign a streaming request body".to_string())?
            .to_vec(),
    };
    let method = request.method().clone();
    let url = request.url().clone();
    sign_parts(
        &method,
        &url,
        request.headers_mut(),
        &payload,
        credentials,
        region,
        service,
        now,
        false,
    )
}

/// Signs a request described by its parts, inserting `x-amz-date`, `x-amz-security-token` and
/// `Authorization` into `headers`. `s3` selects the S3 flavour: the payload hash travels in
/// `x-amz-content-sha256` and the already encoded path is not encoded a second time.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sign_parts(
    method: &reqwest::Method,
    url: &reqwest::Url,
    headers: &mut reqwest::header::HeaderMap,
    payload: &[u8],
    credentials: &Credentials,
    region: &str,
    service: &str,
    now: chrono::DateTime<chrono::Utc>,
    s3: bool,
) -> Result<(), String> {
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date = now.format("%Y%m%d").to_string();
    let payload_hash = hex(sha256(payload));
    headers.insert(
        "x-amz-date",
        reqwest::header::HeaderValue::from_str(&amz_date).map_err(|err| err.to_string())?,
    );
    if s3 {
        headers.insert(
            "x-amz-content-sha256",
            reqwest::header::HeaderValue::from_str(&payload_hash).map_err(|err| err.to_string())?,
        );
    }
    if !credentials.session_token.is_empty() {
        let mut token = reqwest::header::HeaderValue::from_str(&credentials.session_token)
            .map_err(|err| err.to_string())?;
        token.set_sensitive(true);
        headers.insert("x-amz-security-token", token);
    }
    let host = url
        .host_str()
        .map(|host| match url.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        })
        .unwrap_or_default();
    let (signed_headers, canonical_headers) = canonical_headers(headers, &host);
    let path = if s3 {
        url.path().to_string()
    } else {
        canonical_path(url)
    };
    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method.as_str(),
        path,
        canonical_query(url),
        canonical_headers,
        signed_headers,
        payload_hash
    );
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex(sha256(canonical_request.as_bytes()))
    );
    let date_key = hmac_sha256(
        format!("AWS4{}", credentials.secret_access_key).as_bytes(),
        date.as_bytes(),
    );
    let region_key = hmac_sha256(&date_key, region.as_bytes());
    let service_key = hmac_sha256(&region_key, service.as_bytes());
    let signing_key = hmac_sha256(&service_key, b"aws4_request");
    let signature = hex(hmac_sha256(&signing_key, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        credentials.access_key_id
    );
    headers.insert(
        reqwest::header::AUTHORIZATION,
        reqwest::header::HeaderValue::from_str(&authorization).map_err(|err| err.to_string())?,
    );
    Ok(())
}

/// Returns the `SignedHeaders` list and the canonical header block. `host` is merged into the
/// header set before sorting, and repeated header values are comma-joined in order.
pub(crate) fn canonical_headers(
    headers: &reqwest::header::HeaderMap,
    host: &str,
) -> (String, String) {
    let mut entries: Vec<(String, String)> = Vec::new();
    entries.push(("host".to_string(), host.to_string()));
    let mut names: Vec<String> = headers
        .keys()
        .map(|name| name.as_str().to_ascii_lowercase())
        .filter(|name| {
            !matches!(
                name.as_str(),
                "authorization" | "user-agent" | "x-amzn-trace-id" | "host"
            )
        })
        .collect();
    names.sort();
    names.dedup();
    for name in names {
        let value = headers
            .get_all(name.as_str())
            .iter()
            .filter_map(|value| value.to_str().ok())
            .map(|value| value.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect::<Vec<_>>()
            .join(",");
        entries.push((name, value));
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    let signed = entries
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let mut canonical = String::new();
    for (name, value) in &entries {
        canonical.push_str(name);
        canonical.push(':');
        canonical.push_str(value);
        canonical.push('\n');
    }
    (signed, canonical)
}

/// AWS-SDK-v2 `httpbinding.EscapePath(u.EscapedPath(), false)`: non-S3 services encode the
/// already-encoded path once more, keeping `/`.
fn canonical_path(url: &reqwest::Url) -> String {
    let path = url.path();
    if path.is_empty() {
        return "/".to_string();
    }
    let mut result = String::new();
    for byte in path.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'/') {
            result.push(byte as char);
        } else {
            result.push('%');
            result.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            result.push(char::from(b"0123456789ABCDEF"[(byte & 15) as usize]));
        }
    }
    result
}

fn canonical_query(url: &reqwest::Url) -> String {
    let mut pairs = url
        .query_pairs()
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(key, value)| {
            format!(
                "{}={}",
                query_escape(key.as_bytes()),
                query_escape(value.as_bytes())
            )
        })
        .collect::<Vec<_>>()
        .join("&")
}

fn query_escape(bytes: &[u8]) -> String {
    let mut result = String::new();
    for byte in bytes {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            result.push(*byte as char);
        } else {
            result.push('%');
            result.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            result.push(char::from(b"0123456789ABCDEF"[(byte & 15) as usize]));
        }
    }
    result
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut key_block = [0u8; HMAC_SHA256_BLOCK_LEN];
    if key.len() > HMAC_SHA256_BLOCK_LEN {
        let digest = sha256(key);
        key_block[..digest.len()].copy_from_slice(&digest);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let mut inner_pad = [0x36u8; HMAC_SHA256_BLOCK_LEN];
    let mut outer_pad = [0x5cu8; HMAC_SHA256_BLOCK_LEN];
    for index in 0..HMAC_SHA256_BLOCK_LEN {
        inner_pad[index] ^= key_block[index];
        outer_pad[index] ^= key_block[index];
    }
    let mut inner = Vec::with_capacity(HMAC_SHA256_BLOCK_LEN + data.len());
    inner.extend_from_slice(&inner_pad);
    inner.extend_from_slice(data);
    let inner_hash = sha256(&inner);
    let mut outer = Vec::with_capacity(HMAC_SHA256_BLOCK_LEN + inner_hash.len());
    outer.extend_from_slice(&outer_pad);
    outer.extend_from_slice(&inner_hash);
    sha256(&outer).to_vec()
}

fn hex(bytes: impl AsRef<[u8]>) -> String {
    bytes
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::sync::Arc;

    fn map_env(pairs: &[(&str, &str)]) -> Env {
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

    fn build(method: reqwest::Method, url: &str) -> reqwest::blocking::Request {
        reqwest::blocking::Client::new()
            .request(method, url)
            .build()
            .unwrap()
    }

    fn header<'a>(request: &'a reqwest::blocking::Request, name: &str) -> &'a str {
        request.headers().get(name).unwrap().to_str().unwrap()
    }

    #[test]
    fn aws_suite_get_vanilla_signature() {
        let credentials = Credentials {
            access_key_id: "AKIDEXAMPLE".to_string(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: String::new(),
            expires_at: None,
        };
        let now = chrono::DateTime::parse_from_rfc3339("2015-08-30T12:36:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let mut request = build(reqwest::Method::GET, "https://example.amazonaws.com/");
        sign_at(&mut request, &credentials, "us-east-1", "service", now).unwrap();
        assert_eq!(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
            header(&request, "authorization")
        );
    }

    #[test]
    fn canonical_headers_sort_host_with_content_type_and_join_repeats() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-scope-orgid", "first".parse().unwrap());
        headers.append("x-scope-orgid", "second  tenant".parse().unwrap());
        headers.insert("content-type", "application/yaml".parse().unwrap());
        headers.insert("x-amz-date", "20150830T123600Z".parse().unwrap());
        headers.insert("user-agent", "ignored".parse().unwrap());
        headers.insert("authorization", "ignored".parse().unwrap());
        let (signed, canonical) = canonical_headers(&headers, "example.com:8080");
        assert_eq!("content-type;host;x-amz-date;x-scope-orgid", signed);
        assert_eq!(
            "content-type:application/yaml\nhost:example.com:8080\nx-amz-date:20150830T123600Z\nx-scope-orgid:first,second tenant\n",
            canonical
        );
    }

    #[test]
    fn signed_request_with_content_type_lists_headers_in_lexical_order() {
        let credentials = Credentials {
            access_key_id: "AKID".to_string(),
            secret_access_key: "secret".to_string(),
            session_token: "token".to_string(),
            expires_at: None,
        };
        let mut request = reqwest::blocking::Client::new()
            .post("https://example.com/path")
            .header("Content-Type", "application/yaml")
            .body("a: b")
            .build()
            .unwrap();
        sign_at(&mut request, &credentials, "us-east-1", "aps", chrono::Utc::now()).unwrap();
        assert!(header(&request, "authorization").contains(
            "SignedHeaders=content-type;host;x-amz-date;x-amz-security-token,"
        ));
        assert_eq!("token", header(&request, "x-amz-security-token"));
    }

    #[test]
    fn credentials_without_any_source_are_an_explicit_error() {
        let home = tempfile::tempdir().unwrap();
        let env = map_env(&[("HOME", home.path().to_str().unwrap())]);
        let err = SigV4Signer::with_env(&config("us-east-1"), env).unwrap_err();
        assert!(err.starts_with("could not get SigV4 credentials: no AWS credentials found"), "{err}");
    }

    #[test]
    fn credentials_resolve_from_environment_including_session_token() {
        let env = map_env(&[
            ("AWS_ACCESS_KEY_ID", "ENVKEY"),
            ("AWS_SECRET_ACCESS_KEY", "ENVSECRET"),
            ("AWS_SESSION_TOKEN", "ENVTOKEN"),
        ]);
        let signer = SigV4Signer::with_env(&config("eu-west-1"), env).unwrap();
        let mut request = build(reqwest::Method::GET, "https://example.com/");
        signer.sign_request(&mut request).unwrap();
        assert!(header(&request, "authorization").contains("Credential=ENVKEY/"));
        assert_eq!("ENVTOKEN", header(&request, "x-amz-security-token"));
    }

    #[test]
    fn credentials_resolve_from_shared_profile() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("credentials");
        std::fs::write(
            &file,
            "[default]\naws_access_key_id = DEFKEY\naws_secret_access_key = DEFSECRET\n\n# comment\n[team]\naws_access_key_id = TEAMKEY\naws_secret_access_key = TEAMSECRET\naws_session_token = TEAMTOKEN\n",
        )
        .unwrap();
        let env = map_env(&[
            ("AWS_SHARED_CREDENTIALS_FILE", file.to_str().unwrap()),
            ("AWS_CONFIG_FILE", dir.path().join("none").to_str().unwrap()),
        ]);
        let mut cfg = config("us-east-1");
        cfg.profile = "team".to_string();
        let signer = SigV4Signer::with_env(&cfg, env.clone()).unwrap();
        let mut request = build(reqwest::Method::GET, "https://example.com/");
        signer.sign_request(&mut request).unwrap();
        assert!(header(&request, "authorization").contains("Credential=TEAMKEY/"));
        assert_eq!("TEAMTOKEN", header(&request, "x-amz-security-token"));

        let signer = SigV4Signer::with_env(&config("us-east-1"), env).unwrap();
        let mut request = build(reqwest::Method::GET, "https://example.com/");
        signer.sign_request(&mut request).unwrap();
        assert!(header(&request, "authorization").contains("Credential=DEFKEY/"));

        let mut cfg = config("us-east-1");
        cfg.profile = "missing".to_string();
        let err = SigV4Signer::with_env(&cfg, map_env(&[("AWS_SHARED_CREDENTIALS_FILE", file.to_str().unwrap())])).unwrap_err();
        assert!(err.contains("failed to get shared config profile, missing"), "{err}");
    }

    fn sts_server(body: String) -> (String, std::sync::mpsc::Receiver<(String, String)>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 4096];
            let (head, request_body) = loop {
                let read = stream.read(&mut chunk).unwrap();
                buffer.extend_from_slice(&chunk[..read]);
                if let Some(pos) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&buffer[..pos]).into_owned();
                    let length = head
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    while buffer.len() < pos + 4 + length {
                        let read = stream.read(&mut chunk).unwrap();
                        buffer.extend_from_slice(&chunk[..read]);
                    }
                    break (head, String::from_utf8_lossy(&buffer[pos + 4..pos + 4 + length]).into_owned());
                }
            };
            tx.send((head, request_body)).unwrap();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
        });
        (url, rx)
    }

    #[test]
    fn role_arn_is_assumed_through_sts_and_used_for_signing() {
        let expiration = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
        let (url, rx) = sts_server(format!(
            "<AssumeRoleResponse><AssumeRoleResult><Credentials><AccessKeyId>ASIAROLE</AccessKeyId><SecretAccessKey>rolesecret</SecretAccessKey><SessionToken>ROLETOKEN</SessionToken><Expiration>{expiration}</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>"
        ));
        let env = map_env(&[
            ("AWS_ACCESS_KEY_ID", "SRCKEY"),
            ("AWS_SECRET_ACCESS_KEY", "SRCSECRET"),
            ("AWS_SESSION_TOKEN", "SRCTOKEN"),
            ("AWS_ENDPOINT_URL_STS", &url),
        ]);
        let mut cfg = config("us-east-1");
        cfg.assume_role_arn = "arn:aws:iam::123456789012:role/test-role".to_string();
        cfg.external_id = "ext-id".to_string();
        let signer = SigV4Signer::with_env(&cfg, env).unwrap();

        let (head, body) = rx.recv().unwrap();
        let head_lower = head.to_ascii_lowercase();
        assert!(head_lower.contains("credential=srckey/"), "{head}");
        assert!(head_lower.contains("/us-east-1/sts/aws4_request"), "{head}");
        assert!(head_lower.contains("x-amz-security-token: srctoken"), "{head}");
        let form: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
            .into_owned()
            .collect();
        assert_eq!(Some("AssumeRole"), form.get("Action").map(String::as_str));
        assert_eq!(
            Some("arn:aws:iam::123456789012:role/test-role"),
            form.get("RoleArn").map(String::as_str)
        );
        assert_eq!(Some("ext-id"), form.get("ExternalId").map(String::as_str));

        let mut request = build(reqwest::Method::GET, "https://example.com/");
        signer.sign_request(&mut request).unwrap();
        assert!(header(&request, "authorization").contains("Credential=ASIAROLE/"));
        assert_eq!("ROLETOKEN", header(&request, "x-amz-security-token"));
    }

    #[test]
    fn role_arn_failure_is_an_error_not_a_silent_skip() {
        let env = map_env(&[
            ("AWS_ACCESS_KEY_ID", "SRCKEY"),
            ("AWS_SECRET_ACCESS_KEY", "SRCSECRET"),
            ("AWS_ENDPOINT_URL_STS", "http://127.0.0.1:1/"),
        ]);
        let mut cfg = config("us-east-1");
        cfg.assume_role_arn = "arn:aws:iam::123456789012:role/test-role".to_string();
        let err = SigV4Signer::with_env(&cfg, env).unwrap_err();
        assert!(err.contains("failed to assume role"), "{err}");
    }
}
