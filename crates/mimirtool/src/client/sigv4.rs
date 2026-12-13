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

pub fn sign_request(
    request: reqwest::blocking::RequestBuilder,
    config: &SigV4Config,
) -> Result<reqwest::blocking::RequestBuilder, String> {
    let built = request.build().map_err(|err| err.to_string())?;
    let payload = built
        .body()
        .and_then(|body| body.as_bytes())
        .unwrap_or_default()
        .to_vec();
    let mut request = built;
    sign_blocking_request(&mut request, config, &payload)?;
    let mut builder =
        reqwest::blocking::Client::new().request(request.method().clone(), request.url().clone());
    builder = builder.headers(request.headers().clone());
    if let Some(body) = request.body().and_then(|body| body.as_bytes()) {
        builder = builder.body(body.to_vec());
    }
    Ok(builder)
}

pub fn sign_blocking_request(
    request: &mut reqwest::blocking::Request,
    config: &SigV4Config,
    payload: &[u8],
) -> Result<(), String> {
    let now = chrono::Utc::now();
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date = now.format("%Y%m%d").to_string();
    let payload_hash = hex(sha256(payload));
    request.headers_mut().insert(
        "x-amz-date",
        reqwest::header::HeaderValue::from_str(&amz_date).map_err(|err| err.to_string())?,
    );
    let service = if config.service_name.is_empty() {
        "aps"
    } else {
        &config.service_name
    };
    let (mut signed_headers, mut canonical_headers) = canonical_headers(request.headers());
    let host = request
        .url()
        .host_str()
        .map(|host| match request.url().port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        })
        .unwrap_or_default();
    if !signed_headers.split(';').any(|name| name == "host") {
        signed_headers = if signed_headers.is_empty() {
            "host".to_string()
        } else {
            format!("host;{signed_headers}")
        };
        canonical_headers = format!("host:{host}\n{canonical_headers}");
    }
    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        request.method().as_str(),
        request.url().path(),
        canonical_query(request.url()),
        canonical_headers,
        signed_headers,
        payload_hash
    );
    let scope = format!("{date}/{}/{service}/aws4_request", config.region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex(sha256(canonical_request.as_bytes()))
    );
    let date_key = hmac_sha256(
        format!("AWS4{}", config.secret_key).as_bytes(),
        date.as_bytes(),
    );
    let region_key = hmac_sha256(&date_key, config.region.as_bytes());
    let service_key = hmac_sha256(&region_key, service.as_bytes());
    let signing_key = hmac_sha256(&service_key, b"aws4_request");
    let signature = hex(hmac_sha256(&signing_key, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        config.access_key
    );
    request.headers_mut().insert(
        reqwest::header::AUTHORIZATION,
        reqwest::header::HeaderValue::from_str(&authorization).map_err(|err| err.to_string())?,
    );
    Ok(())
}

fn canonical_headers(headers: &reqwest::header::HeaderMap) -> (String, String) {
    let mut names = Vec::new();
    for name in headers.keys() {
        let name = name.as_str().to_ascii_lowercase();
        if name == "authorization" || name == "user-agent" || name == "x-amzn-trace-id" {
            continue;
        }
        names.push(name);
    }
    names.sort();
    names.dedup();
    let mut canonical = String::new();
    for name in &names {
        let mut values = headers
            .get_all(name)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .map(|value| value.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect::<Vec<_>>();
        values.sort();
        for value in values {
            canonical.push_str(name);
            canonical.push(':');
            canonical.push_str(&value);
            canonical.push('\n');
        }
    }
    (names.join(";"), canonical)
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
