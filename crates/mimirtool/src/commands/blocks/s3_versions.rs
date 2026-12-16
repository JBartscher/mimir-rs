//! S3 object-version operations needed by `blocks undelete`.
//!
//! Ported from github.com/grafana/mimir/pkg/util/objtools/s3.go (`List` with `Versioned`,
//! `Get` with a version ID, `RestoreVersion`, `Delete` with a version ID). `BucketClient` has no
//! notion of object versions, so these calls are made directly against the S3 REST API.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use bytes::Bytes;
use mimir_config::S3Config;
use mimir_storage::bucket::s3::{S3Bucket, MAX_SINGLE_COPY_SIZE};
use mimir_storage::bucket::s3utils::{self, EndpointUrl};
use mimir_storage::bucket::BucketClient;

use crate::client::sigv4::{
    process_env, resolve_base_credentials, sign_parts, Credentials, SigV4Config,
};

use super::undelete::{Version, VersionInfo};

#[derive(Clone, Debug, Default)]
pub struct S3VersionsConfig {
    pub bucket_name: String,
    pub endpoint: String,
    pub region: String,
    pub secure: bool,
    pub access_key_id: String,
    pub secret_access_key: String,
}

/// Result of a non-recursive versioned listing (`ListResult` without the attributes).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct DirListing {
    pub objects: Vec<String>,
    pub prefixes: Vec<String>,
}

pub struct S3Versions {
    http: reqwest::Client,
    endpoint: EndpointUrl,
    bucket: String,
    region: String,
    credentials: Credentials,
    /// Server-side copies (`RestoreVersion`), including the multipart `UploadPartCopy` path.
    copier: BucketClient,
    max_single_copy_size: u64,
}

impl std::fmt::Debug for S3Versions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Versions")
            .field("bucket", &self.bucket)
            .field("host", &self.endpoint.host)
            .finish_non_exhaustive()
    }
}

impl S3Versions {
    pub fn new(cfg: &S3VersionsConfig) -> Result<Self> {
        let endpoint = s3utils::get_endpoint_url(&cfg.endpoint, cfg.secure)
            .map_err(|err| anyhow!("failed to initialize S3 client: {err}"))?;
        let credentials = resolve_base_credentials(
            &SigV4Config {
                access_key: cfg.access_key_id.clone(),
                secret_key: cfg.secret_access_key.clone(),
                ..Default::default()
            },
            &process_env(),
        )
        .map_err(|err| anyhow!("failed to resolve S3 credentials: {err}"))?;
        let region = if cfg.region.is_empty() {
            s3utils::get_default_location(&endpoint.hostname, "")
        } else {
            cfg.region.clone()
        };
        let region = if region.is_empty() {
            "us-east-1".to_string()
        } else {
            region
        };
        let copier = S3Bucket::new(
            &S3Config {
                endpoint: cfg.endpoint.clone(),
                region: region.clone(),
                bucket_name: cfg.bucket_name.clone(),
                access_key_id: cfg.access_key_id.clone(),
                secret_access_key: cfg.secret_access_key.clone(),
                insecure: !cfg.secure,
                ..Default::default()
            },
            "mimirtool",
        )
        .map_err(|err| anyhow!("failed to initialize S3 client: {err}"))?;
        Ok(Self {
            http: reqwest::Client::new(),
            endpoint,
            bucket: cfg.bucket_name.clone(),
            region,
            credentials,
            copier: BucketClient::from_s3(copier),
            max_single_copy_size: MAX_SINGLE_COPY_SIZE,
        })
    }

    /// Lowers the single-copy limit (and multipart part size) so tests can exercise the
    /// `UploadPartCopy` path with small objects.
    #[cfg(test)]
    pub(crate) fn with_max_single_copy_size(mut self, max_single_copy_size: u64) -> Self {
        self.max_single_copy_size = max_single_copy_size;
        self
    }

    fn object_url(&self, name: &str, query: &[(&str, &str)]) -> Result<reqwest::Url> {
        let virtual_host = s3utils::is_virtual_host_supported(&self.endpoint, &self.bucket);
        let host = s3utils::target_host(&self.endpoint, &self.region, false);
        let escaped = path_escape(name);
        let mut url = if virtual_host {
            format!(
                "{}://{}.{host}/{escaped}",
                self.endpoint.scheme, self.bucket
            )
        } else {
            format!(
                "{}://{host}/{}/{escaped}",
                self.endpoint.scheme, self.bucket
            )
        };
        if name.is_empty() && !virtual_host {
            url = format!("{}://{host}/{}/", self.endpoint.scheme, self.bucket);
        }
        let mut url = reqwest::Url::parse(&url)?;
        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in query {
                pairs.append_pair(key, value);
            }
        }
        Ok(url)
    }

    async fn send(
        &self,
        method: reqwest::Method,
        url: reqwest::Url,
        extra_headers: &[(&str, String)],
    ) -> Result<reqwest::Response> {
        let mut headers = reqwest::header::HeaderMap::new();
        for (name, value) in extra_headers {
            headers.insert(
                reqwest::header::HeaderName::from_bytes(name.as_bytes())?,
                reqwest::header::HeaderValue::from_str(value)?,
            );
        }
        sign_parts(
            &method,
            &url,
            &mut headers,
            &[],
            &self.credentials,
            &self.region,
            "s3",
            chrono::Utc::now(),
            true,
        )
        .map_err(|err| anyhow!(err))?;
        Ok(self
            .http
            .request(method, url)
            .headers(headers)
            .send()
            .await?)
    }

    async fn checked(&self, response: reqwest::Response) -> Result<reqwest::Response> {
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let body = response.text().await.unwrap_or_default();
        Err(anyhow!(
            "S3 request failed with status {status}: {}",
            body.trim()
        ))
    }

    /// `List(Prefix, Recursive, Versioned)`: every version and delete marker under `prefix/`.
    pub async fn list_versions(&self, prefix: &str) -> Result<Vec<Version>> {
        Ok(self.list_versions_page_loop(prefix, "").await?.0)
    }

    /// `List(Prefix, Versioned)` without `Recursive`: the object names and the common prefixes
    /// directly under `prefix/`, from a `ListObjectVersions` that also sees delete-marked
    /// objects.
    pub async fn list_dir_versions(&self, prefix: &str) -> Result<DirListing> {
        let (versions, prefixes) = self.list_versions_page_loop(prefix, "/").await?;
        let mut objects: Vec<String> = Vec::new();
        for version in versions {
            if !objects.contains(&version.object_name) {
                objects.push(version.object_name);
            }
        }
        Ok(DirListing { objects, prefixes })
    }

    async fn list_versions_page_loop(
        &self,
        prefix: &str,
        delimiter: &str,
    ) -> Result<(Vec<Version>, Vec<String>)> {
        let prefix = if prefix.is_empty() || prefix.ends_with('/') {
            prefix.to_string()
        } else {
            format!("{prefix}/")
        };
        let mut versions = Vec::new();
        let mut prefixes: Vec<String> = Vec::new();
        let mut key_marker = String::new();
        let mut version_marker = String::new();
        loop {
            let mut query = vec![("versions", ""), ("prefix", prefix.as_str())];
            if !delimiter.is_empty() {
                query.push(("delimiter", delimiter));
            }
            if !key_marker.is_empty() {
                query.push(("key-marker", key_marker.as_str()));
            }
            if !version_marker.is_empty() {
                query.push(("version-id-marker", version_marker.as_str()));
            }
            let url = self.object_url("", &query)?;
            let response = self.send(reqwest::Method::GET, url, &[]).await?;
            let body = self.checked(response).await?.text().await?;
            for (tag, is_delete_marker) in [("Version", false), ("DeleteMarker", true)] {
                for element in xml_elements(&body, tag) {
                    versions.push(parse_version(element, is_delete_marker)?);
                }
            }
            for element in xml_elements(&body, "CommonPrefixes") {
                if let Some(common) = xml_text(element, "Prefix") {
                    if !prefixes.contains(&common) {
                        prefixes.push(common);
                    }
                }
            }
            if xml_text(&body, "IsTruncated").as_deref() != Some("true") {
                break;
            }
            key_marker = xml_text(&body, "NextKeyMarker").unwrap_or_default();
            version_marker = xml_text(&body, "NextVersionIdMarker").unwrap_or_default();
            if key_marker.is_empty() && version_marker.is_empty() {
                return Err(anyhow!(
                    "truncated S3 version listing without a continuation marker"
                ));
            }
        }
        Ok((versions, prefixes))
    }

    /// `Get` with an optional version ID (empty means the current version).
    pub async fn get(&self, name: &str, version_id: &str) -> Result<Bytes> {
        let query: Vec<(&str, &str)> = if version_id.is_empty() {
            Vec::new()
        } else {
            vec![("versionId", version_id)]
        };
        let url = self.object_url(name, &query)?;
        let response = self.send(reqwest::Method::GET, url, &[]).await?;
        Ok(self.checked(response).await?.bytes().await?)
    }

    /// `RestoreVersion`: server-side copies a non-current version over the current one; objects
    /// above the single-copy limit (5 GiB) use a multipart `UploadPartCopy`.
    pub async fn restore_version(&self, name: &str, info: &VersionInfo) -> Result<()> {
        if info.is_delete_marker {
            return Err(anyhow!("delete markers are not restorable"));
        }
        if info.is_current {
            return Err(anyhow!("a current version does not need to be restored"));
        }
        self.copier
            .server_side_copy_with_limit(
                name,
                &self.copier,
                name,
                &info.version_id,
                self.max_single_copy_size,
            )
            .await
            .map_err(|err| anyhow!("S3 copy failed: {err}"))
    }

    /// `Delete` of one specific version or delete marker.
    pub async fn delete_version(&self, name: &str, version_id: &str) -> Result<()> {
        let url = self.object_url(name, &[("versionId", version_id)])?;
        let response = self.send(reqwest::Method::DELETE, url, &[]).await?;
        self.checked(response).await?;
        Ok(())
    }
}

fn path_escape(name: &str) -> String {
    let mut out = String::new();
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'/') {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            out.push(char::from(b"0123456789ABCDEF"[(byte & 15) as usize]));
        }
    }
    out
}

fn xml_elements<'a>(body: &'a str, tag: &str) -> Vec<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = body;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else {
            break;
        };
        out.push(&after[..end]);
        rest = &after[end + close.len()..];
    }
    out
}

fn xml_text(element: &str, tag: &str) -> Option<String> {
    xml_elements(element, tag)
        .first()
        .map(|text| xml_unescape(text))
}

fn xml_unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn parse_version(element: &str, is_delete_marker: bool) -> Result<Version> {
    let field = |tag: &str| {
        xml_text(element, tag).ok_or_else(|| anyhow!("S3 version listing entry is missing {tag}"))
    };
    let modified = chrono::DateTime::parse_from_rfc3339(&field("LastModified")?)
        .map_err(|err| anyhow!("invalid LastModified in S3 version listing: {err}"))?;
    let size = if is_delete_marker {
        0
    } else {
        field("Size")?
            .parse::<i64>()
            .map_err(|err| anyhow!("invalid Size in S3 version listing: {err}"))?
    };
    let nanos = modified.timestamp_nanos_opt().unwrap_or_default();
    let last_modified = if nanos >= 0 {
        UNIX_EPOCH + std::time::Duration::from_nanos(nanos as u64)
    } else {
        SystemTime::UNIX_EPOCH - std::time::Duration::from_nanos(nanos.unsigned_abs())
    };
    let version_id = field("VersionId")?;
    Ok(Version {
        object_name: field("Key")?,
        last_modified,
        size,
        info: VersionInfo {
            version_id,
            is_current: field("IsLatest")? == "true",
            is_delete_marker,
        },
    })
}

/// In-memory versioned S3 used by the `blocks undelete` tests.
#[cfg(test)]
pub(crate) mod mock {
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::sync::{Arc, Mutex};

    pub(crate) struct Entry {
        pub version_id: String,
        pub delete_marker: bool,
        pub body: Vec<u8>,
        pub modified: i64,
    }

    #[derive(Default)]
    pub(crate) struct State {
        pub objects: BTreeMap<String, Vec<Entry>>,
        pub log: Vec<String>,
        pub page_size: usize,
        pub fail_part: Option<u64>,
        pub uploads: std::collections::HashMap<String, (String, BTreeMap<u64, Vec<u8>>)>,
        counter: u64,
    }

    pub(crate) struct MockS3 {
        pub endpoint: String,
        pub state: Arc<Mutex<State>>,
    }

    impl MockS3 {
        pub(crate) fn start(bucket: &str, page_size: usize) -> Self {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = listener.local_addr().unwrap().to_string();
            let state = Arc::new(Mutex::new(State {
                page_size,
                ..Default::default()
            }));
            let thread_state = Arc::clone(&state);
            let bucket = bucket.to_string();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(stream) = stream else { return };
                    let state = Arc::clone(&thread_state);
                    let bucket = bucket.clone();
                    std::thread::spawn(move || serve(stream, &bucket, &state));
                }
            });
            Self { endpoint, state }
        }

        pub(crate) fn put(&self, key: &str, body: &[u8], modified: i64) {
            self.push(key, false, body.to_vec(), modified);
        }

        pub(crate) fn put_delete_marker(&self, key: &str, modified: i64) {
            self.push(key, true, Vec::new(), modified);
        }

        fn push(&self, key: &str, delete_marker: bool, body: Vec<u8>, modified: i64) {
            let mut state = self.state.lock().unwrap();
            state.counter += 1;
            let version_id = format!("v{}", state.counter);
            state
                .objects
                .entry(key.to_string())
                .or_default()
                .push(Entry {
                    version_id,
                    delete_marker,
                    body,
                    modified,
                });
        }

        pub(crate) fn current(&self, key: &str) -> Option<Vec<u8>> {
            let state = self.state.lock().unwrap();
            let latest = state.objects.get(key)?.last()?;
            (!latest.delete_marker).then(|| latest.body.clone())
        }

        pub(crate) fn mutations(&self) -> Vec<String> {
            self.state
                .lock()
                .unwrap()
                .log
                .iter()
                .filter(|line| !line.starts_with("GET") && !line.starts_with("HEAD"))
                .cloned()
                .collect()
        }
    }

    fn percent_decode(text: &str) -> String {
        let bytes = text.as_bytes();
        let mut out = Vec::new();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 2 < bytes.len() {
                if let Ok(value) = u8::from_str_radix(&text[i + 1..i + 3], 16) {
                    out.push(value);
                    i += 3;
                    continue;
                }
            }
            out.push(bytes[i]);
            i += 1;
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    fn respond(stream: &mut std::net::TcpStream, status: &str, content_type: &str, body: &[u8]) {
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(head.as_bytes());
        let _ = stream.write_all(body);
        let _ = stream.flush();
    }

    fn decode_aws_chunked(body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut i = 0;
        while i < body.len() {
            let line_end = body[i..].windows(2).position(|w| w == b"\r\n").unwrap() + i;
            let header = std::str::from_utf8(&body[i..line_end]).unwrap();
            let size = usize::from_str_radix(header.split(';').next().unwrap(), 16).unwrap();
            let start = line_end + 2;
            out.extend_from_slice(&body[start..start + size]);
            i = start + size + 2;
            if size == 0 {
                break;
            }
        }
        out
    }

    fn serve(mut stream: std::net::TcpStream, bucket: &str, state: &Mutex<State>) {
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 4096];
        let end = loop {
            match stream.read(&mut chunk) {
                Ok(0) | Err(_) => return,
                Ok(read) => buffer.extend_from_slice(&chunk[..read]),
            }
            if let Some(pos) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
        };
        let head = String::from_utf8_lossy(&buffer[..end]).into_owned();
        let content_length = head
            .split("\r\n")
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
            .and_then(|(_, value)| value.trim().parse::<usize>().ok())
            .unwrap_or(0);
        while buffer.len() < end + 4 + content_length {
            match stream.read(&mut chunk) {
                Ok(0) | Err(_) => return,
                Ok(read) => buffer.extend_from_slice(&chunk[..read]),
            }
        }
        let mut lines = head.split("\r\n");
        let mut request_line = lines.next().unwrap_or_default().split_whitespace();
        let method = request_line.next().unwrap_or_default().to_string();
        let target = request_line.next().unwrap_or_default().to_string();
        let headers: Vec<(String, String)> = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
            .collect();
        let header = |name: &str| {
            headers
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.clone())
        };
        let authorized = header("authorization").is_some_and(|auth| {
            auth.starts_with("AWS4-HMAC-SHA256 Credential=") && auth.contains("/s3/aws4_request")
        }) && header("x-amz-content-sha256").is_some()
            && header("x-amz-date").is_some();
        if !authorized {
            respond(
                &mut stream,
                "403 Forbidden",
                "text/plain",
                b"missing SigV4 signature",
            );
            return;
        }
        let (raw_path, raw_query) = target.split_once('?').unwrap_or((target.as_str(), ""));
        let query: Vec<(String, String)> = url::form_urlencoded::parse(raw_query.as_bytes())
            .into_owned()
            .collect();
        let param = |name: &str| {
            query
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
        };
        let path = percent_decode(raw_path);
        let Some(key) = path.strip_prefix(&format!("/{bucket}/")) else {
            respond(&mut stream, "404 Not Found", "text/plain", b"NoSuchBucket");
            return;
        };
        let mut state = state.lock().unwrap();
        let detail = match (method.as_str(), param("partNumber"), param("uploadId")) {
            ("PUT", Some(part), _) => format!(
                " part={part} range={}",
                header("x-amz-copy-source-range").unwrap_or_default()
            ),
            ("POST", _, Some(_)) => " complete".to_string(),
            ("POST", _, _) => " initiate".to_string(),
            ("DELETE", _, Some(_)) => " abort".to_string(),
            _ => String::new(),
        };
        let line = format!(
            "{method} {key} {}{detail}",
            param("versionId").unwrap_or_default()
        );
        state.log.push(line);

        if method == "GET" && query.iter().any(|(k, _)| k == "versions") {
            let prefix = param("prefix").unwrap_or_default();
            let delimiter = param("delimiter").unwrap_or_default();
            let mut common_prefixes: Vec<String> = Vec::new();
            let mut items: Vec<(String, String, bool, i64, usize, bool)> = Vec::new();
            for (name, entries) in &state.objects {
                if !name.starts_with(&prefix) {
                    continue;
                }
                if !delimiter.is_empty() {
                    let rest = &name[prefix.len()..];
                    if let Some(index) = rest.find(&delimiter) {
                        let common = format!("{prefix}{}", &rest[..index + delimiter.len()]);
                        if !common_prefixes.contains(&common) {
                            common_prefixes.push(common);
                        }
                        continue;
                    }
                }
                for (index, entry) in entries.iter().enumerate().rev() {
                    items.push((
                        name.clone(),
                        entry.version_id.clone(),
                        entry.delete_marker,
                        entry.modified,
                        entry.body.len(),
                        index == entries.len() - 1,
                    ));
                }
            }
            if let Some(key_marker) = param("key-marker") {
                let version_marker = param("version-id-marker").unwrap_or_default();
                if let Some(pos) = items
                    .iter()
                    .position(|item| item.0 == key_marker && item.1 == version_marker)
                {
                    items.drain(..=pos);
                }
            }
            let page = if state.page_size == 0 {
                1000
            } else {
                state.page_size
            };
            let truncated = items.len() > page;
            items.truncate(page);
            let mut xml = String::from("<ListVersionsResult>");
            xml.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
            if param("key-marker").is_none() {
                for common in &common_prefixes {
                    xml.push_str(&format!(
                        "<CommonPrefixes><Prefix>{common}</Prefix></CommonPrefixes>"
                    ));
                }
            }
            if truncated {
                let last = items.last().unwrap();
                xml.push_str(&format!(
                    "<NextKeyMarker>{}</NextKeyMarker><NextVersionIdMarker>{}</NextVersionIdMarker>",
                    last.0, last.1
                ));
            }
            for (name, version_id, delete_marker, modified, size, latest) in items {
                let modified = chrono::DateTime::from_timestamp(modified, 0)
                    .unwrap()
                    .format("%Y-%m-%dT%H:%M:%S.000Z");
                let tag = if delete_marker {
                    "DeleteMarker"
                } else {
                    "Version"
                };
                xml.push_str(&format!(
                    "<{tag}><Key>{name}</Key><VersionId>{version_id}</VersionId><IsLatest>{latest}</IsLatest><LastModified>{modified}</LastModified>"
                ));
                if !delete_marker {
                    xml.push_str(&format!("<Size>{size}</Size>"));
                }
                xml.push_str(&format!("</{tag}>"));
            }
            xml.push_str("</ListVersionsResult>");
            respond(&mut stream, "200 OK", "application/xml", xml.as_bytes());
            return;
        }

        if method == "GET" && param("list-type").is_some() {
            let prefix = param("prefix").unwrap_or_default();
            let mut xml = String::from(
                "<ListBucketResult><Name>bucket</Name><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>",
            );
            for (name, entries) in &state.objects {
                let Some(latest) = entries.last().filter(|e| !e.delete_marker) else {
                    continue;
                };
                if name.starts_with(&prefix) {
                    xml.push_str(&format!(
                        "<Contents><Key>{name}</Key><LastModified>2006-01-02T15:04:05.000Z</LastModified><Size>{}</Size></Contents>",
                        latest.body.len()
                    ));
                }
            }
            xml.push_str("</ListBucketResult>");
            respond(&mut stream, "200 OK", "application/xml", xml.as_bytes());
            return;
        }

        match method.as_str() {
            "HEAD" => {
                let entries = state.objects.get(key);
                let entry = entries.and_then(|entries| match param("versionId") {
                    Some(id) => entries.iter().find(|e| e.version_id == id),
                    None => entries.last(),
                });
                let head = match entry {
                    Some(entry) if entry.delete_marker => "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
                    Some(entry) => format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/octet-stream\r\nLast-Modified: Mon, 02 Jan 2006 15:04:05 GMT\r\nETag: \"etag\"\r\nx-amz-tagging-count: 0\r\nConnection: close\r\n\r\n",
                        entry.body.len()
                    ),
                    None => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
                };
                let _ = stream.write_all(head.as_bytes());
            }
            "POST" if param("uploads").is_some() => {
                state.counter += 1;
                let upload_id = format!("upload-{}", state.counter);
                state
                    .uploads
                    .insert(upload_id.clone(), (key.to_string(), BTreeMap::new()));
                let xml = format!("<InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{key}</Key><UploadId>{upload_id}</UploadId></InitiateMultipartUploadResult>");
                respond(&mut stream, "200 OK", "application/xml", xml.as_bytes());
            }
            "POST" => {
                let Some((_, parts)) = param("uploadId").and_then(|id| state.uploads.remove(&id))
                else {
                    respond(
                        &mut stream,
                        "404 Not Found",
                        "application/xml",
                        b"<Error><Code>NoSuchUpload</Code></Error>",
                    );
                    return;
                };
                state.counter += 1;
                let version_id = format!("v{}", state.counter);
                let modified = 1_000_000 + state.counter as i64;
                state
                    .objects
                    .entry(key.to_string())
                    .or_default()
                    .push(Entry {
                        version_id,
                        delete_marker: false,
                        body: parts.into_values().flatten().collect(),
                        modified,
                    });
                let xml = format!("<CompleteMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{key}</Key><ETag>&quot;done&quot;</ETag></CompleteMultipartUploadResult>");
                respond(&mut stream, "200 OK", "application/xml", xml.as_bytes());
            }
            "GET" => {
                let entries = state.objects.get(key);
                let entry = entries.and_then(|entries| match param("versionId") {
                    Some(id) => entries.iter().find(|e| e.version_id == id),
                    None => entries.last(),
                });
                match entry {
                    Some(entry) if entry.delete_marker && param("versionId").is_none() => respond(
                        &mut stream,
                        "404 Not Found",
                        "application/xml",
                        b"<Error><Code>NoSuchKey</Code></Error>",
                    ),
                    Some(entry) if entry.delete_marker => respond(
                        &mut stream,
                        "405 Method Not Allowed",
                        "application/xml",
                        b"<Error><Code>MethodNotAllowed</Code></Error>",
                    ),
                    Some(entry) => respond(
                        &mut stream,
                        "200 OK",
                        "application/octet-stream",
                        &entry.body,
                    ),
                    None => respond(
                        &mut stream,
                        "404 Not Found",
                        "application/xml",
                        b"<Error><Code>NoSuchKey</Code></Error>",
                    ),
                }
            }
            "PUT" => {
                let Some(source) = header("x-amz-copy-source") else {
                    let mut body = buffer[end + 4..end + 4 + content_length].to_vec();
                    if header("x-amz-content-sha256").as_deref()
                        == Some("STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
                    {
                        body = decode_aws_chunked(&body);
                    }
                    state.counter += 1;
                    let version_id = format!("v{}", state.counter);
                    let modified = 1_000_000 + state.counter as i64;
                    state
                        .objects
                        .entry(key.to_string())
                        .or_default()
                        .push(Entry {
                            version_id,
                            delete_marker: false,
                            body,
                            modified,
                        });
                    respond(&mut stream, "200 OK", "text/plain", b"");
                    return;
                };
                let source = percent_decode(&source);
                let (source_path, source_query) =
                    source.split_once('?').unwrap_or((source.as_str(), ""));
                let source_key = source_path
                    .strip_prefix(&format!("/{bucket}/"))
                    .unwrap_or(source_path)
                    .to_string();
                let version = source_query
                    .strip_prefix("versionId=")
                    .unwrap_or_default()
                    .to_string();
                let body = state
                    .objects
                    .get(&source_key)
                    .and_then(|entries| {
                        if version.is_empty() {
                            entries.last()
                        } else {
                            entries.iter().find(|e| e.version_id == version)
                        }
                    })
                    .filter(|e| !e.delete_marker)
                    .map(|e| e.body.clone());
                let Some(mut body) = body else {
                    respond(
                        &mut stream,
                        "404 Not Found",
                        "application/xml",
                        b"<Error><Code>NoSuchVersion</Code></Error>",
                    );
                    return;
                };
                if let Some(part) = param("partNumber") {
                    let part: u64 = part.parse().unwrap();
                    if state.fail_part == Some(part) {
                        respond(
                            &mut stream,
                            "403 Forbidden",
                            "application/xml",
                            b"<Error><Code>AccessDenied</Code><Message>denied</Message></Error>",
                        );
                        return;
                    }
                    if let Some(range) = header("x-amz-copy-source-range") {
                        let (start, end) =
                            range.trim_start_matches("bytes=").split_once('-').unwrap();
                        body = body
                            [start.parse::<usize>().unwrap()..=end.parse::<usize>().unwrap()]
                            .to_vec();
                    }
                    let Some((_, parts)) =
                        param("uploadId").and_then(|id| state.uploads.get_mut(&id))
                    else {
                        respond(
                            &mut stream,
                            "404 Not Found",
                            "application/xml",
                            b"<Error><Code>NoSuchUpload</Code></Error>",
                        );
                        return;
                    };
                    parts.insert(part, body);
                    let xml = format!(
                        "<CopyPartResult><ETag>&quot;part-{part}&quot;</ETag></CopyPartResult>"
                    );
                    respond(&mut stream, "200 OK", "application/xml", xml.as_bytes());
                    return;
                }
                state.counter += 1;
                let version_id = format!("v{}", state.counter);
                let modified = 1_000_000 + state.counter as i64;
                state
                    .objects
                    .entry(key.to_string())
                    .or_default()
                    .push(Entry {
                        version_id,
                        delete_marker: false,
                        body,
                        modified,
                    });
                respond(
                    &mut stream,
                    "200 OK",
                    "application/xml",
                    b"<CopyObjectResult></CopyObjectResult>",
                );
            }
            "DELETE" => {
                if let Some(upload_id) = param("uploadId") {
                    state.uploads.remove(&upload_id);
                    respond(&mut stream, "204 No Content", "text/plain", b"");
                    return;
                }
                match param("versionId") {
                    Some(id) => {
                        if let Some(entries) = state.objects.get_mut(key) {
                            entries.retain(|e| e.version_id != id);
                        }
                    }
                    None => {
                        state.counter += 1;
                        let version_id = format!("v{}", state.counter);
                        let modified = 1_000_000 + state.counter as i64;
                        state
                            .objects
                            .entry(key.to_string())
                            .or_default()
                            .push(Entry {
                                version_id,
                                delete_marker: true,
                                body: Vec::new(),
                                modified,
                            });
                    }
                }
                respond(&mut stream, "204 No Content", "text/plain", b"");
            }
            _ => respond(&mut stream, "405 Method Not Allowed", "text/plain", b""),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::mock::MockS3;
    use super::*;

    fn client(mock: &MockS3) -> S3Versions {
        S3Versions::new(&S3VersionsConfig {
            bucket_name: "bkt".to_string(),
            endpoint: mock.endpoint.clone(),
            region: String::new(),
            secure: false,
            access_key_id: "AKIDEXAMPLE".to_string(),
            secret_access_key: "secret".to_string(),
        })
        .unwrap()
    }

    fn log_of(mock: &MockS3) -> Vec<String> {
        mock.state.lock().unwrap().log.clone()
    }

    #[tokio::test]
    async fn lists_every_version_and_delete_marker_across_pages() {
        let mock = MockS3::start("bkt", 2);
        mock.put("t/b/index", b"12345", 10);
        mock.put_delete_marker("t/b/index", 30);
        mock.put("t/b/meta.json", b"{}", 10);
        mock.put("t/b/chunks/000001", b"1234567", 10);
        mock.put_delete_marker("t/b/chunks/000001", 30);
        mock.put("t/other/index", b"x", 10);
        let versions = client(&mock).list_versions("t/b").await.unwrap();
        assert_eq!(5, versions.len(), "{versions:?}");
        let index: Vec<_> = versions
            .iter()
            .filter(|v| v.object_name == "t/b/index")
            .collect();
        assert_eq!(2, index.len());
        let marker = index.iter().find(|v| v.info.is_delete_marker).unwrap();
        assert!(marker.info.is_current);
        let live = index.iter().find(|v| !v.info.is_delete_marker).unwrap();
        assert!(!live.info.is_current);
        assert_eq!(5, live.size);
        assert!(marker.last_modified > live.last_modified);
    }

    #[tokio::test]
    async fn reads_historic_versions_and_restores_them() {
        let mock = MockS3::start("bkt", 0);
        mock.put("t/b/index", b"old", 10);
        mock.put_delete_marker("t/b/index", 30);
        let store = client(&mock);
        assert!(
            store.get("t/b/index", "").await.is_err(),
            "current is a delete marker"
        );
        let versions = store.list_versions("t/b").await.unwrap();
        let live = versions.iter().find(|v| !v.info.is_delete_marker).unwrap();
        let marker = versions.iter().find(|v| v.info.is_delete_marker).unwrap();
        assert_eq!(
            b"old".as_slice(),
            store
                .get("t/b/index", &live.info.version_id)
                .await
                .unwrap()
                .as_ref()
        );
        assert!(store
            .restore_version("t/b/index", &marker.info)
            .await
            .is_err());
        store
            .restore_version("t/b/index", &live.info)
            .await
            .unwrap();
        assert_eq!(Some(b"old".to_vec()), mock.current("t/b/index"));
    }

    #[tokio::test]
    async fn deleting_a_delete_marker_version_exposes_the_previous_version() {
        let mock = MockS3::start("bkt", 0);
        mock.put("t/b/meta.json", b"{}", 10);
        mock.put_delete_marker("t/b/meta.json", 30);
        let store = client(&mock);
        let versions = store.list_versions("t/b").await.unwrap();
        let marker = versions.iter().find(|v| v.info.is_delete_marker).unwrap();
        store
            .delete_version(&marker.object_name, &marker.info.version_id)
            .await
            .unwrap();
        assert_eq!(Some(b"{}".to_vec()), mock.current("t/b/meta.json"));
    }

    #[tokio::test]
    async fn unsigned_or_unreachable_requests_are_errors() {
        let mock = MockS3::start("bkt", 0);
        let mut store = client(&mock);
        store.bucket = "other".to_string();
        assert!(store.list_versions("t").await.is_err());
    }

    #[tokio::test]
    async fn restores_within_the_single_copy_limit_with_one_copy_object() {
        let mock = MockS3::start("bkt", 0);
        mock.put("t/b/index", b"0123456789", 10);
        mock.put_delete_marker("t/b/index", 30);
        let store = client(&mock).with_max_single_copy_size(10);
        let live = store
            .list_versions("t/b")
            .await
            .unwrap()
            .into_iter()
            .find(|v| !v.info.is_delete_marker)
            .unwrap();
        store
            .restore_version("t/b/index", &live.info)
            .await
            .unwrap();
        assert_eq!(Some(b"0123456789".to_vec()), mock.current("t/b/index"));
        assert_eq!(1, mock.mutations().len(), "{:?}", log_of(&mock));
    }

    #[tokio::test]
    async fn restores_above_the_single_copy_limit_with_multipart_upload_part_copy() {
        let mock = MockS3::start("bkt", 0);
        let body: Vec<u8> = (0..25u8).collect();
        mock.put("t/b/chunks/000001", &body, 10);
        mock.put_delete_marker("t/b/chunks/000001", 30);
        let store = client(&mock).with_max_single_copy_size(10);
        let live = store
            .list_versions("t/b")
            .await
            .unwrap()
            .into_iter()
            .find(|v| !v.info.is_delete_marker)
            .unwrap();
        store
            .restore_version("t/b/chunks/000001", &live.info)
            .await
            .unwrap();
        assert_eq!(Some(body), mock.current("t/b/chunks/000001"));
        let version = &live.info.version_id;
        let mutations: Vec<String> = mock.mutations();
        assert_eq!(
            vec![
                "POST t/b/chunks/000001  initiate".to_string(),
                "PUT t/b/chunks/000001  part=1 range=bytes=0-9".to_string(),
                "PUT t/b/chunks/000001  part=2 range=bytes=10-19".to_string(),
                "PUT t/b/chunks/000001  part=3 range=bytes=20-24".to_string(),
                "POST t/b/chunks/000001  complete".to_string(),
            ],
            mutations,
            "source version {version}"
        );
        assert!(
            log_of(&mock)
                .iter()
                .any(|line| line.starts_with("HEAD t/b/chunks/000001 ")
                    && line.contains(version.as_str())),
            "the source version is stat-ed first: {:?}",
            log_of(&mock)
        );
    }

    #[tokio::test]
    async fn a_failed_part_copy_aborts_the_multipart_upload_and_restores_nothing() {
        let mock = MockS3::start("bkt", 0);
        mock.put("t/b/chunks/000001", &[7u8; 25], 10);
        mock.put_delete_marker("t/b/chunks/000001", 30);
        mock.state.lock().unwrap().fail_part = Some(2);
        let store = client(&mock).with_max_single_copy_size(10);
        let live = store
            .list_versions("t/b")
            .await
            .unwrap()
            .into_iter()
            .find(|v| !v.info.is_delete_marker)
            .unwrap();
        let err = store
            .restore_version("t/b/chunks/000001", &live.info)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.starts_with("S3 copy failed:") && err.contains("denied"),
            "{err}"
        );
        assert!(mock.current("t/b/chunks/000001").is_none());
        assert_eq!(
            Some("DELETE t/b/chunks/000001  abort"),
            mock.mutations().last().map(String::as_str),
            "{:?}",
            mock.mutations()
        );
        assert!(mock.state.lock().unwrap().uploads.is_empty());
    }

    #[tokio::test]
    async fn dir_listing_sees_prefixes_of_objects_that_only_exist_as_delete_markers() {
        let mock = MockS3::start("bkt", 2);
        mock.put("tenant-a/block-1/meta.json", b"{}", 10);
        mock.put_delete_marker("tenant-a/block-1/meta.json", 30);
        mock.put("tenant-a/block-2/index", b"x", 10);
        mock.put_delete_marker("tenant-a/block-2/index", 30);
        mock.put("tenant-b/bucket-index.json.gz", b"x", 10);
        mock.put("loose-object", b"x", 10);
        let store = client(&mock);
        let root = store.list_dir_versions("").await.unwrap();
        assert_eq!(vec!["loose-object".to_string()], root.objects);
        assert_eq!(
            vec!["tenant-a/".to_string(), "tenant-b/".to_string()],
            root.prefixes
        );
        let tenant = store.list_dir_versions("tenant-a").await.unwrap();
        assert!(tenant.objects.is_empty());
        assert_eq!(
            vec![
                "tenant-a/block-1/".to_string(),
                "tenant-a/block-2/".to_string()
            ],
            tenant.prefixes
        );
    }
}
