//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/bucket_validation.go.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{anyhow, Result};
use mimir_config::BucketConfig;
use mimir_storage::bucket::BucketClient;

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

use super::blocks::list::block_on;


pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let object_count = if ctx.has("object-count") {
        ctx.int("object-count")
    } else {
        2000
    };
    let report_every = if ctx.has("report-every") {
        ctx.int("report-every")
    } else {
        100
    };
    let test_runs = if ctx.has("test-runs") {
        ctx.int("test-runs")
    } else {
        1
    };
    let prefix = if ctx.has("prefix") {
        ctx.flag("prefix").to_string()
    } else {
        "tenant".to_string()
    };
    let retries = if ctx.has("retries-on-error") {
        ctx.int("retries-on-error")
    } else {
        3
    };
    let bucket_config = ctx.flag("bucket-config").to_string();
    let logger = ValidationLogger::new(ctx);

    if ctx.bool("bucket-config-help") {
        print_bucket_config_help();
        return Ok(());
    }

    let cfg = parse_bucket_config(&bucket_config)
        .map_err(|err| anyhow!("error when parsing bucket config: {err}"))?;
    let mut object_names = BTreeMap::new();
    for object_idx in 0..object_count {
        object_names.insert(format!("{prefix}/{object_idx:05X}/"), "testfile");
    }
    let object_content = "testData";
    let bucket = retrying_bucket(cfg, retries, "testClient")
        .map_err(|err| anyhow!("failed to create the bucket client: {err}"))?;

    block_on(async {
        for test_run in 0..test_runs {
            upload_test_objects(
                &bucket,
                &object_names,
                "",
                "creating test objects",
                object_count,
                report_every,
                &logger,
            )
            .await
            .map_err(|err| anyhow!("error when uploading test data: {err}"))?;
            upload_test_objects(
                &bucket,
                &object_names,
                object_content,
                "overwriting test objects",
                object_count,
                report_every,
                &logger,
            )
            .await
            .map_err(|err| anyhow!("error when overwriting test data: {err}"))?;
            validate_test_objects(
                &bucket,
                &object_names,
                &prefix,
                object_content,
                object_count,
                report_every,
                &logger,
            )
            .await
            .map_err(|err| anyhow!("error when validating test data: {err}"))?;
            delete_test_objects(
                &bucket,
                &object_names,
                &prefix,
                object_count,
                report_every,
                &logger,
            )
            .await
            .map_err(|err| anyhow!("error when deleting test data: {err}"))?;
            logger.info(&[("", (test_run + 1).to_string())]);
        }
        Ok::<(), anyhow::Error>(())
    })
}

fn print_bucket_config_help() {
    eprint!("{BUCKET_CONFIG_HELP}");
}

const BUCKET_CONFIG_HELP: &str = "\nThe following help text describes the arguments\nwhich may be specified in the string that gets\npassed to \"-bucket-config\".\n\nExample:\nmimirtool bucket-validation --bucket-config='-backend=s3 -s3.endpoint=localhost:9000 -s3.bucket-name=example-bucket'\n\nUsage of bucket-config:\n  -azure.account-key value\n    	Azure storage account key. If unset, Azure managed identities will be used for authentication instead.\n  -azure.account-name string\n    	Azure storage account name\n  -azure.connection-string connection-string\n    	If connection-string is set, the value of `endpoint-suffix` will not be used. Use this method over `account-key` if you need to authenticate via a SAS token. Or if you use the Azurite emulator.\n  -azure.container-name string\n    	Azure storage container name\n  -azure.endpoint-suffix string\n    	Azure storage endpoint suffix without schema. The account name will be prefixed to this value to create the FQDN. If set to empty string, default endpoint suffix is used.\n  -azure.expect-continue-timeout duration\n    	The time to wait for a server's first response headers after fully writing the request headers if the request has an Expect header. Set to 0 to send the request body immediately. (default 1s)\n  -azure.http.force-attempt-http2\n    	If enabled, the HTTP client attempts HTTP/2 for HTTPS connections. Without this option, a client with a custom TLS configuration uses HTTP/1.1.\n  -azure.http.idle-conn-timeout duration\n    	The time an idle connection remains idle before closing. (default 1m30s)\n  -azure.http.insecure-skip-verify\n    	If the client connects to object storage via HTTPS and this option is enabled, the client accepts any certificate and hostname.\n  -azure.http.response-header-timeout duration\n    	The amount of time the client waits for a server's response headers. (default 2m0s)\n  -azure.http.tls-ca-path string\n    	Path to the Certificate Authority (CA) certificates to validate the server certificate. If not set, the host's root CA certificates are used.\n  -azure.http.tls-cert-path string\n    	Path to the client certificate, which is used for authenticating with the server. This setting also requires you to configure the key path.\n  -azure.http.tls-key-path string\n    	Path to the key for the client certificate. This setting also requires you to configure the client certificate.\n  -azure.http.tls-server-name string\n    	Override the expected name on the server certificate.\n  -azure.max-connections-per-host int\n    	Maximum number of connections per host. Set to 0 for no limit. The limit applies per bucket client, and a single process can create several clients for the same storage configuration, so its total connections to a host can exceed this value.\n  -azure.max-idle-connections int\n    	Maximum number of idle (keep-alive) connections across all hosts. Set to 0 for no limit. (default 100)\n  -azure.max-idle-connections-per-host int\n    	Maximum number of idle (keep-alive) connections to keep per-host. Set to 0 to use a built-in default value of 2. (default 100)\n  -azure.max-retries int\n    	Number of retries for recoverable errors (default 20)\n  -azure.tls-handshake-timeout duration\n    	Maximum time to wait for a TLS handshake. Set to 0 for no limit. (default 10s)\n  -azure.user-assigned-id string\n    	User assigned managed identity. If empty, then System assigned identity is used.\n  -backend string\n    	Backend storage to use. Supported backends are: s3, gcs, azure, swift, filesystem. (default \"filesystem\")\n  -filesystem.dir string\n    	Local filesystem storage directory.\n  -gcs.bucket-name string\n    	GCS bucket name\n  -gcs.enable-upload-retries\n    	Enable automatic retries for GCS uploads using the RetryAlways policy. Uploads will be retried on transient errors. Note: this does not guarantee idempotency. (default true)\n  -gcs.expect-continue-timeout duration\n    	The time to wait for a server's first response headers after fully writing the request headers if the request has an Expect header. Set to 0 to send the request body immediately. (default 1s)\n  -gcs.http.force-attempt-http2\n    	If enabled, the HTTP client attempts HTTP/2 for HTTPS connections. Without this option, a client with a custom TLS configuration uses HTTP/1.1.\n  -gcs.http.idle-conn-timeout duration\n    	The time an idle connection remains idle before closing. (default 1m30s)\n  -gcs.http.insecure-skip-verify\n    	If the client connects to object storage via HTTPS and this option is enabled, the client accepts any certificate and hostname.\n  -gcs.http.response-header-timeout duration\n    	The amount of time the client waits for a server's response headers. (default 2m0s)\n  -gcs.http.tls-ca-path string\n    	Path to the Certificate Authority (CA) certificates to validate the server certificate. If not set, the host's root CA certificates are used.\n  -gcs.http.tls-cert-path string\n    	Path to the client certificate, which is used for authenticating with the server. This setting also requires you to configure the key path.\n  -gcs.http.tls-key-path string\n    	Path to the key for the client certificate. This setting also requires you to configure the client certificate.\n  -gcs.http.tls-server-name string\n    	Override the expected name on the server certificate.\n  -gcs.max-connections-per-host int\n    	Maximum number of connections per host. Set to 0 for no limit. The limit applies per bucket client, and a single process can create several clients for the same storage configuration, so its total connections to a host can exceed this value.\n  -gcs.max-idle-connections int\n    	Maximum number of idle (keep-alive) connections across all hosts. Set to 0 for no limit. (default 100)\n  -gcs.max-idle-connections-per-host int\n    	Maximum number of idle (keep-alive) connections to keep per-host. Set to 0 to use a built-in default value of 2. (default 100)\n  -gcs.max-retries int\n    	Maximum number of attempts for GCS operations (0 = unlimited, 1 = no retries). Applies to both regular and upload retry modes. (default 20)\n  -gcs.service-account value\n    	JSON either from a Google Developers Console client_credentials.json file, or a Google Developers service account key. Needs to be valid JSON, not a filesystem path.\n  -gcs.tls-handshake-timeout duration\n    	Maximum time to wait for a TLS handshake. Set to 0 for no limit. (default 10s)\n  -s3.access-key-id string\n    	S3 access key ID\n  -s3.bucket-lookup-type value\n    	Bucket lookup style type, used to access bucket in S3-compatible service. Default is auto. Supported values are: auto, path, virtual-hosted.\n  -s3.bucket-name string\n    	S3 bucket name\n  -s3.dualstack-enabled\n    	When enabled, direct all AWS S3 requests to the dual-stack IPv4/IPv6 endpoint for the configured region. (default true)\n  -s3.endpoint string\n    	The S3 bucket endpoint. It could be an AWS S3 endpoint listed at https://docs.aws.amazon.com/general/latest/gr/s3.html or the address of an S3-compatible service in hostname:port format.\n  -s3.expect-continue-timeout duration\n    	The time to wait for a server's first response headers after fully writing the request headers if the request has an Expect header. Set to 0 to send the request body immediately. (default 1s)\n  -s3.http.force-attempt-http2\n    	If enabled, the HTTP client attempts HTTP/2 for HTTPS connections. Without this option, a client with a custom TLS configuration uses HTTP/1.1.\n  -s3.http.idle-conn-timeout duration\n    	The time an idle connection remains idle before closing. (default 1m30s)\n  -s3.http.insecure-skip-verify\n    	If the client connects to object storage via HTTPS and this option is enabled, the client accepts any certificate and hostname.\n  -s3.http.response-header-timeout duration\n    	The amount of time the client waits for a server's response headers. (default 2m0s)\n  -s3.http.tls-ca-path string\n    	Path to the Certificate Authority (CA) certificates to validate the server certificate. If not set, the host's root CA certificates are used.\n  -s3.http.tls-cert-path string\n    	Path to the client certificate, which is used for authenticating with the server. This setting also requires you to configure the key path.\n  -s3.http.tls-key-path string\n    	Path to the key for the client certificate. This setting also requires you to configure the client certificate.\n  -s3.http.tls-server-name string\n    	Override the expected name on the server certificate.\n  -s3.insecure\n    	If enabled, use http:// for the S3 endpoint instead of https://. This could be useful in local dev/test environments while using an S3-compatible backend storage, like Minio.\n  -s3.list-objects-version string\n    	Use a specific version of the S3 list object API. Supported values are v1 or v2. Default is unset.\n  -s3.max-connections-per-host int\n    	Maximum number of connections per host. Set to 0 for no limit. The limit applies per bucket client, and a single process can create several clients for the same storage configuration, so its total connections to a host can exceed this value.\n  -s3.max-idle-connections int\n    	Maximum number of idle (keep-alive) connections across all hosts. Set to 0 for no limit. (default 100)\n  -s3.max-idle-connections-per-host int\n    	Maximum number of idle (keep-alive) connections to keep per-host. Set to 0 to use a built-in default value of 2. (default 100)\n  -s3.native-aws-auth-enabled\n    	If enabled, it will use the default authentication methods of the AWS SDK for go based on known environment variables and known AWS config files.\n  -s3.part-size uint\n    	The minimum file size in bytes used for multipart uploads. If 0, the value is optimally computed for each object.\n  -s3.region string\n    	S3 region. If unset, the client will issue a S3 GetBucketLocation API call to autodetect it.\n  -s3.secret-access-key value\n    	S3 secret access key\n  -s3.send-content-md5\n    	If enabled, a Content-MD5 header is sent with S3 Put Object requests. Consumes more resources to compute the MD5, but may improve compatibility with object storage services that do not support checksums.\n  -s3.session-token value\n    	S3 session token\n  -s3.signature-version string\n    	The signature version to use for authenticating against S3. Supported values are: v4, v2. (default \"v4\")\n  -s3.sse.kms-encryption-context string\n    	KMS Encryption Context used for object encryption. It expects JSON formatted string.\n  -s3.sse.kms-key-id string\n    	KMS Key ID used to encrypt objects in S3\n  -s3.sse.type string\n    	Enable AWS Server Side Encryption. Supported values: SSE-KMS, SSE-S3.\n  -s3.storage-class string\n    	The S3 storage class to use, not set by default. Details can be found at https://aws.amazon.com/s3/storage-classes/. Supported values are: STANDARD, REDUCED_REDUNDANCY, STANDARD_IA, ONEZONE_IA, INTELLIGENT_TIERING, GLACIER, DEEP_ARCHIVE, OUTPOSTS, GLACIER_IR, SNOW, EXPRESS_ONEZONE, FSX_OPENZFS, FSX_ONTAP\n  -s3.sts-endpoint string\n    	Accessing S3 resources using temporary, secure credentials provided by AWS Security Token Service.\n  -s3.tls-handshake-timeout duration\n    	Maximum time to wait for a TLS handshake. Set to 0 for no limit. (default 10s)\n  -s3.trace.enabled\n    	When enabled, low-level S3 HTTP operation information is logged at the debug level.\n  -storage-prefix string\n    	Prefix for all objects stored in the backend storage. For simplicity, it may only contain digits and English alphabet letters.\n  -swift.application-credential-id string\n    	OpenStack Swift application credential id\n  -swift.application-credential-name string\n    	OpenStack Swift application credential name\n  -swift.application-credential-secret value\n    	OpenStack Swift application credential secret\n  -swift.auth-url string\n    	OpenStack Swift authentication URL\n  -swift.auth-version int\n    	OpenStack Swift authentication API version. 0 to autodetect.\n  -swift.connect-timeout duration\n    	Time after which a connection attempt is aborted. (default 10s)\n  -swift.container-name string\n    	Name of the OpenStack Swift container to put chunks in.\n  -swift.domain-id string\n    	OpenStack Swift user's domain ID.\n  -swift.domain-name string\n    	OpenStack Swift user's domain name.\n  -swift.max-retries int\n    	Max retries on requests error. (default 3)\n  -swift.password value\n    	OpenStack Swift API key.\n  -swift.project-domain-id string\n    	ID of the OpenStack Swift project's domain (v3 auth only), only needed if it differs the from user domain.\n  -swift.project-domain-name string\n    	Name of the OpenStack Swift project's domain (v3 auth only), only needed if it differs from the user domain.\n  -swift.project-id string\n    	OpenStack Swift project ID (v2,v3 auth only).\n  -swift.project-name string\n    	OpenStack Swift project name (v2,v3 auth only).\n  -swift.region-name string\n    	OpenStack Swift Region to use (v2,v3 auth only).\n  -swift.request-timeout duration\n    	Time after which an idle request is aborted. The timeout watchdog is reset each time some data is received, so the timeout triggers after X time no data is received on a request. (default 5s)\n  -swift.user-domain-id string\n    	OpenStack Swift user's domain ID.\n  -swift.user-domain-name string\n    	OpenStack Swift user's domain name.\n  -swift.user-id string\n    	OpenStack Swift user ID.\n  -swift.username string\n    	OpenStack Swift username.\n";

fn parse_bucket_config(value: &str) -> Result<BucketConfig> {
    let mut ctx = Context::new(Vec::new());
    let args: Vec<String> = if value.is_empty() {
        Vec::new()
    } else {
        value.split(' ').map(str::to_string).collect()
    };
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        let Some(flag) = arg.strip_prefix('-') else {
            return Err(anyhow!("bad flag syntax: {arg}"));
        };
        let (name, val) = match flag.split_once('=') {
            Some((name, value)) => (name.to_string(), value.to_string()),
            None => {
                index += 1;
                let value = args
                    .get(index)
                    .cloned()
                    .ok_or_else(|| anyhow!("flag needs an argument: -{flag}"))?;
                (flag.to_string(), value)
            }
        };
        ctx.set_flag(&name, &val, true);
        index += 1;
    }
    let cfg = super::blocks::bucket_config::standard_bucket_config(&ctx);
    cfg.validate().map_err(|err| anyhow!(err.to_string()))?;
    Ok(cfg)
}

struct RetryingBucket {
    inner: BucketClient,
    retries: i64,
}

impl RetryingBucket {
    async fn upload(&self, name: &str, data: Vec<u8>) -> Result<()> {
        let mut tries = 0;
        loop {
            match self.inner.upload(name, data.clone()).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    tries += 1;
                    if tries >= self.retries {
                        return Err(anyhow!(err.to_string()));
                    }
                }
            }
        }
    }

    async fn exists(&self, name: &str) -> Result<bool> {
        let mut tries = 0;
        loop {
            match self.inner.exists(name).await {
                Ok(value) => return Ok(value),
                Err(err) => {
                    tries += 1;
                    if tries >= self.retries {
                        return Err(anyhow!(err.to_string()));
                    }
                }
            }
        }
    }

    async fn iter_dir(&self, prefix: &str) -> Result<Vec<String>> {
        let mut tries = 0;
        loop {
            match self.inner.iter_dir(prefix).await {
                Ok(value) => return Ok(value),
                Err(err) => {
                    tries += 1;
                    if tries >= self.retries {
                        return Err(anyhow!(err.to_string()));
                    }
                }
            }
        }
    }

    async fn download(&self, name: &str) -> Result<Vec<u8>> {
        let mut tries = 0;
        loop {
            match self.inner.download(name).await {
                Ok(value) => return Ok(value.to_vec()),
                Err(err) => {
                    tries += 1;
                    if tries >= self.retries {
                        return Err(anyhow!(err.to_string()));
                    }
                }
            }
        }
    }

    async fn delete(&self, name: &str) -> Result<()> {
        let mut tries = 0;
        loop {
            match self.inner.delete(name).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    tries += 1;
                    if tries >= self.retries {
                        return Err(anyhow!(err.to_string()));
                    }
                }
            }
        }
    }
}

fn retrying_bucket(cfg: BucketConfig, retries: i64, component: &str) -> Result<RetryingBucket> {
    let bucket = super::blocks::bucket_config::new_bucket_client(&cfg, component)?;
    Ok(RetryingBucket {
        inner: bucket,
        retries,
    })
}

struct ValidationLogger {
    level: crate::log::Level,
}

impl ValidationLogger {
    fn new(ctx: &Context) -> Self {
        let level = match ctx.flag("log.level") {
            "" => "info",
            level => level,
        };
        Self {
            level: crate::log::Level::parse(level).unwrap_or(crate::log::Level::Info),
        }
    }

    fn info(&self, fields: &[(&str, String)]) {
        if crate::log::Level::Info < self.level {
            return;
        }
        let ts = mimir_common::logging::format_rfc3339_nano_utc(std::time::SystemTime::now());
        let mut kvs: Vec<(&str, &str)> = vec![("ts", &ts), ("level", "info")];
        kvs.extend(fields.iter().map(|(k, v)| (*k, v.as_str())));
        eprintln!(
            "{}",
            mimir_common::logging::format_logfmt_line(&kvs).trim_end_matches('\n')
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn upload_test_objects(
    bucket: &RetryingBucket,
    object_names: &BTreeMap<String, &str>,
    content: &str,
    phase: &str,
    object_count: i64,
    report_every: i64,
    logger: &ValidationLogger,
) -> Result<()> {
    let mut iteration = 0i64;
    for (dir_name, object_name) in object_names {
        report(logger, phase, iteration, object_count, report_every).await;
        iteration += 1;
        let object_path = format!("{dir_name}{object_name}");
        bucket
            .upload(&object_path, content.as_bytes().to_vec())
            .await
            .map_err(|err| anyhow!("failed to upload object ({object_path}): {err}"))?;
        let exists = bucket
            .exists(&object_path)
            .await
            .map_err(|err| anyhow!("failed to check if obj exists ({object_path}): {err}"))?;
        if !exists {
            return Err(anyhow!(
                "Expected obj {object_path} to exist, but it did not"
            ));
        }
    }
    report(logger, phase, iteration, object_count, report_every).await;
    Ok(())
}

async fn validate_test_objects(
    bucket: &RetryingBucket,
    object_names: &BTreeMap<String, &str>,
    prefix: &str,
    content: &str,
    object_count: i64,
    report_every: i64,
    logger: &ValidationLogger,
) -> Result<()> {
    logger.info(&[("phase", "listing test objects".to_string())]);
    let mut found_dirs = BTreeSet::new();
    for dir in bucket
        .iter_dir(prefix)
        .await
        .map_err(|err| anyhow!("failed to list objects: {err}"))?
    {
        found_dirs.insert(dir);
    }
    if found_dirs.len() != object_names.len() {
        return Err(anyhow!(
            "expected list to return {} directories, but it returned {}",
            object_names.len(),
            found_dirs.len()
        ));
    }
    let mut iteration = 0i64;
    for (dir_name, object_name) in object_names {
        report(
            logger,
            "validating test objects",
            iteration,
            object_count,
            report_every,
        )
        .await;
        iteration += 1;
        if !found_dirs.contains(dir_name) {
            return Err(anyhow!("expected directory did not exist ({dir_name})"));
        }
        let object_path = format!("{dir_name}{object_name}");
        let bytes = bucket
            .download(&object_path)
            .await
            .map_err(|err| anyhow!("failed to get object ({object_path}): {err}"))?;
        if bytes.as_slice() != content.as_bytes() {
            return Err(anyhow!("got invalid object content ({object_path})"));
        }
    }
    report(
        logger,
        "validating test objects",
        iteration,
        object_count,
        report_every,
    )
    .await;
    Ok(())
}

async fn delete_test_objects(
    bucket: &RetryingBucket,
    object_names: &BTreeMap<String, &str>,
    prefix: &str,
    object_count: i64,
    report_every: i64,
    logger: &ValidationLogger,
) -> Result<()> {
    let mut iteration = 0i64;
    for (dir_name, object_name) in object_names {
        report(
            logger,
            "deleting test objects",
            iteration,
            object_count,
            report_every,
        )
        .await;
        iteration += 1;
        let object_path = format!("{dir_name}{object_name}");
        let exists = bucket
            .exists(&object_path)
            .await
            .map_err(|err| anyhow!("failed to check if obj exists ({object_path}): {err}"))?;
        if !exists {
            return Err(anyhow!(
                "Expected obj {object_path} to exist, but it did not"
            ));
        }
        bucket
            .delete(&object_path)
            .await
            .map_err(|err| anyhow!("failed to delete obj ({object_path}): {err}"))?;
        let exists = bucket
            .exists(&object_path)
            .await
            .map_err(|err| anyhow!("failed to check if obj exists ({object_path}): {err}"))?;
        if exists {
            return Err(anyhow!(
                "Expected obj {object_path} to not exist, but it did"
            ));
        }
        let mut found_dir_count = 0usize;
        let mut found_deleted_dir = false;
        for dir_name_iter in bucket
            .iter_dir(prefix)
            .await
            .map_err(|err| anyhow!("failed to list objects: {err}"))?
        {
            found_dir_count += 1;
            if dir_name_iter == *object_name {
                found_deleted_dir = true;
            }
        }
        if found_deleted_dir {
            return Err(anyhow!(
                "list returned directory which is supposed to be deleted"
            ));
        }
        let expected_dir_count = object_names.len() as i64 - iteration;
        if found_dir_count as i64 != expected_dir_count {
            return Err(anyhow!(
                "expected list to return {expected_dir_count} directories, but it returned {found_dir_count}"
            ));
        }
    }
    report(
        logger,
        "deleting test objects",
        iteration,
        object_count,
        report_every,
    )
    .await;
    Ok(())
}

async fn report(
    logger: &ValidationLogger,
    phase: &str,
    completed: i64,
    total: i64,
    report_every: i64,
) {
    if completed == 0 || completed % report_every == 0 {
        logger.info(&[
            ("phase", phase.to_string()),
            ("completed", completed.to_string()),
            ("total", total.to_string()),
        ]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_bucket_config_splits_like_go_flag_package() {
        let cfg = parse_bucket_config("-backend=filesystem -filesystem.dir=/tmp/b").unwrap();
        assert_eq!(cfg.backend_cfg.backend, "filesystem");
        assert_eq!(cfg.backend_cfg.filesystem.dir, "/tmp/b");
    }

    #[test]
    fn object_names_match_go_format() {
        let mut names = BTreeMap::new();
        for object_idx in 0..2 {
            names.insert(format!("tenant/{object_idx:05X}/"), "testfile");
        }
        assert_eq!(
            names.keys().cloned().collect::<Vec<_>>(),
            vec!["tenant/00000/", "tenant/00001/"]
        );
    }

    #[test]
    fn bucket_validation_filesystem_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::new(vec!["bucket-validation".into()])
            .with_flag(
                "bucket-config",
                &format!(
                    "-backend=filesystem -filesystem.dir={}",
                    dir.path().display()
                ),
            )
            .with_flag("object-count", "3")
            .with_flag("report-every", "1")
            .with_flag("test-runs", "2");
        run(&ctx, &EnvVarNames::default()).unwrap();
        assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());
    }
}
