//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/block/block.go (DownloadMeta uses json.Unmarshal,
//! where an explicit null leaves the zero value) and cmd/metaconvert/main.go (convertTenantBlocks).

use bytes::Bytes;
use mimir_common::logging::{LogFormat, LogLevel};
use mimir_metaconvert::logging::{ConvertLogger, SharedBuffer};
use mimir_storage::bucket::BucketClient;

const BLOCK: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

fn meta(stats: &str, resolution: &str) -> String {
    format!(
        r#"{{"ulid":"{BLOCK}","minTime":0,"maxTime":1000,"stats":{stats},"compaction":{{"level":1,"sources":["{BLOCK}"]}},"version":1,"thanos":{{"labels":{{"old":"x"}},"downsample":{{"resolution":{resolution}}},"source":"receive"}}}}"#
    )
}

async fn convert(raw: String) -> (Vec<u8>, String) {
    let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
    let bkt = BucketClient::new_filesystem(dir.path()).unwrap_or_else(|e| panic!("{e}"));
    bkt.upload(&format!("{BLOCK}/meta.json"), Bytes::from(raw))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let logs = SharedBuffer::default();
    let logger = ConvertLogger::new(LogFormat::Logfmt, LogLevel::Info, Box::new(logs.clone()));
    mimir_metaconvert::convert_tenant_blocks(&bkt, "tenant", false, &logger)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let out = bkt
        .download(&format!("{BLOCK}/meta.json"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    (out.to_vec(), logs.contents())
}

#[tokio::test]
async fn explicit_null_stats_decode_as_zero_and_block_is_converted() {
    let (with_null, logs) = convert(meta(
        r#"{"numSamples":null,"numSeries":null,"numChunks":null}"#,
        "null",
    ))
    .await;
    assert!(
        logs.contains("changes required, uploading meta.json file"),
        "{logs}"
    );
    assert!(!logs.contains("failed to download"), "{logs}");

    let (with_zero, _) = convert(meta(r#"{}"#, "0")).await;
    assert_eq!(
        String::from_utf8_lossy(&with_null),
        String::from_utf8_lossy(&with_zero)
    );
    let text = String::from_utf8_lossy(&with_null);
    assert!(!text.contains("\"old\""), "{text}");
    assert!(text.contains("\t\"stats\": {}"), "{text}");
}

// Regression: null stripping deleted a null-valued __compactor_shard_id__ before the
// reserved-label check. Go json.Unmarshal keeps the key with "" (map zero value), so only the
// other label is removed and the shard label survives with an empty value.
#[tokio::test]
async fn null_compactor_shard_label_is_kept_as_empty_string() {
    let raw = format!(
        r#"{{"ulid":"{BLOCK}","minTime":0,"maxTime":1000,"stats":{{}},"compaction":{{"level":1,"sources":["{BLOCK}"]}},"version":1,"thanos":{{"labels":{{"__compactor_shard_id__":null,"old":"x"}},"downsample":{{"resolution":0}},"source":"compactor"}}}}"#
    );
    let (out, logs) = convert(raw).await;
    assert!(!logs.contains("failed to download"), "{logs}");
    assert!(logs.contains("label=old"), "{logs}");
    assert!(!logs.contains("label=__compactor_shard_id__"), "{logs}");
    let text = String::from_utf8_lossy(&out);
    let meta: serde_json::Value = serde_json::from_slice(&out).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        meta.pointer("/thanos/labels"),
        Some(&serde_json::json!({"__compactor_shard_id__": ""})),
        "{text}"
    );
}

// Go: util_log.InitLogger adds ts (UTC) and caller (main.go:<line>) before level.
#[tokio::test]
async fn production_logger_emits_ts_and_caller_before_level() {
    let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
    let bkt = BucketClient::new_filesystem(dir.path()).unwrap_or_else(|e| panic!("{e}"));
    bkt.upload(&format!("{BLOCK}/meta.json"), Bytes::from(meta("{}", "0")))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let logs = SharedBuffer::default();
    let logger = ConvertLogger::new(LogFormat::Logfmt, LogLevel::Info, Box::new(logs.clone()))
        .with_timestamp_and_caller();
    mimir_metaconvert::convert_tenant_blocks(&bkt, "tenant", false, &logger)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let lines: Vec<String> = logs.contents().lines().map(str::to_string).collect();
    assert_eq!(lines.len(), 3, "{lines:?}");
    let expected = [
        (
            "main.go:125",
            "level=warn tenant=tenant msg=\"removing unknown label\"",
        ),
        (
            "main.go:141",
            "level=info tenant=tenant msg=\"changes required, uploading meta.json file\"",
        ),
        (
            "main.go:147",
            "level=info tenant=tenant msg=\"meta.json file uploaded successfully\"",
        ),
    ];
    for (line, (caller, rest)) in lines.iter().zip(expected) {
        assert!(
            line.starts_with("ts=") && line.contains(&format!(" caller={caller} {rest}")),
            "{line}"
        );
        let ts = line
            .split(' ')
            .next()
            .unwrap_or("")
            .trim_start_matches("ts=");
        assert!(ts.ends_with('Z') && ts.contains('T'), "{ts}");
    }
}
