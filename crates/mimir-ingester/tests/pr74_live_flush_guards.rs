#![allow(clippy::unwrap_used)]
//! Live-flush guard regressions for stalled `QueryStream` consumers: neither a paused Head read nor
//! a pinned persisted block may wedge flush / retention, and the stream must end with a terminal
//! `Unavailable` instead of a silent EOF.

mod common;

use std::time::Duration;

use futures::StreamExt;
use mimir_config::GoDuration;
use mimir_proto::cortexpb;
use mimir_proto::ingesterpb;
use tempfile::TempDir;
use tonic::metadata::MetadataMap;

use common::{
    default_ingester_test_config, default_limits_test_config, prepare_ingester_with_blocks_storage,
    start_and_wait_healthy,
};

const USER: &str = "pr74-guards-tenant";

fn make_write_req(prefix: &str, count: usize, start_idx: usize, ts_ms: i64) -> cortexpb::WriteRequest {
    let timeseries = (start_idx..start_idx + count)
        .map(|i| cortexpb::TimeSeries {
            labels: vec![
                cortexpb::LabelPair {
                    name: "__name__".into(),
                    value: format!("{prefix}_metric").into(),
                },
                cortexpb::LabelPair {
                    name: "pod".into(),
                    value: format!("pod-{i:05}").into(),
                },
            ],
            samples: vec![cortexpb::Sample {
                value: i as f64,
                timestamp_ms: ts_ms,
            }],
            ..Default::default()
        })
        .collect();
    cortexpb::WriteRequest {
        timeseries,
        source: cortexpb::write_request::SourceEnum::Api as i32,
        ..Default::default()
    }
}

fn query_req(prefix: &str) -> ingesterpb::QueryRequest {
    ingesterpb::QueryRequest {
        start_timestamp_ms: 0,
        end_timestamp_ms: 20_000_000,
        matchers: vec![ingesterpb::LabelMatcher {
            r#type: ingesterpb::MatchType::Equal as i32,
            name: "__name__".into(),
            value: format!("{prefix}_metric"),
        }],
        streaming_chunks_batch_size: 16,
    }
}

async fn drain_to_terminal_status<S, T>(mut stream: S) -> tonic::Status
where
    S: futures::Stream<Item = Result<T, tonic::Status>> + Unpin,
{
    let mut last = None;
    while let Some(item) = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("stream frame within 5s")
    {
        last = Some(item);
    }
    last.expect("stream yields at least its terminal error")
        .err()
        .expect("a stream cut short by the guard must end with an error, never a silent EOF")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_query_stream_does_not_wedge_head_flush_and_ends_unavailable() {
    let dir = TempDir::new().unwrap();
    let (cfg, blocks_cfg, ingest_cfg) = default_ingester_test_config(dir.path());
    let (ing, _, _) = prepare_ingester_with_blocks_storage(
        dir.path(),
        cfg,
        blocks_cfg,
        ingest_cfg,
        default_limits_test_config(),
        None,
    );
    start_and_wait_healthy(&ing).await;

    ing.push_to_storage(USER, &make_write_req("pr74_head", 1200, 0, 1_000_000))
        .unwrap();
    let user_tsdb = ing.get_tsdb(USER).expect("user tsdb");

    let mut stream = ing
        .handle_query_stream_bimodal(&MetadataMap::new(), USER, query_req("pr74_head"))
        .await
        .expect("start QueryStream");
    stream.next().await.expect("frame 1").expect("frame 1 ok");
    // Longer than the 1s pause threshold, with the channel full and the client not reading.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let tsdb_c = user_tsdb.clone();
    let flush = tokio::task::spawn_blocking(move || tsdb_c.db.compact_head_all());
    tokio::time::timeout(Duration::from_secs(5), flush)
        .await
        .expect("head flush must not wait for the stalled QueryStream")
        .unwrap()
        .unwrap()
        .expect("block compacted");

    let status = drain_to_terminal_status(stream).await;
    assert_eq!(status.code(), tonic::Code::Unavailable);

    let _ = ing.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_query_stream_does_not_wedge_block_retention_and_ends_unavailable() {
    let dir = TempDir::new().unwrap();
    let (cfg, mut blocks_cfg, ingest_cfg) = default_ingester_test_config(dir.path());
    blocks_cfg.tsdb.retention_period = GoDuration::from_millis(20);
    let (ing, _, _) = prepare_ingester_with_blocks_storage(
        dir.path(),
        cfg,
        blocks_cfg,
        ingest_cfg,
        default_limits_test_config(),
        None,
    );
    start_and_wait_healthy(&ing).await;

    ing.push_to_storage(USER, &make_write_req("pr74_blk", 1200, 0, 1_000_000))
        .unwrap();
    let user_tsdb = ing.get_tsdb(USER).expect("user tsdb");
    let block1 = user_tsdb.db.compact_head_all().unwrap().expect("block1");

    let mut stream = ing
        .handle_query_stream_bimodal(&MetadataMap::new(), USER, query_req("pr74_blk"))
        .await
        .expect("start QueryStream");
    stream.next().await.expect("frame 1").expect("frame 1 ok");
    tokio::time::sleep(Duration::from_millis(100)).await;

    tokio::time::sleep(Duration::from_millis(35)).await;
    ing.push_to_storage(USER, &make_write_req("pr74_blk", 1200, 2000, 10_000_000))
        .unwrap();
    let tsdb_c = user_tsdb.clone();
    let compact = tokio::task::spawn_blocking(move || tsdb_c.db.compact_head_all());
    let block2 = tokio::time::timeout(Duration::from_secs(1), compact)
        .await
        .expect("compaction + retention reload must not wait for the stalled QueryStream")
        .unwrap()
        .unwrap()
        .expect("block2");
    assert_ne!(block1, block2);
    let tsdb_c = user_tsdb.clone();
    tokio::time::timeout(
        Duration::from_secs(1),
        tokio::task::spawn_blocking(move || tsdb_c.db.reload_blocks()),
    )
    .await
    .expect("retention reload must not wait for the stalled QueryStream")
    .unwrap()
    .unwrap();
    assert_eq!(user_tsdb.db.block_ulids(), vec![block2]);

    let status = drain_to_terminal_status(stream).await;
    assert_eq!(status.code(), tonic::Code::Unavailable);

    let _ = ing.stop().await;
}
