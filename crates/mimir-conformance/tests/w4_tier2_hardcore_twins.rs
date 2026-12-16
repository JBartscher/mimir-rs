//! Hardcore Tier-2 live workload and cross-engine twin-process conformance.
//!
//! Boots the unmodified Go Mimir (target/go-mimir) and the Rust port in mixed
//! cross-engine configurations against real loopback TCP ports. Covers:
//! 1. query-frontend <-> query-scheduler in both engine directions,
//! 2. compactor <-> store-gateway over overlapping multi-block series,
//! 3. distributor ingestion protocols and partial failures,
//! 4. alertmanager config upload, silences and webhook delivery.

#[path = "w4_tier2_hardcore_twins/shared.rs"]
mod shared;
#[path = "w4_tier2_hardcore_twins/suite3_distributor.rs"]
mod suite3_distributor;
#[path = "w4_tier2_hardcore_twins/suite4_alertmanager.rs"]
mod suite4_alertmanager;

use shared::{base, boot, channel, client, ports, stop, tenant_request};

use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mimir_common::block_on_for_tests;
use mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME;
use mimir_conformance::twin::{http_get, Impl, Proc};
use mimir_proto::frontendv2pb::frontend_for_querier_client::FrontendForQuerierClient;
use mimir_proto::frontendv2pb::QueryResultRequest;
use mimir_proto::httpgrpcpb::{Header as HttpHeader, HttpResponse};
use mimir_proto::schedulerpb::scheduler_for_querier_client::SchedulerForQuerierClient;
use mimir_proto::schedulerpb::QuerierToScheduler;
use mimir_proto::storegatewaypb::store_gateway_client::StoreGatewayClient;
use mimir_proto::storepb::{
    LabelMatcher, LabelNamesRequest, LabelValuesRequest, SeriesRequest, SeriesRequestHints,
};
use mimir_storage::tsdb_blocks::bucketindex::{self, Blocks, Index};
use mimir_storage::{gather_file_stats, BlockMeta};
use serde_json::Value;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use ulid::Ulid;

async fn http_request(
    client: &reqwest::Client,
    method: reqwest::Method,
    port: u16,
    path: &str,
    tenant: Option<&str>,
    body: Option<String>,
) -> (u16, reqwest::header::HeaderMap, String) {
    let mut req = client
        .request(method, format!("http://127.0.0.1:{port}{path}"))
        .timeout(Duration::from_secs(10));
    if let Some(tenant) = tenant {
        req = req.header(LOWER_ORG_ID_HEADER_NAME, tenant);
    }
    if let Some(body) = body {
        req = req
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(body);
    }
    let resp = req.send().await.unwrap();
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let body = resp.text().await.unwrap();
    (status, headers, body)
}

async fn wait_for_scheduler_querier(client: &reqwest::Client, http: u16, proc: &Proc) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (_, _, body) = http_get(client, http, "/metrics", false).await.unwrap();
        let connected = body
            .lines()
            .find(|l| l.starts_with("cortex_query_scheduler_connected_querier_clients "))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0);
        if connected >= 1.0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "fake querier never registered:
{}",
            proc.log()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn spawn_fake_querier(scheduler_grpc: u16) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (tx, rx) = tokio::sync::mpsc::channel::<QuerierToScheduler>(16);
        tx.send(QuerierToScheduler {
            querier_id: "hardcore-fake-querier".to_string(),
        })
        .await
        .unwrap();
        let mut client = SchedulerForQuerierClient::new(channel(scheduler_grpc).await);
        let mut inbound = client
            .querier_loop(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        let _tx = tx;
        while let Ok(Some(request)) = inbound.message().await {
            let payload = match request.payload {
                Some(mimir_proto::schedulerpb::scheduler_to_querier::Payload::HttpRequest(req)) => {
                    req
                }
                _ => continue,
            };
            let body = if payload.url.contains("/api/v1/label/") {
                br#"{"status":"success","data":["__name__"]}"#.to_vec()
            } else {
                br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec()
            };
            let response = HttpResponse {
                code: 200,
                headers: vec![HttpHeader {
                    key: "Content-Type".to_string(),
                    values: vec!["application/json".to_string()],
                }],
                body: body.into(),
            };
            let (host, port) = request
                .frontend_address
                .rsplit_once(':')
                .map(|(h, p)| (h.to_string(), p.parse::<u16>().unwrap()))
                .unwrap();
            let channel = Channel::from_shared(format!("http://{host}:{port}"))
                .unwrap()
                .connect()
                .await
                .unwrap();
            let mut frontend = FrontendForQuerierClient::new(channel);
            frontend
                .query_result(tenant_request(
                    &request.user_id,
                    QueryResultRequest {
                        query_id: request.query_id,
                        http_response: Some(response),
                        stats: None,
                    },
                ))
                .await
                .unwrap();
        }
    })
}

struct FrontendPair {
    frontend: Proc,
    scheduler: Proc,
    querier: tokio::task::JoinHandle<()>,
    frontend_http: u16,
}

async fn frontend_scheduler_pair(
    frontend_impl: Impl,
    scheduler_impl: Impl,
    tmp: &Path,
    name: &str,
) -> FrontendPair {
    let sched = ports();
    let fe = ports();
    let sched_yaml = format!(
        "{}query_scheduler:
  service_discovery_mode: ring
  ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
",
        base("query-scheduler", &sched)
    );
    let (sched_proc, _sched_client) = boot(
        scheduler_impl,
        &format!("{name}-scheduler"),
        &tmp.join(format!("{name}-scheduler")),
        &sched_yaml,
        sched.http,
        Duration::from_secs(30),
    )
    .await;
    let fe_yaml = format!(
        "{}frontend:
  address: 127.0.0.1
  port: {}
  scheduler_address: 127.0.0.1:{}
  wait_for_querier_ring_on_startup: false
  max_body_size: 1024
",
        base("query-frontend", &fe),
        fe.grpc,
        sched.grpc,
    );
    let (frontend_proc, frontend_client) = boot(
        frontend_impl,
        &format!("{name}-frontend"),
        &tmp.join(format!("{name}-frontend")),
        &fe_yaml,
        fe.http,
        Duration::from_secs(60),
    )
    .await;
    let querier = spawn_fake_querier(sched.grpc).await;
    wait_for_scheduler_querier(&frontend_client, sched.http, &sched_proc).await;
    FrontendPair {
        frontend: frontend_proc,
        scheduler: sched_proc,
        querier,
        frontend_http: fe.http,
    }
}

async fn check_frontend_pair(client: &reqwest::Client, pair: &FrontendPair, label: &str) {
    let (code, _, body) = http_request(
        client,
        reqwest::Method::GET,
        pair.frontend_http,
        "/prometheus/api/v1/label/__name__/values",
        Some("tenant-a"),
        None,
    )
    .await;
    assert_eq!(code, 200, "{label} label values: {body}");
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["status"], "success", "{label}: {body}");
    assert_eq!(
        body["data"],
        serde_json::json!(["__name__"]),
        "{label}: {body}"
    );

    let (code, headers, body) = http_request(
        client,
        reqwest::Method::POST,
        pair.frontend_http,
        "/prometheus/api/v1/query",
        Some("tenant-a"),
        Some(format!("query=up&padding={}", "x".repeat(2048))),
    )
    .await;
    assert_eq!(code, 413, "{label} body limit: {body}");
    assert_eq!(body, "http: request body too large", "{label} body limit");
    assert_eq!(
        headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default(),
        "text/plain; charset=utf-8",
        "{label} body-limit content type"
    );

    let (code, _, body) = http_request(
        client,
        reqwest::Method::GET,
        pair.frontend_http,
        "/prometheus/api/v1/query?query=up",
        None,
        None,
    )
    .await;
    assert_eq!(code, 401, "{label} missing tenant: {body}");
    assert_eq!(
        body,
        "no org id
",
        "{label} missing tenant"
    );
}

#[test]
fn suite1_cross_engine_frontend_scheduler_handshake() {
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let client = client();
        let go_sched_rust_fe =
            frontend_scheduler_pair(Impl::Rust, Impl::Go, tmp.path(), "rust-fe-go-sched").await;
        check_frontend_pair(&client, &go_sched_rust_fe, "rust frontend / go scheduler").await;
        go_sched_rust_fe.querier.abort();
        stop(go_sched_rust_fe.frontend).await;
        stop(go_sched_rust_fe.scheduler).await;

        let rust_sched_go_fe =
            frontend_scheduler_pair(Impl::Go, Impl::Rust, tmp.path(), "go-fe-rust-sched").await;
        check_frontend_pair(&client, &rust_sched_go_fe, "go frontend / rust scheduler").await;
        rust_sched_go_fe.querier.abort();
        stop(rust_sched_go_fe.frontend).await;
        stop(rust_sched_go_fe.scheduler).await;
    });
}

fn store_request<T>(tenant: &str, msg: T) -> tonic::Request<T> {
    let mut req = tenant_request(tenant, msg);
    req.metadata_mut()
        .insert("__org_id__", MetadataValue::try_from(tenant).unwrap());
    req
}

fn eq_matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher {
        r#type: mimir_proto::storepb::label_matcher::Type::LabelMatcher_EQ as i32,
        name: name.to_string(),
        value: value.to_string(),
    }
}

fn regex_matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher {
        r#type: mimir_proto::storepb::label_matcher::Type::LabelMatcher_RE as i32,
        name: name.to_string(),
        value: value.to_string(),
    }
}

fn block_hints(ids: &[Ulid]) -> Option<mimir_proto::storepb::SeriesRequestHints> {
    (!ids.is_empty()).then(|| SeriesRequestHints {
        block_matchers: vec![regex_matcher(
            "__block_id",
            &ids.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("|"),
        )],
    })
}

fn write_test_block(
    bucket_dir: &Path,
    tenant: &str,
    mint: i64,
    maxt: i64,
    series_count: usize,
    block_index: usize,
) -> BlockMeta {
    let series = (0..series_count)
        .map(|i| {
            let mut chunk = mimir_tsdb::chunkenc::XorChunk::new();
            {
                let mut app = chunk.appender().unwrap();
                app.append(0, mint, (block_index * 1000 + i) as f64)
                    .unwrap();
                app.append(0, maxt - 1, (block_index * 1000 + i + 1) as f64)
                    .unwrap();
            }
            mimir_tsdb::compact::CompactionSeries {
                labels: mimir_tsdb::labels::Labels::from_pairs([
                    ("__name__", "hardcore_metric"),
                    ("job", "twin"),
                    ("series", &format!("s{i:03}")),
                ]),
                chunks: vec![mimir_tsdb::chunks_block::ChunkMeta {
                    ref_id: 0,
                    min_time: mint,
                    max_time: maxt - 1,
                    chunk: Some(mimir_tsdb::chunkenc::EncodedChunk::Xor(chunk)),
                }],
                tombstones: Vec::new(),
            }
        })
        .collect();
    let tenant_dir = bucket_dir.join(tenant);
    std::fs::create_dir_all(&tenant_dir).unwrap();
    let tsdb_meta = mimir_tsdb::compact::write_block_from_series(
        &tenant_dir,
        mint,
        maxt,
        series,
        mimir_tsdb::block::BlockMetaCompaction::default(),
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let dir = tenant_dir.join(tsdb_meta.ulid.to_string());
    let mut meta = BlockMeta::read_from_dir(&dir).unwrap();
    meta.thanos.files = gather_file_stats(&dir).unwrap();
    meta.write_to_dir(&dir).unwrap();
    meta
}

async fn write_bucket_index(bucket_dir: &Path, tenant: &str, metas: &[BlockMeta]) {
    let index = Index {
        version: bucketindex::INDEX_VERSION_2,
        blocks: Blocks(
            metas
                .iter()
                .map(bucketindex::block_from_thanos_meta)
                .collect(),
        ),
        block_deletion_marks: Default::default(),
        updated_at: 1,
    };
    let bucket = mimir_storage::BucketClient::new_filesystem(bucket_dir).unwrap();
    bucketindex::write_index(&bucket, tenant, &index)
        .await
        .unwrap();
}

struct StoreSide {
    compactor: Proc,
    gateway: Proc,
    gateway_grpc: u16,
}

async fn start_store_side(compactor_impl: Impl, gateway_impl: Impl, dir: &Path) -> StoreSide {
    let bucket_dir = dir.join("blocks");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let mint = now - 3 * 3_600_000;
    let metas = vec![
        write_test_block(&bucket_dir, "tenant-a", mint, mint + 2 * 3_600_000, 300, 0),
        write_test_block(
            &bucket_dir,
            "tenant-a",
            mint + 3_600_000,
            mint + 3 * 3_600_000,
            300,
            1,
        ),
        write_test_block(
            &bucket_dir,
            "tenant-a",
            mint + 1_800_000,
            mint + 5_400_000,
            300,
            2,
        ),
    ];
    write_bucket_index(&bucket_dir, "tenant-a", &metas).await;

    let comp = ports();
    let comp_yaml = format!(
        "{}blocks_storage:
  backend: filesystem
  filesystem:
    dir: {}
  bucket_store:
    sync_dir: {}
compactor:
  data_dir: {}
  compaction_interval: 1h
  cleanup_interval: 2s
  first_level_compaction_wait_period: 0s
  first_level_compaction_ooo_wait_period: 0s
  first_level_compaction_skip_future_max_time: false
  sharding_ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
limits:
  compactor_block_upload_enabled: true
  compactor_block_upload_validation_enabled: false
  compactor_blocks_retention_period: 0s
",
        base("compactor", &comp),
        bucket_dir.display(),
        dir.join("compactor-sync").display(),
        dir.join("compactor-data").display(),
    );
    let (compactor, _) = boot(
        compactor_impl,
        "compactor",
        &dir.join("compactor"),
        &comp_yaml,
        comp.http,
        Duration::from_secs(60),
    )
    .await;

    let sg = ports();
    let sg_yaml = format!(
        "{}blocks_storage:
  backend: filesystem
  filesystem:
    dir: {}
  bucket_store:
    sync_dir: {}
    sync_interval: 2s
    ignore_blocks_within: 0s
store_gateway:
  sharding_ring:
    replication_factor: 1
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
",
        base("store-gateway", &sg),
        bucket_dir.display(),
        dir.join("gateway-sync").display(),
    );
    let (gateway, _) = boot(
        gateway_impl,
        "store-gateway",
        &dir.join("store-gateway"),
        &sg_yaml,
        sg.http,
        Duration::from_secs(60),
    )
    .await;
    StoreSide {
        compactor,
        gateway,
        gateway_grpc: sg.grpc,
    }
}

async fn wait_for_store_blocks(grpc: u16, proc: &Proc) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut client = StoreGatewayClient::new(channel(grpc).await);
        let ready = client
            .label_names(store_request(
                "tenant-a",
                LabelNamesRequest {
                    start: 0,
                    end: i64::MAX,
                    matchers: vec![],
                    limit: 0,
                    request_hints: None,
                },
            ))
            .await
            .is_ok_and(|resp| {
                resp.into_inner()
                    .names
                    .iter()
                    .any(|name| name == "__name__")
            });
        if ready {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "store-gateway never loaded tenant-a blocks:\n{}",
            proc.log()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn collect_series_labels(
    client: &mut StoreGatewayClient<Channel>,
    req: SeriesRequest,
) -> (Vec<String>, Vec<String>, usize) {
    let mut stream = client
        .series(store_request("tenant-a", req))
        .await
        .unwrap()
        .into_inner();
    let mut labels = Vec::new();
    let mut queried = Vec::new();
    let mut chunks = 0;
    while let Some(msg) = stream.message().await.unwrap() {
        match msg.result {
            Some(mimir_proto::storepb::series_response::Result::StreamingSeries(batch)) => {
                for series in batch.series {
                    let mut l: Vec<String> = series
                        .labels
                        .into_iter()
                        .map(|l| format!("{}={}", l.name, l.value))
                        .collect();
                    l.sort();
                    labels.push(l.join(","));
                }
            }
            Some(mimir_proto::storepb::series_response::Result::StreamingChunks(batch)) => {
                chunks += batch.series.len();
            }
            Some(mimir_proto::storepb::series_response::Result::ResponseHints(hints)) => {
                queried.extend(hints.queried_blocks.into_iter().map(|b| b.id));
            }
            _ => {}
        }
    }
    labels.sort();
    queried.sort();
    (labels, queried, chunks)
}

async fn check_store_gateway(grpc: u16, expected_ids: &[String], expected_queried: &[String]) {
    let mut client = StoreGatewayClient::new(channel(grpc).await);
    let min_time = 0;
    let max_time = i64::MAX;

    let names = client
        .label_names(store_request(
            "tenant-a",
            LabelNamesRequest {
                start: min_time,
                end: max_time,
                matchers: vec![],
                limit: 0,
                request_hints: None,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(names.names.contains(&"__name__".to_string()), "{names:?}");
    assert!(
        names
            .response_hints
            .as_ref()
            .is_some_and(|h| !h.queried_blocks.is_empty()),
        "{names:?}"
    );

    let values = client
        .label_values(store_request(
            "tenant-a",
            LabelValuesRequest {
                label: "__name__".to_string(),
                start: min_time,
                end: max_time,
                matchers: vec![],
                limit: 0,
                request_hints: None,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        values.values,
        vec!["hardcore_metric".to_string()],
        "{values:?}"
    );
    assert!(
        values
            .response_hints
            .as_ref()
            .is_some_and(|h| !h.queried_blocks.is_empty()),
        "{values:?}"
    );

    let (labels, queried, _) = collect_series_labels(
        &mut client,
        SeriesRequest {
            min_time: 0,
            max_time: i64::MAX,
            matchers: vec![eq_matcher("__name__", "hardcore_metric")],
            skip_chunks: true,
            request_hints: None,
            limit: 0,
            streaming_chunks_batch_size: 0,
        },
    )
    .await;
    let mut want: Vec<String> = (0..300)
        .map(|i| format!("__name__=hardcore_metric,job=twin,series=s{i:03}"))
        .collect();
    want.sort();
    assert_eq!(labels, want, "series count");
    for id in expected_queried {
        assert!(queried.contains(id), "missing {id} in {queried:?}");
    }

    let (sharded_labels, sharded_queried, _) = collect_series_labels(
        &mut client,
        SeriesRequest {
            min_time: 0,
            max_time: i64::MAX,
            matchers: vec![
                eq_matcher("__name__", "hardcore_metric"),
                eq_matcher("__query_shard__", "1_of_2"),
            ],
            skip_chunks: true,
            request_hints: block_hints(&[]),
            limit: 0,
            streaming_chunks_batch_size: 0,
        },
    )
    .await;
    assert!(
        !sharded_labels.is_empty() && sharded_labels.len() < 300,
        "shard filtered {} of 300",
        sharded_labels.len()
    );
    assert_eq!(
        sharded_queried.len(),
        3,
        "all blocks queried: {sharded_queried:?}"
    );

    let (_labels, hinted_queried, _) = collect_series_labels(
        &mut client,
        SeriesRequest {
            min_time: 0,
            max_time: i64::MAX,
            matchers: vec![eq_matcher("__name__", "hardcore_metric")],
            skip_chunks: true,
            request_hints: block_hints(&[
                Ulid::from_string(&expected_ids[0]).unwrap(),
                Ulid::from_string(&expected_ids[1]).unwrap(),
            ]),
            limit: 0,
            streaming_chunks_batch_size: 0,
        },
    )
    .await;
    assert_eq!(
        hinted_queried,
        expected_ids[..2].to_vec(),
        "block hints must restrict queried blocks"
    );
}

#[test]
fn suite2_cross_engine_compactor_store_gateway() {
    block_on_for_tests(async {
        // Rust compactor -> Go store-gateway.
        let tmp = tempfile::tempdir().unwrap();
        let side = start_store_side(Impl::Rust, Impl::Go, tmp.path()).await;
        wait_for_store_blocks(side.gateway_grpc, &side.gateway).await;
        let ids: Vec<String> = bucket_index_ids(&tmp.path().join("blocks"), "tenant-a").await;
        check_store_gateway(side.gateway_grpc, &ids, &ids).await;
        stop(side.gateway).await;
        stop(side.compactor).await;

        // Go compactor -> Rust store-gateway.
        let tmp = tempfile::tempdir().unwrap();
        let side = start_store_side(Impl::Go, Impl::Rust, tmp.path()).await;
        wait_for_store_blocks(side.gateway_grpc, &side.gateway).await;
        let ids: Vec<String> = bucket_index_ids(&tmp.path().join("blocks"), "tenant-a").await;
        check_store_gateway(side.gateway_grpc, &ids, &ids).await;
        stop(side.gateway).await;
        stop(side.compactor).await;
    });
}

async fn bucket_index_ids(bucket_dir: &Path, tenant: &str) -> Vec<String> {
    let bucket = mimir_storage::BucketClient::new_filesystem(bucket_dir).unwrap();
    let index = bucketindex::read_index(&bucket, tenant).await.unwrap();
    let mut ids: Vec<String> = index.blocks.iter().map(|b| b.id.to_string()).collect();
    ids.sort();
    ids
}
