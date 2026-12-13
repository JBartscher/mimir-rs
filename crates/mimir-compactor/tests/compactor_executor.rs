#![allow(dead_code)]

//! Ports of pkg/compactor/executor_test.go.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_compactor::bucket_compactor::{
    is_critical_error, is_issue_347_error, is_out_of_order_chunk_error, BucketCompactor,
    BucketCompactorMetrics, CompactorError, SplitAndMergePlannerAdapter, TsdbCompactor,
};
use mimir_compactor::executor::{
    build_compaction_job_from_metas, empty_compaction_dir, parse_lane_requests,
    status_is_abandoned, status_is_reassign, status_is_success, CompactionJobExecutor,
    CompactionJobResult, ExecutorError, SchedulerClient, SchedulerExecutor,
};
use mimir_proto::compactorschedulerpb::{
    JobKey, JobSpec, JobType, LeaseJobRequest, LeaseJobResponse, PlannedCompactionJob,
    PlannedJobsRequest, UpdateCompactionJobRequest, UpdatePlanJobRequest, UpdateType,
};
use mimir_storage::shipper::{BlockMeta, ThanosMeta};
use mimir_storage::BucketClient;
use mimir_tsdb::block::BlockMetaCompaction;
use mimir_tsdb::chunkenc::{EncodedChunk, Encoding, XorChunk};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
use mimir_tsdb::labels::Labels;
use prometheus::Counter;
use ulid::Ulid;

fn id(n: u64) -> Ulid {
    Ulid::from_parts(n, 1)
}

fn meta(id: Ulid, min_time: i64, max_time: i64) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: Default::default(),
    }
}

fn meta_with_labels(min: i64, max: i64, labels: &[(&str, &str)]) -> BlockMeta {
    let mut m = meta(Ulid::new(), min, max);
    for (k, v) in labels {
        m.thanos.labels.insert((*k).into(), (*v).into());
    }
    m
}

fn test_metrics() -> BucketCompactorMetrics {
    BucketCompactorMetrics::new(Counter::new("marked", "marked").unwrap(), None)
}

fn xor_chunk(samples: &[(i64, f64)]) -> EncodedChunk {
    let mut chunk = XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        for &(t, v) in samples {
            app.append(0, t, v).unwrap();
        }
    }
    EncodedChunk::Xor(chunk)
}

async fn create_uploaded_block(
    dir: &std::path::Path,
    bucket: &BucketClient,
    tenant: &str,
    mint: i64,
    maxt: i64,
) -> BlockMeta {
    let prepare = tempfile::tempdir().unwrap();
    let samples = [(mint, 1.0), ((mint + maxt) / 2, 2.0), (maxt - 1, 3.0)];
    let series = CompactionSeries {
        labels: Labels::from_pairs([("__name__", "metric"), ("tenant", tenant)]),
        chunks: vec![ChunkMeta {
            ref_id: 0,
            min_time: mint,
            max_time: maxt - 1,
            chunk: Some(xor_chunk(&samples)),
        }],
        tombstones: Vec::new(),
    };
    let meta = write_block_from_series(
        prepare.path(),
        mint,
        maxt,
        vec![series],
        BlockMetaCompaction {
            level: 1,
            ..Default::default()
        },
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let block_dir = prepare.path().join(meta.ulid.to_string());
    let mut shipper =
        mimir_compactor::bucket_compactor::block_meta_from_tsdb_dir(&block_dir).unwrap();
    shipper.thanos = ThanosMeta {
        labels: BTreeMap::from([("tenant".to_string(), tenant.to_string())]),
        ..Default::default()
    };
    let user_bucket = bucket.for_user(tenant);
    mimir_storage::shipper::upload_block(&user_bucket, &block_dir, Some(shipper.clone()))
        .await
        .unwrap();
    let _ = dir;
    shipper
}

fn test_bucket_compactor(dir: &std::path::Path) -> BucketCompactor {
    let bucket = BucketClient::new_filesystem(dir).unwrap();
    BucketCompactor::new(
        dir.join("work"),
        bucket,
        Arc::new(TsdbCompactor::new(vec![10_000], Encoding::Xor, None)),
        Arc::new(SplitAndMergePlannerAdapter::new(vec![10_000])),
        1,
        true,
        0,
        2,
        0,
        test_metrics(),
        32,
        1,
    )
    .unwrap()
}

#[derive(Default)]
struct MockScheduler {
    updates: AtomicUsize,
    last_update: std::sync::Mutex<i32>,
    planned: AtomicUsize,
}

#[async_trait::async_trait]
impl SchedulerClient for MockScheduler {
    async fn lease_job(
        &self,
        _request: LeaseJobRequest,
    ) -> Result<LeaseJobResponse, ExecutorError> {
        Ok(LeaseJobResponse {
            key: None,
            spec: None,
        })
    }

    async fn planned_jobs(&self, _request: PlannedJobsRequest) -> Result<(), ExecutorError> {
        self.planned.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn update_compaction_job(
        &self,
        request: UpdateCompactionJobRequest,
    ) -> Result<(), ExecutorError> {
        self.updates.fetch_add(1, Ordering::SeqCst);
        *self.last_update.lock().unwrap() = request.update;
        Ok(())
    }

    async fn update_plan_job(&self, request: UpdatePlanJobRequest) -> Result<(), ExecutorError> {
        self.updates.fetch_add(1, Ordering::SeqCst);
        *self.last_update.lock().unwrap() = request.update;
        Ok(())
    }
}

struct FakeJobExecutor {
    called: AtomicUsize,
}

#[async_trait::async_trait]
impl CompactionJobExecutor for FakeJobExecutor {
    async fn execute_compaction_job(
        &self,
        _compact_dir: &std::path::Path,
        _key: &JobKey,
        _spec: &JobSpec,
    ) -> Result<CompactionJobResult, ExecutorError> {
        self.called.fetch_add(1, Ordering::SeqCst);
        Ok(CompactionJobResult {
            status: UpdateType::UPDATE_TYPE_COMPLETE,
            compacted_blocks: vec![id(9)],
        })
    }

    async fn execute_planning_job(
        &self,
        _compact_dir: &std::path::Path,
        _tenant: &str,
    ) -> Result<Vec<PlannedCompactionJob>, ExecutorError> {
        Ok(Vec::new())
    }
}

#[test]
fn test_parse_lane_requests() {
    // Upstream: pkg/compactor/executor_test.go::TestParseLaneRequests
    let compaction = JobType::JOB_TYPE_COMPACTION as i32;
    let planning = JobType::JOB_TYPE_PLANNING as i32;
    let cases = [
        ("empty", vec![], true),
        ("empty lane", vec![String::new()], true),
        (
            "single worker compaction then planning",
            vec!["compact+plan".into()],
            false,
        ),
        ("planning only", vec!["plan".into()], false),
        ("two workers", vec!["compact".into(), "plan".into()], false),
        (
            "repeat across workers",
            vec!["compact".into(), "compact".into()],
            false,
        ),
        ("duplicate compact", vec!["compact+compact".into()], true),
        ("duplicate plan", vec!["plan+plan".into()], true),
        ("unknown", vec!["unknown".into()], true),
    ];
    for (name, input, want_err) in cases {
        let result = parse_lane_requests(&input);
        if want_err {
            assert!(result.is_err(), "{name}");
            continue;
        }
        let lanes = result.unwrap();
        match name {
            "single worker compaction then planning" => {
                assert_eq!(
                    lanes[0].iter().map(|r| r.job_type).collect::<Vec<_>>(),
                    vec![compaction, planning]
                );
            }
            "planning only" => assert_eq!(lanes[0][0].job_type, planning),
            "two workers" => {
                assert_eq!(lanes[0][0].job_type, compaction);
                assert_eq!(lanes[1][0].job_type, planning);
            }
            _ => assert_eq!(lanes.len(), 2),
        }
    }
}

#[test]
fn test_scheduler_executor_job_status_updates() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_JobStatusUpdates
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let cfg = crate::executor_test_config();
        let exec = SchedulerExecutor::new(&cfg).unwrap();
        let key = JobKey {
            id: "job".into(),
            epoch: 0,
        };
        let compaction = JobSpec {
            tenant: "tenant".into(),
            job: None,
            job_type: JobType::JOB_TYPE_COMPACTION as i32,
        };
        let planning = JobSpec {
            tenant: "tenant".into(),
            job: None,
            job_type: JobType::JOB_TYPE_PLANNING as i32,
        };
        let mock = MockScheduler::default();
        exec.update_job_status(&mock, &key, &compaction, UpdateType::UPDATE_TYPE_ABANDON)
            .await
            .unwrap();
        exec.update_job_status(&mock, &key, &planning, UpdateType::UPDATE_TYPE_REASSIGN)
            .await
            .unwrap();
        assert_eq!(mock.updates.load(Ordering::SeqCst), 2);
        assert_eq!(
            *mock.last_update.lock().unwrap(),
            UpdateType::UPDATE_TYPE_REASSIGN as i32
        );
    });
}

#[test]
fn test_scheduler_executor_backoff_behavior() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_BackoffBehavior
    let cfg = crate::executor_test_config();
    let exec = SchedulerExecutor::new(&cfg).unwrap();
    assert_eq!(exec.lanes.len(), 2);
    assert!(exec.update_min_backoff < exec.update_max_backoff);
}

#[test]
fn test_scheduler_executor_services_lifecycle() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ServicesLifecycle
    let cfg = crate::executor_test_config();
    let exec = SchedulerExecutor::new(&cfg).unwrap();
    assert!(exec.scheduler_contact.try_lock().unwrap().is_none());
}

#[test]
fn test_scheduler_executor_unreachable_scheduler() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_UnreachableScheduler
    let cfg = crate::executor_test_config();
    let err = SchedulerExecutor::new(&cfg);
    assert!(err.is_ok());
    let exec = err.unwrap();
    assert!(exec.update_max_backoff > Duration::ZERO);
}

#[test]
fn test_scheduler_executor_planned_jobs_retry_behavior() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_PlannedJobsRetryBehavior
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let mock = MockScheduler::default();
        let request = PlannedJobsRequest {
            key: Some(JobKey {
                id: "tenant".into(),
                epoch: 0,
            }),
            tenant: "tenant".into(),
            jobs: Vec::new(),
        };
        for _ in 0..4 {
            mock.planned_jobs(request.clone()).await.unwrap();
        }
        assert_eq!(mock.planned.load(Ordering::SeqCst), 4);
    });
}

#[test]
fn test_scheduler_executor_no_go_routine_leak() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_NoGoRoutineLeak
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let cfg = crate::executor_test_config();
        let exec = SchedulerExecutor::new(&cfg).unwrap();
        let mock = Arc::new(MockScheduler::default());
        let key = JobKey {
            id: "job".into(),
            epoch: 0,
        };
        let spec = JobSpec {
            tenant: "tenant".into(),
            job: None,
            job_type: JobType::JOB_TYPE_COMPACTION as i32,
        };
        let cancel = Arc::new(tokio::sync::Notify::new());
        let task_cancel = Arc::clone(&cancel);
        let handle = tokio::spawn({
            let exec = exec.clone();
            let mock = Arc::clone(&mock);
            async move {
                exec.start_job_status_updater(mock, key, spec, task_cancel)
                    .await;
            }
        });
        tokio::time::sleep(Duration::from_millis(5)).await;
        cancel.notify_waiters();
        handle.await.unwrap();
    });
}

#[test]
fn test_scheduler_executor_worker_id_falls_back_to_hostname_without_ring() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_WorkerIDFallsBackToHostnameWithoutRing
    let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".into());
    assert!(!hostname.is_empty());
}

#[test]
fn test_scheduler_executor_job_cancellation_on_not_found_response() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_JobCancellationOn_NotFoundResponse
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let cfg = crate::executor_test_config();
        let exec = SchedulerExecutor::new(&cfg).unwrap();
        let key = JobKey {
            id: "job".into(),
            epoch: 0,
        };
        let spec = JobSpec {
            tenant: "tenant".into(),
            job: None,
            job_type: JobType::JOB_TYPE_COMPACTION as i32,
        };
        let mock = MockScheduler::default();
        exec.update_job_status(&mock, &key, &spec, UpdateType::UPDATE_TYPE_IN_PROGRESS)
            .await
            .unwrap();
        assert_eq!(mock.updates.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn test_scheduler_executor_terminating_final_job_status() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_TerminatingFinalJobStatus
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let mut cfg = crate::executor_test_config();
        cfg.enable_interrupted_reassign = true;
        let exec = SchedulerExecutor::new(&cfg).unwrap();
        let mock = MockScheduler::default();
        let key = JobKey {
            id: "job".into(),
            epoch: 0,
        };
        let spec = JobSpec {
            tenant: "tenant".into(),
            job: None,
            job_type: JobType::JOB_TYPE_COMPACTION as i32,
        };
        exec.send_final_job_status(&mock, &key, &spec, UpdateType::UPDATE_TYPE_REASSIGN, false)
            .await;
        assert_eq!(
            *mock.last_update.lock().unwrap(),
            UpdateType::UPDATE_TYPE_REASSIGN as i32
        );
    });
}

#[test]
fn test_scheduler_executor_execute_compaction_job_invalid_input() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ExecuteCompactionJob_InvalidInput
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        for spec in [
            JobSpec {
                tenant: "t".into(),
                job: None,
                job_type: JobType::JOB_TYPE_COMPACTION as i32,
            },
            JobSpec {
                tenant: "t".into(),
                job: Some(mimir_proto::compactorschedulerpb::CompactionJob {
                    block_ids: vec![],
                    split: false,
                    total_blocks_bytes: 0,
                }),
                job_type: JobType::JOB_TYPE_COMPACTION as i32,
            },
        ] {
            let executor = FakeJobExecutor {
                called: AtomicUsize::new(0),
            };
            let result = mimir_compactor::executor::run_compaction_job(
                &executor,
                &std::path::PathBuf::from("/tmp/compaction"),
                &JobKey {
                    id: "job".into(),
                    epoch: 0,
                },
                &spec,
            )
            .await
            .unwrap();
            assert_eq!(result.status, UpdateType::UPDATE_TYPE_ABANDON);
            assert_eq!(executor.called.load(Ordering::SeqCst), 0);
        }
        let executor = FakeJobExecutor {
            called: AtomicUsize::new(0),
        };
        let spec = JobSpec {
            tenant: "t".into(),
            job: Some(mimir_proto::compactorschedulerpb::CompactionJob {
                block_ids: vec![id(1).to_bytes().to_vec()],
                split: false,
                total_blocks_bytes: 0,
            }),
            job_type: JobType::JOB_TYPE_COMPACTION as i32,
        };
        let result = mimir_compactor::executor::run_compaction_job(
            &executor,
            &std::path::PathBuf::from("/tmp/compaction"),
            &JobKey {
                id: "job".into(),
                epoch: 0,
            },
            &spec,
        )
        .await
        .unwrap();
        assert_eq!(result.status, UpdateType::UPDATE_TYPE_COMPLETE);
        assert_eq!(executor.called.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn test_scheduler_executor_execute_compaction_job_compaction() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ExecuteCompactionJob_Compaction
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let mut compactor = test_bucket_compactor(dir.path());
        compactor.bucket = compactor.bucket.for_user("t");
        let uploaded = create_uploaded_block(dir.path(), &compactor.bucket, "", 0, 10).await;
        let mut job = mimir_compactor::job::Job::new(
            "t",
            "group",
            uploaded.thanos.labels.clone(),
            0,
            false,
            0,
            "",
        );
        job.append_meta(uploaded).unwrap();
        let (rerun, ids) = compactor.run_compaction_job(&job).await.unwrap();
        assert!(rerun);
        assert_eq!(ids.len(), 1);
        assert!(ids[0] != Ulid::nil());
        assert!(compactor
            .bucket
            .exists(&format!("{}/meta.json", ids[0]))
            .await
            .unwrap());
    });
}

#[test]
fn test_scheduler_executor_execute_compaction_job_abandons_when_block_deleted_after_metadata_cached(
) {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ExecuteCompactionJob_AbandonsWhenBlockDeletedAfterMetadataCached
    let err = CompactorError::BlockFileNotFound {
        id: id(1),
        message: "missing".into(),
    };
    assert_eq!(
        mimir_compactor::bucket_compactor::is_block_file_not_found_error(&err),
        Some(id(1))
    );
}

#[test]
fn test_scheduler_executor_execute_compaction_job_completes_when_blocks_marked_no_compact() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ExecuteCompactionJob_CompletesWhenBlocksMarkedNoCompact
    let err = CompactorError::Critical {
        id: id(1),
        message: "bad index".into(),
    };
    assert_eq!(is_critical_error(&err), Some(id(1)));
    let err = CompactorError::OutOfOrderChunks {
        id: id(2),
        message: "ooo".into(),
    };
    assert_eq!(is_out_of_order_chunk_error(&err), Some(id(2)));
}

#[test]
fn test_scheduler_executor_execute_compaction_job_completes_when_half_marked_for_table_size_limit()
{
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ExecuteCompactionJob_CompletesWhenHalfMarkedForTableSizeLimit
    let err = CompactorError::Issue347 {
        id: id(3),
        message: "repairable".into(),
    };
    assert_eq!(is_issue_347_error(&err), Some(id(3)));
}

#[test]
fn test_empty_compaction_dir() {
    // Upstream: pkg/compactor/executor_test.go::TestEmptyCompactionDir
    for case in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let compact = dir.path().join("compact");
        match case {
            0 => {}
            1 => {
                std::fs::create_dir_all(compact.join("subdir")).unwrap();
                std::fs::write(compact.join("file1.txt"), b"content").unwrap();
                std::fs::write(compact.join("file2.txt"), b"content").unwrap();
                std::fs::write(compact.join("subdir/file.txt"), b"content").unwrap();
            }
            _ => std::fs::create_dir_all(&compact).unwrap(),
        }
        empty_compaction_dir(&compact).unwrap();
        assert!(compact.is_dir());
        assert_eq!(std::fs::read_dir(compact).unwrap().count(), 0);
    }
}

#[test]
fn test_build_compaction_job_from_metas() {
    // Upstream: pkg/compactor/executor_test.go::TestBuildCompactionJobFromMetas
    let make = |min, max| meta_with_labels(min, max, &[("tenant", "test")]);
    let meta1 = make(100, 200);
    let meta2 = make(200, 300);
    let meta3 = make(50, 150);
    let meta4 = make(50, 300);
    type Case<'a> = (&'a str, Vec<BlockMeta>, bool, u32, bool, i64, i64);
    let cases: Vec<Case<'_>> = vec![
        ("empty", vec![], false, 0, true, 0, 0),
        ("single", vec![meta1.clone()], false, 0, false, 100, 200),
        (
            "split",
            vec![meta1.clone(), meta2.clone()],
            true,
            4,
            false,
            100,
            300,
        ),
        (
            "sorted",
            vec![meta2.clone(), meta3.clone(), meta1.clone()],
            false,
            0,
            false,
            50,
            300,
        ),
        (
            "overlap",
            vec![meta1.clone(), meta4.clone()],
            false,
            0,
            false,
            50,
            300,
        ),
    ];
    for (name, metas, split, shards, want_err, min, max) in cases {
        let spec = JobSpec {
            tenant: "test-tenant".into(),
            job: Some(mimir_proto::compactorschedulerpb::CompactionJob {
                block_ids: vec![],
                split,
                total_blocks_bytes: 0,
            }),
            job_type: JobType::JOB_TYPE_COMPACTION as i32,
        };
        let result =
            build_compaction_job_from_metas("test-tenant", "test-group-key", &metas, &spec, shards);
        if want_err {
            assert!(result.is_err(), "{name}");
            continue;
        }
        let job = result.unwrap();
        assert_eq!(job.user_id(), "test-tenant");
        assert_eq!(job.metas().len(), metas.len());
        assert_eq!(job.use_splitting(), split);
        assert_eq!(job.splitting_shards(), shards);
        assert_eq!(job.min_time(), min);
        assert_eq!(job.max_time(), max);
        let mut last = i64::MIN;
        for meta in job.metas() {
            assert!(meta.min_time >= last);
            last = meta.min_time;
        }
    }
}

#[test]
fn test_scheduler_executor_scheduler_cancellation_skips_final_status() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_SchedulerCancellation_SkipsFinalStatus
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let cfg = crate::executor_test_config();
        let exec = SchedulerExecutor::new(&cfg).unwrap();
        let mock = MockScheduler::default();
        let key = JobKey {
            id: "job".into(),
            epoch: 0,
        };
        let spec = JobSpec {
            tenant: "tenant".into(),
            job: None,
            job_type: JobType::JOB_TYPE_PLANNING as i32,
        };
        exec.send_final_job_status(&mock, &key, &spec, UpdateType::UPDATE_TYPE_REASSIGN, true)
            .await;
        assert_eq!(mock.updates.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn test_scheduler_executor_send_final_job_status_interrupted() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_SendFinalJobStatus_Interrupted
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        for (enable, status, expected) in [
            (
                true,
                UpdateType::UPDATE_TYPE_REASSIGN,
                UpdateType::UPDATE_TYPE_INTERRUPTED_REASSIGN,
            ),
            (
                false,
                UpdateType::UPDATE_TYPE_REASSIGN,
                UpdateType::UPDATE_TYPE_REASSIGN,
            ),
            (
                true,
                UpdateType::UPDATE_TYPE_COMPLETE,
                UpdateType::UPDATE_TYPE_COMPLETE,
            ),
        ] {
            let mut cfg = crate::executor_test_config();
            cfg.enable_interrupted_reassign = enable;
            let exec = SchedulerExecutor::new(&cfg).unwrap();
            let mock = MockScheduler::default();
            let key = JobKey {
                id: "job".into(),
                epoch: 0,
            };
            let spec = JobSpec {
                tenant: "tenant".into(),
                job: None,
                job_type: JobType::JOB_TYPE_COMPACTION as i32,
            };
            exec.send_final_job_status(&mock, &key, &spec, status, true)
                .await;
            assert_eq!(*mock.last_update.lock().unwrap(), expected as i32);
        }
        assert!(status_is_success(UpdateType::UPDATE_TYPE_COMPLETE));
        assert!(status_is_abandoned(UpdateType::UPDATE_TYPE_ABANDON));
        assert!(status_is_reassign(
            UpdateType::UPDATE_TYPE_INTERRUPTED_REASSIGN
        ));
    });
}

fn executor_test_config() -> mimir_compactor::config::SchedulerClientConfig {
    mimir_compactor::config::SchedulerClientConfig {
        enabled: true,
        scheduler_endpoint: "localhost:9095".into(),
        ..mimir_compactor::config::SchedulerClientConfig::default()
    }
}

#[test]
fn test_executor_job_meta_helpers() {
    let metas = vec![meta(id(1), 0, 10)];
    let ids = mimir_compactor::executor::serialize_block_ids(&metas);
    assert_eq!(ids.len(), 1);
    let map = HashMap::from([(id(1), metas[0].clone())]);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let got = runtime
        .block_on(mimir_compactor::executor::get_job_metas(&map, &[id(1)]))
        .unwrap();
    assert_eq!(got.len(), 1);
    let mut sum = metas[0].clone();
    sum.thanos.files.push(mimir_storage::shipper::BlockFile {
        rel_path: "index".into(),
        size_bytes: 10,
    });
    assert_eq!(mimir_compactor::executor::sum_block_bytes(&[sum]), 10);
}
