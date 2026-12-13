//! Upstream persistence tests for the compactor scheduler.

mod common;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use common::*;
use mimir_compactor::scheduler::job::{TrackedJob, PLAN_JOB_ID};
use mimir_compactor::scheduler::persistence::{
    job_persistence_manager_factory as make_persistence_manager, JobPersistenceManager,
    TenantAllowList,
};
use mimir_compactor::scheduler::persistence_bbolt::{
    metadata_bucket_name, open_bbolt_job_persistence_manager, read_raw_bucket, shard_file_path,
    shard_for_tenant, write_raw_bucket, BboltConfig, METADATA_BUCKET_NAME,
};
use mimir_proto::compactorschedulerpb::StoredJobStatus;

// Upstream: pkg/compactor/scheduler/persistence_bbolt_test.go::TestBboltJobPersistenceManager_InitializeTenant
#[test]
fn bbolt_job_persistence_manager_initialize_tenant() {
    let test = TestManager::open(1);
    let manager = &test.manager;
    let persister = manager
        .initialize_tenant("tenant")
        .expect("initialize tenant");
    assert!(Arc::strong_count(&persister) >= 1);
    assert!(manager.has_tenant_bucket("tenant"));
    assert!(manager.tenant_in_shard(0, "tenant"));
    manager.close().expect("close");
}

// Upstream: pkg/compactor/scheduler/persistence_bbolt_test.go::TestBboltJobPersistenceManager_RecoverAll
#[test]
fn bbolt_job_persistence_manager_recover_all() {
    let test = TestManager::open(1);
    let manager = test.manager;

    let recovered = manager
        .recover_all(&TenantAllowList::allow_all())
        .expect("empty recover");
    assert!(recovered.is_empty());

    let tenant_persister = manager.initialize_tenant("foo").expect("initialize");
    write_job(&tenant_persister, Arc::new(test_compaction_job("id")));
    write_job(&tenant_persister, Arc::new(test_plan_job()));

    let recovered = manager
        .recover_all(&TenantAllowList::allow_all())
        .expect("recover");
    assert_eq!(recovered.len(), 1);
    assert!(recovered.contains_key("foo"));
    let tenant = &recovered["foo"];
    assert_eq!(tenant.compaction_jobs.len(), 1);
    assert_eq!(tenant.compaction_jobs[0].id(), "id");
    assert!(tenant.plan_job.is_some());
    assert_eq!(tenant.plan_job.as_ref().map(|j| j.id()), Some(PLAN_JOB_ID));
}

// Upstream: pkg/compactor/scheduler/persistence_bbolt_test.go::TestBboltJobPersistenceManager_RecoverAll_Cleanup
#[test]
fn bbolt_job_persistence_manager_recover_all_cleanup() {
    let test = TestManager::open(1);
    let manager = test.manager;

    let invalid_name = b"@".to_vec();
    let mut raw = std::collections::BTreeMap::new();
    raw.insert(b"k".to_vec(), b"v".to_vec());
    write_raw_bucket(&test.shard_dir, 0, &invalid_name, raw).expect("invalid tenant bucket");
    manager
        .create_bucket_on_shard(0, "disallowed")
        .expect("disallowed tenant bucket");

    let persister = manager
        .initialize_tenant("valid-tenant")
        .expect("initialize");
    let compaction = Arc::new(test_compaction_job("id"));
    write_job(&persister, compaction.clone());
    manager
        .put_raw_job("valid-tenant", b"corrupt", b"invalid protobuf")
        .expect("corrupt job");

    let allowed = TenantAllowList::allow_all().deny("disallowed");
    let recovered = manager.recover_all(&allowed).expect("recover");

    assert_eq!(recovered.len(), 1);
    assert!(recovered.contains_key("valid-tenant"));
    let tenant = &recovered["valid-tenant"];
    assert_eq!(tenant.compaction_jobs.len(), 1);
    assert_eq!(tenant.compaction_jobs[0].id(), "id");

    assert!(!manager.tenant_in_shard(0, "@"));
    assert_eq!(
        read_raw_bucket(&test.shard_dir, 0, b"@").expect("raw"),
        None
    );
    assert!(!manager.tenant_in_shard(0, "disallowed"));
    assert!(manager.tenant_in_shard(0, "valid-tenant"));
    assert_eq!(
        manager.raw_job("valid-tenant", b"corrupt").expect("raw"),
        None
    );
    assert!(manager
        .raw_job("valid-tenant", b"id")
        .expect("raw")
        .is_some());
}

#[test]
fn persistence_is_durable_across_manager_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let manager = open_bbolt_job_persistence_manager(dir.path(), 2).expect("open");
    let persister = manager.initialize_tenant("tenant").expect("initialize");
    let original = Arc::new(test_compaction_job("job"));
    write_job(&persister, original.clone());
    manager.close().expect("close");

    let manager = open_bbolt_job_persistence_manager(dir.path(), 2).expect("reopen");
    let recovered = manager.recover_all(&allow_all()).expect("recover");
    let tenant = recovered.get("tenant").expect("tenant");
    assert_eq!(tenant.compaction_jobs.len(), 1);
    assert_eq!(tenant.compaction_jobs[0].id(), "job");
    assert_eq!(tenant.compaction_jobs[0].epoch(), original.epoch());
    manager.close().expect("close");
}

#[test]
fn write_and_delete_jobs_is_atomic() {
    let test = TestManager::open(1);
    let manager = test.manager;
    let persister = manager.initialize_tenant("tenant").expect("initialize");
    let old_job: Arc<dyn TrackedJob> = Arc::new(test_compaction_job("old"));
    let new_job: Arc<dyn TrackedJob> = Arc::new(test_compaction_job("new"));
    write_job(&persister, old_job.clone());

    persister
        .write_and_delete_jobs(
            std::slice::from_ref(&new_job),
            std::slice::from_ref(&old_job),
        )
        .expect("atomic update");

    let recovered = manager.recover_all(&allow_all()).expect("recover");
    let tenant = recovered.get("tenant").expect("tenant");
    assert_eq!(tenant.compaction_jobs.len(), 1);
    assert_eq!(tenant.compaction_jobs[0].id(), "new");
}

// Upstream: pkg/compactor/scheduler/persistence_bbolt_test.go::TestBboltJobPersister_Drop
#[test]
fn bbolt_job_persister_drop() {
    let test = TestManager::open(1);
    let manager = test.manager;
    let persister = manager.initialize_tenant("tenant").expect("initialize");
    persister.drop_tenant().expect("drop");
    assert!(!manager.has_tenant_bucket("tenant"));
}

// Upstream: pkg/compactor/scheduler/persistence_bbolt_test.go::TestShardForTenant
#[test]
fn shard_for_tenant_matches_contract() {
    let tenants = ["foo", "bar", "baz"];
    for tenant in tenants {
        assert_eq!(shard_for_tenant(tenant, 1), 0);
    }
    for tenant in tenants {
        let shard = shard_for_tenant(tenant, 16);
        assert!(shard < 16);
    }
}

// Upstream: pkg/compactor/scheduler/persistence_bbolt_test.go::TestMetadataBucketNameIsInvalidTenantID
#[test]
fn metadata_bucket_name_is_invalid_tenant_id() {
    assert_eq!(metadata_bucket_name(), METADATA_BUCKET_NAME);
    assert!(mimir_common::tenant::valid_tenant_id(METADATA_BUCKET_NAME).is_err());
}

// Upstream: pkg/compactor/scheduler/persistence_bbolt_test.go::TestBboltJobPersistenceManager_CreationTimePersists
#[test]
fn bbolt_job_persistence_manager_creation_time_persists() {
    let dir = tempfile::tempdir().expect("tempdir");
    let manager = open_bbolt_job_persistence_manager(dir.path(), 1).expect("open");
    let original = manager.creation_time();
    assert!(original > SystemTime::UNIX_EPOCH);
    manager.close().expect("close");

    let manager = open_bbolt_job_persistence_manager(dir.path(), 1).expect("reopen");
    assert_eq!(manager.creation_time(), original);
    manager.close().expect("close");
}

// Upstream: pkg/compactor/scheduler/persistence_bbolt_test.go::TestRunMigration_ScaleUp
#[test]
fn run_migration_scale_up() {
    let dir = tempfile::tempdir().expect("tempdir");
    let manager = open_bbolt_job_persistence_manager(dir.path(), 1).expect("open");
    let original_creation = manager.creation_time();
    assert!(original_creation > SystemTime::UNIX_EPOCH);

    let tenants = ["foo", "bar", "baz"];
    for tenant in tenants {
        let persister = manager.initialize_tenant(tenant).expect("initialize");
        write_job(&persister, Arc::new(test_compaction_job("job")));
    }
    manager.close().expect("close");

    let manager = open_bbolt_job_persistence_manager(dir.path(), 2).expect("reopen");
    assert_eq!(manager.creation_time(), original_creation);
    assert_eq!(manager.shard_count(), 2);

    let trackers = recover(&manager);
    assert_eq!(trackers.len(), tenants.len());
    for tenant in tenants {
        let tracker = trackers.get(tenant).expect("tracker");
        assert!(tracker.compaction_jobs.iter().any(|job| job.id() == "job"));

        let expected_shard = shard_for_tenant(tenant, 2);
        assert!(manager.tenant_in_shard(expected_shard, tenant));
        assert!(!manager.tenant_in_shard(1 - expected_shard, tenant));
    }
}

// Upstream: pkg/compactor/scheduler/persistence_bbolt_test.go::TestRunMigration_ScaleDown
#[test]
fn run_migration_scale_down() {
    let dir = tempfile::tempdir().expect("tempdir");
    let manager = open_bbolt_job_persistence_manager(dir.path(), 2).expect("open");
    let original_creation = manager.creation_time();
    assert!(original_creation > SystemTime::UNIX_EPOCH);

    let p0 = manager
        .initialize_tenant_on_shard(0, "tenant1")
        .expect("initialize tenant1");
    write_job(&p0, Arc::new(test_compaction_job("job1")));
    let p1 = manager
        .initialize_tenant_on_shard(1, "tenant2")
        .expect("initialize tenant2");
    write_job(&p1, Arc::new(test_compaction_job("job2")));
    manager.close().expect("close");

    let manager = open_bbolt_job_persistence_manager(dir.path(), 1).expect("reopen");
    assert_eq!(manager.creation_time(), original_creation);
    assert_eq!(manager.shard_count(), 1);
    assert!(!shard_file_path(dir.path(), 1).exists());

    let trackers = recover(&manager);
    assert_eq!(trackers.len(), 2);
    assert!(trackers["tenant1"]
        .compaction_jobs
        .iter()
        .any(|job| job.id() == "job1"));
    assert!(trackers["tenant2"]
        .compaction_jobs
        .iter()
        .any(|job| job.id() == "job2"));
}

#[test]
fn migration_preserves_non_utf8_bucket_names() {
    let dir = tempfile::tempdir().expect("tempdir");
    let manager = open_bbolt_job_persistence_manager(dir.path(), 1).expect("open");
    let bucket_name = vec![0xff, 0xfe, b'x'];
    let mut bucket = std::collections::BTreeMap::new();
    bucket.insert(b"key".to_vec(), b"value".to_vec());
    manager.close().expect("close");

    write_raw_bucket(dir.path(), 0, &bucket_name, bucket.clone()).expect("raw bucket");
    let manager = open_bbolt_job_persistence_manager(dir.path(), 2).expect("reopen");
    let tenant = String::from_utf8_lossy(&bucket_name).into_owned();
    let target = shard_for_tenant(&tenant, 2);
    assert_eq!(
        read_raw_bucket(dir.path(), target, &bucket_name).expect("read"),
        Some(bucket)
    );
    manager.close().expect("close");
}

// Upstream: pkg/compactor/scheduler/persistence_bbolt_test.go::TestBboltJobPersister_WriteReadDelete
#[test]
fn bbolt_job_persister_write_read_delete() {
    let now = SystemTime::now();
    let blocks = test_block_ids();

    let compaction = compaction_job_with_metadata(
        "id",
        now,
        StoredJobStatus::STORED_JOB_STATUS_AVAILABLE,
        now + Duration::from_secs(10),
        1,
        234,
        blocks.clone(),
        true,
        1,
        12345,
    );
    let plan = plan_job_with_metadata(
        now,
        StoredJobStatus::STORED_JOB_STATUS_COMPLETE,
        now + Duration::from_secs(10),
        1,
        234,
    );

    for job in [Arc::new(compaction) as Arc<dyn TrackedJob>, Arc::new(plan)] {
        let test = TestManager::open(1);
        let manager = test.manager;
        let persister = manager.initialize_tenant("tenant").expect("initialize");
        persister.write_job(job.clone()).expect("write");

        let recovered = recover(&manager);
        let tenant = recovered.get("tenant").expect("tenant");
        let read_job: Arc<dyn TrackedJob> = if let Some(plan) = &tenant.plan_job {
            Arc::new(plan.clone())
        } else {
            Arc::new(tenant.compaction_jobs[0].clone())
        };
        assert_job_fields(job.as_ref(), read_job.as_ref());
        if let Some(compaction) = tenant.compaction_jobs.first() {
            assert_eq!(compaction.value.blocks, blocks);
            assert!(compaction.value.is_split);
            assert_eq!(compaction.order, 1);
            assert_eq!(compaction.total_block_bytes, 12345);
        }

        persister.delete_job(job.clone()).expect("delete");
        let recovered = recover(&manager);
        let tenant = recovered.get("tenant").expect("tenant");
        assert!(tenant.compaction_jobs.is_empty());
        assert!(tenant.plan_job.is_none());
    }
}

// Upstream: pkg/compactor/scheduler/persistence_test.go::TestJobPersistenceManagerFactory
#[test]
fn job_persistence_manager_factory_matches_upstream() {
    let dir = tempfile::tempdir().expect("tempdir");
    let bbolt_cfg = mimir_compactor::scheduler::config::Config {
        persistence_type: "bbolt".to_owned(),
        bbolt: BboltConfig {
            dir: dir.path().join("shards").to_string_lossy().into_owned(),
            shard_count: 4,
        },
        ..mimir_compactor::scheduler::config::Config::default()
    };
    let manager = make_persistence_manager(&bbolt_cfg).expect("bbolt manager");
    manager.close().expect("close");

    let nop_cfg = mimir_compactor::scheduler::config::Config {
        persistence_type: "none".to_owned(),
        ..mimir_compactor::scheduler::config::Config::default()
    };
    let manager = make_persistence_manager(&nop_cfg).expect("nop manager");
    manager.close().expect("close");

    let invalid_cfg = mimir_compactor::scheduler::config::Config {
        persistence_type: "invalid".to_owned(),
        ..mimir_compactor::scheduler::config::Config::default()
    };
    assert!(make_persistence_manager(&invalid_cfg).is_err());
}

#[test]
fn tenant_allow_list_matches_dskit_semantics() {
    let all = TenantAllowList::allow_all();
    assert!(all.is_allowed("anyone"));

    let enabled = TenantAllowList::from_slices(&["A", "B"], &[] as &[&str]);
    assert!(enabled.is_allowed("A"));
    assert!(enabled.is_allowed("B"));
    assert!(!enabled.is_allowed("C"));

    let disabled = TenantAllowList::from_slices(&[] as &[&str], &["A"]);
    assert!(!disabled.is_allowed("A"));
    assert!(disabled.is_allowed("B"));

    let both = TenantAllowList::from_slices(&["A", "B"], &["B", "C"]);
    assert!(both.is_allowed("A"));
    assert!(!both.is_allowed("B"));
    assert!(!both.is_allowed("C"));
    assert!(!both.is_allowed("D"));
}

#[test]
fn shard_for_tenant_matches_upstream_vectors() {
    // Vectors generated from .ref Mimir shardForTenant(xxhash+jumpHash).
    let cases = [
        ("foo", [0, 0, 0, 3, 10, 10]),
        ("bar", [0, 1, 2, 2, 15, 15]),
        ("baz", [0, 0, 0, 0, 7, 7]),
        ("tenant1", [0, 1, 1, 3, 3, 3]),
        ("tenant2", [0, 0, 0, 0, 11, 16]),
        ("valid-tenant", [0, 0, 2, 2, 2, 2]),
        ("disallowed", [0, 0, 0, 0, 11, 11]),
        ("abc", [0, 0, 0, 3, 14, 14]),
        ("abcdefghijklmnopqrstuvwxyz0123456789", [0, 1, 2, 2, 6, 6]),
        (
            "hello world this is a longer tenant string > 32 bytes",
            [0, 0, 0, 0, 9, 9],
        ),
    ];
    let shard_counts = [1usize, 2, 3, 4, 16, 17];
    for (tenant, expected) in cases {
        let actual: Vec<usize> = shard_counts
            .iter()
            .map(|&count| shard_for_tenant(tenant, count))
            .collect();
        assert_eq!(actual, expected, "tenant {tenant}");
    }
}

#[test]
fn factory_rejects_invalid_bbolt_config() {
    let config = mimir_compactor::scheduler::config::Config {
        persistence_type: "bbolt".to_owned(),
        bbolt: BboltConfig {
            dir: String::new(),
            shard_count: 0,
        },
        ..mimir_compactor::scheduler::config::Config::default()
    };
    assert!(make_persistence_manager(&config).is_err());
}
