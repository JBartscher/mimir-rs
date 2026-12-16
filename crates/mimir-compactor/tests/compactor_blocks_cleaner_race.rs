#![allow(clippy::unwrap_used)]
#![allow(non_snake_case)]

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use mimir_storage::BucketClient;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOpts,
    PutOptions, PutPayload, PutResult,
};

use mimir_compactor::blocks_cleaner::convert_bucket_index_to_metas_for_compaction_job_planning;
use mimir_storage::shipper::{BlockMeta, META_FILENAME};
use mimir_storage::tsdb_blocks::bucketindex::{
    read_index, write_index, Block, BlockDeletionMark, BlockDeletionMarks, Blocks, Index,
};
use ulid::Ulid;

mod blocks_cleaner_common;
use blocks_cleaner_common::*;

/// Gate that stays open once opened, like a closed Go channel.
#[derive(Clone)]
struct Latch(Arc<tokio::sync::watch::Sender<bool>>);

impl Latch {
    fn new() -> Self {
        Self(Arc::new(tokio::sync::watch::channel(false).0))
    }

    fn open(&self) {
        self.0.send_replace(true);
    }

    async fn wait(&self) {
        let mut rx = self.0.subscribe();
        let _ = rx.wait_for(|opened| *opened).await;
    }
}

type Hook = Arc<dyn Fn(String) -> BoxFuture<'static, ()> + Send + Sync>;

/// Go's hookBucket: runs hooks around list-with-delimiter (Iter), get and delete.
#[derive(Clone, Default)]
struct Hooks {
    pre_iter: Option<Hook>,
    post_iter: Option<Hook>,
    pre_get: Option<Hook>,
    pre_delete: Option<Hook>,
    post_delete: Option<Hook>,
}

fn hook<F, Fut>(f: F) -> Option<Hook>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    Some(Arc::new(move |name| Box::pin(f(name))))
}

async fn run(hook: &Option<Hook>, name: &str) {
    if let Some(hook) = hook {
        hook(name.to_owned()).await;
    }
}

fn base(name: &str) -> &str {
    name.trim_end_matches('/').rsplit('/').next().unwrap_or("")
}

struct HookStore {
    inner: Arc<dyn ObjectStore>,
    hooks: Hooks,
}

impl std::fmt::Debug for HookStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HookStore")
    }
}

impl std::fmt::Display for HookStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HookStore")
    }
}

#[async_trait]
impl ObjectStore for HookStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOpts,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if !options.head {
            run(&self.hooks.pre_get, location.as_ref()).await;
        }
        self.inner.get_opts(location, options).await
    }

    async fn delete(&self, location: &ObjPath) -> object_store::Result<()> {
        run(&self.hooks.pre_delete, location.as_ref()).await;
        let result = self.inner.delete(location).await;
        run(&self.hooks.post_delete, location.as_ref()).await;
        result
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'_, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<ListResult> {
        let dir = prefix.map(|p| p.as_ref().to_owned()).unwrap_or_default();
        run(&self.hooks.pre_iter, &dir).await;
        let result = self.inner.list_with_delimiter(prefix).await;
        run(&self.hooks.post_iter, &dir).await;
        result
    }

    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

fn hooked_bucket(inner: &Arc<dyn ObjectStore>, hooks: Hooks) -> BucketClient {
    BucketClient::from_object_store(
        Arc::new(HookStore {
            inner: Arc::clone(inner),
            hooks,
        }),
        "test",
        "INMEMORY",
    )
}

type Events = Arc<std::sync::Mutex<Vec<&'static str>>>;

fn record(events: &Events, event: &'static str) {
    events.lock().unwrap().push(event);
}

fn position(events: &[&'static str], event: &str) -> usize {
    events
        .iter()
        .position(|e| *e == event)
        .unwrap_or_else(|| panic!("event {event:?} never happened: {events:?}"))
}

const TENANT: &str = "user-1";
const DELETION_DELAY: Duration = Duration::from_secs(3600);

/// Two blocks, one of them marked for deletion before the deletion delay.
async fn race_fixture() -> (Arc<dyn ObjectStore>, BucketClient, Ulid, Ulid) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let bucket = BucketClient::from_object_store(Arc::clone(&store), "test", "INMEMORY");
    let b1 = create_block(&bucket, TENANT, 1, 10, 20, BTreeMap::new()).await;
    let b2 = create_block(&bucket, TENANT, 2, 20, 30, BTreeMap::new()).await;
    create_deletion_mark(
        &bucket,
        TENANT,
        b1,
        SystemTime::now() - DELETION_DELAY - Duration::from_secs(60),
    )
    .await;
    (store, bucket, b1, b2)
}

async fn run_both_cleaners(
    bucket1: BucketClient,
    bucket2: BucketClient,
    verify_bucket: &BucketClient,
    b1: Ulid,
    b2: Ulid,
) {
    let mut c1 = cleaner(bucket1, cfg_provider());
    c1.cfg.deletion_delay = DELETION_DELAY;
    let mut c2 = cleaner(bucket2, cfg_provider());
    c2.cfg.deletion_delay = DELETION_DELAY;

    let (r1, r2) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(c1.clean_user(TENANT), c2.clean_user(TENANT))
    })
    .await
    .expect("cleaners deadlocked");
    r1.expect("cleaner 1");
    r2.expect("cleaner 2");

    let idx = read_index(verify_bucket, TENANT).await.expect("index");
    assert!(idx.blocks.get_ulids().contains(&b2));
    // The block marked for deletion should be deleted. Due to the race it is either gone
    // from the index, or it is still listed and its deletion mark must still be indexed.
    if idx.blocks.get_ulids().contains(&b1) {
        assert!(idx.block_deletion_marks.get_ulids().contains(&b1));
    } else {
        assert!(!idx.block_deletion_marks.get_ulids().contains(&b1));
    }
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_RaceCondition_CleanerUpdatesBucketIndexWhileAnotherCleanerDeletesBlocks
// Case: the 2nd cleaner lists markers after the 1st cleaner has started deleting some blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestBlocksCleaner_RaceCondition_SecondCleanerListsMarkersAfterFirstStartedDeleting() {
    let (store, bucket, b1, b2) = race_fixture().await;
    let events: Events = Default::default();
    let cleaner2_list_markers_started = Latch::new();
    let cleaner2_list_markers_unblocked = Latch::new();

    let cleaner1 = hooked_bucket(
        &store,
        Hooks {
            pre_iter: hook({
                let started = cleaner2_list_markers_started.clone();
                move |dir| {
                    let started = started.clone();
                    async move {
                        // When listing blocks, wait until the 2nd cleaner started to list markers.
                        if base(&dir) == TENANT {
                            started.wait().await;
                        }
                    }
                }
            }),
            post_delete: hook({
                let unblocked = cleaner2_list_markers_unblocked.clone();
                let events = events.clone();
                let once = Arc::new(AtomicBool::new(false));
                move |name| {
                    let unblocked = unblocked.clone();
                    let events = events.clone();
                    let once = once.clone();
                    async move {
                        // The deletion mark is the last object deleted of a block: unblock the
                        // 2nd cleaner's markers listing.
                        if base(&name) == "deletion-mark.json" && !once.swap(true, Ordering::SeqCst)
                        {
                            record(&events, "cleaner1 deleted block1's deletion mark");
                            unblocked.open();
                        }
                    }
                }
            }),
            ..Default::default()
        },
    );
    let cleaner2 = hooked_bucket(
        &store,
        Hooks {
            pre_iter: hook({
                let started = cleaner2_list_markers_started.clone();
                let unblocked = cleaner2_list_markers_unblocked.clone();
                let events = events.clone();
                let once = Arc::new(AtomicBool::new(false));
                move |dir| {
                    let started = started.clone();
                    let unblocked = unblocked.clone();
                    let events = events.clone();
                    let once = once.clone();
                    async move {
                        if base(&dir) == "markers" && !once.swap(true, Ordering::SeqCst) {
                            // Signal that the 2nd cleaner is about to list markers, then wait
                            // until it may proceed.
                            record(&events, "cleaner2 starts listing markers");
                            started.open();
                            unblocked.wait().await;
                            record(&events, "cleaner2 lists markers");
                        }
                    }
                }
            }),
            ..Default::default()
        },
    );

    run_both_cleaners(cleaner1, cleaner2, &bucket, b1, b2).await;

    let events = events.lock().unwrap().clone();
    assert!(
        position(&events, "cleaner2 starts listing markers")
            < position(&events, "cleaner1 deleted block1's deletion mark")
            && position(&events, "cleaner1 deleted block1's deletion mark")
                < position(&events, "cleaner2 lists markers"),
        "cleaner 2 must list markers only after cleaner 1 deleted the block: {events:?}"
    );
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_RaceCondition_CleanerUpdatesBucketIndexWhileAnotherCleanerDeletesBlocks
// Case: the 2nd cleaner fetches new deletion marks after the 1st cleaner has started deleting
// blocks for the new deletion marks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestBlocksCleaner_RaceCondition_SecondCleanerFetchesDeletionMarksAfterFirstDeletedThem() {
    let (store, bucket, b1, b2) = race_fixture().await;
    let events: Events = Default::default();
    let cleaner2_list_markers_started = Latch::new();
    let cleaner2_get_deletion_mark_unblocked = Latch::new();

    // The 1st cleaner deletes deletion marks only once the 2nd cleaner has discovered them.
    let cleaner1 = hooked_bucket(
        &store,
        Hooks {
            pre_delete: hook({
                let started = cleaner2_list_markers_started.clone();
                move |name| {
                    let started = started.clone();
                    async move {
                        if base(&name) == "deletion-mark.json" {
                            started.wait().await;
                        }
                    }
                }
            }),
            post_delete: hook({
                let unblocked = cleaner2_get_deletion_mark_unblocked.clone();
                let events = events.clone();
                let once = Arc::new(AtomicBool::new(false));
                move |name| {
                    let unblocked = unblocked.clone();
                    let events = events.clone();
                    let once = once.clone();
                    async move {
                        if base(&name) == "deletion-mark.json" && !once.swap(true, Ordering::SeqCst)
                        {
                            record(&events, "cleaner1 deleted block1's deletion mark");
                            unblocked.open();
                        }
                    }
                }
            }),
            ..Default::default()
        },
    );
    // The 2nd cleaner discovers the marks before the 1st deletes the blocks, and fetches their
    // content only afterwards.
    let cleaner2 = hooked_bucket(
        &store,
        Hooks {
            post_iter: hook({
                let started = cleaner2_list_markers_started.clone();
                let events = events.clone();
                let once = Arc::new(AtomicBool::new(false));
                move |dir| {
                    let started = started.clone();
                    let events = events.clone();
                    let once = once.clone();
                    async move {
                        if base(&dir) == "markers" && !once.swap(true, Ordering::SeqCst) {
                            record(&events, "cleaner2 listed markers");
                            started.open();
                        }
                    }
                }
            }),
            pre_get: hook({
                let unblocked = cleaner2_get_deletion_mark_unblocked.clone();
                let events = events.clone();
                let once = Arc::new(AtomicBool::new(false));
                move |name| {
                    let unblocked = unblocked.clone();
                    let events = events.clone();
                    let once = once.clone();
                    async move {
                        if base(&name) == "deletion-mark.json" && !once.swap(true, Ordering::SeqCst)
                        {
                            // Wait until cleaner 1 has deleted the mark that cleaner 2 listed.
                            unblocked.wait().await;
                            record(&events, "cleaner2 fetches deletion mark");
                        }
                    }
                }
            }),
            ..Default::default()
        },
    );

    run_both_cleaners(cleaner1, cleaner2, &bucket, b1, b2).await;

    let events = events.lock().unwrap().clone();
    assert!(
        position(&events, "cleaner2 listed markers")
            < position(&events, "cleaner1 deleted block1's deletion mark")
            && position(&events, "cleaner1 deleted block1's deletion mark")
                < position(&events, "cleaner2 fetches deletion mark"),
        "cleaner 2 must fetch the mark only after cleaner 1 deleted it: {events:?}"
    );
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_instrumentBucketIndexUpdate
#[tokio::test]
async fn TestBlocksCleaner_instrumentBucketIndexUpdate() {
    let (_dir, bucket, _) = temp_bucket();
    let idx = Index {
        updated_at: 1,
        ..Default::default()
    };
    write_index(&bucket, "user-1", &idx)
        .await
        .expect("write index");
    let mut c = cleaner(bucket.clone(), cfg_provider());
    let users = c.refresh_owned_users().await.expect("users");
    c.instrument_bucket_index_update(&users.all).await;
    assert_eq!(
        c.metrics
            .tenant_bucket_index_last_update
            .with_label_values(&["user-1"])
            .get(),
        1.0
    );
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestConvertBucketIndexToMetasForCompactionJobPlanning
#[test]
fn TestConvertBucketIndexToMetasForCompactionJobPlanning() {
    let two_hours = 2 * 3600 * 1000;
    let mk = |n: u8, labels: &[(&str, &str)], shard: &str| Block {
        id: id(n),
        min_time: 0,
        max_time: two_hours,
        compactor_shard_id: shard.to_string(),
        labels: labels
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect(),
        ..Default::default()
    };
    let meta = |n: u8, labels: &[(&str, &str)]| {
        let mut m = meta(id(n), 0, two_hours);
        m.thanos.labels = labels
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        m
    };

    type Case<'a> = (&'a str, Index, Vec<(Ulid, BlockMeta)>);
    let cases: Vec<Case<'_>> = vec![
        ("empty", Index::default(), vec![]),
        (
            "basic",
            Index {
                blocks: Blocks(vec![mk(1, &[], "")]),
                ..Default::default()
            },
            vec![(id(1), meta(1, &[]))],
        ),
        (
            "adopt shard ID",
            Index {
                blocks: Blocks(vec![mk(1, &[], "78")]),
                ..Default::default()
            },
            vec![(id(1), meta(1, &[("__compactor_shard_id__", "78")]))],
        ),
        (
            "use labeled shard ID",
            Index {
                blocks: Blocks(vec![mk(1, &[("__compactor_shard_id__", "3")], "")]),
                ..Default::default()
            },
            vec![(id(1), meta(1, &[("__compactor_shard_id__", "3")]))],
        ),
        (
            "don't overwrite labeled shard ID",
            Index {
                blocks: Blocks(vec![mk(1, &[("__compactor_shard_id__", "3")], "78")]),
                ..Default::default()
            },
            vec![(id(1), meta(1, &[("__compactor_shard_id__", "3")]))],
        ),
        (
            "honor deletion marks",
            Index {
                blocks: Blocks(vec![mk(14, &[], "")]),
                block_deletion_marks: BlockDeletionMarks(vec![BlockDeletionMark {
                    id: id(14),
                    deletion_time: 0,
                }]),
                ..Default::default()
            },
            vec![],
        ),
        (
            "excess deletes",
            Index {
                blocks: Blocks(vec![mk(14, &[], "")]),
                block_deletion_marks: BlockDeletionMarks(vec![
                    BlockDeletionMark {
                        id: id(15),
                        deletion_time: 0,
                    },
                    BlockDeletionMark {
                        id: id(16),
                        deletion_time: 0,
                    },
                ]),
                ..Default::default()
            },
            vec![(id(14), meta(14, &[]))],
        ),
    ];

    for (name, idx, expected) in cases {
        let got = convert_bucket_index_to_metas_for_compaction_job_planning(&idx);
        let got: HashMap<Ulid, BlockMeta> = got.into_iter().collect();
        let expected: HashMap<Ulid, BlockMeta> = expected.into_iter().collect();
        assert_eq!(got, expected, "{name}");
    }
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestStalePartialBlockLastModifiedTime
#[tokio::test]
async fn TestStalePartialBlockLastModifiedTime() {
    let (_dir, bucket, dir) = temp_bucket();
    let now = SystemTime::now();
    let object_time = now - Duration::from_secs(3600);
    let object_time =
        UNIX_EPOCH + Duration::from_secs(object_time.duration_since(UNIX_EPOCH).unwrap().as_secs());
    let b1 = create_block(&bucket, "user", 1, 1, 2, BTreeMap::new()).await;
    for f in [META_FILENAME, "index", "chunks/000001"] {
        let p = dir.join("user").join(b1.to_string()).join(f);
        let f = std::fs::File::options().write(true).open(&p).expect("open");
        f.set_modified(object_time).expect("set mtime");
    }
    let empty = Ulid::nil();
    for (cutoff, expected) in [
        (object_time - Duration::from_secs(1), None),
        (object_time, Some(object_time)),
        (object_time + Duration::from_secs(1), Some(object_time)),
    ] {
        let mut c = cleaner(bucket.clone(), cfg_provider());
        c.supports_updated_at_iter = true;
        assert_eq!(
            c.stale_partial_block_last_modified_time(b1, &bucket.for_user("user"), cutoff)
                .await
                .expect("mtime"),
            expected
        );
        c.supports_updated_at_iter = false;
        assert_eq!(
            c.stale_partial_block_last_modified_time(b1, &bucket.for_user("user"), cutoff)
                .await
                .expect("mtime"),
            expected
        );
    }
    let c = cleaner(bucket.clone(), cfg_provider());
    assert_eq!(
        c.stale_partial_block_last_modified_time(empty, &bucket.for_user("user"), object_time)
            .await
            .expect("mtime"),
        None
    );
}
