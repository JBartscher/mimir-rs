//! Dropping a compaction job (a lease revoked while the job ignores its cancel context) must not
//! leave half of a block upload or half of a local+global marker pair in the bucket.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::BoxStream;
use mimir_common::services::ServiceContext;
use mimir_compactor::bucket_compactor::{
    block_meta_from_tsdb_dir, mark_block_for_deletion, upload_block_dir,
};
use mimir_storage::BucketClient;
use mimir_tsdb::block::BlockMetaCompaction;
use mimir_tsdb::chunkenc::{EncodedChunk, XorChunk};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
use mimir_tsdb::labels::Labels;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOpts,
    PutOptions, PutPayload, PutResult,
};
use prometheus::Counter;
use tokio::sync::Notify;
use ulid::Ulid;

/// Blocks every `put` whose path contains `gate` until `release` is notified.
struct GatedStore {
    inner: InMemory,
    gate: &'static str,
    commit_before_gate: bool,
    fail_after_commit: bool,
    reached: Arc<Notify>,
    release: Arc<tokio::sync::watch::Sender<bool>>,
}

impl std::fmt::Debug for GatedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GatedStore")
    }
}

impl std::fmt::Display for GatedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GatedStore")
    }
}

#[async_trait]
impl ObjectStore for GatedStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if location.as_ref().contains(self.gate) {
            if self.commit_before_gate {
                let result = self.inner.put_opts(location, payload, opts).await;
                self.reached.notify_one();
                if self.fail_after_commit {
                    return Err(object_store::Error::Generic {
                        store: "GatedStore",
                        source: "request timed out after the store accepted the object".into(),
                    });
                }
                let mut rx = self.release.subscribe();
                let _ = rx.wait_for(|open| *open).await;
                return result;
            }
            self.reached.notify_one();
            let mut rx = self.release.subscribe();
            let _ = rx.wait_for(|open| *open).await;
        }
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
        self.inner.get_opts(location, options).await
    }

    async fn delete(&self, location: &ObjPath) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'_, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

struct Gated {
    bucket: BucketClient,
    store: Arc<GatedStore>,
}

fn gated(gate: &'static str) -> Gated {
    gated_with(gate, false, false)
}

fn gated_with(gate: &'static str, commit_before_gate: bool, fail_after_commit: bool) -> Gated {
    let store = Arc::new(GatedStore {
        inner: InMemory::new(),
        gate,
        commit_before_gate,
        fail_after_commit,
        reached: Arc::new(Notify::new()),
        release: Arc::new(tokio::sync::watch::channel(false).0),
    });
    let bucket = BucketClient::from_object_store(
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        "test",
        "INMEMORY",
    );
    Gated { bucket, store }
}

async fn exists(bucket: &BucketClient, name: &str) -> bool {
    bucket.exists(name).await.unwrap()
}

async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    for _ in 0..200 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what}");
}

#[tokio::test]
async fn dropping_a_deletion_mark_write_still_completes_the_local_and_global_marker_pair() {
    let g = gated("markers/");
    let id = Ulid::from_parts(7, 1);
    let counter = Counter::new("marked", "marked").unwrap();

    let bucket = g.bucket.clone();
    let task =
        tokio::spawn(async move { mark_block_for_deletion(&bucket, id, "test", &counter).await });
    g.store.reached.notified().await;
    assert!(
        exists(&g.bucket, &format!("{id}/deletion-mark.json")).await,
        "local marker lands first"
    );
    assert!(!exists(&g.bucket, &format!("markers/{id}-deletion-mark.json")).await);

    task.abort();
    let _ = task.await;
    g.store.release.send_replace(true);

    eventually(
        "the global marker of an aborted job must still be written",
        async || exists(&g.bucket, &format!("markers/{id}-deletion-mark.json")).await,
    )
    .await;
}

fn write_block(dir: &std::path::Path) -> std::path::PathBuf {
    let mut chunk = XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        for t in [1_000i64, 2_000, 3_000] {
            app.append(0, t, 1.0).unwrap();
        }
    }
    let series = CompactionSeries {
        labels: Labels::from_pairs([("__name__", "metric")]),
        chunks: vec![ChunkMeta {
            ref_id: 0,
            min_time: 1_000,
            max_time: 3_000,
            chunk: Some(EncodedChunk::Xor(chunk)),
        }],
        tombstones: Vec::new(),
    };
    let meta = write_block_from_series(
        dir,
        1_000,
        4_000,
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
    dir.join(meta.ulid.to_string())
}

#[tokio::test]
async fn dropping_a_block_upload_midway_cleans_up_the_partial_block() {
    let g = gated("/index");
    let work = tempfile::tempdir().unwrap();
    let block_dir = write_block(work.path());
    let meta = block_meta_from_tsdb_dir(&block_dir).unwrap();
    let id = meta.ulid;

    let bucket = g.bucket.clone();
    let dir = block_dir.clone();
    let task = tokio::spawn(async move {
        upload_block_dir(&bucket, &dir, &meta, &ServiceContext::background()).await
    });
    g.store.reached.notified().await;
    let chunk = format!("{id}/chunks/000001");
    assert!(
        exists(&g.bucket, &chunk).await,
        "the chunk file is uploaded before the index"
    );

    task.abort();
    let _ = task.await;
    g.store.release.send_replace(true);

    eventually(
        "an aborted upload must not leave a partial block behind",
        async || !exists(&g.bucket, &chunk).await,
    )
    .await;
    assert!(!exists(&g.bucket, &format!("{id}/meta.json")).await);
}

#[tokio::test]
async fn dropping_a_block_upload_during_meta_publication_keeps_the_block_intact() {
    let g = gated_with("/meta.json", true, false);
    let work = tempfile::tempdir().unwrap();
    let block_dir = write_block(work.path());
    let meta = block_meta_from_tsdb_dir(&block_dir).unwrap();
    let id = meta.ulid;

    let bucket = g.bucket.clone();
    let dir = block_dir.clone();
    let task = tokio::spawn(async move {
        upload_block_dir(&bucket, &dir, &meta, &ServiceContext::background()).await
    });
    g.store.reached.notified().await;
    let chunk = format!("{id}/chunks/000001");
    let index = format!("{id}/index");
    assert!(
        exists(&g.bucket, &format!("{id}/meta.json")).await,
        "the store accepted meta.json"
    );

    task.abort();
    let _ = task.await;
    g.store.release.send_replace(true);
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert!(
        exists(&g.bucket, &chunk).await,
        "chunks must survive an aborted meta.json upload"
    );
    assert!(
        exists(&g.bucket, &index).await,
        "index must survive an aborted meta.json upload"
    );
    assert!(exists(&g.bucket, &format!("{id}/meta.json")).await);
}

#[tokio::test]
async fn an_ambiguous_meta_publication_error_keeps_the_block_intact() {
    let g = gated_with("/meta.json", true, true);
    let work = tempfile::tempdir().unwrap();
    let block_dir = write_block(work.path());
    let meta = block_meta_from_tsdb_dir(&block_dir).unwrap();
    let id = meta.ulid;

    let err = upload_block_dir(&g.bucket, &block_dir, &meta, &ServiceContext::background())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("upload meta.json"), "{err}");
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert!(exists(&g.bucket, &format!("{id}/chunks/000001")).await);
    assert!(exists(&g.bucket, &format!("{id}/index")).await);
    assert!(exists(&g.bucket, &format!("{id}/meta.json")).await);
}
