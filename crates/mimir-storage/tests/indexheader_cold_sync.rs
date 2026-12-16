#![allow(clippy::unwrap_used)]
//! Regressions for pkg/storage/indexheader/{lazy_binary_reader,reader_pool,stream_binary_reader}.go.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use mimir_storage::bucket::{BucketClient, BucketError, ObjectAttributes};
use mimir_storage::indexheader::encoding::{BucketDecbufFactory, BucketRead, DecbufFactory};
use mimir_storage::indexheader::{
    build_index_header_bytes, index_header_path, Config, IndexHeaderError, LazyLoadingGate, Reader,
    ReaderPool, ReaderPoolMetrics, SPARSE_INDEX_HEADER_FILENAME,
};
use mimir_tsdb::index::IndexToc;
use parking_lot::Mutex;
use prometheus::Registry;
use tokio::sync::Notify;
use ulid::Ulid;

#[derive(Clone)]
struct Trace {
    inner: BucketClient,
    ranges: Arc<Mutex<Vec<(u64, u64)>>>,
    sparse_started: Arc<Notify>,
    wait_for_sparse: Arc<AtomicBool>,
    hold_read: Arc<AtomicBool>,
    read_started: Arc<Notify>,
    read_ended: Arc<Notify>,
}

struct NotifyOnDrop(Arc<Notify>);
impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[async_trait]
impl BucketRead for Trace {
    async fn get_range(&self, name: &str, offset: u64, length: u64) -> Result<Bytes, BucketError> {
        self.ranges.lock().push((offset, length));
        if self.hold_read.load(Ordering::SeqCst) {
            let _ended = NotifyOnDrop(self.read_ended.clone());
            self.read_started.notify_one();
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        self.inner.get_range(name, offset, length).await
    }
    async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketError> {
        if self.wait_for_sparse.swap(false, Ordering::SeqCst) {
            self.sparse_started.notified().await;
        }
        self.inner.attributes(name).await
    }
    async fn get(&self, name: &str) -> Result<Bytes, BucketError> {
        assert!(
            name.ends_with(SPARSE_INDEX_HEADER_FILENAME),
            "unexpected full GET {name}"
        );
        self.sparse_started.notify_one();
        self.inner.download(name).await
    }
    fn with_expected_not_found(&self) -> Arc<dyn BucketRead> {
        Arc::new(self.clone())
    }
}

async fn fixture() -> (Trace, Bytes, Ulid) {
    let id = Ulid::new();
    let index = Bytes::from(
        std::fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../.ref/mimir/pkg/storage/indexheader/testdata/index_format_v2/index"),
        )
        .unwrap(),
    );
    let inner = BucketClient::new_in_memory("trace");
    inner
        .upload(&format!("{id}/index"), index.clone())
        .await
        .unwrap();
    let trace = Trace {
        inner,
        ranges: Default::default(),
        sparse_started: Default::default(),
        wait_for_sparse: Arc::new(AtomicBool::new(true)),
        hold_read: Default::default(),
        read_started: Default::default(),
        read_ended: Default::default(),
    };
    (trace, index, id)
}

fn counter(registry: &Registry, name: &str) -> f64 {
    registry
        .gather()
        .iter()
        .find(|metric| metric.get_name() == name)
        .unwrap()
        .get_metric()[0]
        .get_counter()
        .get_value()
}

#[tokio::test]
async fn cold_sync_fetches_only_header_sections_and_prefetches_sparse_concurrently() {
    for version in [1, 2] {
        let (trace, index, id) = fixture().await;
        let dir = tempfile::tempdir().unwrap();
        let reg = Registry::new();
        let cfg = Config {
            version,
            lazy_loading_enabled: true,
            ..Config::default()
        };
        let pool = ReaderPool::new_reader_pool(
            &cfg,
            LazyLoadingGate::noop(),
            Arc::new(ReaderPoolMetrics::new(Some(&reg))),
        );
        let reader = tokio::time::timeout(
            Duration::from_secs(5),
            pool.new_block_reader(
                cfg,
                id,
                Arc::new(trace.clone()),
                dir.path().to_path_buf(),
                32,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let toc = IndexToc::parse(&index).unwrap();
        let mut expected = vec![(0, 5), (index.len() as u64 - 56, 56), (toc.symbols, 2723)];
        if version == 1 {
            expected.push((toc.postings_table, 6653));
        }
        assert_eq!(*trace.ranges.lock(), expected);
        assert_eq!(
            std::fs::read(index_header_path(dir.path().join(id.to_string()), version)).unwrap(),
            build_index_header_bytes(&index, version).unwrap()
        );
        let opens = "indexheader_file_handle_unpooled_open_total";
        let reuse = "indexheader_file_handle_pooled_open_total";
        assert_eq!(counter(&reg, opens), 0.0);
        assert_eq!(reader.index_version().await.unwrap(), 2);
        assert!(counter(&reg, opens) > 0.0);
        let baseline = counter(&reg, reuse);
        let first = reader.symbols_reader().await.unwrap();
        let second = reader.symbols_reader().await.unwrap();
        first.read(0).unwrap();
        second.read(0).unwrap();
        first.close().unwrap();
        second.close().unwrap();
        assert!(counter(&reg, reuse) > baseline);
        reader.close().await.unwrap();
        assert!(counter(&reg, "indexheader_file_handle_unpooled_close_total") > 0.0);
    }
}

#[tokio::test]
async fn section_length_fetch_is_exactly_four_bytes_and_cached() {
    let (trace, index, id) = fixture().await;
    trace.wait_for_sparse.store(false, Ordering::SeqCst);
    let offset = IndexToc::parse(&index).unwrap().postings_table;
    let factory =
        BucketDecbufFactory::with_bucket_read(Arc::new(trace.clone()), format!("{id}/index"));
    for _ in 0..2 {
        let reader = factory.new_decbuf_in_section(offset as usize, 4, 12);
        assert!(reader.err().is_none());
    }
    assert_eq!(*trace.ranges.lock(), [(offset, 4)]);
}

#[tokio::test]
async fn cancelled_public_scan_drops_an_inflight_v2_bucket_read() {
    let (trace, _, id) = fixture().await;
    trace.wait_for_sparse.store(false, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        version: 2,
        lazy_loading_enabled: true,
        ..Config::default()
    };
    let pool = ReaderPool::new_reader_pool(
        &cfg,
        LazyLoadingGate::noop(),
        Arc::new(ReaderPoolMetrics::default()),
    );
    let reader = pool
        .new_block_reader(cfg, id, Arc::new(trace.clone()), dir.path().to_owned(), 32)
        .await
        .unwrap()
        .into_reader();
    let names = reader.label_names().await.unwrap();
    trace.hold_read.store(true, Ordering::SeqCst);
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        reader.label_values_offsets_until(
            &names[0],
            "",
            None,
            Box::pin(trace.read_started.notified()),
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error, IndexHeaderError::Canceled);
    tokio::time::timeout(Duration::from_secs(2), trace.read_ended.notified())
        .await
        .expect("in-flight read must be dropped before its timer fires");
    reader.close().await.unwrap();
}
