//! Regression tests for the live-flush guards on streamed selects: the Head read pause handle must
//! follow a re-snapshot, and persisted blocks must be able to interrupt a stalled consumer.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use mimir_tsdb::db::{Tsdb, TsdbOptions};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use mimir_tsdb::querier::LazyStreamEvent;
use parking_lot::Mutex;

fn matchers() -> [LabelMatcher; 1] {
    [LabelMatcher::new(MatchType::Equal, "__name__", "guard_m").unwrap()]
}

fn open_with_block_and_head(dir: &std::path::Path) -> Arc<Tsdb> {
    let db = Arc::new(
        Tsdb::open_with_reload_interval(dir, TsdbOptions::default(), Duration::ZERO).unwrap(),
    );
    let mut app = db.appender();
    app.append_float(None, &[("__name__", "guard_m")], 1_000, 1.0)
        .unwrap();
    app.commit().unwrap();
    db.compact_head_range(1_000, 2_000).unwrap().unwrap();
    let mut app = db.appender();
    app.append_float(None, &[("__name__", "guard_m")], 10_000, 2.0)
        .unwrap();
    app.commit().unwrap();
    db
}

fn import_foreign_block(db: &Tsdb, dir: &std::path::Path) {
    let other_dir = tempfile::tempdir().unwrap();
    let other =
        Tsdb::open_with_reload_interval(other_dir.path(), TsdbOptions::default(), Duration::ZERO)
            .unwrap();
    let mut app = other.appender();
    app.append_float(None, &[("__name__", "guard_m")], 3_000, 3.0)
        .unwrap();
    app.commit().unwrap();
    let ulid = other.compact_head_all().unwrap().unwrap();
    other.close().unwrap();
    std::fs::rename(
        other_dir.path().join(ulid.to_string()),
        dir.join(ulid.to_string()),
    )
    .unwrap();
    db.reload_blocks().unwrap();
}

#[test]
fn observed_stream_hands_out_the_final_head_read_after_a_blocks_reload() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_with_block_and_head(dir.path());
    let m = matchers();

    let cq = db.chunk_querier(0, 50_000);
    let prepared = cq.prepare_select(&m).unwrap();
    let stale = prepared
        .head_read_pause_handle()
        .expect("head read registered");

    import_foreign_block(&db, dir.path());

    let final_handle = Mutex::new(None);
    let mut checked = false;
    cq.stream_prepared_chunks_lazy_with_shard_observed(
        prepared,
        &m,
        true,
        None,
        None,
        |final_prepared| *final_handle.lock() = final_prepared.head_read_pause_handle(),
        |ev| {
            if checked || !matches!(ev, LazyStreamEvent::Series(..)) {
                return Ok(true);
            }
            checked = true;
            let (done_tx, done_rx) = mpsc::channel();
            let db_t = Arc::clone(&db);
            let truncating = std::thread::spawn(move || {
                db_t.truncate(20_000).unwrap();
                done_tx.send(()).unwrap();
            });

            stale.pause();
            assert!(
                done_rx.recv_timeout(Duration::from_millis(200)).is_err(),
                "the handle of the discarded select must not release the live head read"
            );

            let handle = final_handle
                .lock()
                .take()
                .expect("observer saw the final select");
            handle.pause();
            done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("pausing the final select's head read releases truncation");
            truncating.join().unwrap();
            assert!(!handle.resume(), "truncation ran over the paused read");
            Ok(false)
        },
    )
    .unwrap();
    assert!(checked, "stream produced no series");

    db.close().unwrap();
}

#[test]
fn block_retirement_watch_fires_when_a_pinned_block_starts_closing() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_with_block_and_head(dir.path());
    let m = matchers();

    let cq = db.chunk_querier(0, 50_000);
    let prepared = cq.prepare_select(&m).unwrap();
    let fired = Arc::new(AtomicUsize::new(0));
    let fired_cb = Arc::clone(&fired);
    let watches = prepared.watch_block_retirement(Arc::new(move || {
        fired_cb.fetch_add(1, Ordering::SeqCst);
    }));
    assert_eq!(watches.len(), 1, "one persisted block overlaps the select");

    let block = Arc::clone(&db.blocks()[0]);
    let (closed_tx, closed_rx) = mpsc::channel();
    let closer = std::thread::spawn(move || {
        block.close_and_wait();
        closed_tx.send(()).unwrap();
    });

    let deadline = Instant::now() + Duration::from_secs(5);
    while fired.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "retirement callback never fired");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        closed_rx.recv_timeout(Duration::from_millis(100)).is_err(),
        "close_and_wait must keep waiting for the pinned select"
    );
    drop(watches);
    drop(prepared);
    closed_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("close_and_wait returns once the select is dropped");
    closer.join().unwrap();
    assert_eq!(fired.load(Ordering::SeqCst), 1);

    db.close().unwrap();
}

#[test]
fn dropped_block_retirement_watch_does_not_fire() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_with_block_and_head(dir.path());
    let m = matchers();

    let cq = db.chunk_querier(0, 50_000);
    let prepared = cq.prepare_select(&m).unwrap();
    let fired = Arc::new(AtomicUsize::new(0));
    let fired_cb = Arc::clone(&fired);
    let watches = prepared.watch_block_retirement(Arc::new(move || {
        fired_cb.fetch_add(1, Ordering::SeqCst);
    }));
    drop(watches);
    drop(prepared);

    db.blocks()[0].close_and_wait();
    assert_eq!(fired.load(Ordering::SeqCst), 0);

    db.close().unwrap();
}
