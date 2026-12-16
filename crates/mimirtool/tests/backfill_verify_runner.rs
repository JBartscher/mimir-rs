#![allow(clippy::unwrap_used)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mimirtool::backfill::verify::{
    deterministic_ulid, report::Report, run::Verifier, BlockRef, BlockVerifier,
};

const DAY: i64 = 86_400_000;

struct PassingBlockVerifier {
    name: String,
    calls: Arc<AtomicUsize>,
}

impl BlockVerifier for PassingBlockVerifier {
    fn name(&self) -> String {
        self.name.clone()
    }

    fn verify(
        &self,
        _block_dir: &str,
        _meta: &mimirtool::backfill::verify::BlockMeta,
    ) -> Result<(), String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct FailingBlockVerifier {
    name: String,
    err: String,
}

impl BlockVerifier for FailingBlockVerifier {
    fn name(&self) -> String {
        self.name.clone()
    }

    fn verify(
        &self,
        _block_dir: &str,
        _meta: &mimirtool::backfill::verify::BlockMeta,
    ) -> Result<(), String> {
        Err(self.err.clone())
    }
}

struct RejectMultiBatchVerifier {
    calls: Arc<AtomicUsize>,
}

impl mimirtool::backfill::verify::BatchVerifier for RejectMultiBatchVerifier {
    fn name(&self) -> String {
        "reject-multi-batch".to_string()
    }

    fn verify(&self, blocks: &[BlockRef], _report: &mut Report) -> Result<(), String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if blocks.len() > 1 {
            return Err(format!(
                "rejecting multi-block batch of size {}",
                blocks.len()
            ));
        }
        Ok(())
    }
}

fn write_minimal_block_dir(parent: &std::path::Path, min_time: i64, max_time: i64) -> String {
    let id = deterministic_ulid(min_time.max(0) as u64);
    let dir = parent.join(&id);
    std::fs::create_dir_all(&dir).unwrap();
    let meta = mimirtool::backfill::verify::BlockMeta {
        ulid: id,
        min_time,
        max_time,
        version: 1,
        ..Default::default()
    };
    std::fs::write(dir.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
    dir.to_string_lossy().into_owned()
}

// Upstream: pkg/mimirtool/backfill/verify/verify_test.go::TestNewVerifier_Defaults
#[test]
#[allow(non_snake_case)]
fn TestNewVerifier_Defaults() {
    let verifier = Verifier::new();
    let report = verifier.run(&[]);
    assert!(!report.has_failures());
    assert_eq!(report.summary(), (0, 0, 0));
}

// Upstream: pkg/mimirtool/backfill/verify/verify_test.go::TestBlockVerifierSeam_BothImplsInvoked
#[test]
#[allow(non_snake_case)]
fn TestBlockVerifierSeam_BothImplsInvoked() {
    let temp = tempfile::tempdir().unwrap();
    let dir1 = write_minimal_block_dir(temp.path(), 0, DAY);
    let dir2 = write_minimal_block_dir(temp.path(), DAY, 2 * DAY);

    let passing_calls = Arc::new(AtomicUsize::new(0));
    let passing = PassingBlockVerifier {
        name: "passing".into(),
        calls: Arc::clone(&passing_calls),
    };
    let failing = FailingBlockVerifier {
        name: "failing".into(),
        err: "synthetic".into(),
    };
    let verifier = Verifier::new()
        .with_block_check(Box::new(passing))
        .with_block_check(Box::new(failing))
        .with_fail_fast(false);
    let report = verifier.run(&[dir1, dir2]);

    assert_eq!(
        passing_calls.load(Ordering::SeqCst),
        2,
        "passing verifier should have been called once per block"
    );
    assert!(report.has_failures());
    assert_eq!(
        report.failures().len(),
        2,
        "failing verifier should have produced one failure per block"
    );
}

// Upstream: pkg/mimirtool/backfill/verify/verify_test.go::TestBatchVerifierSeam_InvokedAfterPerBlock
#[test]
#[allow(non_snake_case)]
fn TestBatchVerifierSeam_InvokedAfterPerBlock() {
    let temp = tempfile::tempdir().unwrap();
    let dir1 = write_minimal_block_dir(temp.path(), 0, DAY);
    let dir2 = write_minimal_block_dir(temp.path(), DAY, 2 * DAY);

    let calls = Arc::new(AtomicUsize::new(0));
    let batch = RejectMultiBatchVerifier {
        calls: Arc::clone(&calls),
    };
    let verifier = Verifier::new().with_batch_check(Box::new(batch));
    let report = verifier.run(&[dir1, dir2]);

    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "batch verifier should run exactly once"
    );
    assert!(
        report.has_failures(),
        "batch rejection should appear in report"
    );
    assert_eq!(report.summary().2, 1);
}

// Upstream: pkg/mimirtool/backfill/verify/verify_test.go::TestBatchVerifierFailFast_StopsAfterFirstVerdict
#[test]
#[allow(non_snake_case)]
fn TestBatchVerifierFailFast_StopsAfterFirstVerdict() {
    let temp = tempfile::tempdir().unwrap();
    let dirs = vec![
        write_minimal_block_dir(temp.path(), 0, DAY),
        write_minimal_block_dir(temp.path(), DAY, 2 * DAY),
    ];

    for (fail_fast, want_second_run, want_failures) in [(true, 0usize, 1usize), (false, 1, 2)] {
        let first = RejectMultiBatchVerifier {
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let second_calls = Arc::new(AtomicUsize::new(0));
        let second = RejectMultiBatchVerifier {
            calls: Arc::clone(&second_calls),
        };
        let verifier = Verifier::new()
            .with_fail_fast(fail_fast)
            .with_batch_check(Box::new(first))
            .with_batch_check(Box::new(second));
        let report = verifier.run(&dirs);

        assert_eq!(
            second_calls.load(Ordering::SeqCst),
            want_second_run,
            "fail_fast={fail_fast}"
        );
        assert_eq!(report.summary().2, want_failures, "fail_fast={fail_fast}");
    }
}

// Upstream: pkg/mimirtool/backfill/verify/verify_test.go::TestFailFast_HaltsProcessing
#[test]
#[allow(non_snake_case)]
fn TestFailFast_HaltsProcessing() {
    let temp = tempfile::tempdir().unwrap();
    let dirs: Vec<String> = (0..5)
        .map(|i| write_minimal_block_dir(temp.path(), i * DAY, (i + 1) * DAY))
        .collect();

    for (fail_fast, want_calls) in [(true, None), (false, Some(5))] {
        let passing_calls = Arc::new(AtomicUsize::new(0));
        let passing = PassingBlockVerifier {
            name: "counter".into(),
            calls: Arc::clone(&passing_calls),
        };
        let failing = FailingBlockVerifier {
            name: "always-fails".into(),
            err: "boom".into(),
        };
        let verifier = Verifier::new()
            .with_block_check(Box::new(failing))
            .with_block_check(Box::new(passing))
            .with_fail_fast(fail_fast);
        let _ = verifier.run(&dirs);
        let calls = passing_calls.load(Ordering::SeqCst);
        match want_calls {
            Some(want) => assert_eq!(
                calls, want,
                "fail-fast disabled should process all 5 blocks"
            ),
            None => assert!(
                calls < 5,
                "fail-fast should stop before all 5 blocks processed"
            ),
        }
    }
}

// Upstream: pkg/mimirtool/backfill/verify/verify_test.go::TestReport_SummaryAndErr
#[test]
#[allow(non_snake_case)]
fn TestReport_SummaryAndErr() {
    let mut report = Report::new(3);
    report.add(
        "01FAKE000000000000000000A",
        "check-x",
        "/dir/a",
        "",
        "err-a1",
    );
    report.add(
        "01FAKE000000000000000000A",
        "check-y",
        "/dir/a",
        "",
        "err-a2",
    );
    report.add(
        "01FAKE000000000000000000B",
        "check-x",
        "/dir/b",
        "",
        "err-b1",
    );

    assert_eq!(report.summary(), (3, 2, 3));
    let err = report.err().unwrap();
    assert!(err.contains("verification failed"));
}

// Upstream: pkg/mimirtool/backfill/verify/verify_test.go::TestReport_ErrFormat
#[test]
#[allow(non_snake_case)]
fn TestReport_ErrFormat() {
    let mut report = Report::new(10);
    for i in 0..7 {
        report.add(
            &format!("01FAKE00000000000000000{i:02}"),
            "check-x",
            "/dir",
            "001",
            format!("detail-{i}"),
        );
    }

    let err = report.err().unwrap();
    let summary_re =
        regex::Regex::new(r"^verification failed: \d+ failure\(s\) across \d+ block\(s\)$")
            .unwrap();
    assert!(
        summary_re.is_match(&err),
        "Err() must return summary-only format: {err}"
    );
    assert!(
        !err.contains("detail-0"),
        "Err() must not enumerate individual failure messages"
    );
    assert!(
        !err.contains("check="),
        "Err() must not enumerate per-check detail"
    );
}
