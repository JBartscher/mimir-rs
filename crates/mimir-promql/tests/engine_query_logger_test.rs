#![allow(clippy::unwrap_used)]
//! Ported from github.com/prometheus/prometheus/promql/query_logger_test.go

use mimir_promql::engine::query_logger::{
    allocate_query_log_file, get_mmapped_file, parse_broken_json, trim_bytes, trim_string_by_bytes,
    ActiveQueryTracker, SyncWriter, ENTRY_SIZE,
};

struct QueryLogWriter {
    written: usize,
    err: Option<String>,
}

impl QueryLogWriter {
    fn new() -> Self {
        Self {
            written: 0,
            err: None,
        }
    }

    fn failing(err: &str) -> Self {
        Self {
            written: 0,
            err: Some(err.to_string()),
        }
    }
}

impl SyncWriter for QueryLogWriter {
    fn write_bytes(&mut self, bytes: &[u8]) -> Result<usize, String> {
        if let Some(err) = &self.err {
            return Err(err.clone());
        }
        self.written += bytes.len();
        Ok(bytes.len())
    }

    fn sync(&mut self) -> Result<(), String> {
        Ok(())
    }
}

struct ShortQueryLogWriter;

impl SyncWriter for ShortQueryLogWriter {
    fn write_bytes(&mut self, bytes: &[u8]) -> Result<usize, String> {
        Ok(bytes.len() - 1)
    }

    fn sync(&mut self) -> Result<(), String> {
        Ok(())
    }
}

struct SyncErrorQueryLogWriter {
    inner: QueryLogWriter,
    sync_err: String,
}

impl SyncWriter for SyncErrorQueryLogWriter {
    fn write_bytes(&mut self, bytes: &[u8]) -> Result<usize, String> {
        self.inner.write_bytes(bytes)
    }

    fn sync(&mut self) -> Result<(), String> {
        Err(self.sync_err.clone())
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/query_logger_test.go::TestQueryLogging
fn test_query_logging() {
    let mut query_logger = ActiveQueryTracker::from_bytes(vec![0u8; 4096], 4);
    query_logger.generated_indices(4);
    let very_long_string = "MassiveQueryThatNeverEndsAndExceedsTwoHundredBytesWhichIsTheSizeOfEntrySizeAndShouldThusBeTruncatedAndIamJustGoingToRepeatTheSameCharactersAgainProbablyBecauseWeAreStillOnlyHalfWayDoneOrMaybeNotOrMaybeMassiveQueryThatNeverEndsAndExceedsTwoHundredBytesWhichIsTheSizeOfEntrySizeAndShouldThusBeTruncatedAndIamJustGoingToRepeatTheSameCharactersAgainProbablyBecauseWeAreStillOnlyHalfWayDoneOrMaybeNotOrMaybeMassiveQueryThatNeverEndsAndExceedsTwoHundredBytesWhichIsTheSizeOfEntrySizeAndShouldThusBeTruncatedAndIamJustGoingToRepeatTheSameCharactersAgainProbablyBecauseWeAreStillOnlyHalfWayDoneOrMaybeNotOrMaybe";
    let queries = [
        "TestQuery",
        very_long_string,
        "",
        "SpecialCharQuery{host=\"2132132\", id=123123}",
    ];

    for (i, query) in queries.iter().enumerate() {
        assert_eq!(1 + i * ENTRY_SIZE, query_logger.insert(query).unwrap());
        let bytes = query_logger.bytes();
        let start = 1 + i * ENTRY_SIZE;
        let end = start + ENTRY_SIZE;
        let have = &bytes[start..end];
        assert_eq!(b',', have[ENTRY_SIZE - 1]);
        let text = String::from_utf8_lossy(have);
        assert!(text.starts_with("{\"query\":"));
        assert!(text.contains("\"timestamp_sec\":"));
        if query.is_empty() {
            assert!(text.contains("{\"query\":\"\""));
        } else if *query == very_long_string {
            let trimmed = trim_string_by_bytes(very_long_string, ENTRY_SIZE - 40);
            assert!(text.contains(&trimmed));
        } else {
            let escaped = query.replace('\\', "\\\\").replace('"', "\\\"");
            assert!(text.contains(&escaped), "text={text:?} escaped={escaped:?}");
        }
    }

    for i in 0..4 {
        query_logger.delete(1 + i * ENTRY_SIZE);
    }
    assert!(query_logger.bytes()[1..1 + ENTRY_SIZE * 4]
        .iter()
        .all(|b| *b == 0));
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/query_logger_test.go::TestIndexReuse
fn test_index_reuse() {
    let mut query_logger = ActiveQueryTracker::from_bytes(vec![0; 1 + 3 * ENTRY_SIZE], 3);
    query_logger.generated_indices(3);
    assert_eq!(1, query_logger.insert("TestQuery1").unwrap());
    assert_eq!(1001, query_logger.insert("TestQuery2").unwrap());
    assert_eq!(2001, query_logger.insert("TestQuery3").unwrap());

    query_logger.delete(1 + ENTRY_SIZE);
    query_logger.delete(1);
    assert_eq!(
        1001,
        query_logger.insert("ThisShouldBeInsertedAtIndex2").unwrap()
    );
    assert_eq!(
        1,
        query_logger.insert("ThisShouldBeInsertedAtIndex1").unwrap()
    );

    let bytes = query_logger.bytes();
    let first = String::from_utf8_lossy(&bytes[1..1 + ENTRY_SIZE]);
    let second = String::from_utf8_lossy(&bytes[1 + ENTRY_SIZE..1 + 2 * ENTRY_SIZE]);
    let third = String::from_utf8_lossy(&bytes[1 + 2 * ENTRY_SIZE..1 + 3 * ENTRY_SIZE]);
    assert!(first.contains("ThisShouldBeInsertedAtIndex1"));
    assert!(second.contains("ThisShouldBeInsertedAtIndex2"));
    assert!(third.contains("TestQuery3"));
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/query_logger_test.go::TestMMapFile
fn test_mmap_file() {
    let dir = std::env::temp_dir().join(format!(
        "mimir-promql-mmap-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("mmappedFile");
    let mut bytes = get_mmapped_file(&path, 2).unwrap();
    bytes[..2].copy_from_slice(b"ab");
    std::fs::write(&path, &bytes).unwrap();
    assert_eq!(b"ab", &std::fs::read(&path).unwrap()[..2]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/query_logger_test.go::TestAllocateQueryLogFile
fn test_allocate_query_log_file() {
    let mut writer = QueryLogWriter::new();
    allocate_query_log_file(&mut writer, 100_000).unwrap();
    assert_eq!(100_000, writer.written);
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/query_logger_test.go::TestAllocateQueryLogFileReturnsWriteErrors
fn test_allocate_query_log_file_returns_write_errors() {
    let err =
        allocate_query_log_file(&mut QueryLogWriter::failing("permission denied"), 1).unwrap_err();
    assert!(err.contains("permission denied"));
    let err = allocate_query_log_file(&mut ShortQueryLogWriter, 1).unwrap_err();
    assert!(err.contains("short write"));
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/query_logger_test.go::TestAllocateQueryLogFileReturnsSyncError
fn test_allocate_query_log_file_returns_sync_error() {
    let mut writer = SyncErrorQueryLogWriter {
        inner: QueryLogWriter::new(),
        sync_err: "sync failed".to_string(),
    };
    let err = allocate_query_log_file(&mut writer, 1).unwrap_err();
    assert!(err.contains("sync failed"));
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/query_logger_test.go::TestNewActiveQueryTrackerReturnsError
fn test_new_active_query_tracker_returns_error() {
    let dir = std::env::temp_dir().join(format!(
        "mimir-promql-tracker-error-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("not-a-directory");
    std::fs::write(&path, b"").unwrap();
    assert!(ActiveQueryTracker::new_with_path(&path, 1).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/query_logger_test.go::TestTrimStringByBytes
fn test_trim_string_by_bytes() {
    for (name, input, size, expected) in [
        ("normal ASCII string", "hello", 3, "hel"),
        ("no trimming needed", "hi", 10, "hi"),
        ("UTF-8 multibyte character boundary", "日本", 4, "日"),
    ] {
        assert_eq!(expected, trim_string_by_bytes(input, size), "{name}");
    }
    let invalid = [0x80u8, 0x81, 0x82, 0x83, 0x84];
    assert!(trim_bytes(&invalid, 4).is_empty());
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/query_logger_test.go::TestParseBrokenJSON
fn test_parse_broken_json() {
    let empty: Vec<u8> = Vec::new();
    let zeroes = vec![0u8, 0];
    let bracket_zero = vec![0u8, b'[', 0];
    let brackets = vec![0u8, b'[', b']', 0];
    let queries = b"[\"up == 0\",\"rate(http_requests[2w]\"]".to_vec();
    let mut queries_with_zeroes = queries.clone();
    queries_with_zeroes.extend_from_slice(&[0, 0, 0]);
    for (input, ok, expected) in [
        (empty, false, ""),
        (zeroes, false, ""),
        (bracket_zero, false, ""),
        (brackets, true, "[]"),
        (
            queries_with_zeroes,
            true,
            "[\"up == 0\",\"rate(http_requests[2w]\"]",
        ),
    ] {
        let (out, got_ok) = parse_broken_json(&input);
        assert_eq!(ok, got_ok);
        if ok {
            assert_eq!(expected, out);
        }
    }
}
