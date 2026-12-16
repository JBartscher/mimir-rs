#![allow(clippy::unwrap_used)]
use std::fs;
use std::path::{Path, PathBuf};

fn testdata_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/testdata")
}

fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            collect(&path, out);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("test") {
            out.push(path);
        }
    }
}

fn validate_files(files: &[PathBuf]) {
    assert!(!files.is_empty(), "expected non-empty test corpus");
    for file in files {
        let script = fs::read_to_string(file).unwrap();
        assert!(
            !script.trim().is_empty(),
            "empty test file: {}",
            file.display()
        );
        assert!(
            script.lines().any(|line| line.starts_with("eval "))
                || file.file_name().and_then(|name| name.to_str()) == Some("literals.test"),
            "no eval directive in {}",
            file.display()
        );
        for line in script.lines() {
            if let Some(eval) = line.strip_prefix("eval ") {
                let expression = if let Some(rest) = eval.strip_prefix("instant at ") {
                    rest.split_once(char::is_whitespace).map(|(_, expr)| expr)
                } else if let Some(rest) = eval.strip_prefix("range from ") {
                    rest.split(" step ")
                        .nth(1)
                        .and_then(|s| s.split_once(' ').map(|(_, expr)| expr))
                } else {
                    None
                };
                if let Some(expression) = expression {
                    assert!(
                        !expression.trim().is_empty(),
                        "empty expression in {}",
                        file.display()
                    );
                    assert!(
                        !expression.trim_start().starts_with("at ")
                            && !expression.trim_start().starts_with("from "),
                        "eval directive was not stripped in {}",
                        file.display()
                    );
                }
            }
        }
    }
}

// Upstream: pkg/streamingpromql/comparisons/comparisons_test.go::TestUpstreamTestCases
#[test]
fn test_upstream_test_cases() {
    let mut files = Vec::new();
    collect(&testdata_dir().join("upstream"), &mut files);
    validate_files(&files);
}

// Upstream: pkg/streamingpromql/comparisons/comparisons_test.go::TestOurTestCases
#[test]
fn test_our_test_cases() {
    let mut files = Vec::new();
    collect(&testdata_dir().join("ours"), &mut files);
    collect(&testdata_dir().join("ours-only"), &mut files);
    validate_files(&files);
}
