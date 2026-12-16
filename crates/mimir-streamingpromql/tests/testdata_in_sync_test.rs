#![allow(clippy::unwrap_used)]
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use mimir_streamingpromql::upstreamtestdata::{
    license_header, restore_unsupported_test_cases, strip_line_trailing_whitespace,
};

fn testdata_dir(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("testdata")
        .join(name)
}

fn files_with_suffix(dir: &Path, suffix: &str) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap_or_else(|err| panic!("reading {}: {err}", dir.display()))
        .map(|entry| {
            entry
                .unwrap_or_else(|err| panic!("reading an entry in {}: {err}", dir.display()))
                .path()
        })
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(suffix))
        })
        .collect();
    files.sort();
    files
}

fn file_name(path: &Path) -> &str {
    path.file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_else(|| panic!("non-UTF-8 testdata file name: {}", path.display()))
}

fn read_to_string(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|err| panic!("reading {}: {err}", path.display()))
}

// Upstream: pkg/streamingpromql/testdata_in_sync_test.go::TestOurUpstreamTestCasesAreInSyncWithUpstream
#[test]
fn test_our_upstream_test_cases_are_in_sync_with_upstream() {
    let source_test_case_dir = testdata_dir("vendor-promql");
    let our_upstream_test_case_dir = testdata_dir("upstream");

    let source_test_cases = files_with_suffix(&source_test_case_dir, ".test");
    let our_upstream_test_cases = files_with_suffix(&our_upstream_test_case_dir, ".test");
    let our_disabled_test_cases = files_with_suffix(&our_upstream_test_case_dir, ".test.disabled");

    let source_names: BTreeSet<&str> = source_test_cases
        .iter()
        .map(|path| file_name(path))
        .collect();
    let our_names: BTreeSet<&str> = our_upstream_test_cases
        .iter()
        .chain(our_disabled_test_cases.iter())
        .map(|path| file_name(path))
        .collect();

    // For each file upstream: check there is a corresponding file in our test cases.
    for source_name in &source_names {
        let disabled_name = format!("{source_name}.disabled");
        assert!(
            our_names.contains(source_name) || our_names.contains(disabled_name.as_str()),
            "upstream test case {source_name} has no corresponding test file in our test cases (in {})",
            our_upstream_test_case_dir.display()
        );
    }

    // For each file in our test cases: check there is a corresponding file upstream.
    for our_name in &our_names {
        let name = our_name.strip_suffix(".disabled").unwrap_or(our_name);
        assert!(
            source_names.contains(name),
            "our test case {our_name} has no corresponding test file upstream (in {})",
            source_test_case_dir.display()
        );
    }

    assert!(
        !our_upstream_test_cases.is_empty(),
        "no upstream testdata files found"
    );

    for our_path in our_upstream_test_cases
        .iter()
        .chain(our_disabled_test_cases.iter())
    {
        let our_file_name = file_name(our_path);
        let name = our_file_name
            .strip_suffix(".disabled")
            .unwrap_or(our_file_name);
        let is_disabled = our_file_name.ends_with(".disabled");
        let source_path = source_test_case_dir.join(name);

        let source_string = strip_line_trailing_whitespace(&read_to_string(&source_path));
        let our_string = strip_line_trailing_whitespace(&read_to_string(our_path));

        let license_header = license_header(name);
        let Some(our_string) = our_string.strip_prefix(&license_header) else {
            panic!(
                "{} does not have the expected license header:\n{}",
                our_path.display(),
                license_header
            );
        };

        if is_disabled {
            assert_eq!(
                source_string,
                our_string,
                "our test case {} is not in sync with the corresponding upstream test case {}",
                our_path.display(),
                source_path.display()
            );
        } else {
            let our_string = restore_unsupported_test_cases(our_string);
            assert_eq!(
                source_string,
                our_string,
                "our test case {} is not in sync with the corresponding upstream test case {} after unignoring unsupported test cases",
                our_path.display(),
                source_path.display()
            );
        }
    }
}
