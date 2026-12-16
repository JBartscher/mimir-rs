#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/testutils.

#![allow(clippy::type_complexity)]
use mimir_streamingpromql::testutils::{combinations, FixedInMemoryExporter, SpanStub};

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| (*v).to_string()).collect()
}

fn span(name: &str) -> SpanStub {
    SpanStub {
        name: name.to_string(),
    }
}

// Upstream: pkg/streamingpromql/testutils/utils_test.go::TestCombinations
#[test]
fn test_combinations() {
    let cases: &[(&[&str], usize, &[&[&str]])] = &[
        (
            &["a", "b", "c"],
            2,
            &[&["a", "b"], &["a", "c"], &["b", "c"]],
        ),
        (
            &["a", "b", "c", "d"],
            3,
            &[
                &["a", "b", "c"],
                &["a", "b", "d"],
                &["a", "c", "d"],
                &["b", "c", "d"],
            ],
        ),
        (&["a", "b", "c"], 1, &[&["a"], &["b"], &["c"]]),
        (&["a", "b", "c"], 3, &[&["a", "b", "c"]]),
        (&["a", "b", "c"], 0, &[&[]]),
        (&[], 0, &[&[]]),
    ];
    for (input, length, expected) in cases {
        let input = strings(input);
        let expected: Vec<Vec<String>> = expected.iter().map(|v| strings(v)).collect();
        assert_eq!(expected, combinations(&input, *length));
    }

    let input = strings(&["a", "b"]);
    assert!(std::panic::catch_unwind(move || combinations(&input, 3)).is_err());
}

// Upstream: pkg/streamingpromql/testutils/span_exporter_test.go::TestFixedInMemoryExporter
#[test]
fn test_fixed_in_memory_exporter() {
    let exporter = FixedInMemoryExporter::new(4);
    exporter.export_spans(&[span("test 1")]).unwrap();
    assert_eq!(vec![span("test 1")], exporter.get_spans());

    let spans: Vec<_> = (1..=6).map(|i| span(&format!("test {i}"))).collect();
    let exporter = FixedInMemoryExporter::new(4);
    exporter.export_spans(&spans).unwrap();
    assert_eq!(spans[2..].to_vec(), exporter.get_spans());

    let exporter = FixedInMemoryExporter::new(4);
    exporter.export_spans(&[span("test 1")]).unwrap();
    exporter.reset();
    assert!(exporter.get_spans().is_empty());
}
