//! Ported from github.com/prometheus/prometheus/model/histogram/float_histogram.go
//! (adjustCounterReset, via Add, Sub and KahanAdd): the counter reset hint and collision flag of
//! every pair of hints, and the hint of KahanAdd's compensation histogram, must be Prometheus'
//! (testdata/ours/go_counter_reset_hints, generated from the vendored Prometheus, see generate.go).

use mimir_tsdb::chunkenc::histogram_model::{CounterResetHint, FloatHistogram, HistogramSpan};

fn hint(value: &serde_json::Value) -> CounterResetHint {
    CounterResetHint::from_u8(value.as_u64().unwrap() as u8)
}

fn histogram(counter_reset_hint: CounterResetHint) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 1.0,
        count: 4.0,
        sum: 10.0,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![1.0, 2.0],
        ..Default::default()
    }
}

#[test]
fn counter_reset_hints_of_add_sub_and_kahan_add_match_prometheus() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/testdata/ours/go_counter_reset_hints/go_counter_reset_hints.json"
    );
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(cases.len(), 112);
    for case in &cases {
        let (receiver, other) = (hint(&case["receiver"]), hint(&case["other"]));
        let mut h = histogram(receiver);
        let context = format!("{case}");
        let (collision, compensation) = match case["op"].as_str().unwrap() {
            "add" => (h.add(&histogram(other)).unwrap().0, None),
            "sub" => (h.sub(&histogram(other)).unwrap().0, None),
            "kahan_add" => {
                let provided = case.get("compensation").map(|c| histogram(hint(c)));
                let (c, collision, _) = h.kahan_add(&histogram(other), provided).unwrap();
                (collision, Some(c.counter_reset_hint))
            }
            op => panic!("unknown op {op}"),
        };
        assert_eq!(h.counter_reset_hint, hint(&case["result"]), "{context}");
        assert_eq!(collision, case["collision"].as_bool().unwrap(), "{context}");
        assert_eq!(
            compensation,
            case.get("result_compensation").map(hint),
            "{context}"
        );
    }
}
