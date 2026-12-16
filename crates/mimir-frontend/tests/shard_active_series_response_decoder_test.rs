#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/shard_active_series_response_decoder_test.go.

use mimir_frontend::querymiddleware::shard_active_series_response_decoder::ShardActiveSeriesResponseDecoder;

fn decode(input: &str, chunk_max: usize) -> Result<String, String> {
    let mut decoder = ShardActiveSeriesResponseDecoder::new(input.as_bytes().to_vec());
    if chunk_max > 0 {
        decoder.chunk_buffer_max_size = chunk_max;
    }
    decoder.decode()?;
    let chunks = decoder.stream_data()?;
    let mut out = String::new();
    for (i, chunk) in chunks.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&String::from_utf8_lossy(chunk));
    }
    Ok(out)
}

// Upstream: pkg/frontend/querymiddleware/shard_active_series_response_decoder_test.go::TestShardActiveSeriesResponseDecoder
#[test]
fn test_shard_active_series_response_decoder() {
    let cases = [
        ("empty response", "", "", Some("EOF"), 0),
        ("empty data array", r#"{"data":[]}"#, "", None, 0),
        (
            "skip object",
            r#"{"unexpected_1":3.141516, "unexpected_2":"skip me", "unexpected_3":[[{}]], "unexpected_4": {"key":[]}, "unexpected_5":null, "unexpected_6":true, "data":[{"__name__":"metric","shard":"1"}]}"#,
            r#"{"__name__":"metric","shard":"1"}"#,
            None,
            0,
        ),
        (
            "multiple labels",
            r#"{"data":[{"__name__":"metric","shard":"1"},{"__name__":"metric","shard":"2"}]}"#,
            r#"{"__name__":"metric","shard":"1"},{"__name__":"metric","shard":"2"}"#,
            None,
            0,
        ),
        (
            "reach max buffer size",
            r#"{"data":[{"__name__":"metric","shard":"1"},{"__name__":"metric","shard":"2"},{"__name__":"metric","shard":"3"}]}"#,
            r#"{"__name__":"metric","shard":"1"},{"__name__":"metric","shard":"2"},{"__name__":"metric","shard":"3"}"#,
            None,
            16,
        ),
        (
            "unexpected comma",
            r#"{"data":[{"__name__":"metric","shard":"1"},,,{"__name__":"metric","shard":"2"}"#,
            "",
            Some("streamData: unexpected comma"),
            0,
        ),
        (
            "unexpected end of input",
            r#"{"data":[{"__name__":"metric","shard":"1"},{"__name__":"metric","shard":"2"}"#,
            "",
            Some("EOF"),
            0,
        ),
        (
            "error response",
            r#"{"status":"error","error":"some error"}"#,
            "",
            Some("error in partial response: some error"),
            0,
        ),
        (
            "unicode escaped characters",
            r#"{"error":"こんにちは"}"#,
            "",
            Some("error in partial response: こんにちは"),
            0,
        ),
        (
            "wrong data type",
            r#"{"data":3.141516}"#,
            "",
            Some("expected data field to contain an array"),
            0,
        ),
        (
            "missing 'data' and 'error' fields",
            r#"{"unexpected":3.141516}"#,
            "",
            Some("expected data field at top level"),
            0,
        ),
        (
            "label value with closing braces",
            r#"{"data":[{"request_context":"/refurl=}}};alert(document.domain)//"}]}"#,
            r#"{"request_context":"/refurl=}}};alert(document.domain)//"}"#,
            None,
            0,
        ),
        (
            "label value with unmatched opening brace",
            r#"{"data":[{"request_context":"/?x=${jndi:ldap://127.0.0.1"}]}"#,
            r#"{"request_context":"/?x=${jndi:ldap://127.0.0.1"}"#,
            None,
            0,
        ),
        (
            "label value with escaped quote",
            r#"{"data":[{"label":"val\"ue}"}]}"#,
            r#"{"label":"val\"ue}"}"#,
            None,
            0,
        ),
        (
            "skip object with braces in string value",
            r#"{"unexpected":{"key":"}{"},"data":[{"a":"b"}]}"#,
            r#"{"a":"b"}"#,
            None,
            0,
        ),
        (
            "skip array with brackets in string value",
            r#"{"unexpected":["]{["],"data":[{"a":"b"}]}"#,
            r#"{"a":"b"}"#,
            None,
            0,
        ),
    ];
    for (name, input, expected_output, expected_error, chunk_max) in cases {
        match decode(input, chunk_max) {
            Ok(output) => {
                assert!(expected_error.is_none(), "case {name}: unexpected Ok");
                assert_eq!(output, expected_output, "case {name}");
            }
            Err(err) => {
                let expected = expected_error.unwrap_or_else(|| panic!("case {name}: {err}"));
                assert_eq!(err, expected, "case {name}");
            }
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/shard_active_series_response_decoder_test.go::TestShardActiveSeriesResponseDecoder
#[test]
fn test_shard_active_series_response_decoder_framed() {
    let series = [
        r#"{"__name__":"metric","shard":"0"}"#,
        r#"{"__name__":"metric","shard":"1"}"#,
    ];
    let mut framed = Vec::new();
    for item in series {
        let mut n = item.len() as u64;
        loop {
            let mut byte = (n & 0x7f) as u8;
            n >>= 7;
            if n != 0 {
                byte |= 0x80;
            }
            framed.push(byte);
            if n == 0 {
                break;
            }
        }
        framed.extend_from_slice(item.as_bytes());
    }
    let mut decoder = ShardActiveSeriesResponseDecoder::new(framed);
    let chunks = decoder.stream_framed_data().expect("framed decode");
    let output = chunks
        .iter()
        .map(|chunk| String::from_utf8_lossy(chunk).to_string())
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(output, series.join(","));
}
