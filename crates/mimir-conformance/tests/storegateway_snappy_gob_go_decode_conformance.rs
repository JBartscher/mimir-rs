#![allow(clippy::unwrap_used)]
//! Go-vs-Rust gob wire compatibility for the store-gateway snappy-gob cache codec.
//!
//! Ported from github.com/grafana/mimir/pkg/storegateway/snappy_gob_codec.go: entries encoded
//! by the Rust codec must decode with Go's encoding/gob into the same values.

use mimir_storegateway::snappy_gob_codec::{
    encode_snappy_gob, LabelNamesCacheEntry, LabelValuesCacheEntry, GOB_CODEC_PREFIX,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TestLabel {
    name: String,
    value: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TestSeriesCacheEntry {
    label_sets: Vec<Vec<TestLabel>>,
    matchers_key: String,
}

#[test]
fn gob_rust_output_is_decodable_by_go() {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("gob_decode_check.go");
    std::fs::write(&source_path, GO_DECODE_CHECK_PROGRAM).unwrap();

    let cases = [
        (
            "names",
            encode_snappy_gob(&LabelNamesCacheEntry {
                names: vec!["__name__".into(), "job".into()],
                matchers_key: "{job=\"api\"}".into(),
            })
            .unwrap(),
        ),
        (
            "values",
            encode_snappy_gob(&LabelValuesCacheEntry {
                values: vec!["api".into(), "web".into()],
                label_name: "job".into(),
                matchers_key: "key".into(),
            })
            .unwrap(),
        ),
        (
            "series",
            encode_snappy_gob(&TestSeriesCacheEntry {
                label_sets: vec![
                    vec![TestLabel {
                        name: "foo".into(),
                        value: "bar".into(),
                    }],
                    vec![TestLabel {
                        name: "baz".into(),
                        value: "boo".into(),
                    }],
                ],
                matchers_key: "{foo=~\"bar\"}".into(),
            })
            .unwrap(),
        ),
    ];

    for (mode, encoded) in cases {
        let raw = snap::raw::Decoder::new().decompress_vec(&encoded).unwrap();
        let payload = raw.strip_prefix(GOB_CODEC_PREFIX).unwrap();
        let hex = payload
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let output = std::process::Command::new("go")
            .env("GO111MODULE", "off")
            .arg("run")
            .arg(&source_path)
            .arg(mode)
            .arg(hex)
            .output()
            .expect("Go toolchain is required to verify gob wire compatibility");
        assert!(
            output.status.success(),
            "Go gob decoder rejected {mode}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            "ok",
            "Go gob decoder decoded {mode} with wrong values"
        );
    }
}

const GO_DECODE_CHECK_PROGRAM: &str = r#"package main

import (
"encoding/gob"
"encoding/hex"
"fmt"
"io"
"os"
"reflect"
)

type Label struct { Name string; Value string }
type LabelMatchersKey string
type LabelNamesEntry struct {
Names []string
MatchersKey LabelMatchersKey
}
type LabelValuesEntry struct {
Values []string
LabelName string
MatchersKey LabelMatchersKey
}
type TestType struct {
LabelSets [][]Label
MatchersKey LabelMatchersKey
}

func main() {
payload, err := hex.DecodeString(os.Args[2])
if err != nil { panic(err) }
dec := gob.NewDecoder(&sliceReader{b: payload})
switch os.Args[1] {
case "names":
    var got LabelNamesEntry
    if err := dec.Decode(&got); err != nil { panic(err) }
    want := LabelNamesEntry{Names: []string{"__name__", "job"}, MatchersKey: LabelMatchersKey("{job=\"api\"}")}
    if !reflect.DeepEqual(got, want) { panic(fmt.Sprintf("got %#v", got)) }
case "values":
    var got LabelValuesEntry
    if err := dec.Decode(&got); err != nil { panic(err) }
    want := LabelValuesEntry{Values: []string{"api", "web"}, LabelName: "job", MatchersKey: LabelMatchersKey("key")}
    if !reflect.DeepEqual(got, want) { panic(fmt.Sprintf("got %#v", got)) }
case "series":
    var got TestType
    if err := dec.Decode(&got); err != nil { panic(err) }
    want := TestType{LabelSets: [][]Label{{{Name:"foo",Value:"bar"}},{{Name:"baz",Value:"boo"}}}, MatchersKey: LabelMatchersKey("{foo=~\"bar\"}")}
    if !reflect.DeepEqual(got, want) { panic(fmt.Sprintf("got %#v", got)) }
default:
    panic("unknown mode")
}
fmt.Println("ok")
}

type sliceReader struct { b []byte; off int }
func (r *sliceReader) Read(p []byte) (int, error) {
if r.off >= len(r.b) { return 0, io.EOF }
n := copy(p, r.b[r.off:])
r.off += n
return n, nil
}
"#;
