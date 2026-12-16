mod tls_support;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use mimir_proto::s2::{decode as snappy_decode, encode_snappy};
use mimir_tsdb::chunkenc::XorChunk;
use mimirtool::commands::remote_read::{
    open_block_count, parse_selectors, prompb, prompb::ProtoMessage, query_all_samples,
    sample_count_in_all_blocks, Chunk, ChunkedReadResponse, ChunkedSeries, DefaultChunkedReadLimit,
    Label, ReadRequest, ReadResponse, RemoteReadCommand, RemoteReadValue, Sample, SelectorFlag,
    TimeSeries, DEFAULT_BLOCK_DURATION,
};

fn encode_message<M: ProtoMessage>(message: &M) -> Vec<u8> {
    prompb::encode_to_vec(message)
}

const METRIC_NAME: &str = "__name__";

fn metric_labels(metric: &str, extra: &[(&str, &str)]) -> Vec<Label> {
    let mut labels = vec![Label::new(METRIC_NAME, metric)];
    labels.extend(extra.iter().map(|(name, value)| Label::new(*name, *value)));
    labels
}

fn labels_key(labels: &[Label]) -> String {
    let mut pairs = labels
        .iter()
        .map(|label| format!("{}={}", label.name, label.value))
        .collect::<Vec<_>>();
    pairs.sort();
    pairs.join(",")
}

fn sort_series(series: &mut [TimeSeries]) {
    series.sort_by_key(|series| labels_key(&series.labels));
    for series in series {
        series.samples.sort_by_key(|sample| sample.timestamp);
        series
            .histograms
            .sort_by_key(|histogram| histogram.timestamp);
    }
}

#[allow(dead_code)]
fn parse_time(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value)
        .unwrap()
        .with_timezone(&Utc)
}

fn ts(time: DateTime<Utc>) -> i64 {
    time.timestamp_millis()
}

#[derive(Clone, Debug)]
struct RecordedRequest {
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

#[derive(Clone)]
struct Response {
    status: u16,
    content_type: String,
    body: Vec<u8>,
}

struct TestServer {
    url: String,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
}

impl TestServer {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(&RecordedRequest) -> Response + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let thread_requests = Arc::clone(&requests);
        let handler = Arc::new(handler);
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else {
                    return;
                };
                let handler = Arc::clone(&handler);
                let requests = Arc::clone(&thread_requests);
                thread::spawn(move || {
                    eprintln!("server: accepted");
                    let request = read_request(&mut stream);
                    if request.path.is_empty() {
                        eprintln!("server: empty request");
                        return;
                    }
                    eprintln!("server: got request {}", request.path);
                    requests.lock().unwrap().push(request.clone());
                    let response = handler(&request);
                    eprintln!("server: responding {}", response.status);
                    write_response(&mut stream, response);
                    eprintln!("server: responded");
                });
            }
        });
        Self { url, requests }
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

fn read_request(stream: &mut TcpStream) -> RecordedRequest {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 8192];
    let header_end = loop {
        let read = stream.read(&mut chunk).unwrap();
        if read == 0 {
            return RecordedRequest {
                path: String::new(),
                headers: Vec::new(),
                body: Vec::new(),
            };
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position + 4;
        }
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let path = request_line
        .split_whitespace()
        .nth(1)
        .unwrap_or_default()
        .to_string();
    let mut headers = Vec::new();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let value = value.trim().to_string();
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.parse().unwrap_or(0);
            }
            headers.push((name.to_string(), value));
        }
    }
    while buffer.len() < header_end + content_length {
        let read = stream.read(&mut chunk).unwrap();
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body = buffer[header_end..header_end + content_length].to_vec();
    RecordedRequest {
        path,
        headers,
        body,
    }
}

fn write_response(stream: &mut TcpStream, response: Response) {
    let reason = match response.status {
        200 => "OK",
        400 => "Bad Request",
        500 => "Internal Server Error",
        _ => "Status",
    };
    let head = format!(
        "HTTP/1.1 {} {}
Content-Type: {}
Content-Length: {}
Connection: close

",
        response.status,
        reason,
        response.content_type,
        response.body.len()
    );
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(&response.body).unwrap();
    stream.flush().unwrap();
}

fn decode_request(request: &RecordedRequest) -> ReadRequest {
    let decompressed = snappy_decode(&request.body).unwrap();
    let mut parsed = ReadRequest::default();
    ProtoMessage::decode(&mut parsed, &decompressed).unwrap();
    parsed
}

fn sample_response(series: Vec<TimeSeries>) -> Vec<u8> {
    let response = ReadResponse {
        results: vec![prompb::QueryResult { timeseries: series }],
    };
    encode_snappy(&encode_message(&response))
}

fn multi_sample_response(results: Vec<Vec<TimeSeries>>) -> Vec<u8> {
    let response = ReadResponse {
        results: results
            .into_iter()
            .map(|timeseries| prompb::QueryResult { timeseries })
            .collect(),
    };
    encode_snappy(&encode_message(&response))
}

fn chunk_value(value: &prompb::Histogram) -> mimir_tsdb::chunkenc::Histogram {
    mimir_tsdb::chunkenc::Histogram {
        counter_reset_hint: mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset,
        schema: value.schema,
        zero_threshold: value.zero_threshold,
        zero_count: value.zero_count_int.unwrap_or(0),
        count: value.count_int.unwrap_or(0),
        sum: value.sum,
        positive_spans: value
            .positive_spans
            .iter()
            .map(|span| mimir_tsdb::chunkenc::HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: vec![],
        positive_buckets: value.positive_deltas.clone(),
        negative_buckets: vec![],
        custom_values: vec![],
    }
}

fn float_histogram_value(value: &prompb::Histogram) -> mimir_tsdb::chunkenc::FloatHistogram {
    mimir_tsdb::chunkenc::FloatHistogram {
        counter_reset_hint: mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset,
        schema: value.schema,
        zero_threshold: value.zero_threshold,
        zero_count: value.zero_count_float.unwrap_or(0.0),
        count: value.count_float.unwrap_or(0.0),
        sum: value.sum,
        positive_spans: value
            .positive_spans
            .iter()
            .map(|span| mimir_tsdb::chunkenc::HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: vec![],
        positive_buckets: value.positive_counts.clone(),
        negative_buckets: value.negative_counts.clone(),
        custom_values: vec![],
    }
}

fn histogram_chunked_response(series: &TimeSeries, use_float: bool) -> Vec<u8> {
    use mimir_tsdb::chunkenc::{FloatHistogramChunk, HistogramChunk};
    let mut chunks = Vec::new();
    for histogram in &series.histograms {
        if use_float {
            let mut chunk = FloatHistogramChunk::new();
            chunk
                .appender()
                .unwrap()
                .append_float_histogram(
                    None,
                    0,
                    histogram.timestamp,
                    &float_histogram_value(histogram),
                    false,
                )
                .unwrap();
            chunks.push(Chunk {
                min_time_ms: histogram.timestamp,
                max_time_ms: histogram.timestamp,
                r#type: 3,
                data: chunk.into_bytes(),
            });
        } else if histogram.count_int.is_some() {
            let mut chunk = HistogramChunk::new();
            chunk
                .appender()
                .unwrap()
                .append_histogram(None, 0, histogram.timestamp, &chunk_value(histogram), false)
                .unwrap();
            chunks.push(Chunk {
                min_time_ms: histogram.timestamp,
                max_time_ms: histogram.timestamp,
                r#type: 2,
                data: chunk.into_bytes(),
            });
        } else {
            let mut chunk = FloatHistogramChunk::new();
            chunk
                .appender()
                .unwrap()
                .append_float_histogram(
                    None,
                    0,
                    histogram.timestamp,
                    &float_histogram_value(histogram),
                    false,
                )
                .unwrap();
            chunks.push(Chunk {
                min_time_ms: histogram.timestamp,
                max_time_ms: histogram.timestamp,
                r#type: 3,
                data: chunk.into_bytes(),
            });
        }
    }
    let mut float_chunk = mimir_tsdb::chunkenc::XorChunk::new();
    {
        let mut appender = float_chunk.appender().unwrap();
        appender
            .append(0, series.samples[0].timestamp, series.samples[0].value)
            .unwrap();
    }
    chunks.insert(
        0,
        Chunk {
            min_time_ms: series.samples[0].timestamp,
            max_time_ms: series.samples[0].timestamp,
            r#type: 1,
            data: float_chunk.into_bytes(),
        },
    );
    chunked_response(vec![ChunkedSeries {
        labels: series.labels.clone(),
        chunks,
    }])
}

fn chunked_response(series: Vec<ChunkedSeries>) -> Vec<u8> {
    let mut output = Vec::new();
    for series in series {
        let response = ChunkedReadResponse {
            chunked_series: vec![series],
            query_index: 0,
        };
        let payload = encode_message(&response);
        let mut varint = Vec::new();
        let mut value = payload.len() as u64;
        while value >= 0x80 {
            varint.push((value as u8) | 0x80);
            value >>= 7;
        }
        varint.push(value as u8);
        output.extend_from_slice(&varint);
        output.extend_from_slice(&crc32c::crc32c(&payload).to_be_bytes());
        output.extend_from_slice(&payload);
    }
    output
}

fn filtered_samples(
    series: &[TimeSeries],
    matchers: &[prompb::LabelMatcher],
    start_ms: i64,
    end_ms: i64,
) -> Vec<TimeSeries> {
    let mut result = Vec::new();
    for series in series {
        if !series_matches_matchers(series, matchers) {
            continue;
        }
        let samples = series
            .samples
            .iter()
            .copied()
            .filter(|sample| sample.timestamp >= start_ms && sample.timestamp <= end_ms)
            .collect::<Vec<_>>();
        if !samples.is_empty() {
            result.push(TimeSeries {
                labels: series.labels.clone(),
                samples,
                histograms: Vec::new(),
            });
        }
    }
    result
}

fn series_matches_matchers(series: &TimeSeries, matchers: &[prompb::LabelMatcher]) -> bool {
    for matcher in matchers {
        let value = series
            .labels
            .iter()
            .find(|label| label.name == matcher.name)
            .map(|label| label.value.as_str());
        let matches = match matcher.r#type {
            0 => value == Some(matcher.value.as_str()),
            1 => value != Some(matcher.value.as_str()),
            2 => value == Some(matcher.value.as_str()),
            3 => value != Some(matcher.value.as_str()),
            _ => false,
        };
        if !matches {
            return false;
        }
    }
    true
}

fn chunks_for_series(
    series: &[TimeSeries],
    matchers: &[prompb::LabelMatcher],
    start_ms: i64,
    end_ms: i64,
) -> Vec<ChunkedSeries> {
    let mut result = Vec::new();
    for series in filtered_samples(series, matchers, start_ms, end_ms) {
        let mut chunk = XorChunk::new();
        {
            let mut appender = chunk.appender().unwrap();
            for sample in &series.samples {
                appender.append(0, sample.timestamp, sample.value).unwrap();
            }
        }
        let min_time = series
            .samples
            .iter()
            .map(|sample| sample.timestamp)
            .min()
            .unwrap_or(0);
        let max_time = series
            .samples
            .iter()
            .map(|sample| sample.timestamp)
            .max()
            .unwrap_or(0);
        result.push(ChunkedSeries {
            labels: series.labels,
            chunks: vec![Chunk {
                min_time_ms: min_time,
                max_time_ms: max_time,
                r#type: 1,
                data: chunk.into_bytes(),
            }],
        });
    }
    result
}

// Upstream: pkg/mimirtool/commands/remote_read_test.go::TestRemoteReadCommand_prepare
#[allow(non_snake_case)]
#[test]
fn TestRemoteReadCommand_prepare() {
    struct Case {
        name: &'static str,
        selectors: Vec<&'static str>,
        from: &'static str,
        to: &'static str,
        expect_error: bool,
        error_msg: &'static str,
    }
    let cases = [
        Case {
            name: "single selector",
            selectors: vec!["up"],
            from: "2023-01-01T00:00:00Z",
            to: "2023-01-01T01:00:00Z",
            expect_error: false,
            error_msg: "",
        },
        Case {
            name: "multiple selectors",
            selectors: vec!["up", "go_memstats_alloc_bytes", "prometheus_build_info"],
            from: "2023-01-01T00:00:00Z",
            to: "2023-01-01T01:00:00Z",
            expect_error: false,
            error_msg: "",
        },
        Case {
            name: "empty selectors",
            selectors: vec![],
            from: "2023-01-01T00:00:00Z",
            to: "2023-01-01T01:00:00Z",
            expect_error: true,
            error_msg: "at least one selector must be specified",
        },
        Case {
            name: "invalid from time",
            selectors: vec!["up"],
            from: "invalid-time",
            to: "2023-01-01T01:00:00Z",
            expect_error: true,
            error_msg: "error parsing from",
        },
        Case {
            name: "invalid to time",
            selectors: vec!["up"],
            from: "2023-01-01T00:00:00Z",
            to: "invalid-time",
            expect_error: true,
            error_msg: "error parsing to",
        },
    ];

    for case in cases {
        let cmd = RemoteReadCommand {
            address: "invalid.com".to_string(),
            remote_read_path: "/api/v1/read".to_string(),
            selectors: parse_selectors(&case.selectors).unwrap(),
            from: case.from.to_string(),
            to: case.to.to_string(),
            read_timeout: std::time::Duration::from_secs(30),
            use_chunks: true,
            ..Default::default()
        };

        let result = cmd.parse_args_and_prepare_client();
        if case.expect_error {
            let err = result
                .err()
                .unwrap_or_else(|| panic!("{}: expected error", case.name));
            assert!(
                err.to_string().contains(case.error_msg),
                "{}: {err}",
                case.name
            );
        } else {
            assert!(result.is_ok(), "{}: {:?}", case.name, result.err());
        }
    }
}

// Upstream: pkg/mimirtool/commands/remote_read_test.go::TestSelectorFlag
#[allow(non_snake_case)]
#[test]
fn TestSelectorFlag() {
    struct Case {
        name: &'static str,
        selectors: Vec<&'static str>,
        expect_error: bool,
        expected_string: &'static str,
    }
    let cases = [
        Case {
            name: "single simple selector",
            selectors: vec!["up"],
            expect_error: false,
            expected_string: "{__name__=\"up\"}",
        },
        Case {
            name: "multiple selectors",
            selectors: vec!["up", "go_memstats_alloc_bytes"],
            expect_error: false,
            expected_string: "{__name__=\"up\"},{__name__=\"go_memstats_alloc_bytes\"}",
        },
        Case {
            name: "complex selector",
            selectors: vec![r#"{__name__="http_requests_total", job="prometheus"}"#],
            expect_error: false,
            expected_string: r#"{__name__="http_requests_total",job="prometheus"}"#,
        },
        Case {
            name: "invalid selector",
            selectors: vec!["invalid{selector"],
            expect_error: true,
            expected_string: "",
        },
    ];

    for case in cases {
        let mut selectors = Vec::new();
        let mut flag = SelectorFlag::new(&mut selectors);
        let mut errored = false;
        for selector in &case.selectors {
            match flag.set(selector) {
                Ok(()) => {}
                Err(err) => {
                    assert!(case.expect_error, "{}: unexpected error {err}", case.name);
                    assert!(
                        err.to_string().contains("error parsing selector"),
                        "{}: {err}",
                        case.name
                    );
                    errored = true;
                    break;
                }
            }
        }
        if !case.expect_error {
            assert!(!errored, "{}: expected success", case.name);
            let actual_string = flag.string();
            let selector_count = selectors.len();
            assert_eq!(case.selectors.len(), selector_count, "{}", case.name);
            assert_eq!(case.expected_string, actual_string, "{}", case.name);
        } else {
            assert!(errored, "{}: expected error", case.name);
        }
    }
}

#[derive(Clone)]
struct ExportTestCase {
    name: &'static str,
    query_from: DateTime<Utc>,
    query_to: DateTime<Utc>,
    series: Vec<TimeSeries>,
    expected_blocks: usize,
}

fn sample(timestamp: i64, value: f64) -> Sample {
    Sample { value, timestamp }
}

fn exported_series(labels: Vec<Label>, samples: Vec<(i64, f64)>) -> TimeSeries {
    TimeSeries {
        labels,
        samples: samples
            .into_iter()
            .map(|(timestamp, value)| sample(timestamp, value))
            .collect(),
        histograms: Vec::new(),
    }
}

fn histogram_test_series() -> TimeSeries {
    use mimirtool::commands::remote_read::prompb::{BucketSpan, Histogram};
    TimeSeries {
        labels: metric_labels("native_histogram", &[("job", "test")]),
        samples: vec![sample(1_700_000_000_000, 1.0)],
        histograms: vec![
            Histogram {
                count_int: Some(9),
                count_float: None,
                sum: 18.5,
                schema: 0,
                zero_threshold: 0.001,
                zero_count_int: Some(2),
                zero_count_float: None,
                negative_spans: vec![],
                negative_deltas: vec![],
                negative_counts: vec![],
                positive_spans: vec![BucketSpan {
                    offset: 1,
                    length: 2,
                }],
                positive_deltas: vec![2, 3],
                positive_counts: vec![],
                reset_hint: 2,
                timestamp: 1_700_000_000_500,
                custom_values: vec![],
            },
            Histogram {
                count_int: None,
                count_float: Some(7.5),
                sum: 9.25,
                schema: 1,
                zero_threshold: 0.0,
                zero_count_int: None,
                zero_count_float: Some(1.5),
                negative_spans: vec![],
                negative_deltas: vec![],
                negative_counts: vec![],
                positive_spans: vec![BucketSpan {
                    offset: -1,
                    length: 2,
                }],
                positive_deltas: vec![],
                positive_counts: vec![1.5, 4.5],
                reset_hint: 0,
                timestamp: 1_700_000_060_000,
                custom_values: vec![],
            },
        ],
    }
}

fn export_test_cases() -> Vec<ExportTestCase> {
    let aligned = Utc.with_ymd_and_hms(2025, 5, 1, 0, 0, 0).unwrap();
    let offset = Utc.with_ymd_and_hms(2025, 5, 1, 0, 5, 0).unwrap();
    let metric = "some_metric";
    let labels = |idx: &str| metric_labels(metric, &[("idx", idx)]);
    let case_labels = |case: &str| metric_labels(metric, &[("case", case)]);

    vec![
        ExportTestCase {
            name: "data entirely within single block",
            query_from: offset,
            query_to: offset + chrono::Duration::minutes(5),
            series: vec![
                exported_series(
                    labels("0"),
                    vec![
                        (ts(offset), 0.0),
                        (ts(offset + chrono::Duration::minutes(1)), 0.1),
                    ],
                ),
                exported_series(
                    labels("1"),
                    vec![
                        (ts(offset), 1.0),
                        (ts(offset + chrono::Duration::minutes(1)), 1.1),
                        (ts(offset + chrono::Duration::minutes(5)), 1.2),
                    ],
                ),
            ],
            expected_blocks: 1,
        },
        ExportTestCase {
            name: "data entirely within second half of single block",
            query_from: offset,
            query_to: offset + chrono::Duration::hours(1) + chrono::Duration::minutes(5),
            series: vec![
                exported_series(
                    labels("0"),
                    vec![
                        (ts(offset + chrono::Duration::hours(1)), 0.0),
                        (
                            ts(offset + chrono::Duration::hours(1) + chrono::Duration::minutes(1)),
                            0.1,
                        ),
                    ],
                ),
                exported_series(
                    labels("1"),
                    vec![
                        (ts(offset + chrono::Duration::hours(1)), 1.0),
                        (
                            ts(offset + chrono::Duration::hours(1) + chrono::Duration::minutes(1)),
                            1.1,
                        ),
                    ],
                ),
            ],
            expected_blocks: 1,
        },
        ExportTestCase {
            name: "data at extreme ends of a block, query range not including start of next block",
            query_from: aligned,
            query_to: aligned + chrono::Duration::hours(2) - chrono::Duration::milliseconds(1),
            series: vec![exported_series(
                labels("0"),
                vec![
                    (ts(aligned), 0.0),
                    (
                        ts(aligned + chrono::Duration::hours(2)
                            - chrono::Duration::milliseconds(1)),
                        0.1,
                    ),
                ],
            )],
            expected_blocks: 1,
        },
        ExportTestCase {
            name: "data at extreme ends of a block, query range including start of next block",
            query_from: aligned,
            query_to: aligned + chrono::Duration::hours(2),
            series: vec![exported_series(
                labels("0"),
                vec![
                    (ts(aligned), 0.0),
                    (
                        ts(aligned + chrono::Duration::hours(2)
                            - chrono::Duration::milliseconds(1)),
                        0.1,
                    ),
                ],
            )],
            expected_blocks: 1,
        },
        ExportTestCase {
            name: "query range and data aligned to end of block",
            query_from: aligned,
            query_to: aligned + chrono::Duration::hours(2),
            series: vec![exported_series(
                labels("0"),
                vec![
                    (ts(aligned), 0.0),
                    (ts(aligned + chrono::Duration::hours(2)), 0.1),
                ],
            )],
            expected_blocks: 2,
        },
        ExportTestCase {
            name: "empty block",
            query_from: aligned,
            query_to: aligned + chrono::Duration::hours(6),
            series: vec![exported_series(
                labels("0"),
                vec![
                    (ts(aligned + chrono::Duration::minutes(5)), 0.0),
                    (
                        ts(aligned + chrono::Duration::hours(4) + chrono::Duration::minutes(5)),
                        0.1,
                    ),
                ],
            )],
            expected_blocks: 2,
        },
        ExportTestCase {
            name: "data over multiple blocks",
            query_from: offset,
            query_to: offset + chrono::Duration::hours(8),
            series: vec![
                exported_series(
                    case_labels("entirely in first block"),
                    vec![
                        (ts(offset), 0.0),
                        (ts(offset + chrono::Duration::minutes(1)), 0.1),
                    ],
                ),
                exported_series(
                    case_labels("entirely in second block"),
                    vec![
                        (ts(offset + chrono::Duration::hours(2)), 1.0),
                        (
                            ts(offset + chrono::Duration::hours(2) + chrono::Duration::minutes(1)),
                            1.1,
                        ),
                    ],
                ),
                exported_series(
                    case_labels("entirely in last block"),
                    vec![
                        (ts(offset + chrono::Duration::hours(7)), 2.0),
                        (
                            ts(offset + chrono::Duration::hours(7) + chrono::Duration::minutes(1)),
                            2.1,
                        ),
                    ],
                ),
                exported_series(
                    case_labels("across multiple blocks"),
                    vec![
                        (ts(offset), 3.0),
                        (ts(offset + chrono::Duration::hours(2)), 3.1),
                    ],
                ),
                exported_series(
                    case_labels("across multiple blocks, with sample on block boundary"),
                    vec![
                        (ts(offset), 4.0),
                        (
                            ts(offset + chrono::Duration::hours(1) + chrono::Duration::minutes(55)),
                            4.1,
                        ),
                        (ts(offset + chrono::Duration::hours(2)), 4.2),
                    ],
                ),
                exported_series(
                    case_labels("across multiple blocks, from first to last"),
                    vec![
                        (ts(offset), 5.0),
                        (ts(offset + chrono::Duration::minutes(5)), 5.1),
                        (
                            ts(offset + chrono::Duration::hours(3) + chrono::Duration::minutes(5)),
                            5.1,
                        ),
                        (
                            ts(offset + chrono::Duration::hours(7) + chrono::Duration::minutes(5)),
                            5.2,
                        ),
                        (ts(offset + chrono::Duration::hours(8)), 5.3),
                    ],
                ),
            ],
            expected_blocks: 4,
        },
        ExportTestCase {
            name: "large amount of data in single block",
            query_from: aligned,
            query_to: aligned + chrono::Duration::hours(2),
            series: generate_large_dataset(aligned, metric),
            expected_blocks: 1,
        },
    ]
}

fn generate_large_dataset(from: DateTime<Utc>, metric_name: &str) -> Vec<TimeSeries> {
    let start = ts(from);
    (0..100)
        .map(|series_idx| {
            let samples = (0..140)
                .map(|sample_idx| sample(start + sample_idx, sample_idx as f64))
                .collect();
            TimeSeries {
                labels: metric_labels(metric_name, &[("idx", &series_idx.to_string())]),
                samples,
                histograms: Vec::new(),
            }
        })
        .collect()
}

fn verify_export_case(test_case: &ExportTestCase, send_chunks: bool) {
    let series = test_case.series.clone();
    let query_from = test_case.query_from;
    let query_to = test_case.query_to;
    let server = TestServer::start(move |request| {
        let request = decode_request(request);
        assert_eq!(request.queries.len(), 1);
        let query = &request.queries[0];
        assert!(
            query.start_timestamp_ms >= ts(query_from) && query.start_timestamp_ms <= ts(query_to)
        );
        assert!(query.end_timestamp_ms >= ts(query_from) && query.end_timestamp_ms <= ts(query_to));
        let body = if send_chunks {
            chunked_response(chunks_for_series(
                &series,
                &query.matchers,
                query.start_timestamp_ms,
                query.end_timestamp_ms,
            ))
        } else {
            sample_response(filtered_samples(
                &series,
                &query.matchers,
                query.start_timestamp_ms,
                query.end_timestamp_ms,
            ))
        };
        Response {
            status: 200,
            content_type: if send_chunks {
                "application/x-streamed-protobuf; proto=prometheus.ChunkedReadResponse".to_string()
            } else {
                "application/x-protobuf".to_string()
            },
            body,
        }
    });

    let temp = tempfile::tempdir().unwrap();
    let mut cmd = RemoteReadCommand {
        address: server.url.clone(),
        tsdb_path: temp.path().to_string_lossy().into_owned(),
        selectors: parse_selectors(&["some_metric"]).unwrap(),
        from: test_case
            .query_from
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
        to: test_case
            .query_to
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
        read_timeout: std::time::Duration::from_secs(30),
        read_size_limit: DefaultChunkedReadLimit,
        block_duration: DEFAULT_BLOCK_DURATION,
        ..Default::default()
    };

    cmd.export().unwrap();

    let (mut written, total) = query_all_samples(&cmd.tsdb_path, "some_metric").unwrap();
    sort_series(&mut written);
    let mut expected = test_case.series.clone();
    sort_series(&mut expected);
    assert_eq!(expected, written, "{}", test_case.name);
    assert_eq!(
        test_case.expected_blocks,
        open_block_count(&cmd.tsdb_path).unwrap(),
        "{}",
        test_case.name
    );
    assert_eq!(
        total as u64,
        sample_count_in_all_blocks(&cmd.tsdb_path).unwrap(),
        "{}",
        test_case.name
    );
}

// Upstream: pkg/mimirtool/commands/remote_read_test.go::TestExport
#[allow(non_snake_case)]
#[test]
fn TestExport() {
    let test_cases = export_test_cases();
    for send_chunks in [true, false] {
        for test_case in &test_cases {
            verify_export_case(test_case, send_chunks);
        }
    }
}

// Upstream: pkg/mimirtool/commands/remote_read_test.go::TestParseArgsAndPrepareClient
#[allow(non_snake_case)]
#[test]
fn TestParseArgsAndPrepareClient() {
    let aligned = Utc.with_ymd_and_hms(2025, 5, 1, 0, 0, 0).unwrap();
    let metric_names = ["metric_one", "metric_two"];
    let all_series = vec![
        exported_series(
            metric_labels(metric_names[0], &[("job", "test")]),
            vec![
                (ts(aligned), 1.0),
                (ts(aligned + chrono::Duration::minutes(1)), 2.0),
            ],
        ),
        exported_series(
            metric_labels(metric_names[1], &[("instance", "localhost:8080")]),
            vec![
                (ts(aligned), 10.0),
                (ts(aligned + chrono::Duration::minutes(2)), 20.0),
            ],
        ),
    ];
    let cases = [
        ("single selector", vec![metric_names[0]], vec![0]),
        ("multiple selectors", metric_names.to_vec(), vec![0, 1]),
    ];

    for (name, selectors, expected_indices) in cases {
        let expected_series = expected_indices
            .iter()
            .map(|index| all_series[*index].clone())
            .collect::<Vec<_>>();
        let server_series = all_series.clone();
        let server = TestServer::start(move |request| {
            let request = decode_request(request);
            assert!(!request.queries.is_empty());
            let results = request
                .queries
                .iter()
                .map(|query| {
                    assert_eq!(ts(aligned), query.start_timestamp_ms);
                    assert_eq!(
                        ts(aligned + chrono::Duration::hours(1)),
                        query.end_timestamp_ms
                    );
                    filtered_samples(
                        &server_series,
                        &query.matchers,
                        query.start_timestamp_ms,
                        query.end_timestamp_ms,
                    )
                })
                .collect::<Vec<_>>();
            Response {
                status: 200,
                content_type: "application/x-protobuf".to_string(),
                body: multi_sample_response(results),
            }
        });

        let cmd = RemoteReadCommand {
            address: server.url.clone(),
            remote_read_path: "/api/v1/read".to_string(),
            selectors: parse_selectors(&selectors).unwrap(),
            from: aligned.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
            to: (aligned + chrono::Duration::hours(1))
                .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
            read_timeout: std::time::Duration::from_secs(30),
            ..Default::default()
        };

        let (query, from, to) = cmd.parse_args_and_prepare_client().unwrap();
        assert_eq!(aligned, from, "{name}");
        assert_eq!(aligned + chrono::Duration::hours(1), to, "{name}");
        let mut series_set = query(aligned, aligned + chrono::Duration::hours(1)).unwrap();
        let mut actual = Vec::new();
        while series_set.next() {
            let series = series_set.at().unwrap();
            actual.push(TimeSeries {
                labels: series
                    .labels
                    .iter()
                    .map(|(name, value)| Label::new(name, value))
                    .collect(),
                samples: series
                    .iter_samples()
                    .unwrap()
                    .into_iter()
                    .map(|(timestamp, value)| Sample { value, timestamp })
                    .collect(),
                histograms: Vec::new(),
            });
        }
        assert!(series_set.err().is_none(), "{name}");
        let mut expected = expected_series;
        sort_series(&mut actual);
        sort_series(&mut expected);
        assert_eq!(expected, actual, "{name}");

        let requests = server.requests();
        assert_eq!(1, requests.len(), "{name}");
        assert_eq!("/api/v1/read", requests[0].path, "{name}");
        assert!(requests[0].headers.iter().any(|(name, value)| name
            .eq_ignore_ascii_case("content-encoding")
            && value == "snappy"));
    }
}

#[test]
fn test_native_histograms_samples_mode() {
    let series = histogram_test_series();
    let server_series = series.clone();
    let server = TestServer::start(move |request| {
        let request = decode_request(request);
        let query = &request.queries[0];
        let mut filtered = server_series.clone();
        filtered.samples.retain(|s| {
            s.timestamp >= query.start_timestamp_ms && s.timestamp <= query.end_timestamp_ms
        });
        filtered.histograms.retain(|h| {
            h.timestamp >= query.start_timestamp_ms && h.timestamp <= query.end_timestamp_ms
        });
        Response {
            status: 200,
            content_type: "application/x-protobuf".to_string(),
            body: sample_response(vec![filtered]),
        }
    });

    let cmd = RemoteReadCommand {
        address: server.url.clone(),
        selectors: parse_selectors(&["native_histogram"]).unwrap(),
        from: "2023-11-14T22:13:20Z".to_string(),
        to: "2023-11-14T22:14:30Z".to_string(),
        use_chunks: false,
        ..Default::default()
    };
    let (_, from, to) = cmd.parse_args_and_prepare_client().unwrap();
    let (query, _, _) = cmd.prepare().unwrap();
    let mut series_set = query().unwrap();
    assert!(series_set.next());
    let actual = series_set.at().unwrap();
    let values = actual.iter_values().unwrap();
    assert_eq!(values.len(), 3);
    assert!(matches!(values[0].value, RemoteReadValue::Float(_)));
    let RemoteReadValue::Histogram(integer) = &values[1].value else {
        panic!("expected integer histogram");
    };
    assert_eq!(integer.count, 9);
    assert_eq!(integer.positive_buckets, vec![2, 3]);
    let RemoteReadValue::FloatHistogram(float) = &values[2].value else {
        panic!("expected float histogram");
    };
    assert_eq!(float.count, 7.5);
    assert_eq!(float.positive_buckets, vec![1.5, 4.5]);
    let _ = (from, to);
}

#[test]
fn test_native_histograms_chunked_mode() {
    let series = histogram_test_series();
    let server_series = series.clone();
    let server = TestServer::start(move |request| {
        let request = decode_request(request);
        assert_eq!(request.accepted_response_types, vec![1, 0]);
        Response {
            status: 200,
            content_type: "application/x-streamed-protobuf; proto=prometheus.ChunkedReadResponse"
                .to_string(),
            body: {
                let mut series = server_series.clone();
                let mut chunks = Vec::new();
                for histogram in series.histograms.drain(..) {
                    if histogram.count_int.is_some() {
                        let mut chunk = mimir_tsdb::chunkenc::HistogramChunk::new();
                        chunk
                            .appender()
                            .unwrap()
                            .append_histogram(
                                None,
                                0,
                                histogram.timestamp,
                                &chunk_value(&histogram),
                                false,
                            )
                            .unwrap();
                        chunks.push(Chunk {
                            min_time_ms: histogram.timestamp,
                            max_time_ms: histogram.timestamp,
                            r#type: 2,
                            data: chunk.into_bytes(),
                        });
                    } else {
                        let mut chunk = mimir_tsdb::chunkenc::FloatHistogramChunk::new();
                        chunk
                            .appender()
                            .unwrap()
                            .append_float_histogram(
                                None,
                                0,
                                histogram.timestamp,
                                &float_histogram_value(&histogram),
                                false,
                            )
                            .unwrap();
                        chunks.push(Chunk {
                            min_time_ms: histogram.timestamp,
                            max_time_ms: histogram.timestamp,
                            r#type: 3,
                            data: chunk.into_bytes(),
                        });
                    }
                }
                let mut float_chunk = mimir_tsdb::chunkenc::XorChunk::new();
                {
                    let mut appender = float_chunk.appender().unwrap();
                    appender
                        .append(0, series.samples[0].timestamp, series.samples[0].value)
                        .unwrap();
                }
                chunks.insert(
                    0,
                    Chunk {
                        min_time_ms: series.samples[0].timestamp,
                        max_time_ms: series.samples[0].timestamp,
                        r#type: 1,
                        data: float_chunk.into_bytes(),
                    },
                );
                chunked_response(vec![ChunkedSeries {
                    labels: series.labels,
                    chunks,
                }])
            },
        }
    });
    let cmd = RemoteReadCommand {
        address: server.url.clone(),
        selectors: parse_selectors(&["native_histogram"]).unwrap(),
        from: "2023-11-14T22:13:20Z".to_string(),
        to: "2023-11-14T22:14:30Z".to_string(),
        use_chunks: true,
        ..Default::default()
    };
    let (query, _, _) = cmd.prepare().unwrap();
    let mut series_set = query().unwrap();
    assert!(series_set.next());
    let values = series_set.at().unwrap().iter_values().unwrap();
    assert_eq!(values.len(), 3);
    assert!(matches!(values[0].value, RemoteReadValue::Float(_)));
    assert!(matches!(values[1].value, RemoteReadValue::Histogram(_)));
    assert!(matches!(
        values[2].value,
        RemoteReadValue::FloatHistogram(_)
    ));
}

#[test]
fn test_native_histogram_export_to_tsdb() {
    for use_chunks in [false, true] {
        let series = histogram_test_series();
        let server_series = series.clone();
        let server = TestServer::start(move |request| {
            let request = decode_request(request);
            let query = &request.queries[0];
            let mut filtered = server_series.clone();
            filtered.samples.retain(|s| {
                s.timestamp >= query.start_timestamp_ms && s.timestamp <= query.end_timestamp_ms
            });
            filtered.histograms.retain(|h| {
                h.timestamp >= query.start_timestamp_ms && h.timestamp <= query.end_timestamp_ms
            });
            let body = if use_chunks {
                histogram_chunked_response(&filtered, false)
            } else {
                sample_response(vec![filtered])
            };
            Response {
                status: 200,
                content_type: if use_chunks {
                    "application/x-streamed-protobuf; proto=prometheus.ChunkedReadResponse"
                        .to_string()
                } else {
                    "application/x-protobuf".to_string()
                },
                body,
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let mut cmd = RemoteReadCommand {
            address: server.url.clone(),
            tsdb_path: dir.path().to_string_lossy().into_owned(),
            selectors: parse_selectors(&["native_histogram"]).unwrap(),
            from: "2023-11-14T22:13:20Z".to_string(),
            to: "2023-11-14T22:14:30Z".to_string(),
            read_timeout: Duration::from_secs(30),
            block_duration: DEFAULT_BLOCK_DURATION,
            use_chunks,
            ..Default::default()
        };
        assert_eq!(cmd.export().unwrap().len(), 1);
        let (written, total) = query_all_samples(&cmd.tsdb_path, "native_histogram").unwrap();
        assert_eq!(total, 3);
        assert_eq!(written.len(), 1);
        assert_eq!(written[0].samples.len(), 1);
        assert_eq!(written[0].histograms.len(), 2);
        let integer = &written[0].histograms[0];
        assert_eq!(integer.count_int, Some(9));
        assert_eq!(integer.positive_deltas, vec![2, 3]);
        let float = &written[0].histograms[1];
        assert_eq!(float.count_float, Some(7.5));
        assert_eq!(float.positive_counts, vec![1.5, 4.5]);
        assert_eq!(sample_count_in_all_blocks(&cmd.tsdb_path).unwrap(), 3);
    }
}
fn xor_chunk(samples: &[(i64, f64)]) -> Chunk {
    let mut chunk = XorChunk::new();
    {
        let mut appender = chunk.appender().unwrap();
        for (timestamp, value) in samples {
            appender.append(0, *timestamp, *value).unwrap();
        }
    }
    Chunk {
        min_time_ms: samples.first().unwrap().0,
        max_time_ms: samples.last().unwrap().0,
        r#type: 1,
        data: chunk.into_bytes(),
    }
}

const CHUNKED_CT: &str = "application/x-streamed-protobuf; proto=prometheus.ChunkedReadResponse";

fn chunked_server(chunk_samples: Vec<(i64, f64)>) -> TestServer {
    TestServer::start(move |_| Response {
        status: 200,
        content_type: CHUNKED_CT.to_string(),
        body: chunked_response(vec![ChunkedSeries {
            labels: metric_labels("some_metric", &[]),
            chunks: vec![xor_chunk(&chunk_samples)],
        }]),
    })
}

// A server may return a whole chunk that merely overlaps the request; the inclusive query window
// must trim it (Prometheus' chunkedSeriesIterator), so adjacent export blocks never share samples.
#[test]
fn test_export_trims_boundary_crossing_chunk_to_each_query_window() {
    let from = Utc.with_ymd_and_hms(2025, 5, 1, 0, 0, 0).unwrap();
    let boundary = ts(from) + 2 * 3600 * 1000;
    let server = chunked_server(vec![
        (boundary - 1000, 1.0),
        (boundary, 2.0),
        (boundary + 1000, 3.0),
    ]);
    let temp = tempfile::tempdir().unwrap();
    let mut cmd = RemoteReadCommand {
        address: server.url.clone(),
        tsdb_path: temp.path().to_string_lossy().into_owned(),
        selectors: parse_selectors(&["some_metric"]).unwrap(),
        from: from.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        to: (from + chrono::Duration::seconds(4 * 3600 - 1))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        block_duration: DEFAULT_BLOCK_DURATION,
        ..Default::default()
    };
    cmd.export().unwrap();
    assert_eq!(2, open_block_count(&cmd.tsdb_path).unwrap());
    assert_eq!(3, sample_count_in_all_blocks(&cmd.tsdb_path).unwrap());
    let (series, total) = query_all_samples(&cmd.tsdb_path, "some_metric").unwrap();
    assert_eq!(3, total);
    let mut timestamps = series
        .iter()
        .flat_map(|series| series.samples.iter().map(|sample| sample.timestamp))
        .collect::<Vec<_>>();
    timestamps.sort();
    assert_eq!(vec![boundary - 1000, boundary, boundary + 1000], timestamps);
}

#[test]
fn test_dump_and_stats_exclude_out_of_window_chunk_samples() {
    let at = Utc.with_ymd_and_hms(2025, 5, 1, 1, 0, 0).unwrap();
    let t = ts(at);
    let server = chunked_server(vec![(t - 1000, 1.0), (t, 2.0), (t + 1000, 3.0)]);
    let cmd = RemoteReadCommand {
        address: server.url.clone(),
        selectors: parse_selectors(&["some_metric"]).unwrap(),
        from: at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        to: at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        ..Default::default()
    };
    let dumped = cmd.dump().unwrap();
    assert_eq!(1, dumped.len());
    assert_eq!(t, dumped[0].1);
    let stats = cmd.stats().unwrap();
    let row = stats.lines().nth(1).unwrap();
    let columns = row
        .split("  ")
        .filter(|c| !c.trim().is_empty())
        .map(str::trim)
        .collect::<Vec<_>>();
    assert_eq!("1", columns[columns.len() - 4], "{stats}");
    assert_eq!("1", columns[columns.len() - 3], "{stats}");
}

fn varint(mut value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
    out
}

// Frames are validated while reading: the first series is delivered before an oversized frame
// header is looked at, and the size limit is enforced before the payload would be buffered.
#[test]
fn test_chunked_response_is_consumed_frame_by_frame_with_size_limit() {
    let first = chunked_response(vec![ChunkedSeries {
        labels: metric_labels("series_a", &[]),
        chunks: vec![xor_chunk(&[(1000, 1.0)])],
    }]);
    let mut body = first;
    body.extend_from_slice(&varint(10_000_000));
    let server = TestServer::start(move |_| Response {
        status: 200,
        content_type: CHUNKED_CT.to_string(),
        body: body.clone(),
    });
    let cmd = RemoteReadCommand {
        address: server.url.clone(),
        selectors: parse_selectors(&["series_a"]).unwrap(),
        from: "2025-05-01T00:00:00Z".to_string(),
        to: "2025-05-01T01:00:00Z".to_string(),
        read_size_limit: 1_000_000,
        ..Default::default()
    };
    let (query, _, _) = cmd.prepare().unwrap();
    let mut set = query().unwrap();
    assert!(set.next());
    assert!(!set.next());
    assert_eq!(
        Some("chunkedReader: message size exceeded the limit 1000000 bytes; got: 10000000 bytes"),
        set.err()
    );
    let err = cmd.dump().unwrap_err().to_string();
    assert!(
        err.contains("message size exceeded the limit 1000000 bytes"),
        "{err}"
    );
}

#[test]
fn test_overlapping_sampled_selectors_are_merged_by_labels_and_timestamp() {
    let a = TimeSeries {
        labels: metric_labels("up", &[("job", "a")]),
        samples: vec![sample(1000, 1.0), sample(2000, 2.0)],
        histograms: Vec::new(),
    };
    let b = TimeSeries {
        labels: metric_labels("up", &[("job", "a")]),
        samples: vec![sample(2000, 2.0), sample(3000, 3.0)],
        histograms: Vec::new(),
    };
    let other = TimeSeries {
        labels: metric_labels("up", &[("job", "0")]),
        samples: vec![sample(1000, 9.0)],
        histograms: Vec::new(),
    };
    let (first, second) = (vec![a, other.clone()], vec![b]);
    let server = TestServer::start(move |_| Response {
        status: 200,
        content_type: "application/x-protobuf".to_string(),
        body: multi_sample_response(vec![first.clone(), second.clone()]),
    });
    let cmd = RemoteReadCommand {
        address: server.url.clone(),
        selectors: parse_selectors(&["up", "up{job=\"a\"}"]).unwrap(),
        from: "2025-05-01T00:00:00Z".to_string(),
        to: "2025-05-01T01:00:00Z".to_string(),
        use_chunks: false,
        ..Default::default()
    };
    let dumped = cmd.dump().unwrap();
    let lines = dumped
        .iter()
        .map(|(labels, timestamp, value)| RemoteReadCommand::dump_line(labels, *timestamp, value))
        .collect::<Vec<_>>();
    assert_eq!(
        vec![
            "{__name__=\"up\", job=\"0\"} 9 1000",
            "{__name__=\"up\", job=\"a\"} 1 1000",
            "{__name__=\"up\", job=\"a\"} 2 2000",
            "{__name__=\"up\", job=\"a\"} 3 3000",
        ],
        lines
    );
}

fn tls_read_server() -> tls_support::TlsServer {
    tls_support::TlsServer::start(Arc::new(|seen| {
        let request = RecordedRequest {
            path: seen.path.clone(),
            headers: seen.headers.clone(),
            body: seen.body.clone(),
        };
        let _ = decode_request(&request);
        (
            200,
            "application/x-protobuf".to_string(),
            sample_response(vec![TimeSeries {
                labels: metric_labels("up", &[]),
                samples: vec![sample(1000, 1.0)],
                histograms: Vec::new(),
            }]),
        )
    }))
}

fn tls_command(server: &tls_support::TlsServer) -> RemoteReadCommand {
    RemoteReadCommand {
        address: server.url.clone(),
        selectors: parse_selectors(&["up"]).unwrap(),
        from: "2025-05-01T00:00:00Z".to_string(),
        to: "2025-05-01T01:00:00Z".to_string(),
        use_chunks: false,
        ..Default::default()
    }
}

#[test]
fn test_remote_read_uses_private_ca_and_client_certificate() {
    let server = tls_read_server();
    let mut cmd = tls_command(&server);
    cmd.tls_ca_path = tls_support::testdata("ca.crt")
        .to_string_lossy()
        .into_owned();
    cmd.tls_cert_path = tls_support::testdata("client.crt")
        .to_string_lossy()
        .into_owned();
    cmd.tls_key_path = tls_support::testdata("client.key")
        .to_string_lossy()
        .into_owned();
    assert_eq!(1, cmd.dump().unwrap().len());
    assert!(server.requests().iter().all(|request| request.client_cert));

    let mut without_identity = tls_command(&server);
    without_identity.tls_ca_path = cmd.tls_ca_path.clone();
    assert!(without_identity.dump().is_err());
    assert!(tls_command(&server).dump().is_err());

    let mut half = tls_command(&server);
    half.tls_cert_path = cmd.tls_cert_path.clone();
    let err = half.dump().unwrap_err().to_string();
    assert!(err.contains("exactly one of key or key_file"), "{err}");
}

#[test]
fn test_remote_read_insecure_skip_verify_accepts_unknown_ca() {
    let server = tls_read_server();
    let mut cmd = tls_command(&server);
    cmd.tls_insecure_skip_verify = true;
    cmd.tls_cert_path = tls_support::testdata("client.crt")
        .to_string_lossy()
        .into_owned();
    cmd.tls_key_path = tls_support::testdata("client.key")
        .to_string_lossy()
        .into_owned();
    assert_eq!(1, cmd.dump().unwrap().len());
}
