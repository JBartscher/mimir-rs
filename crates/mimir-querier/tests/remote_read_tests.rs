#![allow(warnings)]

//! Ported tests for pkg/querier/remote_read.go.

#![allow(dead_code, unused_imports)]

include!("remote_read_support/mod.rs");

// Upstream: pkg/querier/remote_read_test.go::TestRemoteReadHandler_Samples
#[test]
fn test_remote_read_handler_samples() {
    struct Case {
        name: &'static str,
        queries: Vec<Query>,
        expected: Vec<Vec<TimeSeries>>,
        series: Vec<Vec<Arc<dyn Series>>>,
        expected_ranges: Vec<(i64, i64)>,
    }
    let default_series = || {
        vec![concrete_series(
            &["foo", "bar"],
            &[(1, 1.0), (2, 2.0), (3, 3.0)],
            vec![from_histogram_to_histogram_proto(
                4,
                &prom_test_histogram(4),
            )],
        )]
    };
    let cases = vec![
        Case {
            name: "query without hints",
            queries: vec![Query {
                start_timestamp_ms: 1,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            expected: vec![vec![TimeSeries {
                labels: labels_to_prompb(&Labels::from_strings(&["foo", "bar"])),
                samples: vec![
                    Sample {
                        value: 1.0,
                        timestamp_ms: 1,
                    },
                    Sample {
                        value: 2.0,
                        timestamp_ms: 2,
                    },
                    Sample {
                        value: 3.0,
                        timestamp_ms: 3,
                    },
                ],
                histograms: vec![from_histogram_to_histogram_proto(
                    4,
                    &prom_test_histogram(4),
                )],
                ..Default::default()
            }]],
            series: vec![default_series()],
            expected_ranges: vec![(1, 10)],
        },
        Case {
            name: "query with hints",
            queries: vec![Query {
                start_timestamp_ms: 1,
                end_timestamp_ms: 10,
                hints: Some(ReadHints {
                    start_ms: 2,
                    end_ms: 3,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            expected: vec![vec![TimeSeries {
                labels: labels_to_prompb(&Labels::from_strings(&["foo", "bar"])),
                samples: vec![
                    Sample {
                        value: 2.0,
                        timestamp_ms: 2,
                    },
                    Sample {
                        value: 3.0,
                        timestamp_ms: 3,
                    },
                ],
                histograms: vec![],
                ..Default::default()
            }]],
            series: vec![default_series()],
            expected_ranges: vec![(2, 3)],
        },
        Case {
            name: "multiple queries",
            queries: vec![
                Query {
                    start_timestamp_ms: 1,
                    end_timestamp_ms: 5,
                    matchers: vec![RemoteLabelMatcher {
                        r#type: 0,
                        name: "__name__".into(),
                        value: "metric1".into(),
                    }],
                    hints: None,
                },
                Query {
                    start_timestamp_ms: 6,
                    end_timestamp_ms: 10,
                    matchers: vec![RemoteLabelMatcher {
                        r#type: 0,
                        name: "__name__".into(),
                        value: "metric2".into(),
                    }],
                    hints: None,
                },
            ],
            expected: vec![
                vec![TimeSeries {
                    labels: labels_to_prompb(&Labels::from_strings(&[
                        "__name__", "metric1", "foo", "bar",
                    ])),
                    samples: vec![
                        Sample {
                            value: 1.0,
                            timestamp_ms: 1,
                        },
                        Sample {
                            value: 2.0,
                            timestamp_ms: 2,
                        },
                    ],
                    histograms: vec![],
                    ..Default::default()
                }],
                vec![TimeSeries {
                    labels: labels_to_prompb(&Labels::from_strings(&[
                        "__name__", "metric2", "foo", "bar",
                    ])),
                    samples: vec![
                        Sample {
                            value: 6.0,
                            timestamp_ms: 6,
                        },
                        Sample {
                            value: 7.0,
                            timestamp_ms: 7,
                        },
                    ],
                    histograms: vec![],
                    ..Default::default()
                }],
            ],
            series: vec![
                vec![concrete_series(
                    &["__name__", "metric1", "foo", "bar"],
                    &[(1, 1.0), (2, 2.0)],
                    vec![],
                )],
                vec![concrete_series(
                    &["__name__", "metric2", "foo", "bar"],
                    &[(6, 6.0), (7, 7.0)],
                    vec![],
                )],
            ],
            expected_ranges: vec![(1, 5), (6, 10)],
        },
    ];

    for case in cases {
        let calls = Arc::new(AtomicUsize::new(0));
        let series = Arc::new(case.series.clone());
        let expected_ranges = Arc::new(case.expected_ranges.clone());
        let select_calls = Arc::clone(&calls);
        let queryable = boxed_queryable(
            Arc::new(move || {
                select_calls.fetch_add(1, Ordering::SeqCst);
                let series = Arc::clone(&series);
                let expected_ranges = Arc::clone(&expected_ranges);
                Ok(Box::new(MockQuerier {
                    select_fn: Arc::new(move |_, hints, _| {
                        let pos = expected_ranges
                            .iter()
                            .position(|&(s, e)| s == hints.start && e == hints.end)
                            .unwrap_or_else(|| {
                                panic!(
                                    "unexpected query range ({}, {}), expected one of {:?}",
                                    hints.start, hints.end, expected_ranges
                                )
                            });
                        let selected = if series.len() > 1 {
                            series[pos].clone()
                        } else {
                            series[0].clone()
                        };
                        new_concrete_series_set_from_unsorted_series(selected)
                    }),
                    closed: Arc::new(AtomicUsize::new(0)),
                }))
            }),
            Arc::new(|| Err("not used".into())),
        );
        let response = handle_remote_read(
            &request_body(case.queries, vec![ReadResponseType::Samples]),
            &queryable,
            MAX_REMOTE_READ_FRAME_BYTES,
            0,
            None,
        );
        assert_eq!(response.status, 200, "{}", case.name);
        assert_eq!(
            response.header("Content-Type"),
            Some("application/x-protobuf")
        );
        assert_eq!(response.header("Content-Encoding"), Some("snappy"));
        let decoded = decode_samples(&response.body);
        let actual = decoded
            .results
            .into_iter()
            .map(|result| result.timeseries)
            .collect::<Vec<_>>();
        assert_eq!(actual, case.expected, "{}", case.name);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            case.expected_ranges.len(),
            "{}",
            case.name
        );
    }
}

// Upstream: pkg/querier/remote_read_test.go::TestRemoteReadSamples_SampleCountStats
#[test]
fn test_remote_read_samples_sample_count_stats() {
    struct Case {
        name: &'static str,
        queries: Vec<Query>,
        series: Vec<Vec<Arc<dyn Series>>>,
        expected_status: u16,
        expected_physical: u64,
        expected_equivalent: u64,
    }
    let histogram_at = |t| from_histogram_to_histogram_proto(t, &prom_test_histogram(t));
    let mut cases = vec![
        Case {
            name: "single query with float samples only",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![vec![concrete_series(
                &["foo", "bar"],
                &[(1, 1.0), (2, 2.0), (3, 3.0)],
                vec![],
            )]],
            expected_status: 200,
            expected_physical: 3,
            expected_equivalent: 3,
        },
        Case {
            name: "single query with histograms",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![vec![concrete_series(
                &["foo", "bar"],
                &[],
                vec![histogram_at(1), histogram_at(2)],
            )]],
            expected_status: 200,
            expected_physical: 0,
            expected_equivalent: 0,
        },
        Case {
            name: "single query with mixed float and histogram samples",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![vec![concrete_series(
                &["foo", "bar"],
                &[(1, 1.0), (2, 2.0)],
                vec![histogram_at(3)],
            )]],
            expected_status: 200,
            expected_physical: 0,
            expected_equivalent: 0,
        },
        Case {
            name: "multiple queries",
            queries: vec![
                Query {
                    start_timestamp_ms: 0,
                    end_timestamp_ms: 10,
                    ..Default::default()
                },
                Query {
                    start_timestamp_ms: 0,
                    end_timestamp_ms: 10,
                    ..Default::default()
                },
            ],
            series: vec![
                vec![concrete_series(
                    &["foo", "bar"],
                    &[(1, 1.0), (2, 2.0)],
                    vec![],
                )],
                vec![concrete_series(&["foo", "baz"], &[(3, 3.0)], vec![])],
            ],
            expected_status: 200,
            expected_physical: 3,
            expected_equivalent: 3,
        },
        Case {
            name: "empty series set",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![vec![]],
            expected_status: 200,
            expected_physical: 0,
            expected_equivalent: 0,
        },
        Case {
            name: "stale samples not counted",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![vec![concrete_series(
                &["foo", "bar"],
                &[
                    (1, 1.0),
                    (2, f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS)),
                    (3, 3.0),
                    (4, f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS)),
                    (5, 5.0),
                ],
                vec![],
            )]],
            expected_status: 200,
            expected_physical: 3,
            expected_equivalent: 3,
        },
        Case {
            name: "stale histogram samples not counted",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![vec![concrete_series(
                &["foo", "bar"],
                &[],
                vec![
                    histogram_at(1),
                    {
                        let mut h = histogram_at(2);
                        h.sum = f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS);
                        h
                    },
                    histogram_at(3),
                ],
            )]],
            expected_status: 200,
            expected_physical: 0,
            expected_equivalent: 0,
        },
        Case {
            name: "stats reported after partial read error",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![vec![
                concrete_series(&["foo", "bar"], &[(1, 1.0), (2, 2.0)], vec![]),
                concrete_series(&["foo", "baz"], &[(3, 3.0)], vec![]),
            ]],
            expected_status: 500,
            expected_physical: 2,
            expected_equivalent: 2,
        },
    ];

    for case in &mut cases {
        if case.name == "single query with histograms" {
            let weight = test_histogram_weight(1);
            case.expected_physical = weight * 2;
            case.expected_equivalent = weight * 2;
        }
        if case.name == "single query with mixed float and histogram samples" {
            let weight = test_histogram_weight(3);
            case.expected_physical = 2 + weight;
            case.expected_equivalent = 2 + weight;
        }
        if case.name == "stale histogram samples not counted" {
            let weight = test_histogram_weight(1) + test_histogram_weight(3);
            case.expected_physical = weight;
            case.expected_equivalent = weight;
        }
    }

    for case in cases {
        let stats = Arc::new(SafeStats::default());
        let series = Arc::new(case.series);
        let calls = Arc::new(AtomicUsize::new(0));
        let queryable = {
            let series = Arc::clone(&series);
            let calls = Arc::clone(&calls);
            boxed_queryable(
                Arc::new(move || {
                    let index = calls.fetch_add(1, Ordering::SeqCst);
                    let series = series[index].clone();
                    let fail = index == 0 && series.len() == 2;
                    Ok(Box::new(MockQuerier {
                        select_fn: Arc::new(move |_, _, _| {
                            if fail {
                                Box::new(FailingSeriesSet {
                                    series: vec![concrete_series(
                                        &["foo", "bar"],
                                        &[(1, 1.0), (2, 2.0)],
                                        vec![],
                                    )],
                                    index: -1,
                                    fail_after: 1,
                                    err: "partial series set failure".into(),
                                })
                            } else {
                                new_concrete_series_set_from_unsorted_series(series.clone())
                            }
                        }),
                        closed: Arc::new(AtomicUsize::new(0)),
                    }))
                }),
                Arc::new(|| Err("not used".into())),
            )
        };
        let response = handle_remote_read(
            &request_body(case.queries, vec![ReadResponseType::Samples]),
            &queryable,
            MAX_REMOTE_READ_FRAME_BYTES,
            0,
            Some(Arc::clone(&stats)),
        );
        assert_eq!(response.status, case.expected_status, "{}", case.name);
        assert_eq!(
            stats.load_physical_samples_read(),
            case.expected_physical,
            "{}",
            case.name
        );
        assert_eq!(
            stats.load_equivalent_samples_read(),
            case.expected_equivalent,
            "{}",
            case.name
        );
    }
}

// Upstream: pkg/querier/remote_read_test.go::TestRemoteReadStreamedXORChunks_SampleCountStats
#[test]
fn test_remote_read_streamed_xor_chunks_sample_count_stats() {
    struct Case {
        name: &'static str,
        queries: Vec<Query>,
        series: Vec<Arc<dyn RemoteChunkSeries>>,
        expected_physical: u64,
        expected_equivalent: u64,
    }
    let hist = |t| from_histogram_to_histogram_proto(t, &prom_test_histogram(t));
    let mut cases = vec![
        Case {
            name: "single query with float samples",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![make_chunk_series(
                &["foo", "bar"],
                &n_float_samples(3),
                vec![],
                false,
                120,
            )],
            expected_physical: 3,
            expected_equivalent: 3,
        },
        Case {
            name: "single query with histogram samples",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![make_chunk_series(
                &["foo", "bar"],
                &[],
                vec![hist(1), hist(2)],
                false,
                120,
            )],
            expected_physical: 0,
            expected_equivalent: 0,
        },
        Case {
            name: "single query with many samples across multiple chunks",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 1000,
                ..Default::default()
            }],
            series: vec![make_chunk_series(
                &["foo", "bar"],
                &n_float_samples(250),
                vec![],
                false,
                120,
            )],
            expected_physical: 250,
            expected_equivalent: 250,
        },
        Case {
            name: "multiple queries",
            queries: vec![
                Query {
                    start_timestamp_ms: 0,
                    end_timestamp_ms: 10,
                    ..Default::default()
                },
                Query {
                    start_timestamp_ms: 0,
                    end_timestamp_ms: 10,
                    ..Default::default()
                },
            ],
            series: vec![
                make_chunk_series(&["foo", "bar"], &[(1, 1.0), (2, 2.0)], vec![], false, 120),
                make_chunk_series(&["foo", "baz"], &[(3, 3.0)], vec![], false, 120),
            ],
            expected_physical: 3,
            expected_equivalent: 3,
        },
        Case {
            name: "stale samples are not counted",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![make_chunk_series(
                &["foo", "bar"],
                &[
                    (1, 1.0),
                    (2, f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS)),
                    (3, 3.0),
                    (4, f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS)),
                    (5, 5.0),
                ],
                vec![],
                false,
                120,
            )],
            expected_physical: 3,
            expected_equivalent: 3,
        },
        Case {
            name: "over-read samples outside the query range are not counted",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![make_chunk_series(
                &["foo", "bar"],
                &(1..=20).map(|i| (i, i as f64)).collect::<Vec<_>>(),
                vec![],
                false,
                120,
            )],
            expected_physical: 10,
            expected_equivalent: 10,
        },
        Case {
            name: "empty series set",
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![make_chunk_series(&["foo", "bar"], &[], vec![], false, 120)],
            expected_physical: 0,
            expected_equivalent: 0,
        },
    ];
    let hist_weight = test_histogram_weight(1);
    cases[1].expected_physical = hist_weight * 2;
    cases[1].expected_equivalent = hist_weight * 2;

    for case in cases {
        let stats = Arc::new(SafeStats::default());
        let series = Arc::new(case.series);
        let calls = Arc::new(AtomicUsize::new(0));
        let queryable = {
            let series = Arc::clone(&series);
            let calls = Arc::clone(&calls);
            boxed_queryable(
                Arc::new(|| Err("not used".into())),
                Arc::new(move || {
                    let index = calls.fetch_add(1, Ordering::SeqCst);
                    let selected = Arc::clone(&series[index]);
                    Ok(Box::new(MockChunkQuerier {
                        select_fn: Arc::new(move |_, _, _| {
                            Box::new(MockChunkSet {
                                series: vec![Arc::clone(&selected)],
                                index: -1,
                                err: None,
                            })
                        }),
                        closed: Arc::new(AtomicUsize::new(0)),
                    }))
                }),
            )
        };
        let response = handle_remote_read(
            &request_body(case.queries, vec![ReadResponseType::StreamedXorChunks]),
            &queryable,
            MAX_REMOTE_READ_FRAME_BYTES,
            0,
            Some(Arc::clone(&stats)),
        );
        assert_eq!(response.status, 200, "{}", case.name);
        assert_eq!(
            stats.load_physical_samples_read(),
            case.expected_physical,
            "{}",
            case.name
        );
        assert_eq!(
            stats.load_equivalent_samples_read(),
            case.expected_equivalent,
            "{}",
            case.name
        );
    }
}

// Upstream: pkg/querier/remote_read_test.go::TestRemoteReadHandler_StreamedXORChunks
#[test]
fn test_remote_read_handler_streamed_xor_chunks() {
    struct ExpectedChunk {
        min: i64,
        max: i64,
        encoding: i32,
        data: Vec<u8>,
    }
    struct Case {
        name: &'static str,
        queries: Vec<Query>,
        series: Vec<Arc<dyn RemoteChunkSeries>>,
        expected_frames: Vec<Vec<ExpectedChunk>>,
        expected_query_index: i64,
    }
    let hist = |t| from_histogram_to_histogram_proto(t, &prom_test_histogram(t));
    let float_hist = |t| from_float_histogram_to_histogram_proto(t, &prom_test_float_histogram(t));
    let expected_xor = |count: usize, base: i64| {
        let mut chunk = XorChunk::new();
        let mut app = chunk.appender().unwrap();
        for i in base..base + count as i64 {
            app.append(0, i, i as f64).unwrap();
        }
        chunk.as_bytes().to_vec()
    };
    let expected_hist = |count: usize, base: i64| {
        let mut chunk = HistogramChunk::new();
        let mut app = chunk.appender().unwrap();
        for i in base..base + count as i64 {
            let _ = app
                .append_histogram(None, 0, i, &test_histogram(i), false)
                .unwrap();
        }
        chunk.as_bytes().to_vec()
    };
    let expected_float_hist = |count: usize, base: i64| {
        let mut chunk = FloatHistogramChunk::new();
        let mut app = chunk.appender().unwrap();
        for i in base..base + count as i64 {
            let _ = app
                .append_float_histogram(None, 0, i, &test_float_histogram(i), false)
                .unwrap();
        }
        chunk.as_bytes().to_vec()
    };
    let cases = vec![
        Case {
            name: "single query without hints - 120 samples, we expect 1 frame with 1 chunk",
            queries: vec![Query {
                start_timestamp_ms: 1,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![make_chunk_series(
                &["foo", "bar"],
                &n_float_samples(120),
                vec![],
                false,
                120,
            )],
            expected_frames: vec![vec![ExpectedChunk {
                min: 0,
                max: 119,
                encoding: 1,
                data: expected_xor(120, 0),
            }]],
            expected_query_index: 0,
        },
        Case {
            name: "single query with hints - 120 samples, we expect 1 frame with 1 chunk",
            queries: vec![Query {
                start_timestamp_ms: 1,
                end_timestamp_ms: 10,
                hints: Some(ReadHints {
                    start_ms: 2,
                    end_ms: 9,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            series: vec![make_chunk_series(
                &["foo", "bar"],
                &n_float_samples(120),
                vec![],
                false,
                120,
            )],
            expected_frames: vec![vec![ExpectedChunk {
                min: 0,
                max: 119,
                encoding: 1,
                data: expected_xor(120, 0),
            }]],
            expected_query_index: 0,
        },
        Case {
            name: "single query - 121 samples, we expect 1 frame with 2 chunks",
            queries: vec![Query {
                start_timestamp_ms: 1,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![make_chunk_series(
                &["foo", "bar"],
                &n_float_samples(121),
                vec![],
                false,
                120,
            )],
            expected_frames: vec![vec![
                ExpectedChunk {
                    min: 0,
                    max: 119,
                    encoding: 1,
                    data: expected_xor(120, 0),
                },
                ExpectedChunk {
                    min: 120,
                    max: 120,
                    encoding: 1,
                    data: expected_xor(1, 120),
                },
            ]],
            expected_query_index: 0,
        },
        Case {
            name: "single query - 481 samples, we expect 3 frames",
            queries: vec![Query {
                start_timestamp_ms: 1,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![make_chunk_series(
                &["foo", "bar"],
                &n_float_samples(481),
                vec![],
                false,
                120,
            )],
            expected_frames: vec![
                vec![
                    ExpectedChunk {
                        min: 0,
                        max: 119,
                        encoding: 1,
                        data: expected_xor(120, 0),
                    },
                    ExpectedChunk {
                        min: 120,
                        max: 239,
                        encoding: 1,
                        data: expected_xor(120, 120),
                    },
                ],
                vec![
                    ExpectedChunk {
                        min: 240,
                        max: 359,
                        encoding: 1,
                        data: expected_xor(120, 240),
                    },
                    ExpectedChunk {
                        min: 360,
                        max: 479,
                        encoding: 1,
                        data: expected_xor(120, 360),
                    },
                ],
                vec![ExpectedChunk {
                    min: 480,
                    max: 480,
                    encoding: 1,
                    data: expected_xor(1, 480),
                }],
            ],
            expected_query_index: 0,
        },
        Case {
            name: "single query - 120 native histograms",
            queries: vec![Query {
                start_timestamp_ms: 1,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![make_chunk_series(
                &["foo", "bar"],
                &[],
                (0..120).map(hist).collect(),
                false,
                120,
            )],
            expected_frames: vec![vec![ExpectedChunk {
                min: 0,
                max: 119,
                encoding: 2,
                data: expected_hist(120, 0),
            }]],
            expected_query_index: 0,
        },
        Case {
            name: "single query - 120 native float histograms",
            queries: vec![Query {
                start_timestamp_ms: 1,
                end_timestamp_ms: 10,
                ..Default::default()
            }],
            series: vec![make_chunk_series(
                &["foo", "bar"],
                &[],
                (0..120).map(float_hist).collect(),
                true,
                120,
            )],
            expected_frames: vec![vec![ExpectedChunk {
                min: 0,
                max: 119,
                encoding: 3,
                data: expected_float_hist(120, 0),
            }]],
            expected_query_index: 0,
        },
        Case {
            name: "multiple queries",
            queries: vec![
                Query {
                    start_timestamp_ms: 1,
                    end_timestamp_ms: 5,
                    matchers: vec![RemoteLabelMatcher {
                        r#type: 0,
                        name: "__name__".into(),
                        value: "metric1".into(),
                    }],
                    hints: None,
                },
                Query {
                    start_timestamp_ms: 6,
                    end_timestamp_ms: 10,
                    matchers: vec![RemoteLabelMatcher {
                        r#type: 0,
                        name: "__name__".into(),
                        value: "metric2".into(),
                    }],
                    hints: None,
                },
            ],
            series: vec![
                make_chunk_series(
                    &["__name__", "metric1", "foo", "bar"],
                    &n_float_samples(120),
                    vec![],
                    false,
                    120,
                ),
                make_chunk_series(
                    &["__name__", "metric2", "foo", "bar"],
                    &n_float_samples(120),
                    vec![],
                    false,
                    120,
                ),
            ],
            expected_frames: vec![vec![ExpectedChunk {
                min: 0,
                max: 119,
                encoding: 1,
                data: expected_xor(120, 0),
            }]],
            expected_query_index: 1,
        },
    ];

    for case in cases {
        let series = Arc::new(case.series);
        let series_for_select = Arc::clone(&series);
        let multiple_queries = case.queries.len() > 1;
        let queryable = MockQueryable {
            querier: Arc::new(|_, _| Err("not used".into())),
            chunk_querier: Arc::new(move |_, _| {
                let series = Arc::clone(&series_for_select);
                Ok(Box::new(MockChunkQuerier {
                    select_fn: Arc::new(move |_, hints, matchers| {
                        let name = matchers
                            .iter()
                            .find(|matcher| matcher.name == "__name__")
                            .map(|matcher| matcher.value.clone());
                        let idx = match name.as_deref() {
                            Some("metric2") => 1,
                            _ => 0,
                        };
                        let expected_start = if idx == 0 { 1 } else { 6 };
                        let expected_end = if idx == 0 { 5 } else { 10 };
                        if multiple_queries {
                            assert_eq!(hints.start, expected_start);
                            assert_eq!(hints.end, expected_end);
                        }
                        Box::new(MockChunkSet {
                            series: vec![Arc::clone(&series[idx])],
                            index: -1,
                            err: None,
                        })
                    }),
                    closed: Arc::new(AtomicUsize::new(0)),
                }))
            }),
        };
        let query_count = case.queries.len();
        let response = handle_remote_read(
            &request_body(case.queries, vec![ReadResponseType::StreamedXorChunks]),
            &queryable,
            10 + 165 * 2,
            0,
            None,
        );
        assert_eq!(response.status, 200, "{}", case.name);
        assert_eq!(
            response.header("Content-Type"),
            Some(mimir_querier::api::CONTENT_TYPE_REMOTE_READ_STREAMED_CHUNKS),
            "{}",
            case.name
        );
        let frames = decode_chunks(&response.body);
        let mut frames_by_query: std::collections::BTreeMap<i64, Vec<_>> =
            std::collections::BTreeMap::new();
        for frame in frames {
            frames_by_query
                .entry(frame.query_index)
                .or_default()
                .push(frame);
        }
        assert_eq!(frames_by_query.len(), query_count, "{}", case.name);
        for (query_index, query_frames) in &frames_by_query {
            assert!(*query_index <= case.expected_query_index, "{}", case.name);
            assert_eq!(
                query_frames.len(),
                case.expected_frames.len(),
                "{}",
                case.name
            );
            for (frame_index, frame) in query_frames.iter().enumerate() {
                let chunks = &frame.chunked_series[0].chunks;
                assert_eq!(
                    chunks.len(),
                    case.expected_frames[frame_index].len(),
                    "{}",
                    case.name
                );
                for (chunk_index, expected) in case.expected_frames[frame_index].iter().enumerate()
                {
                    assert_eq!(chunks[chunk_index].min_time_ms, expected.min);
                    assert_eq!(chunks[chunk_index].max_time_ms, expected.max);
                    assert_eq!(chunks[chunk_index].r#type, expected.encoding);
                    assert_eq!(
                        chunks[chunk_index].data, expected.data,
                        "{} frame {frame_index} chunk {chunk_index}",
                        case.name
                    );
                }
            }
        }
    }
}

// Upstream: pkg/querier/remote_read_test.go::TestSampleCountsForChunk
#[test]
fn test_sample_counts_for_chunk() {
    let stale = f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS);

    let chk = float_chunk_with(&[(0, 0.0), (1, 1.0), (2, 2.0), (3, 3.0), (4, 4.0)]);
    assert_eq!(
        sample_counts_for_chunk(&chk, ALL_TIMES, ALL_TIMES_END),
        (5, 5, None)
    );

    let chk = float_chunk_with(&(0..10).map(|i| (i, i as f64)).collect::<Vec<_>>());
    assert_eq!(sample_counts_for_chunk(&chk, 3, 6), (4, 4, None));

    let chk = float_chunk_with(&[(0, 1.0), (1, stale), (2, 3.0), (3, stale), (4, 5.0)]);
    assert_eq!(
        sample_counts_for_chunk(&chk, ALL_TIMES, ALL_TIMES_END),
        (3, 3, None)
    );

    let chk = histogram_chunk(3, true);
    let mut stale_chunk = FloatHistogramChunk::new();
    {
        let mut app = stale_chunk.appender().unwrap();
        for i in 0..3 {
            let _ = app
                .append_float_histogram(
                    None,
                    0,
                    i,
                    &FloatHistogram {
                        sum: stale,
                        ..Default::default()
                    },
                    false,
                )
                .unwrap();
        }
    }
    assert_eq!(stale_chunk.num_samples(), 3);
    let chk_stale = EncodedChunk::FloatHistogram(stale_chunk);
    assert_eq!(
        sample_counts_for_chunk(&chk_stale, ALL_TIMES, ALL_TIMES_END),
        (0, 0, None)
    );
    let _ = chk;

    let mut stale_int = HistogramChunk::new();
    {
        let mut app = stale_int.appender().unwrap();
        for i in 0..3 {
            let _ = app
                .append_histogram(
                    None,
                    0,
                    i,
                    &mimir_tsdb::chunkenc::Histogram {
                        sum: stale,
                        ..Default::default()
                    },
                    false,
                )
                .unwrap();
        }
    }
    assert_eq!(stale_int.num_samples(), 3);
    let chk_stale_int = EncodedChunk::Histogram(stale_int);
    assert_eq!(
        sample_counts_for_chunk(&chk_stale_int, ALL_TIMES, ALL_TIMES_END),
        (0, 0, None)
    );

    let chk = histogram_chunk(5, true);
    let per_sample = test_histogram_weight(0);
    assert!(per_sample > 0);
    assert_eq!(
        sample_counts_for_chunk(&chk, 2, 10),
        (per_sample * 3, per_sample * 3, None)
    );

    for float in [false, true] {
        for count in [120usize, 500] {
            let chk = histogram_chunk(count, float);
            let (_, equivalent, err) = sample_counts_for_chunk(&chk, ALL_TIMES, ALL_TIMES_END);
            assert!(err.is_none());
            let expected = match &chk {
                EncodedChunk::Histogram(c) => {
                    let mut iter = c.iter();
                    let mut total = 0u64;
                    while let Some((_, h)) = iter.next_histogram().unwrap() {
                        total += mimir_streamingpromql::types::ring::equivalent_float_sample_count(
                            Some(&h.to_float()),
                        ) as u64;
                    }
                    total
                }
                EncodedChunk::FloatHistogram(c) => {
                    let mut iter = c.iter();
                    let mut total = 0u64;
                    while let Some((_, h)) = iter.next_float_histogram().unwrap() {
                        total += mimir_streamingpromql::types::ring::equivalent_float_sample_count(
                            Some(&h),
                        ) as u64;
                    }
                    total
                }
                _ => unreachable!(),
            };
            assert_eq!(equivalent, expected);
        }
    }
}

#[test]
fn test_remote_read_streamed_skips_zero_chunk_series_without_premature_eof() {
    struct StaticChunkSeries {
        labels: Labels,
        chunks: Vec<RemoteChunkMeta>,
    }

    impl RemoteChunkSeries for StaticChunkSeries {
        fn labels(&self) -> Labels {
            self.labels.clone()
        }

        fn chunks(&self) -> Result<Vec<RemoteChunkMeta>, String> {
            Ok(self.chunks.clone())
        }
    }

    struct StaticChunkSet {
        series: Vec<Arc<dyn RemoteChunkSeries>>,
        index: isize,
    }

    impl RemoteChunkSeriesSet for StaticChunkSet {
        fn next(&mut self) -> bool {
            self.index += 1;
            (self.index as usize) < self.series.len()
        }

        fn at(&mut self) -> Option<Arc<dyn RemoteChunkSeries>> {
            self.series.get(self.index as usize).cloned()
        }

        fn err(&self) -> Option<String> {
            None
        }
    }

    struct StaticChunkQuerier {
        series: Vec<Arc<dyn RemoteChunkSeries>>,
    }

    impl RemoteReadChunkQuerier for StaticChunkQuerier {
        fn select(
            &self,
            _: bool,
            _: &mimir_storage::lazyquery::SelectHints,
            _: &[LabelMatcher],
        ) -> Box<dyn RemoteChunkSeriesSet> {
            Box::new(StaticChunkSet {
                series: self.series.clone(),
                index: -1,
            })
        }

        fn close(&self) -> Result<(), String> {
            Ok(())
        }
    }

    struct MultiQueryChunkQueryable {
        per_query: Mutex<std::collections::VecDeque<Vec<Arc<dyn RemoteChunkSeries>>>>,
    }

    impl RemoteReadQueryable for MultiQueryChunkQueryable {
        fn querier(&self, _: i64, _: i64) -> Result<Box<dyn RemoteReadQuerier>, String> {
            Err("unused".into())
        }

        fn chunk_querier(&self, _: i64, _: i64) -> Result<Box<dyn RemoteReadChunkQuerier>, String> {
            let series = self
                .per_query
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_default();
            Ok(Box::new(StaticChunkQuerier { series }))
        }
    }

    let c1 = RemoteChunkMeta {
        min_time: 1,
        max_time: 2,
        chunk: float_chunk(&[1, 2], &[10.0, 20.0]),
    };
    let c2 = RemoteChunkMeta {
        min_time: 3,
        max_time: 4,
        chunk: float_chunk(&[3, 4], &[30.0, 40.0]),
    };

    let q0_series: Vec<Arc<dyn RemoteChunkSeries>> = vec![
        Arc::new(StaticChunkSeries {
            labels: Labels::from_strings(&["__name__", "empty_first"]),
            chunks: Vec::new(),
        }),
        Arc::new(StaticChunkSeries {
            labels: Labels::from_strings(&["__name__", "populated_q0"]),
            chunks: vec![c1],
        }),
    ];
    let q1_series: Vec<Arc<dyn RemoteChunkSeries>> = vec![
        Arc::new(StaticChunkSeries {
            labels: Labels::from_strings(&["__name__", "empty_q1"]),
            chunks: Vec::new(),
        }),
        Arc::new(StaticChunkSeries {
            labels: Labels::from_strings(&["__name__", "populated_q1"]),
            chunks: vec![c2],
        }),
    ];

    let queryable = MultiQueryChunkQueryable {
        per_query: Mutex::new(std::collections::VecDeque::from([q0_series, q1_series])),
    };

    let request = ReadRequest {
        queries: vec![
            Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            },
            Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10,
                ..Default::default()
            },
        ],
        accepted_response_types: vec![ReadResponseType::StreamedXorChunks as i32],
    };
    let compressed = snap::raw::Encoder::new()
        .compress_vec(&request.encode_to_vec())
        .unwrap();

    let mut resp = remote_read::handle_remote_read_streaming(
        &compressed,
        &queryable,
        MAX_REMOTE_READ_FRAME_BYTES,
        4,
        None,
    );
    assert_eq!(resp.status, 200);
    let mut body = resp.body_stream.take().expect("streaming body");
    let mut raw = Vec::new();
    std::io::Read::read_to_end(&mut body, &mut raw).unwrap();

    let frames = read_chunked_frames(&raw, MAX_REMOTE_READ_FRAME_BYTES).unwrap();
    let decoded: Vec<ChunkedReadResponse> = frames
        .iter()
        .map(|frame| ChunkedReadResponse::decode(frame.as_slice()).unwrap())
        .collect();
    assert_eq!(decoded.len(), 2, "must not EOF early on 0-chunk series");
    assert_eq!(decoded[0].query_index, 0);
    assert_eq!(decoded[0].chunked_series[0].labels[0].value, "populated_q0");
    assert_eq!(decoded[1].query_index, 1);
    assert_eq!(decoded[1].chunked_series[0].labels[0].value, "populated_q1");
}

#[test]
fn test_remote_read_streamed_yields_bounded_incremental_frames() {
    struct MultiChunkSeries {
        labels: Labels,
        chunks: Vec<RemoteChunkMeta>,
    }

    impl RemoteChunkSeries for MultiChunkSeries {
        fn labels(&self) -> Labels {
            self.labels.clone()
        }

        fn chunks(&self) -> Result<Vec<RemoteChunkMeta>, String> {
            Ok(self.chunks.clone())
        }
    }

    struct OneSeriesSet {
        series: Option<Arc<dyn RemoteChunkSeries>>,
        current: Option<Arc<dyn RemoteChunkSeries>>,
    }

    impl RemoteChunkSeriesSet for OneSeriesSet {
        fn next(&mut self) -> bool {
            self.current = self.series.take();
            self.current.is_some()
        }

        fn at(&mut self) -> Option<Arc<dyn RemoteChunkSeries>> {
            self.current.clone()
        }

        fn err(&self) -> Option<String> {
            None
        }
    }

    struct OneSeriesQuerier {
        series: Arc<dyn RemoteChunkSeries>,
    }

    impl RemoteReadChunkQuerier for OneSeriesQuerier {
        fn select(
            &self,
            _: bool,
            _: &mimir_storage::lazyquery::SelectHints,
            _: &[LabelMatcher],
        ) -> Box<dyn RemoteChunkSeriesSet> {
            Box::new(OneSeriesSet {
                series: Some(Arc::clone(&self.series)),
                current: None,
            })
        }

        fn close(&self) -> Result<(), String> {
            Ok(())
        }
    }

    struct OneSeriesQueryable {
        series: Arc<dyn RemoteChunkSeries>,
    }

    impl RemoteReadQueryable for OneSeriesQueryable {
        fn querier(&self, _: i64, _: i64) -> Result<Box<dyn RemoteReadQuerier>, String> {
            Err("unused".into())
        }

        fn chunk_querier(&self, _: i64, _: i64) -> Result<Box<dyn RemoteReadChunkQuerier>, String> {
            Ok(Box::new(OneSeriesQuerier {
                series: Arc::clone(&self.series),
            }))
        }
    }

    let chunks: Vec<RemoteChunkMeta> = (0..6)
        .map(|i| {
            let base = i * 100;
            let ts: Vec<i64> = (0..10).map(|j| base + j).collect();
            let vals: Vec<f64> = (0..10).map(|j| (base + j) as f64).collect();
            RemoteChunkMeta {
                min_time: base,
                max_time: base + 9,
                chunk: float_chunk(&ts, &vals),
            }
        })
        .collect();
    let series: Arc<dyn RemoteChunkSeries> = Arc::new(MultiChunkSeries {
        labels: Labels::from_strings(&["__name__", "long_series"]),
        chunks,
    });
    let queryable = OneSeriesQueryable { series };

    let request = ReadRequest {
        queries: vec![Query {
            start_timestamp_ms: 0,
            end_timestamp_ms: 1000,
            ..Default::default()
        }],
        accepted_response_types: vec![ReadResponseType::StreamedXorChunks as i32],
    };
    let compressed = snap::raw::Encoder::new()
        .compress_vec(&request.encode_to_vec())
        .unwrap();

    let stats = Arc::new(SafeStats::default());
    // Tiny max_bytes_in_frame forces 1 chunk per frame.
    let mut resp = remote_read::handle_remote_read_streaming(
        &compressed,
        &queryable,
        10,
        1,
        Some(Arc::clone(&stats)),
    );
    assert_eq!(resp.status, 200);
    let mut body = resp.body_stream.take().expect("streaming body");

    // First read must only encode and meter a single bounded frame (1 chunk = 10 samples),
    // not buffer all 6 frames (60 samples) up front.
    let mut first_buf = [0u8; 4];
    let n = std::io::Read::read(&mut body, &mut first_buf).unwrap();
    assert!(n > 0);
    assert_eq!(
        stats.load_physical_samples_read(),
        10,
        "first read must only process one bounded frame, not buffer the whole series"
    );

    let mut all = first_buf[..n].to_vec();
    std::io::Read::read_to_end(&mut body, &mut all).unwrap();
    assert_eq!(stats.load_physical_samples_read(), 60);

    let frames = read_chunked_frames(&all, MAX_REMOTE_READ_FRAME_BYTES).unwrap();
    assert_eq!(frames.len(), 6);
    for (idx, frame) in frames.iter().enumerate() {
        let msg = ChunkedReadResponse::decode(frame.as_slice()).unwrap();
        assert_eq!(msg.chunked_series.len(), 1);
        assert_eq!(msg.chunked_series[0].chunks.len(), 1);
        assert_eq!(
            msg.chunked_series[0].chunks[0].min_time_ms,
            (idx as i64) * 100
        );
    }
}
