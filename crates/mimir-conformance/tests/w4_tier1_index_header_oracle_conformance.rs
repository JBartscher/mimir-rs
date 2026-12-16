//! Wave 4 Tier-1 binary and sparse index-header differential conformance.
//!
//! Bidirectional: Go reads Rust-written headers and Rust reads Go-written
//! headers. Covers UTF-8 symbols, missing postings, sparse sampling and
//! symbol lookup failures.

mod w4_tier1_support;

use w4_tier1_support::*;

fn build_test_index_series() -> Vec<IndexSeriesJson> {
    let mut series = Vec::new();
    for i in 0..20u64 {
        series.push(IndexSeriesJson {
            ref_id: i + 1,
            labels: vec![
                LabelJson {
                    name: "__name__".into(),
                    value: format!("metric_{:03}", i % 7),
                },
                LabelJson {
                    name: "cluster".into(),
                    value: format!("cluster-{}", i % 3),
                },
                LabelJson {
                    name: "instance".into(),
                    value: format!("host-{i:03}"),
                },
                LabelJson {
                    name: "job".into(),
                    value: if i % 2 == 0 {
                        "api".into()
                    } else {
                        "worker".into()
                    },
                },
                LabelJson {
                    name: "unicode_标签".into(),
                    value: format!("值-{}-αβ", i % 5),
                },
            ],
            chunks: vec![
                IndexChunkJson {
                    ref_id: i * 10 + 1,
                    min_time: -1000 + i as i64,
                    max_time: 2000 + i as i64,
                },
                IndexChunkJson {
                    ref_id: i * 10 + 2,
                    min_time: 2001 + i as i64,
                    max_time: 4000 + i as i64,
                },
            ],
        });
    }
    series
}

fn write_rust_index(
    dir: &std::path::Path,
    block_id: &str,
    series: &[IndexSeriesJson],
) -> std::path::PathBuf {
    use mimir_tsdb::chunks_block::ChunkMeta;
    use mimir_tsdb::index::IndexWriter;
    use mimir_tsdb::labels::Labels;
    use std::collections::BTreeSet;

    let block_dir = dir.join(block_id);
    std::fs::create_dir_all(&block_dir).unwrap();
    let path = block_dir.join("index");
    let mut symbols = BTreeSet::new();
    for s in series {
        for l in &s.labels {
            symbols.insert(l.name.clone());
            symbols.insert(l.value.clone());
        }
    }
    let mut writer = IndexWriter::new(&path).expect("index writer");
    for sym in &symbols {
        writer.add_symbol(sym).expect("symbol");
    }
    let mut sorted: Vec<_> = series.iter().collect();
    sorted.sort_by(|a, b| {
        let la: Vec<(&str, &str)> = a
            .labels
            .iter()
            .map(|l| (l.name.as_str(), l.value.as_str()))
            .collect();
        let lb: Vec<(&str, &str)> = b
            .labels
            .iter()
            .map(|l| (l.name.as_str(), l.value.as_str()))
            .collect();
        la.cmp(&lb)
    });
    let mut next_chunk_ref = 1u64;
    for (i, s) in sorted.iter().enumerate() {
        let labels =
            Labels::from_pairs(s.labels.iter().map(|l| (l.name.as_str(), l.value.as_str())));
        let chunks: Vec<ChunkMeta> = s
            .chunks
            .iter()
            .map(|c| {
                let chunk = ChunkMeta {
                    ref_id: next_chunk_ref,
                    min_time: c.min_time,
                    max_time: c.max_time,
                    chunk: None,
                };
                next_chunk_ref += 1;
                chunk
            })
            .collect();
        writer
            .add_series((i + 1) as u64, &labels, &chunks)
            .expect("series");
    }
    writer.close().expect("close index");
    path
}

type HeaderSnapshot = (
    i32,
    std::collections::BTreeMap<u32, String>,
    Vec<String>,
    std::collections::BTreeMap<String, Vec<String>>,
    std::collections::BTreeMap<String, [i64; 2]>,
);

fn rust_header_snapshot(
    index_path: &std::path::Path,
    header_path: &std::path::Path,
    sparse_factor: usize,
) -> HeaderSnapshot {
    use mimir_storage::indexheader::encoding::FilePoolDecbufFactory;
    use mimir_storage::indexheader::index::{
        new_postings_offsets_table_reader, new_symbols_table_reader,
        sparse_values_from_postings_offsets_table, sparse_values_from_symbols_table,
    };
    use mimir_storage::indexheader::stream_binary_reader::toc_from_index_header;
    use mimir_storage::indexheader::INDEX_FORMAT_V2;

    let bytes = std::fs::read(index_path).unwrap();
    let index_toc = mimir_tsdb::index::IndexToc::parse(&bytes).unwrap();
    let header_factory = FilePoolDecbufFactory::new(
        header_path,
        1,
        std::sync::Arc::new(mimir_storage::indexheader::encoding::FilePoolMetrics::default()),
    );
    let (toc, version) = toc_from_index_header(&header_factory).unwrap();
    assert_eq!(toc.index_version, INDEX_FORMAT_V2);
    let index_factory = mimir_storage::indexheader::index::InMemoryDecbufFactory::new(
        std::sync::Arc::<[u8]>::from(bytes.clone().into_boxed_slice()),
    );
    let sparse_symbols =
        sparse_values_from_symbols_table(&index_factory, index_toc.symbols as usize, false)
            .unwrap();
    let sparse_postings = sparse_values_from_postings_offsets_table(
        &index_factory,
        index_toc.postings_table as usize,
        index_toc.label_indices_table,
        sparse_factor,
        false,
    )
    .unwrap();
    let symbols_reader = new_symbols_table_reader(
        INDEX_FORMAT_V2,
        std::sync::Arc::new(header_factory),
        toc.symbols as usize,
        sparse_symbols,
    )
    .unwrap();
    let mut symbols = std::collections::BTreeMap::new();
    for id in 0..symbols_reader_count(&symbols_reader) {
        symbols.insert(id, symbols_reader.lookup(id).unwrap());
    }
    let postings_reader = new_postings_offsets_table_reader(
        INDEX_FORMAT_V2,
        std::sync::Arc::new(
            mimir_storage::indexheader::index::InMemoryDecbufFactory::new(
                std::sync::Arc::<[u8]>::from(bytes.clone().into_boxed_slice()),
            ),
        ),
        index_toc.postings_table as usize,
        sparse_postings,
        sparse_factor,
    )
    .unwrap();
    let label_names = postings_reader.label_names().unwrap();
    let mut label_values: std::collections::BTreeMap<String, Vec<String>> =
        std::collections::BTreeMap::new();
    for name in &label_names {
        label_values.insert(
            name.clone(),
            postings_reader
                .label_values_offsets(name.as_str(), "", None)
                .unwrap()
                .into_iter()
                .map(|v| v.label_value)
                .collect(),
        );
    }
    let mut postings = std::collections::BTreeMap::new();
    for name in &label_names {
        for value in label_values.get(name.as_str()).unwrap() {
            let (range, found) = postings_reader
                .postings_offset(name.as_str(), value.as_str())
                .unwrap();
            if found {
                postings.insert(format!("{name}={value}"), [range.start, range.end]);
            }
        }
    }
    (version, symbols, label_names, label_values, postings)
}

fn symbols_reader_count(reader: &mimir_storage::indexheader::index::SymbolsTable) -> u32 {
    reader.count() as u32
}

#[test]
fn slice4_index_header_bidirectional_matches_go() {
    use mimir_storage::indexheader::index::{
        sparse_postings_offsets_table_to_proto, sparse_symbols_to_proto,
    };
    use mimir_storage::indexheader::{INDEX_FORMAT_V2, SPARSE_INDEX_HEADER_FILENAME};

    oracle_bin_ready();
    let dir = tempfile::tempdir().expect("tempdir");
    let dir_path = dir.path().to_string_lossy().to_string();
    let block_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let series = build_test_index_series();
    let rust_index = write_rust_index(dir.path(), block_id, &series);

    // Go reads the Rust-written index and produces its own binary + sparse
    // index-header from it.
    let go_header: IndexHeaderWriteResp = invoke_oracle(
        "index-header-write",
        &IndexHeaderWriteReq {
            dir: dir_path.clone(),
            block_id: block_id.into(),
            version: 1,
            ..IndexHeaderWriteReq::default()
        },
    )
    .expect("go index-header-write v1");
    assert!(go_header.error.is_empty(), "go header: {}", go_header.error);
    let go_header_path = std::path::PathBuf::from(&go_header.header_path);
    assert!(
        go_header_path.exists(),
        "missing {}",
        go_header_path.display()
    );

    let go_sparse: IndexHeaderWriteResp = invoke_oracle(
        "index-header-write",
        &IndexHeaderWriteReq {
            dir: dir_path.clone(),
            block_id: block_id.into(),
            sparse: true,
            sparse_factor: 2,
            ..IndexHeaderWriteReq::default()
        },
    )
    .expect("go sparse write");
    assert!(go_sparse.error.is_empty(), "go sparse: {}", go_sparse.error);
    let go_sparse_path = std::path::PathBuf::from(&go_sparse.sparse_path);
    assert!(
        go_sparse_path.exists(),
        "missing {}",
        go_sparse_path.display()
    );

    // Go's own reader must see the Rust-written index-header and sparse
    // header consistently.
    let go_read: IndexHeaderReadResp = invoke_oracle(
        "w4-index-header-read",
        &IndexHeaderReadReq {
            index_header_path: go_header_path.to_string_lossy().into(),
            index_path: rust_index.to_string_lossy().into(),
            sparse_path: go_sparse_path.to_string_lossy().into(),
            sparse_factor: 2,
            symbol_ids: (0..60).collect(),
            postings: vec![
                LabelJson {
                    name: "__name__".into(),
                    value: "metric_003".into(),
                },
                LabelJson {
                    name: "cluster".into(),
                    value: "cluster-1".into(),
                },
                LabelJson {
                    name: "job".into(),
                    value: "api".into(),
                },
                LabelJson {
                    name: "job".into(),
                    value: "absent".into(),
                },
                LabelJson {
                    name: "unicode_标签".into(),
                    value: "值-2-αβ".into(),
                },
            ],
        },
    )
    .expect("go index-header-read");
    assert!(
        go_read.errors.is_empty(),
        "go read errors: {:?}",
        go_read.errors
    );
    assert_eq!(go_read.version, 1);
    assert!(go_read.missing_postings.contains(&"job=absent".to_string()));
    assert_eq!(go_read.label_names, {
        let mut names = go_read.label_names.clone();
        names.sort();
        names
    });
    assert!(go_read
        .label_values
        .get("unicode_标签")
        .unwrap()
        .contains(&"值-2-αβ".to_string()));

    let (rust_version, rust_symbols, rust_names, rust_values, rust_postings) =
        rust_header_snapshot(&rust_index, &go_header_path, 2);
    assert_eq!(rust_version, 1);
    assert_eq!(rust_names, go_read.label_names);
    assert_eq!(rust_values, go_read.label_values);
    assert_eq!(rust_symbols.len(), go_read.symbols.len());
    for (id, sym) in &rust_symbols {
        assert_eq!(
            go_read.symbols.get(&id.to_string()),
            Some(sym),
            "symbol {id}"
        );
    }
    assert_eq!(go_read.postings.len(), 4);
    for (key, range) in &go_read.postings {
        assert_eq!(rust_postings.get(key), Some(range), "postings {key}");
    }
    // Symbol IDs past the table must fail in both readers.
    for bad in [rust_symbols.len() as u32, 10_000] {
        let err = invoke_oracle::<_, IndexHeaderReadResp>(
            "w4-index-header-read",
            &IndexHeaderReadReq {
                index_header_path: go_header_path.to_string_lossy().into(),
                index_path: rust_index.to_string_lossy().into(),
                sparse_path: String::new(),
                symbol_ids: vec![bad],
                ..IndexHeaderReadReq::default()
            },
        )
        .unwrap();
        assert!(err.symbol_errors.contains_key(&bad.to_string()));
    }

    // Rust-written binary index-header v1 and v2, validated by Go's reader.
    for version in [1, 2] {
        let rust_header = mimir_storage::indexheader::write_index_header_from_index(
            &std::fs::read(&rust_index).unwrap(),
            dir.path().join(format!("rust-header-v{version}")),
            version,
        )
        .expect("rust index-header write");
        let go_check: IndexHeaderReadResp = invoke_oracle(
            "w4-index-header-read",
            &IndexHeaderReadReq {
                index_header_path: rust_header.to_string_lossy().into(),
                index_path: rust_index.to_string_lossy().into(),
                sparse_path: String::new(),
                sparse_factor: 2,
                symbol_ids: (0..rust_symbols.len() as u32).collect(),
                postings: vec![
                    LabelJson {
                        name: "__name__".into(),
                        value: "metric_003".into(),
                    },
                    LabelJson {
                        name: "cluster".into(),
                        value: "cluster-1".into(),
                    },
                    LabelJson {
                        name: "job".into(),
                        value: "api".into(),
                    },
                    LabelJson {
                        name: "unicode_标签".into(),
                        value: "值-2-αβ".into(),
                    },
                ],
            },
        )
        .expect("go reads rust header");
        assert!(
            go_check.errors.is_empty(),
            "v{version} go errors: {:?}",
            go_check.errors
        );
        assert_eq!(go_check.version, version);
        assert_eq!(
            go_check.symbols.len(),
            rust_symbols.len(),
            "v{version} symbols"
        );
        assert_eq!(go_check.label_names, rust_names, "v{version} label names");
        assert_eq!(
            go_check.label_values, rust_values,
            "v{version} label values"
        );
        assert_eq!(go_check.postings.len(), 4, "v{version} postings");
        for (id, sym) in &rust_symbols {
            assert_eq!(
                go_check.symbols.get(&id.to_string()),
                Some(sym),
                "v{version} symbol {id}"
            );
        }
        for (key, range) in &go_check.postings {
            assert_eq!(
                rust_postings.get(key),
                Some(range),
                "v{version} postings {key}"
            );
        }
    }

    // Rust builds its own sparse header from the same index; Go must read it.
    let index_bytes = std::fs::read(&rust_index).unwrap();
    let index_toc = mimir_tsdb::index::IndexToc::parse(&index_bytes).unwrap();
    let index_factory = mimir_storage::indexheader::index::InMemoryDecbufFactory::new(
        std::sync::Arc::<[u8]>::from(index_bytes.clone().into_boxed_slice()),
    );
    let (sparse_symbols, sparse_postings) = mimir_storage::indexheader::stream_binary_reader::build_in_memory_sparse_header_from_index_header(
        &mimir_storage::indexheader::TOCCompat {
            index_version: INDEX_FORMAT_V2,
            symbols: index_toc.symbols,
            postings_list_end: index_toc.label_indices_table,
            postings_offset_table: index_toc.postings_table,
        },
        &index_factory,
        &mimir_storage::indexheader::TOCCompat {
            index_version: INDEX_FORMAT_V2,
            symbols: index_toc.symbols,
            postings_list_end: index_toc.label_indices_table,
            postings_offset_table: index_toc.postings_table,
        },
        &index_factory,
        2,
        true,
    )
    .expect("rust sparse build");
    let rust_sparse_proto = mimir_storage::indexheader::index::indexheaderpb::Sparse {
        symbols: Some(sparse_symbols_to_proto(&sparse_symbols)),
        postings_offset_table: Some(sparse_postings_offsets_table_to_proto(&sparse_postings, 2)),
    };
    let rust_sparse_path = dir.path().join(block_id).join(SPARSE_INDEX_HEADER_FILENAME);
    mimir_storage::indexheader::stream_binary_reader::write_sparse_header_proto_to_disk(
        &rust_sparse_path,
        &rust_sparse_proto,
    )
    .expect("rust sparse write");

    let go_sparse_read: SparseReadResp = invoke_oracle(
        "w4-sparse-read",
        &SparseReadReq {
            sparse_path: rust_sparse_path.to_string_lossy().into(),
            sparse_factor: 2,
        },
    )
    .expect("go sparse read rust output");
    assert!(
        go_sparse_read.error.is_empty(),
        "go sparse read: {}",
        go_sparse_read.error
    );
    assert_eq!(go_sparse_read.symbols_count, sparse_symbols.count());
    assert_eq!(go_sparse_read.sampling_factor, 2);
    assert_eq!(
        go_sparse_read.symbol_offsets.len(),
        sparse_symbols.num_offsets()
    );
    assert_eq!(go_sparse_read.postings.len(), sparse_postings.len());
    for (name, posting) in &sparse_postings {
        let expected = SparsePostingJson {
            offsets: (0..posting.num_offsets())
                .map(|i| SparseOffsetJson {
                    value: posting.value(i).to_string(),
                    table_off: posting.table_offset(i) as i64,
                })
                .collect(),
            last_val_offset: posting.last_val_offset(),
        };
        assert_eq!(
            go_sparse_read.postings.get(name),
            Some(&expected),
            "sparse {name}"
        );
    }

    // And Go-built sparse header must decode identically in Rust.
    let (go_ss, go_pp) = mimir_storage::indexheader::stream_binary_reader::load_sparse_header(
        &std::fs::read(&go_sparse_path).unwrap(),
        2,
    )
    .expect("rust reads Go sparse");
    assert_eq!(go_ss, sparse_symbols);
    assert_eq!(go_pp, sparse_postings);
}
