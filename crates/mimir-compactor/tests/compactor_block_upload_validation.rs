#![allow(clippy::unwrap_used)]
#![allow(non_snake_case)]

use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use mimir_compactor::block_upload::{
    hex_time_now_nano, StaticBlockUploadConfigProvider, ValidationFile, UPLOADING_META_FILENAME,
    VALIDATION_FILENAME,
};
use mimir_storage::shipper::{BlockFile, BlockMeta, ThanosMeta, META_FILENAME};
use mimir_storage::tsdb_blocks::block::index::{
    write_block, ChunkData, ChunkEncoding, ChunkMeta, SeriesEntry,
};

mod block_upload_common;
use block_upload_common::*;

#[tokio::test]
async fn TestMultitenantCompactor_ValidateAndComplete() {
    let block = id("01G3FZ0JWJYJC0ZM6Y9778P6KD");
    let meta = meta(block, now_ms() - 1000, now_ms());
    for (
        name,
        validation,
        upload_meta_fails,
        delete_uploading_fails,
        delete_validation_fails,
        expect_validation,
        expect_error,
        expect_uploading,
        expect_meta,
    ) in [
        (
            "validation fails",
            Err("injected error".to_string()),
            false,
            false,
            false,
            true,
            true,
            true,
            false,
        ),
        (
            "validation fails, uploading error fails",
            Err("injected error".to_string()),
            false,
            false,
            true,
            true,
            false,
            true,
            false,
        ),
        (
            "uploading meta file fails",
            Ok(()),
            true,
            false,
            false,
            true,
            true,
            true,
            false,
        ),
        (
            "uploading meta file fails, uploading error fails",
            Ok(()),
            true,
            false,
            false,
            true,
            false,
            true,
            false,
        ),
        (
            "removing in-flight meta file fails",
            Ok(()),
            false,
            true,
            false,
            false,
            false,
            true,
            true,
        ),
        (
            "removing validation file fails",
            Ok(()),
            false,
            false,
            true,
            true,
            false,
            false,
            true,
        ),
        (
            "valid request",
            Ok(()),
            false,
            false,
            false,
            false,
            false,
            false,
            true,
        ),
    ] {
        let (_dir, bucket) = temp_bucket();
        upload_valid_files(&bucket, block, &meta).await;
        // The validation file always exists before validateAndComplete in upstream.
        bucket
            .for_user("test")
            .upload(&format!("{block}/{VALIDATION_FILENAME}"), "{}")
            .await
            .unwrap();
        let root = _dir.path().join("test").join(block.to_string());
        if upload_meta_fails {
            let path = root.join(META_FILENAME);
            let _ = std::fs::remove_file(&path);
            std::fs::create_dir_all(&path).unwrap();
        }
        if name == "uploading meta file fails, uploading error fails" {
            let path = root.join(VALIDATION_FILENAME);
            let _ = std::fs::remove_file(&path);
            std::fs::create_dir_all(&path).unwrap();
        }
        if delete_validation_fails {
            let path = root.join(VALIDATION_FILENAME);
            let _ = std::fs::remove_file(&path);
            std::fs::create_dir_all(&path).unwrap();
            std::fs::write(path.join("keep"), b"x").unwrap();
        }
        if delete_uploading_fails {
            let path = root.join(UPLOADING_META_FILENAME);
            let _ = std::fs::remove_file(&path);
            std::fs::create_dir_all(&path).unwrap();
            std::fs::write(path.join("keep"), b"x").unwrap();
        }
        let st = state(bucket.clone(), provider());
        let user_bucket = bucket.for_user("test");
        st.validate_and_complete(&user_bucket, "test", block, &meta, || validation)
            .await;
        if delete_validation_fails || name == "uploading meta file fails, uploading error fails" {
            let path = root.join(VALIDATION_FILENAME);
            let _ = std::fs::remove_dir_all(&path);
            std::fs::write(&path, b"{\"LastUpdate\":1,\"Error\":\"\"}").unwrap();
        }
        if expect_validation {
            let validation_file =
                bucket_download(user_bucket.clone(), &block.to_string(), VALIDATION_FILENAME).await;
            let v: ValidationFile = serde_json::from_slice(&validation_file).unwrap();
            assert_eq!(!v.error.is_empty(), expect_error, "{name}");
        } else {
            assert!(!user_bucket
                .exists(&format!("{block}/{VALIDATION_FILENAME}"))
                .await
                .unwrap());
        }
        if delete_uploading_fails {
            assert!(root.join(UPLOADING_META_FILENAME).is_dir(), "{name}");
        } else {
            assert_eq!(
                user_bucket
                    .exists(&format!("{block}/{UPLOADING_META_FILENAME}"))
                    .await
                    .unwrap(),
                expect_uploading,
                "{name}"
            );
        }
        assert_eq!(
            user_bucket
                .exists(&format!("{block}/{META_FILENAME}"))
                .await
                .unwrap(),
            expect_meta,
            "{name}"
        );
    }
}

// Upstream: pkg/compactor/block_upload_test.go::TestMultitenantCompactor_ValidateBlock
#[tokio::test]
async fn TestMultitenantCompactor_ValidateBlock() {
    for (name, mutate, verify_chunks, max_size, expected) in [
        ("valid block", "none", true, 0, None),
        (
            "maximum block size exceeded",
            "none",
            false,
            1,
            Some("block exceeds the maximum block size limit of 1 bytes"),
        ),
        (
            "maximum block size exceeded before preparing block",
            "missing_meta",
            false,
            1,
            Some("block exceeds the maximum block size limit of 1 bytes"),
        ),
        (
            "missing meta file",
            "missing_meta",
            false,
            0,
            Some("failed renaming while preparing block for validation"),
        ),
        (
            "missing index file",
            "missing_index",
            false,
            0,
            Some("open index file:"),
        ),
        (
            "missing chunks file",
            "missing_chunks",
            false,
            0,
            Some("failed to stat chunks/"),
        ),
        (
            "file size mismatch",
            "file_size",
            false,
            0,
            Some("file size mismatch"),
        ),
        ("empty index file", "empty_index", false, 0, Some("size: 0")),
        (
            "index file invalid magic number",
            "bad_index_magic",
            false,
            0,
            Some("invalid magic number"),
        ),
        (
            "out of order labels",
            "ooo_labels",
            false,
            0,
            Some("out of order labels"),
        ),
        (
            "segment file invalid magic number",
            "bad_chunk_magic",
            true,
            0,
            Some("invalid chunk segment magic"),
        ),
        (
            "segment file invalid checksum",
            "bad_chunk_checksum",
            true,
            0,
            Some("checksum mismatch"),
        ),
        (
            "empty segment file",
            "empty_chunk",
            true,
            0,
            Some("segment header too short"),
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let block = id("01G3FZ0JWJYJC0ZM6Y9778P6KD");
        let block_dir = dir.path().join(block.to_string());
        let block_meta = meta(block, now_ms() - 2 * 3600 * 1000, now_ms());
        let mut series = vec![
            SeriesEntry {
                labels: vec![("a".to_string(), "1".to_string())],
                chunks: vec![ChunkMeta {
                    ref_id: 0,
                    min_time: block_meta.min_time,
                    max_time: block_meta.max_time,
                    chunk: ChunkData::for_test_with_range(
                        ChunkEncoding::Xor,
                        300,
                        block_meta.min_time,
                        block_meta.max_time,
                    ),
                }],
            },
            SeriesEntry {
                labels: vec![("b".to_string(), "2".to_string())],
                chunks: vec![ChunkMeta {
                    ref_id: 0,
                    min_time: block_meta.min_time,
                    max_time: block_meta.max_time,
                    chunk: ChunkData::for_test_with_range(
                        ChunkEncoding::Xor,
                        300,
                        block_meta.min_time,
                        block_meta.max_time,
                    ),
                }],
            },
        ];
        if mutate == "ooo_labels" {
            series[0].labels = vec![
                ("b".to_string(), "2".to_string()),
                ("a".to_string(), "1".to_string()),
            ];
        }
        write_block(&block_dir, &block_meta, &mut series).unwrap();
        let mut block_meta = BlockMeta::read_from_dir(&block_dir).unwrap();
        let populate = matches!(
            mutate,
            "none" | "missing_chunks" | "file_size" | "missing_meta"
        );
        if populate {
            block_meta.thanos.files = mimir_storage::gather_file_stats(&block_dir).unwrap();
            if mutate == "file_size" {
                block_meta.thanos.files[0].size_bytes += 10;
            }
        } else {
            block_meta.thanos.files.clear();
        }
        let (_bucket_dir, bucket) = temp_bucket();
        let user = bucket.for_user("test");
        let actual_files = mimir_storage::gather_file_stats(&block_dir).unwrap();
        for file in &actual_files {
            if file.rel_path == META_FILENAME {
                continue;
            }
            let data = std::fs::read(block_dir.join(&file.rel_path)).unwrap();
            user.upload(&format!("{block}/{}", file.rel_path), data)
                .await
                .unwrap();
        }
        if mutate == "bad_index_magic" {
            let mut data = std::fs::read(block_dir.join("index")).unwrap();
            data[0] ^= 0xff;
            user.upload(&format!("{block}/index"), data).await.unwrap();
        } else if mutate == "empty_index" {
            user.upload(&format!("{block}/index"), "").await.unwrap();
        } else if mutate == "missing_index" {
            user.delete(&format!("{block}/index")).await.unwrap();
        } else if mutate == "bad_chunk_magic" {
            let mut data = std::fs::read(block_dir.join("chunks/000001")).unwrap();
            data[0] ^= 0xff;
            user.upload(&format!("{block}/chunks/000001"), data)
                .await
                .unwrap();
        } else if mutate == "bad_chunk_checksum" {
            let mut data = std::fs::read(block_dir.join("chunks/000001")).unwrap();
            data[12] ^= 0xff;
            user.upload(&format!("{block}/chunks/000001"), data)
                .await
                .unwrap();
        } else if mutate == "empty_chunk" {
            user.upload(&format!("{block}/chunks/000001"), "")
                .await
                .unwrap();
        } else if mutate == "missing_chunks" {
            user.delete(&format!("{block}/chunks/000001"))
                .await
                .unwrap();
        }
        if mutate != "missing_meta" {
            user.upload(
                &format!("{block}/{UPLOADING_META_FILENAME}"),
                serde_json::to_vec(&block_meta).unwrap(),
            )
            .await
            .unwrap();
        }
        let mut cfg = StaticBlockUploadConfigProvider::default();
        cfg.block_upload_enabled.insert("test".to_string(), true);
        cfg.validation_enabled.insert("test".to_string(), true);
        cfg.verify_chunks.insert("test".to_string(), verify_chunks);
        cfg.max_block_size_bytes
            .insert("test".to_string(), max_size);
        let st = state(bucket.clone(), Arc::new(cfg));
        let err = st.validate_block(&user, "test", block, &block_meta).await;
        match expected {
            Some(msg) => {
                let err = err.err().unwrap_or_default();
                assert!(err.contains(msg), "{name}: {err}");
            }
            None => assert!(err.is_ok(), "{name}: {err:?}"),
        }
    }
}

// Upstream: pkg/compactor/block_upload_test.go::TestMultitenantCompactor_PeriodicValidationUpdater
#[tokio::test]
async fn TestMultitenantCompactor_PeriodicValidationUpdater() {
    let block = id("01G3FZ0JWJYJC0ZM6Y9778P6KD");
    for (name, fail_upload, cancel_before) in [
        ("updating validation file fails", true, false),
        ("updating validation file succeeds", false, false),
        ("context cancelled before update", false, true),
    ] {
        let (_dir, bucket) = temp_bucket();
        let st = state(bucket.clone(), provider());
        let user = bucket.for_user("test");
        let (tx, rx) = tokio::sync::watch::channel(false);
        if cancel_before {
            tx.send(true).unwrap();
        }
        let st2 = Arc::clone(&st);
        let user2 = user.clone();
        if fail_upload {
            let path = _dir
                .path()
                .join("test")
                .join(block.to_string())
                .join(VALIDATION_FILENAME);
            let _ = std::fs::remove_file(&path);
            std::fs::create_dir_all(&path).unwrap();
        }
        let handle = tokio::spawn(async move {
            st2.periodic_validation_updater(&user2, block, rx, Duration::from_millis(50))
                .await;
        });
        tokio::time::sleep(Duration::from_millis(120)).await;
        let _ = tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        let exists = user
            .exists(&format!("{block}/{VALIDATION_FILENAME}"))
            .await
            .unwrap();
        if name == "updating validation file succeeds" {
            assert!(exists);
            let v: ValidationFile = serde_json::from_slice(
                &user
                    .download(&format!("{block}/{VALIDATION_FILENAME}"))
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_ne!(v.last_update, 0);
            assert!(v.error.is_empty());
        } else {
            assert!(!exists);
        }
    }
}

// Upstream: pkg/compactor/block_upload_test.go::TestMultitenantCompactor_GetBlockUploadStateHandler
#[tokio::test]
async fn TestMultitenantCompactor_GetBlockUploadStateHandler() {
    let block = id("01G8X9GA8R6N8F75FW1J18G83N");
    for (name, setup, expected_status, expected_body) in [
        (
            "block doesn't exist",
            "none",
            StatusCode::NOT_FOUND,
            "block doesn't exist",
        ),
        (
            "complete block",
            "complete",
            StatusCode::OK,
            "{\"result\":\"complete\"}",
        ),
        (
            "upload in progress",
            "uploading",
            StatusCode::OK,
            "{\"result\":\"uploading\"}",
        ),
        (
            "validating",
            "validating",
            StatusCode::OK,
            "{\"result\":\"validating\"}",
        ),
        (
            "validation failed",
            "failed",
            StatusCode::OK,
            "{\"result\":\"failed\",\"error\":\"error during validation\"}",
        ),
        (
            "stale validation file",
            "stale",
            StatusCode::OK,
            "{\"result\":\"uploading\"}",
        ),
    ] {
        let (_dir, bucket) = temp_bucket();
        let user = bucket.for_user("tenant");
        if setup == "complete" {
            user.upload(
                &format!("{block}/{META_FILENAME}"),
                serde_json::to_vec(&meta(block, now_ms() - 1000, now_ms())).unwrap(),
            )
            .await
            .unwrap();
        } else if setup != "none" {
            user.upload(
                &format!("{block}/{UPLOADING_META_FILENAME}"),
                serde_json::to_vec(&meta(block, now_ms() - 1000, now_ms())).unwrap(),
            )
            .await
            .unwrap();
            let validation = match setup {
                "validating" => Some(ValidationFile {
                    last_update: now_ms(),
                    error: String::new(),
                }),
                "failed" => Some(ValidationFile {
                    last_update: now_ms(),
                    error: "error during validation".to_string(),
                }),
                "stale" => Some(ValidationFile {
                    last_update: now_ms() - 10 * 60 * 1000,
                    error: String::new(),
                }),
                _ => None,
            };
            if let Some(v) = validation {
                user.upload(
                    &format!("{block}/{VALIDATION_FILENAME}"),
                    serde_json::to_vec(&v).unwrap(),
                )
                .await
                .unwrap();
            }
        }
        let mut cfg = StaticBlockUploadConfigProvider::default();
        cfg.block_upload_enabled.insert("tenant".to_string(), true);
        let st = state(bucket, Arc::new(cfg));
        let (status, body) = call(
            st,
            "GET",
            &format!("/api/v1/upload/block/{block}/check"),
            Some("tenant"),
            "",
        )
        .await;
        assert_eq!(status, expected_status, "{name}");
        assert!(body.contains(expected_body), "{name}: {body}");
    }
}

// Upstream: pkg/compactor/block_upload_test.go::TestMultitenantCompactor_MarkBlockComplete
#[tokio::test]
async fn TestMultitenantCompactor_MarkBlockComplete() {
    let block = id("01G3FZ0JWJYJC0ZM6Y9778P6KD");
    let meta = BlockMeta {
        thanos: ThanosMeta {
            files: vec![
                BlockFile {
                    rel_path: "chunks/000001".to_string(),
                    size_bytes: 42,
                },
                BlockFile {
                    rel_path: "index".to_string(),
                    size_bytes: 17,
                },
                BlockFile {
                    rel_path: META_FILENAME.to_string(),
                    size_bytes: 0,
                },
            ],
            ..Default::default()
        },
        ..meta(block, 0, 1)
    };
    for (name, fail_meta, fail_delete, expected_success) in [
        ("marking block complete succeeds", false, false, true),
        ("uploading meta file fails", true, false, false),
        ("deleting uploading meta file fails", false, true, true),
    ] {
        let (dir, bucket) = temp_bucket();
        let user = bucket.for_user("test");
        user.upload(&format!("{block}/{UPLOADING_META_FILENAME}"), "{}")
            .await
            .unwrap();
        if fail_meta {
            let path = dir
                .path()
                .join("test")
                .join(block.to_string())
                .join(META_FILENAME);
            std::fs::create_dir_all(&path).unwrap();
        }
        if fail_delete {
            let path = dir
                .path()
                .join("test")
                .join(block.to_string())
                .join(UPLOADING_META_FILENAME);
            let _ = std::fs::remove_file(&path);
            std::fs::create_dir_all(&path).unwrap();
        }
        let st = state(bucket.clone(), provider());
        let result = st.mark_block_complete(&user, "test", block, &meta).await;
        assert_eq!(result.is_ok(), expected_success, "{name}");
        assert_eq!(
            st.metrics.blocks.with_label_values(&["test"]).get(),
            if expected_success { 1.0 } else { 0.0 }
        );
        assert_eq!(
            st.metrics.bytes.with_label_values(&["test"]).get(),
            if expected_success { 59.0 } else { 0.0 }
        );
        assert_eq!(
            st.metrics.files.with_label_values(&["test"]).get(),
            if expected_success { 3.0 } else { 0.0 }
        );
    }
}

// Upstream: pkg/compactor/block_upload_test.go::TestHexTimeNowNano
#[test]
fn TestHexTimeNowNano() {
    let v = hex_time_now_nano();
    assert_eq!(v.len(), 16);
    assert_ne!(v, "0000000000000000");
    std::thread::sleep(Duration::from_nanos(1));
    assert_ne!(v, hex_time_now_nano());
}
