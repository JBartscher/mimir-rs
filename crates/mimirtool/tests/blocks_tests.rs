#![allow(clippy::unwrap_used)]
use std::io::Write;

use anyhow::anyhow;
use mimir_storage::bucket::BucketClient;
use mimirtool::commands::blocks::mark::{
    add_marks_func, for_each_job_success_until, get_blocks, global_mark_path, local_mark_path,
    marker_bytes_func, meta_path, meta_presence, read_blocks, remove_marks_func, InputBlock,
};
use ulid::Ulid;

fn generate_blocks(count: usize, tenant_id: &str) -> Vec<InputBlock> {
    (1..=count)
        .map(|n| InputBlock {
            tenant_id: tenant_id.to_string(),
            block_id: Ulid::from_string(&format!("0000000000000000000000000{n}")).unwrap(),
        })
        .collect()
}

fn block_strings(blocks: &[InputBlock]) -> Vec<String> {
    blocks
        .iter()
        .map(|block| block.block_id.to_string())
        .collect()
}

// Upstream: pkg/mimirtool/commands/blocks/mark/mark_test.go::TestAddAndRemoveMarks
#[test]
#[allow(non_snake_case)]
fn TestAddAndRemoveMarks() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let bkt = BucketClient::new_filesystem(dir.path()).unwrap();
        let tenant_id = "tenant";
        let blocks = generate_blocks(5, tenant_id);

        for mark_type in ["no-compact", "deletion"] {
            let (marker_bytes, suffix) = marker_bytes_func(mark_type, "").unwrap();
            for index in 0..blocks.len() {
                add_marks_func(&bkt, &blocks, index, &marker_bytes, &suffix, false)
                    .await
                    .unwrap();

                let block_id = blocks[index].block_id.to_string();
                assert!(bkt
                    .exists(&local_mark_path(tenant_id, &block_id, &suffix))
                    .await
                    .unwrap());
                assert!(bkt
                    .exists(&global_mark_path(tenant_id, &block_id, &suffix))
                    .await
                    .unwrap());
            }

            for index in 0..blocks.len() {
                remove_marks_func(&bkt, &blocks, index, &suffix, false)
                    .await
                    .unwrap();

                let block_id = blocks[index].block_id.to_string();
                assert!(!bkt
                    .exists(&local_mark_path(tenant_id, &block_id, &suffix))
                    .await
                    .unwrap());
                assert!(!bkt
                    .exists(&global_mark_path(tenant_id, &block_id, &suffix))
                    .await
                    .unwrap());
            }
        }

        assert!(bkt.list_all("").await.unwrap().is_empty());
    });
}

// Upstream: pkg/mimirtool/commands/blocks/mark/mark_test.go::TestMetaPresencePolicy
#[test]
#[allow(non_snake_case)]
fn TestMetaPresencePolicy() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let tenant_id = "tenant";
        let block_id = Ulid::from_string("00000000000000000000000001")
            .unwrap()
            .to_string();

        let cases = [
            ("none", false, false, false),
            ("skip-block", true, false, false),
            ("require", false, true, false),
        ];

        for (policy, missing_skip, missing_error, present_skip) in cases {
            let dir = tempfile::tempdir().unwrap();
            let bkt = BucketClient::new_filesystem(dir.path()).unwrap();

            match meta_presence(policy, &bkt, tenant_id, &block_id).await {
                Ok(skip) => {
                    assert!(!missing_error, "policy {policy}");
                    assert_eq!(missing_skip, skip, "policy {policy}");
                }
                Err(_) => {
                    assert!(missing_error, "policy {policy}");
                    assert!(!missing_skip, "policy {policy}");
                }
            }

            bkt.upload(&meta_path(tenant_id, &block_id), Vec::new())
                .await
                .unwrap();

            let skip = meta_presence(policy, &bkt, tenant_id, &block_id)
                .await
                .unwrap();
            assert_eq!(present_skip, skip, "policy {policy}");
        }
    });
}

// Upstream: pkg/mimirtool/commands/blocks/mark/mark_test.go::TestReadBlocks
#[test]
#[allow(non_snake_case)]
fn TestReadBlocks() {
    let mut blocks = generate_blocks(5, "tenant");
    let lines = block_strings(&blocks).join("\n");

    let result = read_blocks(lines.as_bytes(), "tenant").unwrap();
    assert_eq!(blocks, result);

    let err = read_blocks(lines.as_bytes(), "").unwrap_err();
    assert!(err.to_string().contains("invalid block format"));

    blocks.extend(generate_blocks(5, "tenant2"));
    let mut block_strings: Vec<String> = blocks
        .iter()
        .map(|block| format!("{}/{}", block.tenant_id, block.block_id))
        .collect();
    block_strings.last_mut().unwrap().push('/');
    let lines = block_strings.join("\n");

    let result = read_blocks(lines.as_bytes(), "").unwrap();
    assert_eq!(blocks, result);

    let err = read_blocks(lines.as_bytes(), "tenant").unwrap_err();
    assert!(err.to_string().contains("failed to parse a ULID"));
}

// Upstream: pkg/mimirtool/commands/blocks/mark/mark_test.go::TestForEachJobSuccessUntil
#[test]
#[allow(non_snake_case)]
fn TestForEachJobSuccessUntil() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let (until, result) = for_each_job_success_until(5, 1, |idx| async move {
            if idx == 4 {
                Err(anyhow!("injected failure"))
            } else {
                Ok(())
            }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(4, until);

        let (until, result) = for_each_job_success_until(10, 3, |_idx| async move { Ok(()) }).await;
        assert!(result.is_ok());
        assert_eq!(10, until);
    });
}

// Upstream: pkg/mimirtool/commands/blocks/mark/mark_test.go::TestGetBlocks
#[test]
#[allow(non_snake_case)]
fn TestGetBlocks() {
    let blocks = generate_blocks(5, "tenant");
    let block_strings = block_strings(&blocks);

    let comma_blocks = get_blocks(&block_strings, "-", "tenant").unwrap();
    assert_eq!(blocks, comma_blocks);

    let dir = tempfile::tempdir().unwrap();
    let file_path = dir.path().join("blockfile");
    let mut file = std::fs::File::create(&file_path).unwrap();
    file.write_all(block_strings.join("\n").as_bytes()).unwrap();

    let file_blocks = get_blocks(&[], file_path.to_str().unwrap(), "tenant").unwrap();
    assert_eq!(blocks, file_blocks);

    let missing_blocks =
        get_blocks(&[], dir.path().join("missing").to_str().unwrap(), "tenant").unwrap_err();
    assert!(missing_blocks.to_string().contains("No such file"));
}
