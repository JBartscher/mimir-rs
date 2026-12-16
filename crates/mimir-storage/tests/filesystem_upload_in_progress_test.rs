#![allow(clippy::unwrap_used)]
//! Ported from github.com/thanos-io/objstore/providers/filesystem/filesystem.go (Upload): a
//! second upload of an object whose swap file exists fails like Go's provider.

use mimir_storage::bucket::BucketClient;

#[tokio::test]
async fn upload_fails_while_another_upload_holds_the_swap_file() {
    let dir = tempfile::tempdir().unwrap();
    let root = std::path::absolute(dir.path()).unwrap();
    let bucket = BucketClient::new_filesystem(&root).unwrap();
    std::fs::create_dir_all(root.join("tenant-a")).unwrap();
    std::fs::write(root.join("tenant-a/bucket-index.json.gz.swap"), b"").unwrap();
    let err = bucket
        .upload("tenant-a/bucket-index.json.gz", "x")
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        format!(
            "upload already in progress for tenant-a/bucket-index.json.gz, retry, creating swap file failed: open {}: file exists",
            root.join("tenant-a/bucket-index.json.gz.swap").display()
        )
    );
    // objstore's IsConditionNotMetErr also matches fs.ErrExist, which the swap error wraps.
    assert!(err.is_condition_not_met());
    assert!(!err.is_not_found());
}

#[tokio::test]
async fn serialized_uploads_let_concurrent_writers_of_one_object_succeed() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = BucketClient::new_filesystem(dir.path())
        .unwrap()
        .with_serialized_uploads();
    let writes = (0..32).map(|i| {
        let bucket = bucket.clone();
        tokio::spawn(async move { bucket.upload("tenant-a/obj", vec![i as u8; 64 << 10]).await })
    });
    for w in writes {
        w.await.unwrap().unwrap();
    }
    assert_eq!(
        std::fs::read(dir.path().join("tenant-a/obj"))
            .unwrap()
            .len(),
        64 << 10
    );
}
