#![allow(clippy::unwrap_used)]
//! Ported from github.com/thanos-io/objstore/providers/filesystem/filesystem.go.

use bytes::Bytes;
use mimir_storage::bucket::{BucketClient, ObjectUploadOptions};
#[cfg(target_os = "linux")]
use mimir_storage::bucket::{ObjectVersion, UploadCondition};

#[tokio::test]
async fn unsupported_content_type_does_not_create_bucket() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("missing");
    let bucket = BucketClient::new_filesystem(&path).unwrap();
    let err = bucket
        .upload_with_options(
            "key",
            Bytes::new(),
            ObjectUploadOptions {
                content_type: Some("text/plain".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "upload option is not supported: 0");
    assert!(!path.exists());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn filesystem_conditional_writes_use_thanos_checksum_and_swap_lock() {
    let root = tempfile::tempdir().unwrap();
    let b = BucketClient::new_filesystem(root.path()).unwrap();
    let opts = |condition| ObjectUploadOptions {
        condition: Some(condition),
        ..Default::default()
    };
    let data = Bytes::from_static(b"abc");
    b.upload_with_options("key", data.clone(), opts(UploadCondition::IfNotExists))
        .await
        .unwrap();
    let attrs = b.attributes("key").await.unwrap();
    let sum = ring::digest::digest(&ring::digest::SHA256, &data)
        .as_ref()
        .to_vec();
    let path = root.path().join("key");
    assert_eq!(
        xattr::get(&path, "user.thanos.objstore.sha256sum").unwrap(),
        Some(sum.clone())
    );
    assert_eq!(attrs.version, Some(ObjectVersion::ETag(sum)));
    let modified: chrono::DateTime<chrono::Utc> =
        std::fs::metadata(&path).unwrap().modified().unwrap().into();
    assert_eq!(
        attrs.last_modified_subsec_nanos,
        modified.timestamp_subsec_nanos()
    );
    let version = attrs.version.unwrap();
    for cond in [
        UploadCondition::IfNotExists,
        UploadCondition::IfNotMatch(version.clone()),
    ] {
        assert!(b
            .upload_with_options("key", Bytes::new(), opts(cond))
            .await
            .unwrap_err()
            .is_condition_not_met());
        assert_eq!(std::fs::read(&path).unwrap(), data);
    }
    b.upload_with_options(
        "key",
        Bytes::new(),
        opts(UploadCondition::IfMatch(version.clone())),
    )
    .await
    .unwrap();
    assert!(b
        .upload_with_options("key", data.clone(), opts(UploadCondition::IfMatch(version)))
        .await
        .unwrap_err()
        .is_condition_not_met());
    let swap = root.path().join("key.swap");
    std::fs::write(&swap, "other writer").unwrap();
    assert!(b
        .upload("key", data)
        .await
        .unwrap_err()
        .is_condition_not_met());
    assert_eq!(std::fs::read(swap).unwrap(), b"other writer");
    assert_eq!(std::fs::read(path).unwrap(), b"");
}
