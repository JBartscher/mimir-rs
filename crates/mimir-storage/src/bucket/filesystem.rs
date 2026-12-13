//! Ported from github.com/thanos-io/objstore/providers/filesystem/filesystem.go.

use super::s3::UploadSource;
use super::{BucketError, ObjectAttributes, ObjectUploadOptions, ObjectVersion, UploadCondition};
use ring::digest::{Context, SHA256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
#[cfg(unix)]
use xattr::FileExt;

#[cfg(unix)]
const CHECKSUM: &str = "user.thanos.objstore.sha256sum";
#[cfg(unix)]
const XATTR_SUPPORTED: bool = xattr::SUPPORTED_PLATFORM;
#[cfg(not(unix))]
const XATTR_SUPPORTED: bool = false;

pub(super) fn validate(opts: &ObjectUploadOptions) -> Result<(), BucketError> {
    if opts.content_type.is_some() {
        return Err(BucketError::UploadOptionNotSupported(0));
    }
    if !XATTR_SUPPORTED {
        if let Some(cond) = &opts.condition {
            return Err(BucketError::UploadOptionNotSupported(match cond {
                UploadCondition::IfNotExists => 1,
                UploadCondition::IfMatch(_) => 2,
                UploadCondition::IfNotMatch(_) => 3,
            }));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn checksum(file: &File) -> Option<Vec<u8>> {
    file.get_xattr(CHECKSUM)
        .ok()
        .flatten()
        .filter(|sum| !sum.is_empty())
}
#[cfg(not(unix))]
fn checksum(_: &File) -> Option<Vec<u8>> {
    None
}

fn check(file: &Path, condition: &UploadCondition) -> Result<(), BucketError> {
    let exists = file.try_exists()?;
    let matches = match condition {
        UploadCondition::IfNotExists => !exists,
        UploadCondition::IfNotMatch(_) if !exists => true,
        UploadCondition::IfMatch(_) if !exists => false,
        UploadCondition::IfMatch(ObjectVersion::ETag(etag))
        | UploadCondition::IfNotMatch(ObjectVersion::ETag(etag)) => {
            let sum = File::open(file).ok().and_then(|f| checksum(&f));
            sum.is_none_or(|sum| (sum == *etag) == matches!(condition, UploadCondition::IfMatch(_)))
        }
        _ => false,
    };
    if matches {
        Ok(())
    } else {
        Err(BucketError::FsConditionNotMet)
    }
}

pub(super) async fn upload(
    name: String,
    path: PathBuf,
    source: UploadSource,
    condition: Option<UploadCondition>,
) -> Result<(), BucketError> {
    tokio::task::spawn_blocking(move || {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut swap = path.as_os_str().to_owned();
        swap.push(".swap");
        let swap = PathBuf::from(swap);
        let mut out = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&swap)
            .map_err(|e| BucketError::FsUploadInProgress {
                name,
                reason: format!("open {}: {}", swap.display(), go_errno_text(&e)),
                exists: e.kind() == io::ErrorKind::AlreadyExists,
            })?;
        let write = || -> Result<(), BucketError> {
            if let Some(c) = &condition {
                check(&path, c)?;
            }
            let mut digest = Context::new(&SHA256);
            let mut chunk = |b: &[u8]| -> io::Result<()> {
                out.write_all(b)?;
                if XATTR_SUPPORTED {
                    digest.update(b);
                }
                Ok(())
            };
            match source {
                UploadSource::Bytes(data) => chunk(&data)?,
                UploadSource::File { path, .. } => {
                    let mut input = File::open(path)?;
                    let mut buf = vec![0u8; 64 * 1024];
                    loop {
                        let n = input.read(&mut buf)?;
                        if n == 0 {
                            break;
                        }
                        chunk(&buf[..n])?;
                    }
                }
            }
            #[cfg(unix)]
            if XATTR_SUPPORTED {
                out.set_xattr(CHECKSUM, digest.finish().as_ref())?;
            }
            drop(out);
            if matches!(condition, Some(UploadCondition::IfNotExists)) {
                fs::hard_link(&swap, &path).map_err(|e| match e.kind() {
                    io::ErrorKind::AlreadyExists => BucketError::FsConditionNotMet,
                    _ => BucketError::Io(e),
                })?;
            } else {
                fs::rename(&swap, &path)?;
            }
            Ok(())
        };
        let result = write();
        // After a successful rename another writer may already own a new swap file.
        if result.is_err() || matches!(condition, Some(UploadCondition::IfNotExists)) {
            let cleanup = fs::remove_file(&swap);
            result?;
            cleanup?;
        }
        Ok(())
    })
    .await
    .map_err(io::Error::other)?
}

pub(super) async fn attributes(path: PathBuf, name: &str) -> Result<ObjectAttributes, BucketError> {
    let name = name.to_owned();
    tokio::task::spawn_blocking(move || {
        let f = File::open(path).map_err(|e| match e.kind() {
            io::ErrorKind::NotFound => BucketError::NotFound(name),
            _ => BucketError::Io(e),
        })?;
        let meta = f.metadata()?;
        let modified: chrono::DateTime<chrono::Utc> = meta.modified()?.into();
        Ok(ObjectAttributes {
            size: meta.len(),
            last_modified_unix_secs: modified.timestamp(),
            last_modified_subsec_nanos: modified.timestamp_subsec_nanos(),
            version: checksum(&f).map(ObjectVersion::ETag),
        })
    })
    .await
    .map_err(io::Error::other)?
}

/// Go's `syscall.Errno` text (`file exists`), or the Rust error when there is no OS code.
fn go_errno_text(e: &io::Error) -> String {
    match e.raw_os_error() {
        Some(code) => {
            let text = io::Error::from_raw_os_error(code).to_string();
            let text = text
                .strip_suffix(&format!(" (os error {code})"))
                .unwrap_or(&text)
                .to_string();
            let mut chars = text.chars();
            match chars.next() {
                Some(first) => first.to_lowercase().chain(chars).collect(),
                None => text,
            }
        }
        None => e.to_string(),
    }
}
