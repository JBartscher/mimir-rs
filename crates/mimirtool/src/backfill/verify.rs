//! Ported from github.com/grafana/mimir/pkg/mimirtool/backfill/verify.

pub mod batch;
pub mod report;
pub mod run;
pub mod shard;
pub mod tsdb_block;
pub mod types;
pub mod verifiers;

pub use batch::BatchVerifier;
pub use report::{Failure, Report};
pub use run::{default_block_checks, Verifier};
pub use types::{
    deterministic_ulid, read_meta_from_dir, BlockMeta, BlockRef, FileMeta, ThanosMeta,
    COMPACTOR_SHARD_ID_EXTERNAL_LABEL, DEPRECATED_INGESTER_ID_EXTERNAL_LABEL,
    DEPRECATED_SHARD_ID_EXTERNAL_LABEL, THANOS_TENANT_ID_EXTERNAL_LABEL,
};
pub use verifiers::{
    check_meta, format_day, utc_day_of, BlockVerifier, MetaCheckVerifier, SingleUTCDayVerifier,
    WellFormedVerifier,
};
pub use verifiers::{DuplicateDayVerifier, OverlappingBlockVerifier};
