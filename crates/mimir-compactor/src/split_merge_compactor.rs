//! Ported from github.com/grafana/mimir/pkg/compactor/split_merge_compactor.go

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use mimir_storage::shipper::BlockMeta;
use mimir_tsdb::chunkenc::Encoding;
use mimir_tsdb::compact::CompactorMetrics;
use ulid::Ulid;

use crate::bucket_compactor::{
    BlocksCompactor, CompactionRunMetrics, CompactorError, Grouper,
    LeveledCompactorConcurrencyOptions, Planner, Result, SplitAndMergePlannerAdapter,
    TsdbCompactor,
};
use crate::config::Config;
use crate::job::Job;
use crate::split_merge_grouper::{CompactorConfigProvider, SplitAndMergeGrouper};

pub const DEFAULT_FLOAT_CHUNK_ENCODING_VALUE: &str = "xor";
pub const FLOAT_CHUNK_ENCODING_VALUES: [&str; 2] = ["xor", "xor2"];

pub fn parse_float_chunk_encoding(value: &str) -> Encoding {
    match value {
        "xor2" => Encoding::Xor2,
        _ => Encoding::Xor,
    }
}

pub fn split_and_merge_grouper_factory<P: CompactorConfigProvider>(
    user_id: &str,
    cfg: &Config,
    cfg_provider: P,
) -> SplitAndMergeGrouper<P> {
    SplitAndMergeGrouper::new(user_id, cfg.block_ranges.to_milliseconds(), cfg_provider)
}

pub struct SplitAndMergeCompactorProvider {
    compactors: HashMap<String, Arc<TsdbCompactor>>,
    default: Arc<TsdbCompactor>,
    ranges: Vec<i64>,
}

impl SplitAndMergeCompactorProvider {
    pub fn new(
        compactors: HashMap<String, Arc<TsdbCompactor>>,
        default: Arc<TsdbCompactor>,
        ranges: Vec<i64>,
    ) -> Self {
        Self {
            compactors,
            default,
            ranges,
        }
    }

    pub fn for_user(&self, _user_id: &str, encoding: Option<&str>) -> Arc<TsdbCompactor> {
        encoding
            .and_then(|enc| self.compactors.get(enc))
            .cloned()
            .unwrap_or_else(|| self.default.clone())
    }

    pub fn ranges(&self) -> &[i64] {
        &self.ranges
    }
}

pub fn split_and_merge_compactor_factory<P: CompactorConfigProvider>(
    cfg: &Config,
    _cfg_provider: &P,
    reg: Option<&prometheus::Registry>,
) -> Result<(Arc<SplitAndMergeCompactorProvider>, Arc<dyn Planner>)> {
    let ranges = cfg.block_ranges.to_milliseconds();
    if ranges.is_empty() {
        return Err(CompactorError::other(
            "creating compactor for float chunk encoding: at least one range must be provided",
        ));
    }
    let concurrency_opts = LeveledCompactorConcurrencyOptions {
        max_opening_blocks: cfg.max_opening_blocks_concurrency.max(1) as usize,
        max_closing_blocks: cfg.max_closing_blocks_concurrency.max(1) as usize,
        symbols_flushers_count: cfg.symbols_flushers_concurrency.max(1) as usize,
    };
    // Built once and shared by every compactor, as Go's tsdb.NewCompactorMetrics(reg).
    let metrics = Arc::new(CompactorMetrics::new(reg));
    let run_metrics = CompactionRunMetrics::new(reg)?;
    let mut compactors: HashMap<String, Arc<TsdbCompactor>> = HashMap::new();
    for value in FLOAT_CHUNK_ENCODING_VALUES {
        let compactor = TsdbCompactor::new(
            ranges.clone(),
            parse_float_chunk_encoding(value),
            Some(Arc::clone(&metrics)),
        )
        .with_run_metrics(run_metrics.clone())
        .with_concurrency_options(concurrency_opts);
        compactors.insert(value.to_string(), Arc::new(compactor));
    }
    let default = compactors
        .get(DEFAULT_FLOAT_CHUNK_ENCODING_VALUE)
        .cloned()
        .unwrap_or_else(|| {
            Arc::new(TsdbCompactor::new(
                ranges.clone(),
                Encoding::Xor,
                Some(metrics),
            ))
        });
    let provider = Arc::new(SplitAndMergeCompactorProvider::new(
        compactors,
        default,
        ranges.clone(),
    ));
    let planner: Arc<dyn Planner> = Arc::new(SplitAndMergePlannerAdapter::new(ranges));
    Ok((provider, planner))
}

pub type BlocksCompactorProvider = Arc<SplitAndMergeCompactorProvider>;
pub type PlannerProvider = Arc<dyn Planner>;

pub fn configure_split_and_merge_compactor(_cfg: &mut Config) {
    // The factories are wired by compactor.rs, which owns the Config extension.
}

pub struct StaticSplitAndMergeGrouper<P: CompactorConfigProvider> {
    inner: SplitAndMergeGrouper<P>,
}

impl<P: CompactorConfigProvider> StaticSplitAndMergeGrouper<P> {
    pub fn new(inner: SplitAndMergeGrouper<P>) -> Self {
        Self { inner }
    }
}

#[async_trait]
impl<P: CompactorConfigProvider + Send + Sync> Grouper for StaticSplitAndMergeGrouper<P> {
    async fn groups(&self, blocks: &BTreeMap<Ulid, BlockMeta>) -> Result<Vec<Job>> {
        self.inner.groups(blocks).map_err(CompactorError::other)
    }
}

pub fn split_and_merge_grouper_adapter<P>(
    user_id: &str,
    cfg: &Config,
    cfg_provider: P,
) -> Arc<dyn Grouper>
where
    P: CompactorConfigProvider + Send + Sync + 'static,
{
    Arc::new(StaticSplitAndMergeGrouper::new(
        split_and_merge_grouper_factory(user_id, cfg, cfg_provider),
    ))
}

pub fn default_compactor_encoding(provider: &SplitAndMergeCompactorProvider) -> Encoding {
    let _ = provider;
    Encoding::Xor
}

pub fn compactor_for_encoding(
    provider: &SplitAndMergeCompactorProvider,
    encoding: Encoding,
) -> Option<Arc<dyn BlocksCompactor>> {
    let key = match encoding {
        Encoding::Xor2 => "xor2",
        _ => "xor",
    };
    provider
        .compactors
        .get(key)
        .cloned()
        .map(|c| c as Arc<dyn BlocksCompactor>)
}

pub fn make_block_meta_for_test(
    id: Ulid,
    min_time: i64,
    max_time: i64,
    labels: BTreeMap<String, String>,
) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: mimir_storage::shipper::ThanosMeta {
            labels,
            ..Default::default()
        },
    }
}

pub fn compactor_ranges(compactor: &dyn BlocksCompactor) -> Vec<i64> {
    let _ = compactor;
    Vec::new()
}
