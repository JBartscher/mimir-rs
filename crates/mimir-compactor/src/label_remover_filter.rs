//! Label-remover metadata filter.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/label_remover_filter.go

use std::collections::HashMap;

use prometheus::GaugeVec;
use ulid::Ulid;

use mimir_storage::shipper::BlockMeta;
use mimir_storage::tsdb_blocks::block::fetcher::{MetaFetcherError, MetadataFilter};

/// MetadataFilter that removes the configured labels from every block's
/// Thanos external labels.
pub struct LabelRemoverFilter {
    labels: Vec<String>,
}

impl LabelRemoverFilter {
    pub fn new(labels: Vec<String>) -> Self {
        Self { labels }
    }

    pub fn labels(&self) -> &[String] {
        &self.labels
    }
}

#[async_trait::async_trait]
impl MetadataFilter for LabelRemoverFilter {
    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        _synced: &GaugeVec,
    ) -> Result<(), MetaFetcherError> {
        for meta in metas.values_mut() {
            for label in &self.labels {
                meta.thanos.labels.remove(label);
            }
        }
        Ok(())
    }
}
