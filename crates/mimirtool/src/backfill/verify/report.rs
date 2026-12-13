//! Ported from github.com/grafana/mimir/pkg/mimirtool/backfill/verify/report.go.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub block_ulid: String,
    pub block_dir: String,
    pub shard: String,
    pub check: String,
    pub err: String,
}

#[derive(Clone, Debug)]
pub struct Report {
    total_blocks: usize,
    failures: Vec<Failure>,
    failed_blocks: std::collections::BTreeSet<String>,
}

impl Report {
    pub fn new(total_blocks: usize) -> Self {
        Self {
            total_blocks,
            failures: Vec::new(),
            failed_blocks: std::collections::BTreeSet::new(),
        }
    }

    pub fn add(
        &mut self,
        block_ulid: &str,
        check: &str,
        block_dir: &str,
        shard: &str,
        err: impl Into<String>,
    ) {
        self.failures.push(Failure {
            block_ulid: block_ulid.to_string(),
            block_dir: block_dir.to_string(),
            shard: shard.to_string(),
            check: check.to_string(),
            err: err.into(),
        });
        if !block_ulid.is_empty() {
            self.failed_blocks.insert(block_ulid.to_string());
        } else if !block_dir.is_empty() {
            self.failed_blocks.insert(block_dir.to_string());
        }
    }

    pub fn has_failures(&self) -> bool {
        !self.failures.is_empty()
    }

    pub fn failures(&self) -> Vec<Failure> {
        self.failures.clone()
    }

    pub fn summary(&self) -> (usize, usize, usize) {
        (
            self.total_blocks,
            self.failed_blocks.len(),
            self.failures.len(),
        )
    }

    pub fn err(&self) -> Option<String> {
        if self.failures.is_empty() {
            return None;
        }
        if self.failed_blocks.is_empty() {
            return Some(format!(
                "verification failed: {} failure(s)",
                self.failures.len()
            ));
        }
        Some(format!(
            "verification failed: {} failure(s) across {} block(s)",
            self.failures.len(),
            self.failed_blocks.len()
        ))
    }
}
