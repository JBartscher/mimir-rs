//! Ported from github.com/grafana/mimir/pkg/compactor/job_sorting.go

use std::cmp::Ordering;

pub use crate::config::{COMPACTION_ORDER_NEWEST_FIRST, COMPACTION_ORDER_OLDEST_FIRST};
use crate::job::Job;

pub type JobsOrderFunc = fn(Vec<Job>) -> Vec<Job>;

pub fn get_jobs_order_function(name: &str) -> Option<JobsOrderFunc> {
    match name {
        COMPACTION_ORDER_NEWEST_FIRST => Some(sort_jobs_by_newest_blocks_first),
        COMPACTION_ORDER_OLDEST_FIRST => Some(sort_jobs_by_smallest_range_oldest_blocks_first),
        _ => None,
    }
}

pub fn sort_jobs_by_smallest_range_oldest_blocks_first(mut jobs: Vec<Job>) -> Vec<Job> {
    jobs.sort_by(compare_smallest_range_oldest);
    jobs
}

pub fn sort_jobs_by_newest_blocks_first(mut jobs: Vec<Job>) -> Vec<Job> {
    jobs.sort_by(compare_newest);
    jobs
}

fn compare_smallest_range_oldest(a: &Job, b: &Job) -> Ordering {
    if a.use_splitting() != b.use_splitting() {
        return if a.use_splitting() {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }

    // Don't check length for splitting jobs: we want the oldest split blocks
    // first, regardless of their length.
    if !a.use_splitting() || !b.use_splitting() {
        let a_len = a.max_time().saturating_sub(a.min_time());
        let b_len = b.max_time().saturating_sub(b.min_time());
        let by_len = a_len.cmp(&b_len);
        if by_len != Ordering::Equal {
            return by_len;
        }
    }

    let by_min = a.min_time().cmp(&b.min_time());
    if by_min != Ordering::Equal {
        return by_min;
    }

    a.key().cmp(b.key())
}

fn compare_newest(a: &Job, b: &Job) -> Ordering {
    let a_max = a.max_time();
    let b_max = b.max_time();
    if a_max != b_max {
        return b_max.cmp(&a_max);
    }

    let a_len = a_max.saturating_sub(a.min_time());
    let b_len = b_max.saturating_sub(b.min_time());
    if a_len != b_len {
        return a_len.cmp(&b_len);
    }

    a.key().cmp(b.key())
}
