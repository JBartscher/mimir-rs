//! Subquery sample-statistics attribution.
//!
//! Mirrors Prometheus's stats.SubqueryConsumer merge logic.

use super::engine::QueryStats;

pub struct Consumer {
    pub start: i64,
    pub interval: i64,
    pub num_steps: usize,
    pub offset: i64,
    pub range: i64,
    pub at_timestamp: Option<i64>,
}

fn child_step_timestamp(child: &QueryStats, step: usize) -> i64 {
    child.start_timestamp + step as i64 * child.interval
}

fn parent_step_timestamp(consumer: &Consumer, step: usize) -> i64 {
    consumer.start + step as i64 * consumer.interval
}

fn consuming_step(consumer: &Consumer, timestamp: i64) -> Option<usize> {
    if consumer.num_steps == 0 {
        return None;
    }
    let mut step = 0usize;
    if timestamp > consumer.start {
        let interval = consumer.interval.max(1);
        step = ((timestamp - consumer.start + interval - 1) / interval) as usize;
    }
    if consumer.range <= 0 {
        return Some(step.min(consumer.num_steps - 1));
    }
    if step >= consumer.num_steps
        || timestamp <= parent_step_timestamp(consumer, step) - consumer.range
    {
        return None;
    }
    Some(step)
}

fn merge_steps_once(
    parent: &mut QueryStats,
    child: &QueryStats,
    child_values: &[i64],
    consumer: &Consumer,
    read: bool,
) {
    for (step, value) in child_values.iter().copied().enumerate() {
        if value == 0 {
            continue;
        }
        if let Some(parent_step) = consuming_step(
            consumer,
            child_step_timestamp(child, step) + consumer.offset,
        ) {
            if read {
                parent.add_samples_read_at_step(parent_step, value);
            } else {
                parent.add_samples_at_step(parent_step, value);
            }
        }
    }
}

fn sum_in_window(child: &QueryStats, values: &[i64], offset: i64, mint: i64, maxt: i64) -> i64 {
    values
        .iter()
        .enumerate()
        .filter(|(step, _)| {
            let timestamp = child_step_timestamp(child, *step) + offset;
            timestamp > mint && timestamp <= maxt
        })
        .map(|(_, value)| *value)
        .sum()
}

pub fn merge_total_samples(parent: &mut QueryStats, child: &QueryStats, consumer: &Consumer) {
    if consumer.num_steps <= 1 {
        parent.add_samples_at_step(0, child.total_samples);
    } else if consumer.range <= 0 {
        merge_steps_once(
            parent,
            child,
            &child.total_samples_per_step,
            consumer,
            false,
        );
    } else if let Some(at) = consumer.at_timestamp {
        let value = sum_in_window(
            child,
            &child.total_samples_per_step,
            consumer.offset,
            at - consumer.range,
            at,
        );
        for step in 0..consumer.num_steps {
            parent.add_samples_at_step(step, value);
        }
    } else {
        let mut sum = 0i64;
        let mut lo = 0usize;
        let mut hi = 0usize;
        for step in 0..consumer.num_steps {
            let maxt = parent_step_timestamp(consumer, step);
            while hi < child.total_samples_per_step.len()
                && child_step_timestamp(child, hi) + consumer.offset <= maxt
            {
                sum += child.total_samples_per_step[hi];
                hi += 1;
            }
            while lo < hi
                && child_step_timestamp(child, lo) + consumer.offset <= maxt - consumer.range
            {
                sum -= child.total_samples_per_step[lo];
                lo += 1;
            }
            parent.add_samples_at_step(step, sum);
        }
    }
}

pub fn merge_samples_read(parent: &mut QueryStats, child: &QueryStats, consumer: &Consumer) {
    if consumer.num_steps <= 1 {
        parent.add_samples_read_at_step(0, child.samples_read);
    } else if let Some(at) = consumer.at_timestamp {
        let value = sum_in_window(
            child,
            &child.samples_read_per_step,
            consumer.offset,
            at - consumer.range,
            at,
        );
        parent.add_samples_read_at_step(0, value);
    } else {
        merge_steps_once(parent, child, &child.samples_read_per_step, consumer, true);
    }
}
