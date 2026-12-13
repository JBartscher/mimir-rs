//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/selectors/extend_range_vector.go.

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{Error, FPoint, FPointRingBuffer};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum UndoAction {
    #[default]
    None,
    Removed,
    Replaced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ExtendedPointsMode {
    #[default]
    Anchored,
    Smoothed,
    SmoothedCounter,
}

#[derive(Clone, Debug)]
pub struct RevertibleExtendedPointsState {
    pub first: FPoint,
    pub last: FPoint,
    pub excluded_trailing: Vec<FPoint>,
    pub excluded_first: FPoint,
    pub restore_excluded_first: bool,
    pub undo_tail_modifications: UndoAction,
    pub undo_head_modifications: UndoAction,
    mode: ExtendedPointsMode,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl RevertibleExtendedPointsState {
    pub fn new(mode: ExtendedPointsMode, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            first: FPoint::default(),
            last: FPoint::default(),
            excluded_trailing: Vec::new(),
            excluded_first: FPoint::default(),
            restore_excluded_first: false,
            undo_tail_modifications: UndoAction::None,
            undo_head_modifications: UndoAction::None,
            mode,
            tracker,
        }
    }

    pub fn apply_boundary_mutations(
        &mut self,
        buffer: &mut FPointRingBuffer,
        range_start: i64,
        range_end: i64,
        extended_range_end: i64,
    ) -> Result<(), Error> {
        if buffer.count() == 0 {
            return Ok(());
        }

        while buffer.count() > 1 && buffer.point_at(1).t <= range_start {
            self.excluded_first = buffer.point_at(0);
            self.restore_excluded_first = true;
            buffer.remove_first();
        }

        self.first = buffer.point_at(0);

        while buffer.count() > 1 {
            let last = buffer.last();
            let second_last = buffer.point_at(buffer.count() - 2);
            if second_last.t < range_end && last.t <= extended_range_end {
                break;
            }
            self.excluded_trailing.push(last);
            buffer.remove_last();
        }

        self.last = buffer.last();
        if self.last.t > extended_range_end {
            self.excluded_trailing.push(self.last);
            buffer.remove_last();
            if buffer.count() == 0 {
                return Ok(());
            }
            self.last = buffer.last();
        }

        if buffer.count() == 1 && self.first.t <= range_start {
            self.excluded_first = self.first;
            self.restore_excluded_first = true;
            buffer.remove_first();
            return Ok(());
        }

        if self.first.t > range_start {
            buffer.append_at_start(FPoint::new(range_start, self.first.f), &self.tracker)?;
            self.undo_head_modifications = UndoAction::Removed;
        } else if self.first.t < range_start {
            let mut boundary_value = self.first.f;
            if self.mode != ExtendedPointsMode::Anchored {
                let point_after = buffer.point_at(1);
                boundary_value = interpolate(
                    self.first,
                    point_after,
                    range_start,
                    self.mode == ExtendedPointsMode::SmoothedCounter,
                );
            }
            buffer.replace_first(FPoint::new(range_start, boundary_value), &self.tracker)?;
            self.undo_head_modifications = UndoAction::Replaced;
        }

        if self.last.t < range_end {
            buffer.append(FPoint::new(range_end, self.last.f), &self.tracker)?;
            self.undo_tail_modifications = UndoAction::Removed;
        } else if self.last.t > range_end {
            let mut boundary_value = self.last.f;
            if self.mode != ExtendedPointsMode::Anchored {
                let point_before = buffer.point_at(buffer.count() - 2);
                boundary_value = interpolate(
                    point_before,
                    self.last,
                    range_end,
                    self.mode == ExtendedPointsMode::SmoothedCounter,
                );
            }
            buffer.replace_last(FPoint::new(range_end, boundary_value), &self.tracker)?;
            self.undo_tail_modifications = UndoAction::Replaced;
        }
        Ok(())
    }

    pub fn undo_changes(&mut self, buffer: &mut FPointRingBuffer) -> Result<(), Error> {
        match self.undo_tail_modifications {
            UndoAction::None => {}
            UndoAction::Removed => buffer.remove_last(),
            UndoAction::Replaced => buffer.replace_last(self.last, &self.tracker)?,
        }
        match self.undo_head_modifications {
            UndoAction::None => {}
            UndoAction::Removed => buffer.remove_first(),
            UndoAction::Replaced => buffer.replace_first(self.first, &self.tracker)?,
        }
        for point in self.excluded_trailing.iter().rev() {
            buffer.append(*point, &self.tracker)?;
        }
        if self.restore_excluded_first {
            buffer.append_at_start(self.excluded_first, &self.tracker)?;
        }
        self.reset();
        Ok(())
    }

    pub fn reset(&mut self) {
        self.undo_head_modifications = UndoAction::None;
        self.undo_tail_modifications = UndoAction::None;
        self.excluded_trailing.clear();
        self.restore_excluded_first = false;
    }
}

pub fn interpolate(p1: FPoint, p2: FPoint, t: i64, is_counter: bool) -> f64 {
    let mut y1 = p1.f;
    let y2 = p2.f;
    if is_counter && y2 < y1 {
        y1 = 0.0;
    }
    y1 + (y2 - y1) * (t - p1.t) as f64 / (p2.t - p1.t) as f64
}
