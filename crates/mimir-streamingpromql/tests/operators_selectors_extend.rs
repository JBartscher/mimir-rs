#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/selectors/extend_range_vector_test.go::TestRevertibleExtendedPointsUtilityUndoModifications
// Upstream: pkg/streamingpromql/operators/selectors/extend_range_vector_test.go::TestRevertibleExtendedPointsUtilityReset

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::selectors::extend_range_vector::{
    ExtendedPointsMode, RevertibleExtendedPointsState,
};
use mimir_streamingpromql::types::{FPoint, FPointRingBuffer};

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn original() -> Vec<FPoint> {
    vec![
        FPoint::new(10, 20.0),
        FPoint::new(20, 30.0),
        FPoint::new(30, 40.0),
        FPoint::new(40, 60.0),
    ]
}

fn buffer_points(buffer: &mut FPointRingBuffer) -> Vec<FPoint> {
    buffer
        .view_all(None)
        .copy_points_untracked()
        .expect("copy points")
}

fn state_with(
    mode: ExtendedPointsMode,
    f: impl FnOnce(&mut RevertibleExtendedPointsState),
) -> RevertibleExtendedPointsState {
    let mut state = RevertibleExtendedPointsState::new(mode, tracker());
    f(&mut state);
    state
}

#[test]
fn revertible_extended_points_undo_modifications() {
    let mut state = state_with(ExtendedPointsMode::Anchored, |_| {});
    let mut buffer = FPointRingBuffer::new(tracker());
    buffer
        .use_points(original(), &tracker())
        .expect("use points");
    state.undo_changes(&mut buffer).expect("undo");
    assert_eq!(buffer_points(&mut buffer), original());
    state.undo_changes(&mut buffer).expect("idempotent undo");
    assert_eq!(buffer_points(&mut buffer), original());

    let mut state = state_with(ExtendedPointsMode::Anchored, |state| {
        state.undo_tail_modifications =
            mimir_streamingpromql::operators::selectors::UndoAction::Removed;
    });
    let mut buffer = FPointRingBuffer::new(tracker());
    buffer
        .use_points(original(), &tracker())
        .expect("use points");
    state.undo_changes(&mut buffer).expect("undo");
    assert_eq!(buffer_points(&mut buffer), original()[..3].to_vec());

    let mut state = state_with(ExtendedPointsMode::Anchored, |state| {
        state.undo_tail_modifications =
            mimir_streamingpromql::operators::selectors::UndoAction::Replaced;
        state.last = FPoint::new(50, 70.0);
    });
    let mut buffer = FPointRingBuffer::new(tracker());
    buffer
        .use_points(original(), &tracker())
        .expect("use points");
    state.undo_changes(&mut buffer).expect("undo");
    assert_eq!(
        buffer_points(&mut buffer),
        vec![
            FPoint::new(10, 20.0),
            FPoint::new(20, 30.0),
            FPoint::new(30, 40.0),
            FPoint::new(50, 70.0),
        ]
    );

    let mut state = state_with(ExtendedPointsMode::Anchored, |state| {
        state.undo_head_modifications =
            mimir_streamingpromql::operators::selectors::UndoAction::Removed;
    });
    let mut buffer = FPointRingBuffer::new(tracker());
    buffer
        .use_points(original(), &tracker())
        .expect("use points");
    state.undo_changes(&mut buffer).expect("undo");
    assert_eq!(buffer_points(&mut buffer), original()[1..].to_vec());

    let mut state = state_with(ExtendedPointsMode::Anchored, |state| {
        state.undo_head_modifications =
            mimir_streamingpromql::operators::selectors::UndoAction::Replaced;
        state.first = FPoint::new(5, 70.0);
    });
    let mut buffer = FPointRingBuffer::new(tracker());
    buffer
        .use_points(original(), &tracker())
        .expect("use points");
    state.undo_changes(&mut buffer).expect("undo");
    assert_eq!(
        buffer_points(&mut buffer),
        vec![
            FPoint::new(5, 70.0),
            FPoint::new(20, 30.0),
            FPoint::new(30, 40.0),
            FPoint::new(40, 60.0),
        ]
    );

    let mut state = state_with(ExtendedPointsMode::Anchored, |state| {
        state.restore_excluded_first = true;
        state.excluded_first = FPoint::new(5, 70.0);
    });
    let mut buffer = FPointRingBuffer::new(tracker());
    buffer
        .use_points(original(), &tracker())
        .expect("use points");
    state.undo_changes(&mut buffer).expect("undo");
    assert_eq!(
        buffer_points(&mut buffer),
        vec![
            FPoint::new(5, 70.0),
            FPoint::new(10, 20.0),
            FPoint::new(20, 30.0),
            FPoint::new(30, 40.0),
            FPoint::new(40, 60.0),
        ]
    );

    let mut state = state_with(ExtendedPointsMode::Anchored, |state| {
        state.excluded_trailing = vec![FPoint::new(100, 7000.0)];
    });
    let mut buffer = FPointRingBuffer::new(tracker());
    buffer
        .use_points(original(), &tracker())
        .expect("use points");
    state.undo_changes(&mut buffer).expect("undo");
    assert_eq!(
        buffer_points(&mut buffer),
        vec![
            FPoint::new(10, 20.0),
            FPoint::new(20, 30.0),
            FPoint::new(30, 40.0),
            FPoint::new(40, 60.0),
            FPoint::new(100, 7000.0),
        ]
    );

    let mut state = state_with(ExtendedPointsMode::Anchored, |state| {
        state.restore_excluded_first = true;
        state.excluded_first = FPoint::new(5, 70.0);
        state.excluded_trailing = vec![FPoint::new(100, 7000.0)];
        state.undo_head_modifications =
            mimir_streamingpromql::operators::selectors::UndoAction::Replaced;
        state.first = FPoint::new(8, 80.0);
        state.undo_tail_modifications =
            mimir_streamingpromql::operators::selectors::UndoAction::Replaced;
        state.last = FPoint::new(50, 70.0);
    });
    let mut buffer = FPointRingBuffer::new(tracker());
    buffer
        .use_points(original(), &tracker())
        .expect("use points");
    state.undo_changes(&mut buffer).expect("undo");
    assert_eq!(
        buffer_points(&mut buffer),
        vec![
            FPoint::new(5, 70.0),
            FPoint::new(8, 80.0),
            FPoint::new(20, 30.0),
            FPoint::new(30, 40.0),
            FPoint::new(50, 70.0),
            FPoint::new(100, 7000.0),
        ]
    );
}

#[test]
fn revertible_extended_points_reset() {
    for configure in [
        (|_: &mut RevertibleExtendedPointsState| {}) as fn(&mut RevertibleExtendedPointsState),
        |state| {
            state.undo_tail_modifications =
                mimir_streamingpromql::operators::selectors::UndoAction::Removed;
        },
        |state| {
            state.undo_tail_modifications =
                mimir_streamingpromql::operators::selectors::UndoAction::Replaced;
            state.last = FPoint::new(50, 70.0);
        },
        |state| {
            state.undo_head_modifications =
                mimir_streamingpromql::operators::selectors::UndoAction::Removed;
        },
        |state| {
            state.undo_head_modifications =
                mimir_streamingpromql::operators::selectors::UndoAction::Replaced;
            state.first = FPoint::new(5, 70.0);
        },
        |state| {
            state.restore_excluded_first = true;
            state.excluded_first = FPoint::new(5, 70.0);
        },
        |state| {
            state.excluded_trailing = vec![FPoint::new(100, 7000.0)];
        },
    ] {
        let mut state = state_with(ExtendedPointsMode::Anchored, configure);
        state.reset();
        let mut buffer = FPointRingBuffer::new(tracker());
        buffer
            .use_points(original(), &tracker())
            .expect("use points");
        state.undo_changes(&mut buffer).expect("undo");
        assert_eq!(buffer_points(&mut buffer), original());
    }
}
