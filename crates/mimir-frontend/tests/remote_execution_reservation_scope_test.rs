#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/remote_execution_reservation_scope_test.go.

use std::sync::Arc;

use parking_lot::Mutex;

use mimir_frontend::querymiddleware::remote_execution_reservation_scope::{
    RemoteExecutionReservation, RemoteExecutionReservationScope, ERR_SCOPE_CLOSED, ERR_SCOPE_SEALED,
};

struct CloseCountingReservation {
    closes: Mutex<usize>,
    aborted: Mutex<bool>,
}

impl RemoteExecutionReservation for CloseCountingReservation {
    fn close(&self, aborted: bool) {
        *self.closes.lock() += 1;
        *self.aborted.lock() = aborted;
    }
}

// Upstream: pkg/frontend/querymiddleware/remote_execution_reservation_scope_test.go::TestRemoteExecutionReservationScope_SealAndReserveCountsRegisteredGroups
#[test]
fn test_remote_execution_reservation_scope_seal_and_reserve_counts_registered_groups() {
    for aborted in [false, true] {
        let scope = RemoteExecutionReservationScope::new();
        let first = scope.register().expect("first registration");
        let second = scope.register().expect("second registration");
        let reservation = Arc::new(CloseCountingReservation {
            closes: Mutex::new(0),
            aborted: Mutex::new(false),
        });
        let mut calls = 0;
        let new_reservation = |groups: usize| {
            calls += 1;
            assert_eq!(groups, 2);
            Some(reservation.clone() as Arc<dyn RemoteExecutionReservation>)
        };
        let reserved = first.seal_and_reserve(new_reservation);
        assert!(Arc::ptr_eq(
            reserved.as_ref().expect("reservation"),
            &(reservation.clone() as Arc<dyn RemoteExecutionReservation>)
        ));
        assert!(second
            .seal_and_reserve(|_| panic!("must not create a second reservation"))
            .is_some());
        assert_eq!(calls, 1);
        assert_eq!(scope.register().err().as_deref(), Some(ERR_SCOPE_SEALED));
        scope.close(aborted);
        assert_eq!(*reservation.closes.lock(), 1);
        assert_eq!(*reservation.aborted.lock(), aborted);
    }
}

// Upstream: pkg/frontend/querymiddleware/remote_execution_reservation_scope_test.go::TestRemoteExecutionReservationScope_SealAndReserveAfterClose
#[test]
fn test_remote_execution_reservation_scope_seal_and_reserve_after_close() {
    let scope = RemoteExecutionReservationScope::new();
    let group = scope.register().expect("registration");
    scope.close(false);
    assert_eq!(scope.register().err().as_deref(), Some(ERR_SCOPE_CLOSED));
    assert!(group
        .seal_and_reserve(|_| panic!("closed scope must not create a reservation"))
        .is_none());
}
