//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/remote_execution_reservation_scope.go.

use std::sync::{Arc, Weak};

use parking_lot::Mutex;

use super::roundtrip::Context;

pub const ERR_SCOPE_SEALED: &str =
    "remote execution group registered after the reservation scope was sealed";
pub const ERR_SCOPE_CLOSED: &str =
    "remote execution group registered after the reservation scope was closed";

pub trait RemoteExecutionReservation: Send + Sync {
    fn close(&self, aborted: bool);
}

struct ScopeState {
    groups: usize,
    sealed: bool,
    closed: bool,
    reservation: Option<Arc<dyn RemoteExecutionReservation>>,
}

pub struct RemoteExecutionReservationScope {
    state: Mutex<ScopeState>,
}

impl RemoteExecutionReservationScope {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ScopeState {
                groups: 0,
                sealed: false,
                closed: false,
                reservation: None,
            }),
        })
    }

    pub fn register(self: &Arc<Self>) -> Result<RemoteExecutionReservationMember, String> {
        let mut state = self.state.lock();
        if state.closed {
            return Err(ERR_SCOPE_CLOSED.to_string());
        }
        if state.sealed {
            return Err(ERR_SCOPE_SEALED.to_string());
        }
        state.groups += 1;
        Ok(RemoteExecutionReservationMember {
            scope: Arc::downgrade(self),
        })
    }

    pub fn close(&self, aborted: bool) {
        let reservation = {
            let mut state = self.state.lock();
            state.closed = true;
            state.reservation.take()
        };
        if let Some(reservation) = reservation {
            reservation.close(aborted);
        }
    }
}

pub struct RemoteExecutionReservationMember {
    scope: Weak<RemoteExecutionReservationScope>,
}

impl RemoteExecutionReservationMember {
    pub fn seal_and_reserve(
        &self,
        new_reservation: impl FnOnce(usize) -> Option<Arc<dyn RemoteExecutionReservation>>,
    ) -> Option<Arc<dyn RemoteExecutionReservation>> {
        let scope = self.scope.upgrade()?;
        let mut state = scope.state.lock();
        if !state.sealed {
            state.sealed = true;
            if !state.closed {
                state.reservation = new_reservation(state.groups);
            }
        }
        state.reservation.clone()
    }
}

pub fn context_with_remote_execution_reservation_scope(
    ctx: &Context,
    scope: Arc<RemoteExecutionReservationScope>,
) -> Context {
    ctx.clone()
        .with_value("remote_execution_reservation_scope", scope)
}

pub fn remote_execution_reservation_scope_from_context(
    ctx: &Context,
) -> Option<Arc<RemoteExecutionReservationScope>> {
    ctx.value("remote_execution_reservation_scope")
}

pub fn context_with_remote_execution_reservation_member(
    ctx: &Context,
    member: RemoteExecutionReservationMember,
) -> Context {
    ctx.clone()
        .with_value("remote_execution_reservation_member", member)
}

pub fn remote_execution_reservation_member_from_context(
    ctx: &Context,
) -> Option<RemoteExecutionReservationMember> {
    ctx.value::<RemoteExecutionReservationMember>("remote_execution_reservation_member")
        .map(|member| RemoteExecutionReservationMember {
            scope: member.scope.clone(),
        })
}
