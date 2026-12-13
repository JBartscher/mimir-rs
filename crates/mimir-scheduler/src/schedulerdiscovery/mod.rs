//! Service discovery for query-scheduler replicas.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/schedulerdiscovery/config.go,
//! discovery.go and ring.go.

pub mod config;
pub mod discovery;
pub mod ring;

pub use config::{
    Config, Mode, ModeDNS, ModeFlagName, ModeRing, MODE_DNS, MODE_FLAG_NAME, MODE_RING,
};
pub use discovery::{
    new, new_with_memberlist, new_with_memberlist_and_registry, Instance, New, Notifications,
};
pub use ring::{
    new_ring_client, new_ring_lifecycler, NewRingClient, NewRingClientWithMemberlist,
    NewRingLifecycler, NewRingLifecyclerWithMemberlist, RingConfig, RingConfigError,
};

#[cfg(test)]
mod test_support {
    use super::{Instance, Notifications};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

    pub struct Events(UnboundedSender<(&'static str, Instance)>);
    pub type Receiver = UnboundedReceiver<(&'static str, Instance)>;

    impl Notifications for Events {
        fn instance_added(&self, instance: Instance) {
            self.0.send(("add", instance)).unwrap();
        }
        fn instance_removed(&self, instance: Instance) {
            self.0.send(("remove", instance)).unwrap();
        }
        fn instance_changed(&self, instance: Instance) {
            self.0.send(("change", instance)).unwrap();
        }
    }

    pub fn events() -> (Arc<Events>, Receiver) {
        let (tx, rx) = mpsc::unbounded_channel();
        (Arc::new(Events(tx)), rx)
    }

    pub async fn expect(rx: &mut Receiver, event: &str, address: &str, in_use: bool) {
        let (kind, instance) = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (kind, instance.address.as_str(), instance.in_use),
            (event, address, in_use)
        );
    }
}
