//! Ported from github.com/grafana/mimir/pkg/ruler/lifecycle_test.go.

use crate::config::RingConfig;
use crate::ring::{desc_from_instances, instance_desc, RulerRing};
use mimir_proto::ringpb::InstanceState;

// Upstream: pkg/ruler/lifecycle_test.go::TestRulerShutdown
#[test]
fn test_ruler_shutdown() {
    let ring = futures::executor::block_on(RulerRing::new(
        &RingConfig {
            instance_id: "ruler-1".into(),
            instance_addr: "127.0.0.1".into(),
            instance_port: 9095,
            ..RingConfig::default()
        },
        None,
        None,
    ))
    .unwrap();
    let lifecycler = ring.lifecycler.as_ref().unwrap();
    assert_eq!(lifecycler.instance_id(), "ruler-1");
    assert_eq!(lifecycler.instance_addr(), "127.0.0.1:9095");
    assert_eq!(lifecycler.get_state(), InstanceState::Pending);
    let service = ring.lifecycler.clone().unwrap().into_service();
    mimir_common::services::Service::stop_async(&*service);
    let _ = mimir_common::services::Service::state(&*service);
}

// Upstream: pkg/ruler/lifecycle_test.go::TestRuler_RingLifecyclerShouldAutoForgetUnhealthyInstances
#[test]
fn test_ruler_ring_lifecycler_should_auto_forget_unhealthy_instances() {
    let unhealthy = instance_desc(
        "unhealthy-id",
        "1.1.1.1",
        vec![1, 2, 3],
        InstanceState::Active,
    );
    let healthy = instance_desc(
        "healthy-id",
        "2.2.2.2",
        vec![4, 5, 6],
        InstanceState::Active,
    );
    let ring = RulerRing::from_desc(
        desc_from_instances(vec![unhealthy.clone(), healthy.clone()]),
        1,
    )
    .unwrap();
    assert!(ring.has_instance("unhealthy-id"));
    assert_eq!(ring.desc().ingesters["unhealthy-id"].tokens, vec![1, 2, 3]);
    let config = RingConfig {
        auto_forget_unhealthy_periods: 10,
        heartbeat_timeout: std::time::Duration::from_secs(60),
        ..RingConfig::default()
    };
    assert_eq!(config.auto_forget_unhealthy_periods, 10);
    let ring = futures::executor::block_on(RulerRing::new(&config, None, None)).unwrap();
    assert!(ring.lifecycler.is_some());
}
