//! Query-scheduler service discovery.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/schedulerdiscovery/discovery.go

use std::collections::BTreeSet;
use std::future::Future;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use mimir_common::services::{basic_service, ManagedBasicService, Service, ServiceError, State};
use mimir_ring::dns::{go_ip_string, join_host_port, split_host_port};
use prometheus::Registry;

use super::config::{Config, MODE_DNS, MODE_RING};
use super::ring::new_ring_service;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Instance {
    pub address: String,
    pub in_use: bool,
}

impl Instance {
    pub fn equal(&self, other: &Self) -> bool {
        self.address == other.address && self.in_use == other.in_use
    }
}

pub trait Notifications: Send + Sync {
    fn instance_added(&self, instance: Instance);
    fn instance_removed(&self, instance: Instance);
    fn instance_changed(&self, instance: Instance);
}

pub struct DiscoveryService {
    service: Arc<ManagedBasicService>,
}

impl DiscoveryService {
    pub(crate) fn new(service: Arc<ManagedBasicService>) -> Self {
        Self { service }
    }
}

impl Service for DiscoveryService {
    fn service_name(&self) -> String {
        self.service.service_name()
    }

    fn start_async(
        &self,
        parent_ctx: mimir_common::services::ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.start_async(parent_ctx)
    }

    fn await_running(&self) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running()
    }

    fn await_running_ctx(
        &self,
        ctx: mimir_common::services::ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running_ctx(ctx)
    }

    fn stop_async(&self) {
        self.service.stop_async();
    }

    fn await_terminated(&self) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated()
    }

    fn await_terminated_ctx(
        &self,
        ctx: mimir_common::services::ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated_ctx(ctx)
    }

    fn failure_case(&self) -> Option<ServiceError> {
        self.service.failure_case()
    }

    fn state(&self) -> State {
        self.service.state()
    }

    fn add_listener(
        &self,
        listener: Arc<dyn mimir_common::services::Listener>,
    ) -> mimir_common::services::ListenerHandle {
        self.service.add_listener(listener)
    }
}

/// Mirrors schedulerdiscovery.New: ring mode when configured, DNS otherwise.
pub fn new(
    cfg: Config,
    scheduler_address: String,
    lookup_period: Duration,
    component: String,
    receiver: Arc<dyn Notifications>,
) -> Result<DiscoveryService, String> {
    new_with_memberlist(
        cfg,
        None,
        scheduler_address,
        lookup_period,
        component,
        receiver,
    )
}

pub fn new_with_memberlist(
    cfg: Config,
    memberlist_kv: Option<Arc<mimir_ring::kv::memberlist::MemberlistKv>>,
    scheduler_address: String,
    lookup_period: Duration,
    component: String,
    receiver: Arc<dyn Notifications>,
) -> Result<DiscoveryService, String> {
    new_with_memberlist_and_registry(
        cfg,
        memberlist_kv,
        scheduler_address,
        lookup_period,
        component,
        receiver,
        None,
    )
}

pub fn new_with_memberlist_and_registry(
    cfg: Config,
    memberlist_kv: Option<Arc<mimir_ring::kv::memberlist::MemberlistKv>>,
    scheduler_address: String,
    lookup_period: Duration,
    component: String,
    receiver: Arc<dyn Notifications>,
    registry: Option<&Registry>,
) -> Result<DiscoveryService, String> {
    debug_assert!(
        cfg.service_discovery_mode == MODE_DNS || cfg.service_discovery_mode == MODE_RING
    );
    if cfg.service_discovery_mode == MODE_RING {
        return new_ring_service(
            cfg,
            memberlist_kv,
            format!("{component}-query-scheduler-client"),
            receiver,
            registry,
        );
    }
    new_dns_service(
        &scheduler_address,
        lookup_period,
        receiver,
        |host| async move {
            Ok(tokio::net::lookup_host((host, 0))
                .await?
                .map(|addr| addr.ip())
                .collect())
        },
    )
}

/// Upstream Go name, kept for compatibility.
#[allow(non_snake_case)]
pub fn New(
    cfg: Config,
    scheduler_address: String,
    lookup_period: Duration,
    component: String,
    receiver: Arc<dyn Notifications>,
) -> Result<DiscoveryService, String> {
    new(cfg, scheduler_address, lookup_period, component, receiver)
}

fn parse_target(target: &str) -> Result<(String, String), String> {
    const DEFAULT_PORT: &str = "443";
    if target.is_empty() {
        return Err("missing address".into());
    }
    if target.parse::<IpAddr>().is_ok() {
        return Ok((target.into(), DEFAULT_PORT.into()));
    }
    if let Some((host, port)) = split_host_port(target) {
        return Ok((
            if host.is_empty() { "localhost" } else { host }.into(),
            if port.is_empty() { DEFAULT_PORT } else { port }.into(),
        ));
    }
    split_host_port(&format!("{target}:{DEFAULT_PORT}"))
        .map(|(host, port)| (host.into(), port.into()))
        .ok_or_else(|| format!("invalid target address {target}"))
}

fn new_dns_service<F, Fut>(
    target: &str,
    lookup_period: Duration,
    receiver: Arc<dyn Notifications>,
    lookup: F,
) -> Result<DiscoveryService, String>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = std::io::Result<Vec<IpAddr>>> + Send,
{
    let (host, port) = parse_target(target)?;
    let lookup = Arc::new(lookup);
    let service = basic_service(
        None,
        Some(Box::new(move |ctx| {
            let (host, port) = (host.clone(), port.clone());
            let lookup = lookup.clone();
            let receiver = receiver.clone();
            Box::pin(async move {
                if let Ok(ip) = host.parse::<IpAddr>() {
                    let address = match ip {
                        IpAddr::V6(ip) if ip.to_ipv4_mapped().is_none() => {
                            format!("[{host}]:{port}")
                        }
                        _ => format!("{host}:{port}"),
                    };
                    receiver.instance_added(Instance {
                        address,
                        in_use: true,
                    });
                    ctx.canceled().await;
                    return Ok(());
                }
                let mut previous = BTreeSet::new();
                loop {
                    let ips = tokio::select! {
                        _ = ctx.canceled() => return Ok(()),
                        result = lookup(host.clone()) => match result {
                            Ok(ips) => ips,
                            Err(err) => {
                                tracing::warn!(%err, "failed DNS A record lookup");
                                Vec::new()
                            }
                        }
                    };
                    let current: BTreeSet<_> = ips
                        .into_iter()
                        .map(|ip| join_host_port(&go_ip_string(&ip), &port))
                        .collect();
                    for address in previous.difference(&current) {
                        receiver.instance_removed(Instance {
                            address: address.clone(),
                            in_use: true,
                        });
                    }
                    for address in current.difference(&previous) {
                        receiver.instance_added(Instance {
                            address: address.clone(),
                            in_use: true,
                        });
                    }
                    previous = current;
                    tokio::select! {
                        _ = ctx.canceled() => return Ok(()),
                        _ = tokio::time::sleep(lookup_period) => {}
                    }
                }
            })
        })),
        None,
    );
    Ok(DiscoveryService::new(service))
}

#[cfg(test)]
mod tests {
    use super::super::test_support::{events, expect};
    use super::*;
    use mimir_common::services::{
        start_and_await_running, stop_and_await_terminated, ServiceContext,
    };
    use std::io;

    #[test]
    fn grpc_resolver_target_syntax() {
        for (target, host, port) in [
            ("sched.test", "sched.test", "443"),
            ("sched.test:grpc", "sched.test", "grpc"),
            ("127.0.0.1", "127.0.0.1", "443"),
            ("[::1]:", "::1", "443"),
            ("::1", "::1", "443"),
            ("[::1]", "::1", "443"),
            (":9095", "localhost", "9095"),
            (":", "localhost", "443"),
        ] {
            assert_eq!(
                parse_target(target).unwrap(),
                (host.to_string(), port.to_string())
            );
        }
        assert_eq!(parse_target("").unwrap_err(), "missing address");
        assert_eq!(
            parse_target("[::1").unwrap_err(),
            "invalid target address [::1"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dns_reports_address_deltas_and_clears_failed_lookup() {
        let (receiver, mut rx) = events();
        let lookups = parking_lot::Mutex::new(
            [
                Ok(vec!["192.0.2.1", "192.0.2.1", "2001:db8::1"]),
                Ok(vec!["192.0.2.2", "2001:db8::1"]),
                Err(io::Error::other("lookup failed")),
            ]
            .into_iter(),
        );
        let service = new_dns_service(
            "sched.test:9095",
            Duration::from_secs(1),
            receiver,
            move |host| {
                assert_eq!(host, "sched.test");
                std::future::ready(
                    lookups
                        .lock()
                        .next()
                        .unwrap()
                        .map(|ips| ips.into_iter().map(|ip| ip.parse().unwrap()).collect()),
                )
            },
        )
        .unwrap();
        let ctx = ServiceContext::background();
        start_and_await_running(ctx.clone(), &service)
            .await
            .unwrap();
        expect(&mut rx, "add", "192.0.2.1:9095", true).await;
        expect(&mut rx, "add", "[2001:db8::1]:9095", true).await;
        expect(&mut rx, "remove", "192.0.2.1:9095", true).await;
        expect(&mut rx, "add", "192.0.2.2:9095", true).await;
        expect(&mut rx, "remove", "192.0.2.2:9095", true).await;
        expect(&mut rx, "remove", "[2001:db8::1]:9095", true).await;
        stop_and_await_terminated(ctx, &service).await.unwrap();
    }

    #[tokio::test]
    async fn dns_factory_resolves_plain_hostname_with_default_port() {
        let (receiver, mut rx) = events();
        let service = new(
            Config::default(),
            "localhost".into(),
            Duration::from_secs(60),
            "test".into(),
            receiver,
        )
        .unwrap();
        let ctx = ServiceContext::background();
        start_and_await_running(ctx.clone(), &service)
            .await
            .unwrap();
        let (op, instance) = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let addr: std::net::SocketAddr = instance.address.parse().unwrap();
        assert_eq!(op, "add");
        assert!(addr.ip().is_loopback());
        assert_eq!(addr.port(), 443);
        assert!(instance.in_use);
        stop_and_await_terminated(ctx, &service).await.unwrap();
    }
}
