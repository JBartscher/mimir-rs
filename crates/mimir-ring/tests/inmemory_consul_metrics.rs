#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/dskit/kv/{client.go,consul/mock.go,consul/client.go}.
//! A separate test binary ensures this is the first in-memory client in the process.

use std::sync::Arc;

use mimir_config::ingester::KVStoreConfig;
use mimir_ring::kv::{
    build_kv_client, registerer_with_kv_name, CasCallbackError, CasOutcome, KvError, Registerer,
    StringCodec,
};
use prometheus::{Encoder, Registry, TextEncoder};

#[tokio::test]
async fn shared_inmemory_cas_uses_first_consul_registerer() {
    let cfg = KVStoreConfig {
        store: "inmemory".into(),
        prefix: String::new(),
        ..Default::default()
    };
    let registry = Registry::new();
    let reg = Registerer::new(&registry).wrap_with_prefix("cortex_");
    let first_reg = registerer_with_kv_name(Some(&reg), "first");
    let second_reg = registerer_with_kv_name(Some(&reg), "second");
    let first = build_kv_client(&cfg, Arc::new(StringCodec), None, first_reg.as_ref()).unwrap();
    let second = build_kv_client(&cfg, Arc::new(StringCodec), None, second_reg.as_ref()).unwrap();

    first
        .cas(
            "ring",
            Box::new(|_| Ok(CasOutcome::Update(Box::new(String::from("value"))))),
        )
        .await
        .unwrap();
    second
        .cas(
            "ring",
            Box::new(|value| {
                assert_eq!(value.unwrap().downcast_ref::<String>().unwrap(), "value");
                Ok(CasOutcome::NoChange)
            }),
        )
        .await
        .unwrap();
    second
        .cas(
            "ring",
            Box::new(|_| {
                Err(CasCallbackError::fatal(KvError::OperationAborted(
                    "stop".into(),
                )))
            }),
        )
        .await
        .unwrap_err();
    first.get("ring").await.unwrap();

    let mut output = Vec::new();
    TextEncoder::new()
        .encode(&registry.gather(), &mut output)
        .unwrap();
    let output = String::from_utf8(output).unwrap();
    let counts: Vec<_> = output
        .lines()
        .filter(|l| l.starts_with("cortex_consul_request_duration_seconds_count"))
        .collect();
    assert_eq!(
        counts,
        [
            r#"cortex_consul_request_duration_seconds_count{kv_name="first",operation="CAS loop",status_code="200"} 2"#,
            r#"cortex_consul_request_duration_seconds_count{kv_name="first",operation="CAS loop",status_code="500"} 1"#,
        ]
    );
    assert!(output.contains(r#"cortex_kv_request_duration_seconds_count{kv_name="second",operation="CAS",role="primary",status_code="200",type="inmemory"} 2"#));
}
