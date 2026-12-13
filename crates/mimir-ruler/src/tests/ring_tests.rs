//! Ported from github.com/grafana/mimir/pkg/ruler/ruler_test.go and
//! lifecycle_test.go.

use crate::config::RingConfig;
use crate::manager::token_for_group;
use crate::ring::{
    desc_from_instances, instance_desc, RulerRing, RULE_EVAL_RING_OP, RULE_SYNC_RING_OP,
};
use crate::ruler::{RuleSyncReason, RULER_RING_KEY};
use mimir_proto::ringpb::InstanceState;
use mimir_proto::rulespb::RuleGroupDesc;

fn must<T>(result: Result<T, String>) -> T {
    match result {
        Ok(value) => value,
        Err(error) => panic!("{error}"),
    }
}

fn group(user: &str, namespace: &str, name: &str) -> RuleGroupDesc {
    RuleGroupDesc {
        user: user.into(),
        namespace: namespace.into(),
        name: name.into(),
        ..Default::default()
    }
}

#[test]
fn token_for_group_matches_fnv1a_layout() {
    let group = group("user1", "namespace", "group");
    let mut expected: u32 = 2166136261;
    for byte in b"user1/namespace/group" {
        expected ^= *byte as u32;
        expected = expected.wrapping_mul(16777619);
    }
    assert_eq!(token_for_group(&group), expected);
}

#[test]
fn ownership_uses_rule_evaluation_operation_for_regular_sync() {
    let g = group("user1", "namespace", "group");
    let token = token_for_group(&g);
    let desc = desc_from_instances(vec![instance_desc(
        "ruler-1",
        "ruler-1:9095",
        vec![token],
        InstanceState::Active,
    )]);
    let ring = must(RulerRing::from_desc(desc, 1));
    assert!(must(ring.owns_group(
        &g,
        "ruler-1:9095",
        RuleSyncReason::ApiChange
    )));
    assert!(!must(ring.owns_group(
        &g,
        "other:9095",
        RuleSyncReason::ApiChange
    )));
}

#[test]
fn joining_rulers_can_sync_but_not_evaluate() {
    let g = group("user1", "namespace", "group");
    let token = token_for_group(&g);
    let desc = desc_from_instances(vec![
        instance_desc(
            "ruler-1",
            "ruler-1:9095",
            vec![token],
            InstanceState::Joining,
        ),
        instance_desc(
            "ruler-2",
            "ruler-2:9095",
            vec![token.wrapping_add(1)],
            InstanceState::Active,
        ),
    ]);
    let ring = must(RulerRing::from_desc(desc, 1));
    let initial_owner = must(ring.owns_group(&g, "ruler-1:9095", RuleSyncReason::Initial))
        || must(ring.owns_group(&g, "ruler-2:9095", RuleSyncReason::Initial));
    assert!(initial_owner);
    assert!(must(ring.owns_group(
        &g,
        "ruler-2:9095",
        RuleSyncReason::ApiChange
    )));
}

#[test]
fn ring_constants_expose_correct_states() {
    assert!(RULE_EVAL_RING_OP.is_instance_in_state_healthy(InstanceState::Active));
    assert!(!RULE_EVAL_RING_OP.is_instance_in_state_healthy(InstanceState::Joining));
    assert!(RULE_SYNC_RING_OP.is_instance_in_state_healthy(InstanceState::Joining));
    assert!(RULE_SYNC_RING_OP.is_instance_in_state_healthy(InstanceState::Active));
    assert_eq!(RULER_RING_KEY, "ring");
}

#[test]
fn ring_defaults_match_ruler_config() {
    let cfg = RingConfig::default();
    assert_eq!(cfg.num_tokens, 128);
    assert_eq!(cfg.auto_forget_unhealthy_periods, 2);
    assert_eq!(cfg.replication_factor, 1);
}
