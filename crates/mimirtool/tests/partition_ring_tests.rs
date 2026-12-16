#![allow(clippy::unwrap_used)]
use std::time::SystemTime;

use mimir_proto::ringpb::{OwnerState, PartitionRingDesc, PartitionState, PartitionTokenScheme};
use mimir_ring::partition_ring::model::{PartitionDescExt, PartitionRingDescExt};
use mimirtool::commands::partition_ring::{
    new_in_memory_kv, parse_partition_ids, read_ring, update_ring_for_test, AddOwnerCommand,
    AddPartitionCommand, PartitionRingKv, RemoveAllOwnersAndPartitionsCommand, RemoveOwnerCommand,
    RemovePartitionCommand,
};

const DEFAULT_RING_KEY: &str = "ingester-partitions";
const CUSTOM_RING_KEY: &str = "custom-partition-ring";

async fn seed_ring(
    kv: &PartitionRingKv,
    ring_key: &str,
    update: impl FnMut(&mut PartitionRingDesc) + Send + 'static,
) {
    update_ring_for_test(kv, ring_key, update).await.unwrap();
}

fn add_partition(ring: &mut PartitionRingDesc, id: i32, state: PartitionState) {
    ring.add_partition(id, state, SystemTime::now());
}

fn add_owner(ring: &mut PartitionRingDesc, owner_id: &str, state: OwnerState, partition_id: i32) {
    ring.add_or_update_owner(owner_id, state, partition_id, SystemTime::now());
}

fn count_live_partitions_and_owners(ring: &PartitionRingDesc) -> (usize, usize) {
    let partitions = ring
        .partitions
        .values()
        .filter(|partition| partition.state != PartitionState::PartitionDeleted as i32)
        .count();
    let owners = ring
        .owners
        .values()
        .filter(|owner| owner.state != OwnerState::OwnerDeleted as i32)
        .count();
    (partitions, owners)
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/commands/partition_ring_test.go::TestAddPartitionCommand
#[tokio::test]
async fn TestAddPartitionCommand() {
    t_successfully_adds_a_new_partition().await;
    t_adds_a_partition_with_derived_tokens().await;
    t_add_fails_if_partition_already_exists().await;
    t_successfully_adds_a_non_sequential_partition().await;
    t_successfully_adds_multiple_partitions().await;
    t_add_fails_if_any_partition_already_exists_when_adding_multiple().await;
    t_add_partition_operates_on_custom_ring_key().await;
}

async fn t_successfully_adds_a_new_partition() {
    let kv = new_in_memory_kv();
    let cmd = AddPartitionCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        partition_ids: "0".to_string(),
        partition_state: "active".to_string(),
        stdin: "yes\n".to_string(),
        ..Default::default()
    };

    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(ring.has_partition(0), "partition 0 should be added");
    let partition = &ring.partitions[&0];
    assert_eq!(partition.partition_state(), PartitionState::PartitionActive);
    assert!(
        !partition.tokens.is_empty(),
        "partition 0 should be added with active state and tokens"
    );
}

async fn t_adds_a_partition_with_derived_tokens() {
    let kv = new_in_memory_kv();
    let cmd = AddPartitionCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        partition_ids: "0".to_string(),
        partition_state: "active".to_string(),
        derived_tokens: true,
        stdin: "yes\n".to_string(),
    };

    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(ring.has_partition(0));
    let partition = &ring.partitions[&0];
    assert_eq!(partition.partition_state(), PartitionState::PartitionActive);
    assert_eq!(
        partition.token_scheme(),
        PartitionTokenScheme::PartitionTokensSmt512
    );
    assert!(
        partition.tokens.is_empty(),
        "partition 0 should be added with derived tokens and no stored tokens"
    );
}

async fn t_add_fails_if_partition_already_exists() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
    })
    .await;

    let cmd = AddPartitionCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        partition_ids: "0".to_string(),
        partition_state: "active".to_string(),
        stdin: "yes\n".to_string(),
        ..Default::default()
    };
    let err = cmd.run(&kv).await.unwrap_err();
    assert!(err.to_string().contains("partition 0 already exists"));
}

async fn t_successfully_adds_a_non_sequential_partition() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
    })
    .await;

    let cmd = AddPartitionCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        partition_ids: "2".to_string(),
        partition_state: "active".to_string(),
        stdin: "yes\n".to_string(),
        ..Default::default()
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        ring.has_partition(0) && ring.has_partition(2) && !ring.has_partition(1),
        "partition 2 should be added while partition 1 does not exist"
    );
}

async fn t_successfully_adds_multiple_partitions() {
    let kv = new_in_memory_kv();
    let cmd = AddPartitionCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        partition_ids: "0, 1, 2".to_string(),
        partition_state: "active".to_string(),
        stdin: "yes\n".to_string(),
        ..Default::default()
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        ring.has_partition(0) && ring.has_partition(1) && ring.has_partition(2),
        "partitions 0, 1, 2 should all be added"
    );
}

async fn t_add_fails_if_any_partition_already_exists_when_adding_multiple() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 1, PartitionState::PartitionActive);
    })
    .await;

    let cmd = AddPartitionCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        partition_ids: "0,1,2".to_string(),
        partition_state: "active".to_string(),
        stdin: "yes\n".to_string(),
        ..Default::default()
    };
    let err = cmd.run(&kv).await.unwrap_err();
    assert!(err.to_string().contains("partition 1 already exists"));

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        !ring.has_partition(0),
        "partition 0 should not be added when operation fails"
    );
    assert!(ring.has_partition(1), "partition 1 should still exist");
    assert!(
        !ring.has_partition(2),
        "partition 2 should not be added when operation fails"
    );
}

async fn t_add_partition_operates_on_custom_ring_key() {
    let kv = new_in_memory_kv();
    let cmd = AddPartitionCommand {
        ring_key: CUSTOM_RING_KEY.to_string(),
        partition_ids: "0".to_string(),
        partition_state: "active".to_string(),
        stdin: "yes\n".to_string(),
        ..Default::default()
    };
    cmd.run(&kv).await.unwrap();

    let custom_ring = read_ring(&kv, CUSTOM_RING_KEY).await.unwrap();
    assert!(
        custom_ring.has_partition(0),
        "partition 0 should be added under the custom ring key"
    );

    let default_ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        !default_ring.has_partition(0),
        "partition must not be added under the default ring key"
    );
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/commands/partition_ring_test.go::TestRemovePartitionCommand
#[tokio::test]
async fn TestRemovePartitionCommand() {
    t_successfully_removes_a_partition_with_no_owners().await;
    t_remove_fails_if_partition_does_not_exist().await;
    t_remove_fails_if_partition_has_owners().await;
    t_successfully_removes_multiple_partitions().await;
    t_remove_fails_if_any_partition_has_owners_when_removing_multiple().await;
    t_remove_partition_operates_on_custom_ring_key().await;
}

async fn t_successfully_removes_a_partition_with_no_owners() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionInactive);
    })
    .await;

    let cmd = RemovePartitionCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        partition_ids: "0".to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(!ring.has_partition(0), "partition 0 should be removed");
}

async fn t_remove_fails_if_partition_does_not_exist() {
    let kv = new_in_memory_kv();
    let cmd = RemovePartitionCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        partition_ids: "0".to_string(),
        stdin: "yes\n".to_string(),
    };
    let err = cmd.run(&kv).await.unwrap_err();
    assert!(err.to_string().contains("partition 0 does not exist"));
}

async fn t_remove_fails_if_partition_has_owners() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
        add_owner(ring, "ingester-0", OwnerState::OwnerActive, 0);
    })
    .await;

    let cmd = RemovePartitionCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        partition_ids: "0".to_string(),
        stdin: "yes\n".to_string(),
    };
    let err = cmd.run(&kv).await.unwrap_err();
    assert!(err
        .to_string()
        .contains("partition 0 has 1 owner(s), cannot remove"));
}

async fn t_successfully_removes_multiple_partitions() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionInactive);
        add_partition(ring, 1, PartitionState::PartitionInactive);
        add_partition(ring, 2, PartitionState::PartitionInactive);
    })
    .await;

    let cmd = RemovePartitionCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        partition_ids: "0,2".to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        !ring.has_partition(0) && ring.has_partition(1) && !ring.has_partition(2),
        "partitions 0 and 2 should be removed, partition 1 should remain"
    );
}

async fn t_remove_fails_if_any_partition_has_owners_when_removing_multiple() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionInactive);
        add_partition(ring, 1, PartitionState::PartitionActive);
        add_owner(ring, "ingester-0", OwnerState::OwnerActive, 1);
        add_partition(ring, 2, PartitionState::PartitionInactive);
    })
    .await;

    let cmd = RemovePartitionCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        partition_ids: "0,1,2".to_string(),
        stdin: "yes\n".to_string(),
    };
    let err = cmd.run(&kv).await.unwrap_err();
    assert!(err
        .to_string()
        .contains("partition 1 has 1 owner(s), cannot remove"));

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        ring.has_partition(0),
        "partition 0 should still exist when operation fails"
    );
    assert!(ring.has_partition(1), "partition 1 should still exist");
    assert!(
        ring.has_partition(2),
        "partition 2 should still exist when operation fails"
    );
}

async fn t_remove_partition_operates_on_custom_ring_key() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, CUSTOM_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionInactive);
    })
    .await;

    let cmd = RemovePartitionCommand {
        ring_key: CUSTOM_RING_KEY.to_string(),
        partition_ids: "0".to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, CUSTOM_RING_KEY).await.unwrap();
    assert!(
        !ring.has_partition(0),
        "partition 0 should be removed from the custom ring key"
    );
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/commands/partition_ring_test.go::TestAddOwnerCommand
#[tokio::test]
async fn TestAddOwnerCommand() {
    t_successfully_adds_a_new_owner().await;
    t_add_owner_fails_if_owner_already_exists().await;
    t_successfully_adds_multiple_owners_to_the_same_partition().await;
    t_add_owner_fails_if_any_owner_already_exists_when_adding_multiple().await;
    t_add_owner_operates_on_custom_ring_key().await;
}

async fn t_successfully_adds_a_new_owner() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
    })
    .await;

    let cmd = AddOwnerCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        owner_ids: "ingester-zone-a-0".to_string(),
        partition_id: "0".to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(ring.has_owner("ingester-zone-a-0"), "owner should be added");
    let owner = &ring.owners["ingester-zone-a-0"];
    assert_eq!(owner.state, OwnerState::OwnerActive as i32);
    assert_eq!(
        owner.owned_partition, 0,
        "owner should be added with active state owning partition 0"
    );
}

async fn t_add_owner_fails_if_owner_already_exists() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
        add_owner(ring, "ingester-zone-a-0", OwnerState::OwnerActive, 0);
    })
    .await;

    let cmd = AddOwnerCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        owner_ids: "ingester-zone-a-0".to_string(),
        partition_id: "0".to_string(),
        stdin: "yes\n".to_string(),
    };
    let err = cmd.run(&kv).await.unwrap_err();
    assert!(err
        .to_string()
        .contains(r#"owner "ingester-zone-a-0" already exists"#));
}

async fn t_successfully_adds_multiple_owners_to_the_same_partition() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
    })
    .await;

    let cmd = AddOwnerCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        owner_ids: "ingester-zone-a-0,ingester-zone-b-0".to_string(),
        partition_id: "0".to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        ring.has_owner("ingester-zone-a-0") && ring.has_owner("ingester-zone-b-0"),
        "both owners should be added"
    );
}

async fn t_add_owner_fails_if_any_owner_already_exists_when_adding_multiple() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
        add_owner(ring, "ingester-zone-b-0", OwnerState::OwnerActive, 0);
    })
    .await;

    let cmd = AddOwnerCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        owner_ids: "ingester-zone-a-0,ingester-zone-b-0".to_string(),
        partition_id: "0".to_string(),
        stdin: "yes\n".to_string(),
    };
    let err = cmd.run(&kv).await.unwrap_err();
    assert!(err
        .to_string()
        .contains(r#"owner "ingester-zone-b-0" already exists"#));

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        !ring.has_owner("ingester-zone-a-0"),
        "zone-a owner should not be added when operation fails"
    );
    assert!(
        ring.has_owner("ingester-zone-b-0"),
        "zone-b owner should still exist"
    );
}

async fn t_add_owner_operates_on_custom_ring_key() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, CUSTOM_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
    })
    .await;

    let cmd = AddOwnerCommand {
        ring_key: CUSTOM_RING_KEY.to_string(),
        owner_ids: "ingester-zone-a-0".to_string(),
        partition_id: "0".to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, CUSTOM_RING_KEY).await.unwrap();
    assert!(
        ring.has_owner("ingester-zone-a-0"),
        "owner should be added under the custom ring key"
    );
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/commands/partition_ring_test.go::TestRemoveOwnerCommand
#[tokio::test]
async fn TestRemoveOwnerCommand() {
    t_successfully_removes_an_owner().await;
    t_remove_owner_fails_if_owner_does_not_exist().await;
    t_successfully_removes_multiple_owners().await;
    t_remove_owner_fails_if_any_owner_does_not_exist_when_removing_multiple().await;
    t_remove_owner_operates_on_custom_ring_key().await;
}

async fn t_successfully_removes_an_owner() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
        add_owner(ring, "ingester-zone-c-0", OwnerState::OwnerActive, 0);
    })
    .await;

    let cmd = RemoveOwnerCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        owner_ids: "ingester-zone-c-0".to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        ring.has_partition(0) && !ring.has_owner("ingester-zone-c-0"),
        "owner should be removed but partition should remain"
    );
}

async fn t_remove_owner_fails_if_owner_does_not_exist() {
    let kv = new_in_memory_kv();
    let cmd = RemoveOwnerCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        owner_ids: "ingester-zone-c-0".to_string(),
        stdin: "yes\n".to_string(),
    };
    let err = cmd.run(&kv).await.unwrap_err();
    assert!(err
        .to_string()
        .contains(r#"owner "ingester-zone-c-0" does not exist"#));
}

async fn t_successfully_removes_multiple_owners() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
        add_owner(ring, "ingester-zone-a-0", OwnerState::OwnerActive, 0);
        add_owner(ring, "ingester-zone-b-0", OwnerState::OwnerActive, 0);
        add_owner(ring, "ingester-zone-c-0", OwnerState::OwnerActive, 0);
    })
    .await;

    let cmd = RemoveOwnerCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        owner_ids: "ingester-zone-b-0,ingester-zone-c-0".to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        ring.has_owner("ingester-zone-a-0")
            && !ring.has_owner("ingester-zone-b-0")
            && !ring.has_owner("ingester-zone-c-0"),
        "zone-b and zone-c owners should be removed, zone-a should remain"
    );
}

async fn t_remove_owner_fails_if_any_owner_does_not_exist_when_removing_multiple() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
        add_owner(ring, "ingester-zone-a-0", OwnerState::OwnerActive, 0);
    })
    .await;

    let cmd = RemoveOwnerCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        owner_ids: "ingester-zone-a-0,ingester-zone-b-0".to_string(),
        stdin: "yes\n".to_string(),
    };
    let err = cmd.run(&kv).await.unwrap_err();
    assert!(err
        .to_string()
        .contains(r#"owner "ingester-zone-b-0" does not exist"#));

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        ring.has_owner("ingester-zone-a-0"),
        "zone-a owner should still exist when operation fails"
    );
}

async fn t_remove_owner_operates_on_custom_ring_key() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, CUSTOM_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
        add_owner(ring, "ingester-zone-c-0", OwnerState::OwnerActive, 0);
    })
    .await;

    let cmd = RemoveOwnerCommand {
        ring_key: CUSTOM_RING_KEY.to_string(),
        owner_ids: "ingester-zone-c-0".to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, CUSTOM_RING_KEY).await.unwrap();
    assert!(
        !ring.has_owner("ingester-zone-c-0"),
        "owner should be removed from the custom ring key"
    );
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/commands/partition_ring_test.go::TestParsePartitionIDs
#[test]
fn TestParsePartitionIDs() {
    let tests = [
        ("single partition ID", "0", vec![0], ""),
        ("multiple partition IDs", "0,1,2", vec![0, 1, 2], ""),
        (
            "multiple partition IDs with spaces",
            "0, 1, 2",
            vec![0, 1, 2],
            "",
        ),
        (
            "duplicate partition IDs",
            "0,1,0",
            vec![],
            "duplicate partition ID 0",
        ),
        (
            "duplicate partition IDs adjacent",
            "1,1",
            vec![],
            "duplicate partition ID 1",
        ),
        (
            "negative partition ID",
            "-1",
            vec![],
            "partition ID must be >= 0",
        ),
        (
            "invalid partition ID",
            "abc",
            vec![],
            "invalid partition ID",
        ),
        (
            "empty input",
            "",
            vec![],
            "at least one partition ID is required",
        ),
    ];

    for (name, input, expected, expected_err) in tests {
        let result = parse_partition_ids(input);
        if expected_err.is_empty() {
            assert_eq!(result.unwrap(), expected, "{name}");
        } else {
            let err = result.unwrap_err();
            assert!(err.contains(expected_err), "{name}: {err}");
        }
    }
}

#[allow(non_snake_case)]
// Upstream: pkg/mimirtool/commands/partition_ring_test.go::TestRemoveAllOwnersAndPartitionsCommand
#[test]
fn TestRemoveAllOwnersAndPartitionsCommand() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        t_clears_all_partitions_and_owners_from_a_populated_ring().await;
        t_succeeds_and_makes_no_change_on_an_already_empty_ring().await;
        t_remove_all_operates_on_custom_ring_key().await;
        t_makes_no_change_when_the_user_declines_confirmation().await;
    });
}

async fn t_clears_all_partitions_and_owners_from_a_populated_ring() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
        add_partition(ring, 1, PartitionState::PartitionInactive);
        add_owner(ring, "ingester-0", OwnerState::OwnerActive, 0);
        add_owner(ring, "ingester-1", OwnerState::OwnerActive, 1);
    })
    .await;

    let cmd = RemoveAllOwnersAndPartitionsCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert_eq!(
        count_live_partitions_and_owners(&ring),
        (0, 0),
        "all partitions and owners should be removed"
    );
}

async fn t_succeeds_and_makes_no_change_on_an_already_empty_ring() {
    let kv = new_in_memory_kv();
    let cmd = RemoveAllOwnersAndPartitionsCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert_eq!(count_live_partitions_and_owners(&ring), (0, 0));
}

async fn t_remove_all_operates_on_custom_ring_key() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, CUSTOM_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionInactive);
        add_owner(ring, "ingester-0", OwnerState::OwnerActive, 0);
    })
    .await;

    let cmd = RemoveAllOwnersAndPartitionsCommand {
        ring_key: CUSTOM_RING_KEY.to_string(),
        stdin: "yes\n".to_string(),
    };
    cmd.run(&kv).await.unwrap();

    let ring = read_ring(&kv, CUSTOM_RING_KEY).await.unwrap();
    assert_eq!(
        count_live_partitions_and_owners(&ring),
        (0, 0),
        "custom ring key should be cleared"
    );
}

async fn t_makes_no_change_when_the_user_declines_confirmation() {
    let kv = new_in_memory_kv();
    seed_ring(&kv, DEFAULT_RING_KEY, |ring| {
        add_partition(ring, 0, PartitionState::PartitionActive);
        add_owner(ring, "ingester-0", OwnerState::OwnerActive, 0);
    })
    .await;

    let cmd = RemoveAllOwnersAndPartitionsCommand {
        ring_key: DEFAULT_RING_KEY.to_string(),
        stdin: "no\n".to_string(),
    };
    let err = cmd.run(&kv).await.unwrap_err();
    assert!(err.to_string().contains("operation cancelled by user"));

    let ring = read_ring(&kv, DEFAULT_RING_KEY).await.unwrap();
    assert!(
        ring.has_partition(0),
        "partition should be untouched when confirmation is declined"
    );
    assert!(
        ring.has_owner("ingester-0"),
        "owner should be untouched when confirmation is declined"
    );
}
