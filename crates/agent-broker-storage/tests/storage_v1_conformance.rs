use std::error::Error;
use std::fs;

use agent_broker_domain::commands::{
    BrokerCommand, ClaimTaskCommand, CompleteTaskCommand, EnsureConsumerGroupCommand,
    EnsureNamespaceCommand, JoinConsumerGroupCommand, PublishTaskCommand,
};
use agent_broker_domain::results::BrokerMutationResult;
use agent_broker_domain::{
    AuthorityFence, AuthorityFenceCheckpoint, AuthorityFenceKey, AuthorityId, AuthorityOwnerId,
    AuthorityRevision, BrokerCheckpoint, BrokerStateMachine, Capabilities,
    CommandSessionOwnerCheckpoint, ConsumerGroupId, ConsumerId, Generation, LeaseId, NamespaceId,
    Revision, TaskId, TaskObjective, TaskResult, Term, TimestampMs,
};
use agent_broker_storage::{
    BrokerStateRepository, DomainJournalMutation, JournalCompactionPolicy, JournalRecord,
    JournaledBrokerStateRepository, StorageError, apply_journal_mutation, decode_journal_mutation,
    decode_snapshot, encode_snapshot,
};
use serde_json::Value;
use tempfile::tempdir;

const SNAPSHOT_CORPUS: &[u8] = include_bytes!("../../../compatibility/storage-v1/snapshot.json");
const JOURNAL_CORPUS: &[u8] = include_bytes!("../../../compatibility/storage-v1/journal.ndjson");

struct ReferenceArtifacts {
    snapshot: Vec<u8>,
    journal: Vec<u8>,
}

struct ReferenceIds {
    namespace_id: NamespaceId,
    group_id: ConsumerGroupId,
    member_id: ConsumerId,
    generation: Generation,
}

fn apply_and_record(
    machine: &mut BrokerStateMachine,
    command: BrokerCommand,
    repository: &mut JournaledBrokerStateRepository,
) -> Result<BrokerMutationResult, Box<dyn Error>> {
    let applied = machine.apply(command)?;
    repository.commit(machine.state(), &applied.changes)?;
    Ok(applied.result)
}

fn reference_artifacts() -> Result<ReferenceArtifacts, Box<dyn Error>> {
    let directory = tempdir()?;
    let mut repository = JournaledBrokerStateRepository::new(
        directory.path().join("broker-state.json"),
        JournalCompactionPolicy::default(),
    );
    let mut machine = BrokerStateMachine::default();
    let ids = setup_reference(&mut machine, &mut repository)?;
    add_completed_task(&mut machine, &mut repository, &ids)?;
    add_leased_and_queued_tasks(&mut machine, &mut repository, ids)?;
    Ok(ReferenceArtifacts {
        snapshot: encode_snapshot(&machine.state().checkpoint())?,
        journal: fs::read(repository.journal_path())?,
    })
}

fn setup_reference(
    machine: &mut BrokerStateMachine,
    repository: &mut JournaledBrokerStateRepository,
) -> Result<ReferenceIds, Box<dyn Error>> {
    let namespace_id = NamespaceId::new("project-a")?;
    let group_id = ConsumerGroupId::new("engineering")?;
    let member_id = ConsumerId::new("worker-a")?;
    apply_and_record(
        machine,
        BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
            namespace_id: namespace_id.clone(),
            max_namespaces: 64,
        }),
        repository,
    )?;
    apply_and_record(
        machine,
        BrokerCommand::EnsureConsumerGroup(EnsureConsumerGroupCommand {
            namespace_id: namespace_id.clone(),
            group_id: group_id.clone(),
            max_namespace_groups: 64,
        }),
        repository,
    )?;
    let joined = apply_and_record(
        machine,
        BrokerCommand::JoinConsumerGroup(JoinConsumerGroupCommand {
            group_id: group_id.clone(),
            member_id: member_id.clone(),
            capabilities: Capabilities::new(["code", "review"])?,
            now_ms: TimestampMs::new(1_000),
            max_group_members: 256,
        }),
        repository,
    )?;
    let BrokerMutationResult::ConsumerGroup(joined) = joined else {
        return Err("join result must be ConsumerGroup".into());
    };
    Ok(ReferenceIds {
        namespace_id,
        group_id,
        member_id,
        generation: joined.generation,
    })
}

fn add_completed_task(
    machine: &mut BrokerStateMachine,
    repository: &mut JournaledBrokerStateRepository,
    ids: &ReferenceIds,
) -> Result<(), Box<dyn Error>> {
    apply_and_record(
        machine,
        BrokerCommand::PublishTask(PublishTaskCommand {
            namespace_id: ids.namespace_id.clone(),
            task_id: TaskId::new("task-completed")?,
            objective: TaskObjective::new("완료 task")?,
            created_at_ms: TimestampMs::new(1_500),
            max_namespace_tasks: 4_096,
        }),
        repository,
    )?;
    let claim = apply_and_record(
        machine,
        BrokerCommand::ClaimTask(ClaimTaskCommand {
            group_id: ids.group_id.clone(),
            member_id: ids.member_id.clone(),
            expected_term: Term::INITIAL,
            expected_generation: ids.generation,
            lease_id: LeaseId::new("lease-completed")?,
            now_ms: TimestampMs::new(2_000),
            lease_duration_ms: 60_000,
        }),
        repository,
    )?;
    let BrokerMutationResult::TaskClaim(claim) = claim else {
        return Err("claim result must be TaskClaim".into());
    };
    let lease_epoch = claim
        .claimed
        .ok_or("completed claim must return lease payload")?
        .lease_epoch;
    apply_and_record(
        machine,
        BrokerCommand::CompleteTask(CompleteTaskCommand {
            task_id: TaskId::new("task-completed")?,
            group_id: ids.group_id.clone(),
            member_id: ids.member_id.clone(),
            expected_term: Term::INITIAL,
            expected_generation: ids.generation,
            expected_lease_epoch: lease_epoch,
            lease_id: LeaseId::new("lease-completed")?,
            result: TaskResult::new("완료")?,
            completed_at_ms: TimestampMs::new(2_500),
        }),
        repository,
    )?;
    Ok(())
}

fn add_leased_and_queued_tasks(
    machine: &mut BrokerStateMachine,
    repository: &mut JournaledBrokerStateRepository,
    ids: ReferenceIds,
) -> Result<(), Box<dyn Error>> {
    apply_and_record(
        machine,
        BrokerCommand::PublishTask(PublishTaskCommand {
            namespace_id: ids.namespace_id.clone(),
            task_id: TaskId::new("task-leased")?,
            objective: TaskObjective::new("leased task")?,
            created_at_ms: TimestampMs::new(3_000),
            max_namespace_tasks: 4_096,
        }),
        repository,
    )?;
    apply_and_record(
        machine,
        BrokerCommand::ClaimTask(ClaimTaskCommand {
            group_id: ids.group_id,
            member_id: ids.member_id,
            expected_term: Term::INITIAL,
            expected_generation: ids.generation,
            lease_id: LeaseId::new("lease-active")?,
            now_ms: TimestampMs::new(3_500),
            lease_duration_ms: 60_000,
        }),
        repository,
    )?;
    apply_and_record(
        machine,
        BrokerCommand::PublishTask(PublishTaskCommand {
            namespace_id: ids.namespace_id,
            task_id: TaskId::new("task-queued")?,
            objective: TaskObjective::new("queued task")?,
            created_at_ms: TimestampMs::new(4_000),
            max_namespace_tasks: 4_096,
        }),
        repository,
    )?;
    Ok(())
}

fn empty_checkpoint() -> BrokerCheckpoint {
    BrokerCheckpoint {
        term: Term::INITIAL,
        revision: Revision::new(0),
        standalone_commit_position: 0,
        namespaces: Vec::new(),
        tasks: Vec::new(),
        groups: Vec::new(),
        authority_fences: Vec::new(),
        command_session_owners: Vec::new(),
    }
}

fn authority_record(
    revision: u64,
    authority_id: &str,
    owner_instance_id: &str,
) -> Result<AuthorityFence, Box<dyn Error>> {
    Ok(AuthorityFence::Record {
        revision: AuthorityRevision::new(revision)?,
        authority_id: AuthorityId::new(authority_id)?,
        owner_instance_id: AuthorityOwnerId::new(owner_instance_id)?,
    })
}

fn authority_tombstone(revision: u64) -> Result<AuthorityFence, Box<dyn Error>> {
    Ok(AuthorityFence::Released {
        revision: AuthorityRevision::new(revision)?,
    })
}

fn authority_checkpoint(
    key: &str,
    fence: AuthorityFence,
) -> Result<AuthorityFenceCheckpoint, Box<dyn Error>> {
    Ok(AuthorityFenceCheckpoint {
        key: AuthorityFenceKey::new(key)?,
        fence,
    })
}

fn authority_mutation(
    revision: Revision,
    authority_fences: Vec<AuthorityFenceCheckpoint>,
) -> JournalRecord {
    JournalRecord::Domain(DomainJournalMutation {
        term: Term::INITIAL,
        revision,
        standalone_commit_position: None,
        namespaces: Vec::new(),
        tasks: Vec::new(),
        deleted_tasks: Vec::new(),
        groups: Vec::new(),
        authority_fences,
    })
}

fn assert_rejected_authority_transition(
    checkpoint: &BrokerCheckpoint,
    authority_fences: Vec<AuthorityFenceCheckpoint>,
    label: &str,
) {
    let mut attempted = checkpoint.clone();
    let before = attempted.clone();
    let next_revision = Revision::new(before.revision.get() + 1);

    assert!(
        apply_journal_mutation(
            &mut attempted,
            authority_mutation(next_revision, authority_fences)
        )
        .is_err(),
        "{label}: invalid authority transition must be rejected"
    );
    assert_eq!(
        attempted.revision, before.revision,
        "{label}: rejected transition advanced the global revision"
    );
    assert_eq!(
        attempted, before,
        "{label}: rejected transition changed the checkpoint"
    );
}

fn journal_frames() -> impl Iterator<Item = &'static [u8]> {
    JOURNAL_CORPUS
        .split_inclusive(|byte| *byte == b'\n')
        .filter(|frame| !frame.is_empty())
}

#[test]
fn storage_encoder_matches_reference_snapshot_and_journal_bytes() -> Result<(), Box<dyn Error>> {
    let artifacts = reference_artifacts()?;
    assert_eq!(artifacts.snapshot, SNAPSHOT_CORPUS);
    assert_eq!(artifacts.journal, JOURNAL_CORPUS);
    Ok(())
}

#[test]
fn reference_snapshot_round_trips_and_journal_replays_to_same_checkpoint()
-> Result<(), Box<dyn Error>> {
    let expected = decode_snapshot(SNAPSHOT_CORPUS)?;
    assert_eq!(encode_snapshot(&expected)?, SNAPSHOT_CORPUS);
    let mut replayed = empty_checkpoint();
    let mut count = 0;
    for frame in journal_frames() {
        let mutation = decode_journal_mutation(frame)?;
        assert!(apply_journal_mutation(&mut replayed, mutation)?);
        count += 1;
    }
    assert_eq!(count, 9);
    assert_eq!(replayed, expected);
    assert_eq!(encode_snapshot(&replayed)?, SNAPSHOT_CORPUS);
    Ok(())
}

#[test]
fn replay_ignores_stale_records_and_rejects_revision_gaps_transactionally()
-> Result<(), Box<dyn Error>> {
    let frames = journal_frames().collect::<Vec<_>>();
    let first = decode_journal_mutation(frames[0])?;
    let second = decode_journal_mutation(frames[1])?;
    let mut checkpoint = empty_checkpoint();
    assert!(apply_journal_mutation(&mut checkpoint, first.clone())?);
    let after_first = checkpoint.clone();
    assert!(!apply_journal_mutation(&mut checkpoint, first)?);
    assert_eq!(checkpoint, after_first);

    let mut gap_checkpoint = empty_checkpoint();
    let before_gap = gap_checkpoint.clone();
    assert!(matches!(
        apply_journal_mutation(&mut gap_checkpoint, second),
        Err(StorageError::RevisionGap { .. })
    ));
    assert_eq!(gap_checkpoint, before_gap);
    Ok(())
}

#[test]
fn public_journal_replay_accepts_domain_legal_authority_fence_transitions()
-> Result<(), Box<dyn Error>> {
    let key = "journal-authority";
    let original = authority_checkpoint(key, authority_record(7, "authority-a", "owner-a")?)?;
    let mut checkpoint = empty_checkpoint();

    assert!(apply_journal_mutation(
        &mut checkpoint,
        authority_mutation(Revision::new(1), vec![original.clone()])
    )?);
    assert_eq!(checkpoint.authority_fences, vec![original.clone()]);

    assert!(apply_journal_mutation(
        &mut checkpoint,
        authority_mutation(Revision::new(2), vec![original.clone()])
    )?);
    assert_eq!(checkpoint.authority_fences, vec![original]);

    let released = authority_checkpoint(key, authority_tombstone(7)?)?;
    assert!(apply_journal_mutation(
        &mut checkpoint,
        authority_mutation(Revision::new(3), vec![released.clone()])
    )?);
    assert!(apply_journal_mutation(
        &mut checkpoint,
        authority_mutation(Revision::new(4), vec![released])
    )?);

    let successor = authority_checkpoint(key, authority_record(8, "authority-b", "owner-b")?)?;
    assert!(apply_journal_mutation(
        &mut checkpoint,
        authority_mutation(Revision::new(5), vec![successor.clone()])
    )?);
    assert_eq!(checkpoint.authority_fences, vec![successor]);
    assert_eq!(checkpoint.revision, Revision::new(5));
    Ok(())
}

#[test]
fn public_journal_replay_rejects_illegal_authority_fence_transitions_transactionally()
-> Result<(), Box<dyn Error>> {
    let key = "journal-authority";
    let original = authority_checkpoint(key, authority_record(7, "authority-a", "owner-a")?)?;
    let mut live_checkpoint = empty_checkpoint();
    assert!(apply_journal_mutation(
        &mut live_checkpoint,
        authority_mutation(Revision::new(1), vec![original])
    )?);

    let invalid_live_records = [
        (
            "same revision with another authority",
            authority_checkpoint(key, authority_record(7, "authority-b", "owner-b")?)?,
        ),
        (
            "same authority with a higher revision",
            authority_checkpoint(key, authority_record(8, "authority-a", "owner-a")?)?,
        ),
        (
            "same authority and revision with another owner",
            authority_checkpoint(key, authority_record(7, "authority-a", "owner-b")?)?,
        ),
        (
            "lower record revision",
            authority_checkpoint(key, authority_record(6, "authority-b", "owner-b")?)?,
        ),
        (
            "release at a different revision",
            authority_checkpoint(key, authority_tombstone(8)?)?,
        ),
    ];
    for (label, incoming) in invalid_live_records {
        assert_rejected_authority_transition(&live_checkpoint, vec![incoming], label);
    }

    assert_rejected_authority_transition(
        &empty_checkpoint(),
        vec![authority_checkpoint(key, authority_tombstone(1)?)?],
        "absent key cannot begin as released",
    );

    let duplicate = authority_checkpoint(key, authority_record(7, "authority-a", "owner-a")?)?;
    assert_rejected_authority_transition(
        &empty_checkpoint(),
        vec![duplicate.clone(), duplicate],
        "duplicate key in one journal mutation",
    );

    let mut released_checkpoint = live_checkpoint;
    assert!(apply_journal_mutation(
        &mut released_checkpoint,
        authority_mutation(
            Revision::new(2),
            vec![authority_checkpoint(key, authority_tombstone(7)?)?]
        )
    )?);
    for (label, incoming) in [
        (
            "same-floor resurrection",
            authority_checkpoint(key, authority_record(7, "authority-b", "owner-b")?)?,
        ),
        (
            "lower-floor resurrection",
            authority_checkpoint(key, authority_record(6, "authority-b", "owner-b")?)?,
        ),
        (
            "tombstone floor change",
            authority_checkpoint(key, authority_tombstone(8)?)?,
        ),
    ] {
        assert_rejected_authority_transition(&released_checkpoint, vec![incoming], label);
    }
    Ok(())
}

#[test]
fn replay_rejects_backward_term_and_entity_revision_rollback_transactionally()
-> Result<(), Box<dyn Error>> {
    let frames = journal_frames().collect::<Vec<_>>();
    let mut checkpoint = empty_checkpoint();
    assert!(apply_journal_mutation(
        &mut checkpoint,
        decode_journal_mutation(frames[0])?
    )?);

    let mut backward = checkpoint.clone();
    backward.term = Term::new(2)?;
    let before_backward = backward.clone();
    assert!(matches!(
        apply_journal_mutation(&mut backward, decode_journal_mutation(frames[1])?),
        Err(StorageError::BackwardTerm { .. })
    ));
    assert_eq!(backward, before_backward);

    assert!(apply_journal_mutation(
        &mut checkpoint,
        decode_journal_mutation(frames[1])?
    )?);
    let mut rollback = match decode_journal_mutation(frames[2])? {
        JournalRecord::Domain(mutation) => mutation,
        JournalRecord::CommandSessionOwner(_) => {
            return Err("expected domain journal mutation".into());
        }
    };
    let group = rollback
        .groups
        .first_mut()
        .ok_or("join mutation must contain a Consumer Group")?;
    group.revision = Revision::new(0);
    let before_rollback = checkpoint.clone();
    assert!(matches!(
        apply_journal_mutation(&mut checkpoint, JournalRecord::Domain(rollback)),
        Err(StorageError::EntityRevisionRollback { .. })
    ));
    assert_eq!(checkpoint, before_rollback);
    Ok(())
}

#[test]
fn snapshot_decoder_rejects_invalid_task_type_state_and_journal_unknown_fields()
-> Result<(), Box<dyn Error>> {
    let mut snapshot: Value = serde_json::from_slice(SNAPSHOT_CORPUS)?;
    let tasks = snapshot
        .get_mut("tasks")
        .and_then(Value::as_array_mut)
        .ok_or("snapshot tasks must be an array")?;
    let queued = tasks
        .iter_mut()
        .find(|task| task.get("status").and_then(Value::as_str) == Some("queued"))
        .ok_or("expected queued task")?;
    queued["lease_id"] = Value::String("lease-invalid".to_owned());
    let invalid_snapshot = serde_json::to_vec(&snapshot)?;
    assert!(matches!(
        decode_snapshot(&invalid_snapshot),
        Err(StorageError::InvalidFormat(_))
    ));

    let invalid_journal = br#"{"deleted_tasks":[],"groups":[],"namespaces":[],"revision":1,"schema_version":1,"tasks":[],"term":1,"unexpected":true}"#;
    assert!(matches!(
        decode_journal_mutation(invalid_journal),
        Err(StorageError::InvalidFormat(_))
    ));
    Ok(())
}

#[test]
fn typed_command_session_owner_snapshot_uses_schema_v2_and_rejects_downgrade()
-> Result<(), Box<dyn Error>> {
    let mut checkpoint = empty_checkpoint();
    checkpoint.standalone_commit_position = 1;
    checkpoint
        .command_session_owners
        .push(CommandSessionOwnerCheckpoint {
            session_id: "owner-session-v2".to_owned(),
            owner_epoch: 2,
            owner_instance_id: "owner-current".to_owned(),
        });
    let encoded = encode_snapshot(&checkpoint)?;
    let mut wire: Value = serde_json::from_slice(&encoded)?;
    assert_eq!(wire["schema_version"], 2);
    assert_eq!(
        decode_snapshot(&encoded)?.command_session_owners,
        checkpoint.command_session_owners
    );

    wire["schema_version"] = Value::from(1);
    let downgraded = serde_json::to_vec(&wire)?;
    assert!(matches!(
        decode_snapshot(&downgraded),
        Err(StorageError::InvalidFormat(_))
    ));
    Ok(())
}

#[test]
fn schema_v1_journal_cannot_downgrade_after_typed_owner_commit() {
    let mut checkpoint = empty_checkpoint();
    checkpoint.standalone_commit_position = 1;
    checkpoint
        .command_session_owners
        .push(CommandSessionOwnerCheckpoint {
            session_id: "owner-session-v2".to_owned(),
            owner_epoch: 1,
            owner_instance_id: "owner-current".to_owned(),
        });
    let mutation = JournalRecord::Domain(DomainJournalMutation {
        term: checkpoint.term,
        revision: Revision::new(1),
        standalone_commit_position: None,
        namespaces: Vec::new(),
        tasks: Vec::new(),
        deleted_tasks: Vec::new(),
        groups: Vec::new(),
        authority_fences: Vec::new(),
    });
    let before = checkpoint.clone();
    assert!(matches!(
        apply_journal_mutation(&mut checkpoint, mutation),
        Err(StorageError::InvalidFormat(_))
    ));
    assert_eq!(checkpoint, before);
}

#[test]
fn schema_v2_snapshot_cannot_claim_an_owner_before_any_commit_position()
-> Result<(), Box<dyn Error>> {
    let mut checkpoint = empty_checkpoint();
    checkpoint.standalone_commit_position = 1;
    checkpoint
        .command_session_owners
        .push(CommandSessionOwnerCheckpoint {
            session_id: "owner-position-corruption".to_owned(),
            owner_epoch: 1,
            owner_instance_id: "owner-position-corruption-instance".to_owned(),
        });
    let mut wire: Value = serde_json::from_slice(&encode_snapshot(&checkpoint)?)?;
    assert_eq!(wire["revision"], 0);
    wire["standalone_commit_position"] = Value::from(0);
    assert!(matches!(
        decode_snapshot(&serde_json::to_vec(&wire)?),
        Err(StorageError::InvalidFormat(_))
    ));
    Ok(())
}
