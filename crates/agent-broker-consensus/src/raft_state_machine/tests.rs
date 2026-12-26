use std::error::Error;
use std::io::Cursor;
use std::sync::Arc;

use agent_broker_application::{
    BrokerError, BrokerErrorCode, CommandIdentity, CommandSequence, CommandSessionId,
    CommandSessionOwnerRecord, CommandSessionOwnerStatus, SessionOwnerBinding, SessionOwnerEpoch,
    SessionOwnerInstanceId,
};
use agent_broker_domain::commands::{BrokerCommand, EnsureNamespaceCommand};
use agent_broker_domain::{AuthorityFenceKey, BrokerState, NamespaceId};
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    BasicNode, CommittedLeaderId, Entry, EntryPayload, LogId, SnapshotMeta, StoredMembership,
};
use tempfile::{TempDir, tempdir};

use super::AgentBrokerRaftStateMachine;
use super::snapshot::{
    CommandSessionSnapshotRecordV1, decode_command_session_records, read_snapshot_pair,
};
use crate::raft_observation::RaftBrokerObservation;
use crate::raft_persistence::RedbRaftPersistence;
use crate::raft_type_config::{AgentBrokerRaftNodeId, AgentBrokerRaftTypeConfig};
use crate::{
    ReplicatedBrokerCommandV1, ReplicatedBrokerMutationResultV1, ReplicatedBrokerProposalV1,
    ReplicatedBrokerResponseV1,
};

struct TestStateMachine {
    _directory: TempDir,
    persistence: RedbRaftPersistence,
    observation: Arc<RaftBrokerObservation>,
    state_machine: AgentBrokerRaftStateMachine,
}

impl TestStateMachine {
    async fn open() -> Result<Self, Box<dyn Error>> {
        let directory = tempdir()?;
        let persistence = RedbRaftPersistence::open(directory.path().join("raft.redb"))?;
        let observation = Arc::new(RaftBrokerObservation::new(&BrokerState::default(), None));
        let state_machine =
            AgentBrokerRaftStateMachine::load(persistence.clone(), Arc::clone(&observation))
                .await?;
        Ok(Self {
            _directory: directory,
            persistence,
            observation,
            state_machine,
        })
    }

    async fn reload(
        persistence: RedbRaftPersistence,
    ) -> Result<(AgentBrokerRaftStateMachine, Arc<RaftBrokerObservation>), Box<dyn Error>> {
        let observation = Arc::new(RaftBrokerObservation::new(&BrokerState::default(), None));
        let recovered =
            AgentBrokerRaftStateMachine::load(persistence, Arc::clone(&observation)).await?;
        Ok((recovered, observation))
    }
}

impl AgentBrokerRaftStateMachine {
    fn apply_proposal(
        &mut self,
        proposal: ReplicatedBrokerProposalV1,
    ) -> std::io::Result<ReplicatedBrokerResponseV1> {
        self.apply_proposal_with_session_owner(proposal)
            .map(|(response, _)| response)
    }
}

fn ensure_ns_cmd(name: &str) -> Result<ReplicatedBrokerCommandV1, Box<dyn Error>> {
    Ok(ReplicatedBrokerCommandV1::try_from(
        BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
            namespace_id: NamespaceId::new(name)?,
            max_namespaces: 64,
        }),
    )?)
}

fn acquire_owner_proposal(
    session_id: &CommandSessionId,
    expected_owner_epoch: SessionOwnerEpoch,
    owner_instance_id: &SessionOwnerInstanceId,
) -> ReplicatedBrokerProposalV1 {
    ReplicatedBrokerProposalV1::legacy(ReplicatedBrokerCommandV1::AcquireCommandSessionOwner {
        session_id: session_id.as_str().to_owned(),
        expected_owner_epoch: expected_owner_epoch.get(),
        owner_instance_id: owner_instance_id.as_str().to_owned(),
    })
}

fn expect_acquired_epoch(
    response: ReplicatedBrokerResponseV1,
) -> Result<SessionOwnerEpoch, Box<dyn Error>> {
    match response {
        ReplicatedBrokerResponseV1::SessionOwnerAcquired { owner_epoch } => {
            Ok(SessionOwnerEpoch::new(owner_epoch)?)
        }
        other => Err(format!("unexpected owner acquisition response: {other:?}").into()),
    }
}

fn expect_app_error(
    response: ReplicatedBrokerResponseV1,
    expected: BrokerErrorCode,
) -> Result<BrokerError, Box<dyn Error>> {
    match response.into_application_result()? {
        Ok(result) => {
            Err(format!("expected {expected:?}, unexpectedly succeeded: {result:?}").into())
        }
        Err(error) => {
            assert_eq!(error.code(), expected);
            Ok(error)
        }
    }
}

fn assert_owner_status(
    status: &CommandSessionOwnerStatus,
    owner_epoch: SessionOwnerEpoch,
    owner_instance: &SessionOwnerInstanceId,
    applied_index: u64,
) {
    assert_eq!(
        status
            .owner
            .as_ref()
            .map(CommandSessionOwnerRecord::owner_epoch),
        Some(owner_epoch)
    );
    assert_eq!(
        status
            .owner
            .as_ref()
            .and_then(CommandSessionOwnerRecord::owner_instance_id),
        Some(owner_instance)
    );
    assert_eq!(status.applied_index, applied_index);
}

async fn install_snapshot_and_read_owner_status(
    session_id: &CommandSessionId,
    snapshot_meta: &SnapshotMeta<AgentBrokerRaftNodeId, BasicNode>,
    snapshot_data: Vec<u8>,
) -> Result<CommandSessionOwnerStatus, Box<dyn Error>> {
    let directory = tempdir()?;
    let persistence = RedbRaftPersistence::open(directory.path().join("raft.redb"))?;
    let observation = Arc::new(RaftBrokerObservation::new(
        &BrokerState::default(),
        Some(99),
    ));
    let mut state_machine =
        AgentBrokerRaftStateMachine::load(persistence, Arc::clone(&observation)).await?;
    state_machine
        .install_snapshot(snapshot_meta, Box::new(Cursor::new(snapshot_data)))
        .await?;
    Ok(observation.session_owner_status(session_id))
}

#[tokio::test]
async fn identified_command_retry_returns_exact_committed_response_without_reapply()
-> Result<(), Box<dyn Error>> {
    let mut harness = TestStateMachine::open().await?;
    let identity =
        CommandIdentity::new(CommandSessionId::new("client-a")?, CommandSequence::new(1)?);
    let proposal =
        ReplicatedBrokerProposalV1::identified(&identity, ensure_ns_cmd("identified-a")?);

    let first = harness.state_machine.apply_proposal(proposal.clone())?;
    let revision_after_first = harness.state_machine.broker.state().revision();
    assert_eq!(harness.state_machine.apply_proposal(proposal)?, first);
    assert_eq!(
        harness.state_machine.broker.state().revision(),
        revision_after_first
    );

    let conflict = harness
        .state_machine
        .apply_proposal(ReplicatedBrokerProposalV1::identified(
            &identity,
            ensure_ns_cmd("identified-conflict")?,
        ))?;
    expect_app_error(conflict, BrokerErrorCode::Conflict)?;
    assert_eq!(
        harness.state_machine.broker.state().revision(),
        revision_after_first
    );
    Ok(())
}

#[tokio::test]
async fn new_session_owner_acquisition_bootstraps_epoch_one_without_business_mutation()
-> Result<(), Box<dyn Error>> {
    let mut harness = TestStateMachine::open().await?;
    let session_id = CommandSessionId::new("owner-bootstrap-client")?;
    let owner_instance = SessionOwnerInstanceId::new("owner-bootstrap-process")?;
    let revision_before = harness.state_machine.broker.state().revision();
    let acquisition =
        acquire_owner_proposal(&session_id, SessionOwnerEpoch::INITIAL, &owner_instance);

    let first = harness.state_machine.apply_proposal(acquisition.clone())?;
    assert_eq!(first, harness.state_machine.apply_proposal(acquisition)?);
    let owner_epoch = expect_acquired_epoch(first)?;
    assert_eq!(owner_epoch, SessionOwnerEpoch::INITIAL);
    assert_eq!(
        harness.state_machine.broker.state().revision(),
        revision_before
    );

    let owned_identity = CommandIdentity::new_with_owner(
        session_id.clone(),
        owner_epoch,
        owner_instance,
        CommandSequence::new(1)?,
    );
    let committed = harness
        .state_machine
        .apply_proposal(ReplicatedBrokerProposalV1::identified(
            &owned_identity,
            ensure_ns_cmd("owner-bootstrap-namespace")?,
        ))?
        .into_application_result()?;
    assert!(
        committed.is_ok(),
        "new owner epoch-one mutation failed: {committed:?}"
    );
    assert_eq!(
        harness.state_machine.broker.state().revision().get(),
        revision_before.get() + 1
    );

    let ownerless_identity = CommandIdentity::new(session_id, CommandSequence::new(2)?);
    let ownerless =
        harness
            .state_machine
            .apply_proposal(ReplicatedBrokerProposalV1::identified(
                &ownerless_identity,
                ensure_ns_cmd("owner-bootstrap-ownerless")?,
            ))?;
    expect_app_error(ownerless, BrokerErrorCode::StaleFence)?;
    Ok(())
}

#[tokio::test]
async fn session_owner_acquisition_fences_old_owner_and_resets_sequence()
-> Result<(), Box<dyn Error>> {
    let mut harness = TestStateMachine::open().await?;
    let session_id = CommandSessionId::new("owner-fencing-client")?;
    let first_identity = CommandIdentity::new(session_id.clone(), CommandSequence::new(1)?);
    let _first = harness
        .state_machine
        .apply_proposal(ReplicatedBrokerProposalV1::identified(
            &first_identity,
            ensure_ns_cmd("owner-epoch-one")?,
        ))?;
    let revision_after_first = harness.state_machine.broker.state().revision();
    let owner_instance = SessionOwnerInstanceId::new("owner-process-a")?;

    let epoch_two = expect_acquired_epoch(harness.state_machine.apply_proposal(
        acquire_owner_proposal(&session_id, SessionOwnerEpoch::INITIAL, &owner_instance),
    )?)?;
    assert_eq!(epoch_two.get(), 2);
    assert_eq!(
        harness.state_machine.broker.state().revision(),
        revision_after_first
    );

    let stale_identity = CommandIdentity::new(session_id.clone(), CommandSequence::new(2)?);
    let stale = harness
        .state_machine
        .apply_proposal(ReplicatedBrokerProposalV1::identified(
            &stale_identity,
            ensure_ns_cmd("stale-owner-must-not-apply")?,
        ))?;
    expect_app_error(stale, BrokerErrorCode::StaleFence)?;
    assert_eq!(
        harness.state_machine.broker.state().revision(),
        revision_after_first
    );

    let epoch_two_identity = CommandIdentity::new_with_owner(
        session_id,
        epoch_two,
        owner_instance,
        CommandSequence::new(1)?,
    );
    let epoch_two_proposal = ReplicatedBrokerProposalV1::identified(
        &epoch_two_identity,
        ensure_ns_cmd("owner-epoch-two")?,
    );
    let committed = harness
        .state_machine
        .apply_proposal(epoch_two_proposal.clone())?;
    let revision_after_epoch_two = harness.state_machine.broker.state().revision();
    assert_eq!(
        harness.state_machine.apply_proposal(epoch_two_proposal)?,
        committed
    );
    assert_eq!(
        harness.state_machine.broker.state().revision(),
        revision_after_epoch_two
    );
    Ok(())
}

#[tokio::test]
async fn session_owner_acquisition_retry_is_idempotent_and_stale_contender_is_fenced()
-> Result<(), Box<dyn Error>> {
    let mut harness = TestStateMachine::open().await?;
    let session_id = CommandSessionId::new("owner-acquisition-retry")?;
    let initial_identity = CommandIdentity::new(session_id.clone(), CommandSequence::new(1)?);
    let _initial = harness
        .state_machine
        .apply_proposal(ReplicatedBrokerProposalV1::identified(
            &initial_identity,
            ensure_ns_cmd("owner-acquisition-seed")?,
        ))?;
    let revision_before = harness.state_machine.broker.state().revision();
    let owner_a = SessionOwnerInstanceId::new("owner-instance-a")?;

    let acquire = acquire_owner_proposal(&session_id, SessionOwnerEpoch::INITIAL, &owner_a);
    let first = harness.state_machine.apply_proposal(acquire.clone())?;
    assert_eq!(first, harness.state_machine.apply_proposal(acquire)?);
    let epoch_two = expect_acquired_epoch(first)?;
    assert_eq!(epoch_two.get(), 2);
    assert_eq!(
        harness.state_machine.broker.state().revision(),
        revision_before
    );

    let owner_b = SessionOwnerInstanceId::new("owner-instance-b")?;
    let forged_identity = CommandIdentity::new_with_owner(
        session_id.clone(),
        epoch_two,
        owner_b.clone(),
        CommandSequence::new(1)?,
    );
    let forged = harness
        .state_machine
        .apply_proposal(ReplicatedBrokerProposalV1::identified(
            &forged_identity,
            ensure_ns_cmd("forged-same-epoch-owner")?,
        ))?;
    expect_app_error(forged, BrokerErrorCode::StaleFence)?;

    let stale_contender = harness
        .state_machine
        .apply_proposal(acquire_owner_proposal(
            &session_id,
            SessionOwnerEpoch::INITIAL,
            &owner_b,
        ))?;
    expect_app_error(stale_contender, BrokerErrorCode::StaleFence)?;
    assert_eq!(
        harness.state_machine.broker.state().revision(),
        revision_before
    );

    let epoch_three = expect_acquired_epoch(
        harness
            .state_machine
            .apply_proposal(acquire_owner_proposal(&session_id, epoch_two, &owner_b))?,
    )?;
    assert_eq!(epoch_three.get(), 3);
    Ok(())
}

#[tokio::test]
async fn session_owner_epoch_survives_snapshot_and_keeps_old_owner_fenced()
-> Result<(), Box<dyn Error>> {
    let mut harness = TestStateMachine::open().await?;
    let session_id = CommandSessionId::new("owner-snapshot-client")?;
    let first_identity = CommandIdentity::new(session_id.clone(), CommandSequence::new(1)?);
    let _first = harness
        .state_machine
        .apply_proposal(ReplicatedBrokerProposalV1::identified(
            &first_identity,
            ensure_ns_cmd("owner-snapshot-one")?,
        ))?;
    let owner_instance = SessionOwnerInstanceId::new("snapshot-owner-process")?;
    let epoch_two = expect_acquired_epoch(harness.state_machine.apply_proposal(
        acquire_owner_proposal(&session_id, SessionOwnerEpoch::INITIAL, &owner_instance),
    )?)?;
    let epoch_two_identity = CommandIdentity::new_with_owner(
        session_id.clone(),
        epoch_two,
        owner_instance.clone(),
        CommandSequence::new(1)?,
    );
    let epoch_two_proposal = ReplicatedBrokerProposalV1::identified(
        &epoch_two_identity,
        ensure_ns_cmd("owner-snapshot-two")?,
    );
    let committed = harness
        .state_machine
        .apply_proposal(epoch_two_proposal.clone())?;
    let mut builder = harness.state_machine.get_snapshot_builder().await;
    let _snapshot = builder.build_snapshot().await?;
    let (snapshot_meta, snapshot_data) = read_snapshot_pair(harness.persistence.clone())
        .await?
        .ok_or("snapshot builder did not persist a snapshot")?;
    drop(harness.state_machine);

    let (mut recovered, recovered_observation) =
        TestStateMachine::reload(harness.persistence).await?;
    let loaded_status = recovered_observation.session_owner_status(&session_id);
    assert_owner_status(&loaded_status, epoch_two, &owner_instance, 0);
    let installed_status =
        install_snapshot_and_read_owner_status(&session_id, &snapshot_meta, snapshot_data).await?;
    assert_eq!(installed_status, loaded_status);

    let stale_identity = CommandIdentity::new(session_id, CommandSequence::new(2)?);
    let stale = recovered.apply_proposal(ReplicatedBrokerProposalV1::identified(
        &stale_identity,
        ensure_ns_cmd("owner-snapshot-stale")?,
    ))?;
    expect_app_error(stale, BrokerErrorCode::StaleFence)?;
    assert_eq!(recovered.apply_proposal(epoch_two_proposal)?, committed);
    Ok(())
}

#[tokio::test]
async fn applied_owner_and_blank_entries_keep_projection_coherent() -> Result<(), Box<dyn Error>> {
    let mut harness = TestStateMachine::open().await?;
    let session_id = CommandSessionId::new("owner-applied-entry-client")?;
    let owner_instance = SessionOwnerInstanceId::new("owner-applied-entry-process")?;
    let proposal = acquire_owner_proposal(&session_id, SessionOwnerEpoch::INITIAL, &owner_instance);

    let owner_responses = harness
        .state_machine
        .apply([Entry::<AgentBrokerRaftTypeConfig> {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), 1),
            payload: EntryPayload::Normal(proposal),
        }])
        .await?;
    assert_eq!(
        owner_responses,
        vec![ReplicatedBrokerResponseV1::SessionOwnerAcquired { owner_epoch: 1 }]
    );
    let owner_status = harness.observation.session_owner_status(&session_id);
    assert_owner_status(
        &owner_status,
        SessionOwnerEpoch::INITIAL,
        &owner_instance,
        1,
    );

    let blank_responses = harness
        .state_machine
        .apply([Entry::<AgentBrokerRaftTypeConfig> {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), 2),
            payload: EntryPayload::Blank,
        }])
        .await?;
    assert_eq!(
        blank_responses,
        vec![ReplicatedBrokerResponseV1::RaftControl]
    );
    let owner_after_blank = harness.observation.session_owner_status(&session_id);
    assert_eq!(owner_after_blank.owner, owner_status.owner);
    assert_eq!(owner_after_blank.applied_index, 2);
    Ok(())
}

#[tokio::test]
async fn authority_fence_rejects_command_session_identity_without_mutation()
-> Result<(), Box<dyn Error>> {
    let mut harness = TestStateMachine::open().await?;
    let identity = CommandIdentity::new(
        CommandSessionId::new("authority-session-must-not-own")?,
        CommandSequence::new(1)?,
    );
    let key = AuthorityFenceKey::new("leader:session-boundary")?;
    let revision_before = harness.state_machine.broker.state().revision();
    let proposal = ReplicatedBrokerProposalV1::identified(
        &identity,
        ReplicatedBrokerCommandV1::RecordAuthorityFence {
            key: key.as_str().to_owned(),
            revision: 7,
            authority_id: "authority-a".to_owned(),
            owner_instance_id: "process-a".to_owned(),
            max_authority_fences: 4_096,
        },
    );

    let error = harness
        .state_machine
        .apply_proposal(proposal)
        .err()
        .ok_or("generic authority fence unexpectedly accepted command-session identity")?;
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(
        harness.state_machine.broker.state().revision(),
        revision_before
    );
    assert!(
        harness
            .state_machine
            .broker
            .state()
            .authority_fence(&key)
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn authority_fence_arm_records_succeeds_and_persists_through_snapshots()
-> Result<(), Box<dyn Error>> {
    let mut harness = TestStateMachine::open().await?;
    let fence_key = AuthorityFenceKey::new("leader:shard-cluster")?;
    let revision_before = harness.state_machine.broker.state().revision();
    let record = |revision: u64, authority: &str, owner: &str| {
        ReplicatedBrokerProposalV1::legacy(ReplicatedBrokerCommandV1::RecordAuthorityFence {
            key: fence_key.as_str().to_owned(),
            revision,
            authority_id: authority.to_owned(),
            owner_instance_id: owner.to_owned(),
            max_authority_fences: 4_096,
        })
    };

    let first = harness
        .state_machine
        .apply_proposal(record(9, "authority-a", "process-a"))?;
    let revision_after_record = harness.state_machine.broker.state().revision();
    assert_eq!(revision_after_record.get(), revision_before.get() + 1);
    assert!(matches!(
        &first,
        ReplicatedBrokerResponseV1::Success(ReplicatedBrokerMutationResultV1::AuthorityRecorded {
            recorded_revision: 9,
            ..
        })
    ));

    let replay = harness
        .state_machine
        .apply_proposal(record(9, "authority-a", "process-a"))?;
    assert_eq!(replay, first);
    assert_eq!(
        harness.state_machine.broker.state().revision(),
        revision_after_record
    );

    let conflict = harness
        .state_machine
        .apply_proposal(record(10, "authority-a", "process-a"))?;
    expect_app_error(conflict, BrokerErrorCode::Conflict)?;
    assert_eq!(
        harness.state_machine.broker.state().revision(),
        revision_after_record
    );

    let stale = harness
        .state_machine
        .apply_proposal(record(9, "authority-b", "process-b"))?;
    expect_app_error(stale, BrokerErrorCode::StaleFence)?;

    assert!(
        harness
            .state_machine
            .apply_proposal(record(10, "authority-b", "process-b"))?
            .into_application_result()?
            .is_ok()
    );

    let release = harness
        .state_machine
        .apply_proposal(ReplicatedBrokerProposalV1::legacy(
            ReplicatedBrokerCommandV1::ReleaseAuthorityFence {
                key: fence_key.as_str().to_owned(),
                expected_revision: 10,
                owner_instance_id: "process-b".to_owned(),
            },
        ))?;
    assert!(matches!(
        &release,
        ReplicatedBrokerResponseV1::Success(ReplicatedBrokerMutationResultV1::AuthorityReleased {
            floor_revision: 10,
            ..
        })
    ));

    let mut builder = harness.state_machine.get_snapshot_builder().await;
    let _snapshot = builder.build_snapshot().await?;
    drop(harness.state_machine);

    let (mut recovered, _) = TestStateMachine::reload(harness.persistence).await?;
    let aba = recovered.apply_proposal(record(10, "authority-b", "process-b"))?;
    expect_app_error(aba, BrokerErrorCode::StaleFence)?;
    assert!(
        recovered
            .apply_proposal(record(11, "authority-c", "process-c"))?
            .into_application_result()?
            .is_ok()
    );
    Ok(())
}

#[tokio::test]
async fn command_session_snapshot_preserves_retry_identity_after_recovery()
-> Result<(), Box<dyn Error>> {
    let mut harness = TestStateMachine::open().await?;
    let identity = CommandIdentity::new(
        CommandSessionId::new("snapshot-client")?,
        CommandSequence::new(9)?,
    );
    let proposal =
        ReplicatedBrokerProposalV1::identified(&identity, ensure_ns_cmd("snapshot-identified")?);
    let committed = harness.state_machine.apply_proposal(proposal.clone())?;
    let committed_revision = harness.state_machine.broker.state().revision();

    let mut builder = harness.state_machine.get_snapshot_builder().await;
    let _snapshot = builder.build_snapshot().await?;
    drop(harness.state_machine);

    let (mut recovered, recovered_observation) =
        TestStateMachine::reload(harness.persistence).await?;
    assert_eq!(recovered.apply_proposal(proposal)?, committed);
    assert_eq!(recovered_observation.revision(), committed_revision);
    Ok(())
}

#[tokio::test]
async fn truncated_incoming_snapshot_preserves_authoritative_state() -> Result<(), Box<dyn Error>> {
    let mut harness = TestStateMachine::open().await?;
    let revision_before = harness.observation.revision();
    let applied_before = harness.observation.applied_index();

    let meta = SnapshotMeta {
        last_log_id: None,
        last_membership: StoredMembership::default(),
        snapshot_id: "truncated-incoming-snapshot".to_owned(),
    };
    let install = harness
        .state_machine
        .install_snapshot(
            &meta,
            Box::new(Cursor::new(b"{\"schema_version\":".to_vec())),
        )
        .await;
    assert!(install.is_err());
    assert_eq!(harness.observation.revision(), revision_before);
    assert_eq!(harness.observation.applied_index(), applied_before);
    assert!(read_snapshot_pair(harness.persistence).await?.is_none());
    Ok(())
}

#[test]
fn snapshot_decoder_rejects_illegal_owner_binding_and_accepts_legacy_initial()
-> Result<(), Box<dyn Error>> {
    for (owner_epoch, owner_instance_id) in [(Some(2), None), (None, Some("owner-a".to_owned()))] {
        let corrupt = CommandSessionSnapshotRecordV1 {
            session_id: "corrupt-session".to_owned(),
            owner_epoch,
            owner_instance_id,
            sequence: None,
            command: None,
            response: None,
        };
        assert!(decode_command_session_records(vec![corrupt]).is_err());
    }

    let legacy_initial = CommandSessionSnapshotRecordV1 {
        session_id: "legacy-session".to_owned(),
        owner_epoch: None,
        owner_instance_id: None,
        sequence: None,
        command: None,
        response: None,
    };
    let decoded = decode_command_session_records(vec![legacy_initial])?;
    assert_eq!(
        decoded
            .get(&CommandSessionId::new("legacy-session")?)
            .map(|record| &record.binding),
        Some(&SessionOwnerBinding::LegacyInitial)
    );
    Ok(())
}
