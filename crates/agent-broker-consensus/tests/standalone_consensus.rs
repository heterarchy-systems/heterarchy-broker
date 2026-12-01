use std::error::Error;

use agent_broker_application::{
    BrokerErrorCode, CommandSessionId, ConsensusAdapter, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_consensus::StandaloneConsensusAdapter;
use agent_broker_domain::commands::{
    BrokerCommand, EnsureConsumerGroupCommand, EnsureNamespaceCommand, JoinConsumerGroupCommand,
    PublishTaskCommand,
};
use agent_broker_domain::results::StateChangeSet;
use agent_broker_domain::{
    BrokerCheckpoint, BrokerState, BrokerStateMachine, Capabilities, ConsumerGroupId, ConsumerId,
    NamespaceId, Revision, TaskId, TaskObjective, TimestampMs,
};
use agent_broker_storage::{
    BrokerStateRepository, CommandSessionOwnerTransition, JournalCompactionPolicy,
    JournaledBrokerStateRepository, RepositoryError,
};
use tempfile::tempdir;

#[derive(Debug)]
struct FakeRepository {
    checkpoint: BrokerCheckpoint,
    fail_load: bool,
    fail_commit: bool,
}

impl BrokerStateRepository for FakeRepository {
    fn load(&mut self) -> Result<BrokerCheckpoint, RepositoryError> {
        if self.fail_load {
            return Err(RepositoryError::InvalidConfiguration(
                "injected load failure",
            ));
        }
        Ok(self.checkpoint.clone())
    }

    fn commit(
        &mut self,
        state: &BrokerState,
        _changes: &StateChangeSet,
    ) -> Result<(), RepositoryError> {
        if self.fail_commit {
            return Err(RepositoryError::InvalidConfiguration(
                "injected commit failure",
            ));
        }
        self.checkpoint = state.checkpoint();
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
enum OwnerCommitFault {
    BeforeAppend,
    AfterAppend,
}

#[derive(Debug)]
struct OwnerCommitFaultRepository {
    inner: JournaledBrokerStateRepository,
    fault: OwnerCommitFault,
}

impl BrokerStateRepository for OwnerCommitFaultRepository {
    fn load(&mut self) -> Result<BrokerCheckpoint, RepositoryError> {
        self.inner.load()
    }

    fn commit(
        &mut self,
        state: &BrokerState,
        changes: &StateChangeSet,
    ) -> Result<(), RepositoryError> {
        self.inner.commit(state, changes)
    }

    fn commit_command_session_owner_transition(
        &mut self,
        state: &BrokerState,
        transition: &CommandSessionOwnerTransition,
    ) -> Result<(), RepositoryError> {
        if self.fault == OwnerCommitFault::BeforeAppend {
            return Err(RepositoryError::InvalidConfiguration(
                "injected owner persistence failure before append",
            ));
        }
        self.inner
            .commit_command_session_owner_transition(state, transition)?;
        Err(RepositoryError::InvalidConfiguration(
            "injected owner response loss after append",
        ))
    }

    fn standalone_commit_position(&self) -> u64 {
        self.inner.standalone_commit_position()
    }
}

fn checkpoint_with_namespace() -> Result<BrokerCheckpoint, Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    machine.apply(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: NamespaceId::new("project-a")?,
        max_namespaces: 64,
    }))?;
    Ok(machine.state().checkpoint())
}

fn legacy_owner_record(
    session_id: &CommandSessionId,
    revision: u64,
    authority_id: &str,
    owner_instance_id: &str,
) -> Result<BrokerCommand, Box<dyn Error>> {
    use agent_broker_domain::commands::RecordAuthorityFenceCommand;
    use agent_broker_domain::{
        AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision,
    };

    Ok(BrokerCommand::RecordAuthorityFence(
        RecordAuthorityFenceCommand {
            key: AuthorityFenceKey::new(session_id.as_str())?,
            revision: AuthorityRevision::new(revision)?,
            authority_id: AuthorityId::new(authority_id)?,
            owner_instance_id: AuthorityOwnerId::new(owner_instance_id)?,
            max_authority_fences: 4_096,
        },
    ))
}

fn assert_owner_status(
    status: &agent_broker_application::CommandSessionOwnerStatus,
    expected_epoch: u64,
    expected_instance: &str,
) -> Result<(), Box<dyn Error>> {
    let Some(owner) = status.owner.as_ref() else {
        return Err("expected an authoritative command-session owner".into());
    };
    assert_eq!(owner.owner_epoch.get(), expected_epoch);
    assert_eq!(
        owner
            .owner_instance_id
            .as_ref()
            .map(SessionOwnerInstanceId::as_str),
        Some(expected_instance)
    );
    Ok(())
}

fn assert_owner_journal_has_v2_transition(path: &std::path::Path) -> Result<(), Box<dyn Error>> {
    let journal_records = std::fs::read(path)?
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(serde_json::from_slice::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert!(journal_records.iter().any(|record| {
        record["schema_version"] == 2 && record["command_session_owner_transition"].is_object()
    }));
    Ok(())
}

#[test]
fn idempotent_noop_skips_persistence_even_when_repository_would_fail() -> Result<(), Box<dyn Error>>
{
    let repository = FakeRepository {
        checkpoint: checkpoint_with_namespace()?,
        fail_load: false,
        fail_commit: true,
    };
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    let before_revision = adapter.revision();

    adapter.propose(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: NamespaceId::new("project-a")?,
        max_namespaces: 64,
    }))?;

    assert_eq!(adapter.revision(), before_revision);
    assert!(!adapter.is_poisoned());
    Ok(())
}

#[test]
fn durability_failure_poison_stops_all_later_mutations() -> Result<(), Box<dyn Error>> {
    let repository = FakeRepository {
        checkpoint: BrokerStateMachine::default().state().checkpoint(),
        fail_load: false,
        fail_commit: true,
    };
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    let first = adapter.propose(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: NamespaceId::new("project-a")?,
        max_namespaces: 64,
    }));
    let Err(first_error) = first else {
        return Err("injected commit failure must reject the proposal".into());
    };
    assert_eq!(first_error.code(), BrokerErrorCode::PersistenceError);
    assert!(adapter.is_poisoned());
    assert_eq!(adapter.revision(), Revision::new(1));

    let second = adapter.propose(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: NamespaceId::new("project-b")?,
        max_namespaces: 64,
    }));
    let Err(second_error) = second else {
        return Err("poisoned adapter must fail-stop".into());
    };
    assert_eq!(second_error.code(), BrokerErrorCode::PersistenceError);
    assert_eq!(
        second_error.message(),
        "Standalone Broker is fail-stopped after a durability failure."
    );
    assert_eq!(adapter.revision(), Revision::new(1));
    Ok(())
}

#[test]
fn recovery_failure_maps_to_stable_persistence_error() -> Result<(), Box<dyn Error>> {
    let repository = FakeRepository {
        checkpoint: BrokerStateMachine::default().state().checkpoint(),
        fail_load: true,
        fail_commit: false,
    };
    let Err(error) = StandaloneConsensusAdapter::new(repository) else {
        return Err("recovery failure must reject adapter construction".into());
    };
    assert_eq!(error.code(), BrokerErrorCode::PersistenceError);
    Ok(())
}

#[test]
fn fsynced_standalone_mutations_survive_adapter_restart() -> Result<(), Box<dyn Error>> {
    let directory = tempdir()?;
    let snapshot_path = directory.path().join("broker-state.json");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let repository = JournaledBrokerStateRepository::new(snapshot_path.clone(), None, policy);
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    adapter.propose(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: NamespaceId::new("project-a")?,
        max_namespaces: 64,
    }))?;
    adapter.propose(BrokerCommand::PublishTask(PublishTaskCommand {
        namespace_id: NamespaceId::new("project-a")?,
        task_id: TaskId::new("task-1")?,
        objective: TaskObjective::new("survive standalone restart")?,
        created_at_ms: TimestampMs::new(1_000),
        max_namespace_tasks: 4_096,
    }))?;
    assert_eq!(adapter.revision(), Revision::new(2));
    drop(adapter);

    let repository = JournaledBrokerStateRepository::new(snapshot_path, None, policy);
    let restarted = StandaloneConsensusAdapter::new(repository)?;
    assert_eq!(restarted.revision(), Revision::new(2));
    assert!(
        restarted
            .state_machine()
            .state()
            .namespace(&NamespaceId::new("project-a")?)
            .is_some()
    );
    assert!(
        restarted
            .state_machine()
            .state()
            .task(&TaskId::new("task-1")?)
            .is_some()
    );
    Ok(())
}

#[test]
fn standalone_owner_acquisition_retries_exact_tuple_and_survives_restart()
-> Result<(), Box<dyn Error>> {
    let directory = tempdir()?;
    let snapshot_path = directory.path().join("broker-owner-state.json");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let session_id = CommandSessionId::new("owner-session-retry")?;
    let owner_a = SessionOwnerInstanceId::new("owner-a")?;
    let owner_b = SessionOwnerInstanceId::new("owner-b")?;
    let owner_c = SessionOwnerInstanceId::new("owner-c")?;

    let repository = JournaledBrokerStateRepository::new(snapshot_path.clone(), None, policy);
    let journal_path = repository.journal_path().to_path_buf();
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    let skipped_bootstrap = adapter.acquire_command_session_owner(
        session_id.clone(),
        SessionOwnerEpoch::new(2)?,
        owner_a.clone(),
    );
    let Err(error) = skipped_bootstrap else {
        return Err("missing command session must not bootstrap at an arbitrary epoch".into());
    };
    assert_eq!(error.code(), BrokerErrorCode::StaleFence);
    let absent = adapter.command_session_owner_status(&session_id)?;
    assert!(absent.owner.is_none());
    assert_eq!(absent.applied_index, 0);
    assert_eq!(
        adapter.acquire_command_session_owner(
            session_id.clone(),
            SessionOwnerEpoch::INITIAL,
            owner_a.clone(),
        )?,
        SessionOwnerEpoch::INITIAL
    );
    assert_eq!(
        adapter
            .command_session_owner_status(&session_id)?
            .applied_index,
        1
    );
    assert_eq!(
        adapter.acquire_command_session_owner(
            session_id.clone(),
            SessionOwnerEpoch::INITIAL,
            owner_a,
        )?,
        SessionOwnerEpoch::INITIAL,
        "same-instance verification must not advance the owner epoch"
    );
    assert_eq!(
        adapter
            .command_session_owner_status(&session_id)?
            .applied_index,
        1,
        "idempotent verification must not advance the standalone commit position"
    );
    assert_eq!(
        adapter.acquire_command_session_owner(
            session_id.clone(),
            SessionOwnerEpoch::INITIAL,
            owner_b.clone(),
        )?,
        SessionOwnerEpoch::new(2)?
    );
    assert_eq!(
        adapter
            .command_session_owner_status(&session_id)?
            .applied_index,
        2
    );
    assert_eq!(
        adapter.acquire_command_session_owner(
            session_id.clone(),
            SessionOwnerEpoch::INITIAL,
            owner_b.clone(),
        )?,
        SessionOwnerEpoch::new(2)?,
        "replaying the exact committed takeover must not increment twice"
    );
    assert_eq!(
        adapter
            .command_session_owner_status(&session_id)?
            .applied_index,
        2
    );
    assert_owner_journal_has_v2_transition(&journal_path)?;

    let stale = adapter.acquire_command_session_owner(
        session_id.clone(),
        SessionOwnerEpoch::INITIAL,
        owner_c,
    );
    let Err(error) = stale else {
        return Err("stale expected owner epoch must not take ownership".into());
    };
    assert_eq!(error.code(), BrokerErrorCode::StaleFence);
    assert_owner_status(
        &adapter.command_session_owner_status(&session_id)?,
        2,
        "owner-b",
    )?;
    Ok(())
}

#[test]
fn standalone_owner_fences_generic_record_and_release_after_promotion() -> Result<(), Box<dyn Error>>
{
    use agent_broker_domain::commands::ReleaseAuthorityFenceCommand;
    use agent_broker_domain::{AuthorityFenceKey, AuthorityOwnerId, AuthorityRevision};

    let directory = tempdir()?;
    let snapshot_path = directory.path().join("owner-generic-fence.json");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let session_id = CommandSessionId::new("owner-generic-fence")?;
    let repository = JournaledBrokerStateRepository::new(snapshot_path.clone(), None, policy);
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    adapter.acquire_command_session_owner(
        session_id.clone(),
        SessionOwnerEpoch::INITIAL,
        SessionOwnerInstanceId::new("owner-before")?,
    )?;
    assert_eq!(
        adapter.acquire_command_session_owner(
            session_id.clone(),
            SessionOwnerEpoch::INITIAL,
            SessionOwnerInstanceId::new("owner-after")?,
        )?,
        SessionOwnerEpoch::new(2)?
    );

    let record = adapter.propose(legacy_owner_record(
        &session_id,
        2,
        "legacy-authority",
        "owner-before",
    )?);
    let Err(record_error) = record else {
        return Err("generic authority record must not bypass typed ownership".into());
    };
    assert_eq!(record_error.code(), BrokerErrorCode::StaleFence);
    let release = adapter.propose(BrokerCommand::ReleaseAuthorityFence(
        ReleaseAuthorityFenceCommand {
            key: AuthorityFenceKey::new(session_id.as_str())?,
            expected_revision: AuthorityRevision::new(2)?,
            owner_instance_id: AuthorityOwnerId::new("owner-before")?,
        },
    ));
    let Err(release_error) = release else {
        return Err("generic authority release must not bypass typed ownership".into());
    };
    assert_eq!(release_error.code(), BrokerErrorCode::StaleFence);
    drop(adapter);

    let repository = JournaledBrokerStateRepository::new(snapshot_path, None, policy);
    let mut restarted = StandaloneConsensusAdapter::new(repository)?;
    assert_owner_status(
        &restarted.command_session_owner_status(&session_id)?,
        2,
        "owner-after",
    )?;
    Ok(())
}

#[test]
fn standalone_commit_position_advances_with_domain_mutations_after_owner_changes()
-> Result<(), Box<dyn Error>> {
    let directory = tempdir()?;
    let snapshot_path = directory.path().join("owner-domain-commit-position.json");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let session_id = CommandSessionId::new("owner-domain-position")?;
    let repository = JournaledBrokerStateRepository::new(snapshot_path.clone(), None, policy);
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    adapter.acquire_command_session_owner(
        session_id.clone(),
        SessionOwnerEpoch::INITIAL,
        SessionOwnerInstanceId::new("owner-domain-one")?,
    )?;
    adapter.acquire_command_session_owner(
        session_id.clone(),
        SessionOwnerEpoch::INITIAL,
        SessionOwnerInstanceId::new("owner-domain-two")?,
    )?;
    adapter.propose(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: NamespaceId::new("owner-domain-position-namespace")?,
        max_namespaces: 64,
    }))?;
    assert_eq!(
        adapter
            .command_session_owner_status(&session_id)?
            .applied_index,
        3
    );
    drop(adapter);

    let repository = JournaledBrokerStateRepository::new(snapshot_path, None, policy);
    let mut restarted = StandaloneConsensusAdapter::new(repository)?;
    assert_owner_status(
        &restarted.command_session_owner_status(&session_id)?,
        2,
        "owner-domain-two",
    )?;
    assert_eq!(
        restarted
            .command_session_owner_status(&session_id)?
            .applied_index,
        3
    );
    Ok(())
}

#[test]
fn standalone_owner_pre_append_failure_does_not_promote_or_acknowledge()
-> Result<(), Box<dyn Error>> {
    let directory = tempdir()?;
    let snapshot_path = directory.path().join("owner-pre-append.json");
    let journal_path = directory.path().join("owner-pre-append.journal");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let repository = JournaledBrokerStateRepository::new(
        snapshot_path.clone(),
        Some(journal_path.clone()),
        policy,
    );
    let repository = OwnerCommitFaultRepository {
        inner: repository,
        fault: OwnerCommitFault::BeforeAppend,
    };
    let session_id = CommandSessionId::new("owner-pre-append")?;
    let owner = SessionOwnerInstanceId::new("owner-pre-append-instance")?;
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;

    let acquisition = adapter.acquire_command_session_owner(
        session_id.clone(),
        SessionOwnerEpoch::INITIAL,
        owner,
    );
    let Err(error) = acquisition else {
        return Err("owner persistence failure before append must not be acknowledged".into());
    };
    assert_eq!(error.code(), BrokerErrorCode::PersistenceError);
    assert!(adapter.is_poisoned());
    drop(adapter);

    assert!(!journal_path.exists());
    let repository =
        JournaledBrokerStateRepository::new(snapshot_path, Some(journal_path.clone()), policy);
    let mut restarted = StandaloneConsensusAdapter::new(repository)?;
    let status = restarted.command_session_owner_status(&session_id)?;
    assert!(status.owner.is_none());
    assert_eq!(status.applied_index, 0);
    Ok(())
}

#[test]
fn standalone_owner_retries_a_durable_commit_after_lost_response_and_restart()
-> Result<(), Box<dyn Error>> {
    use std::fs;

    let directory = tempdir()?;
    let snapshot_path = directory.path().join("owner-response-loss.json");
    let journal_path = directory.path().join("owner-response-loss.journal");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let repository = JournaledBrokerStateRepository::new(
        snapshot_path.clone(),
        Some(journal_path.clone()),
        policy,
    );
    let repository = OwnerCommitFaultRepository {
        inner: repository,
        fault: OwnerCommitFault::AfterAppend,
    };
    let session_id = CommandSessionId::new("owner-response-loss")?;
    let owner = SessionOwnerInstanceId::new("owner-response-loss-instance")?;
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;

    let acquisition = adapter.acquire_command_session_owner(
        session_id.clone(),
        SessionOwnerEpoch::INITIAL,
        owner.clone(),
    );
    let Err(error) = acquisition else {
        return Err("lost owner response must remain unconfirmed to this adapter".into());
    };
    assert_eq!(error.code(), BrokerErrorCode::PersistenceError);
    assert!(adapter.is_poisoned());
    drop(adapter);

    let journal_before_retry = fs::read(&journal_path)?;
    let repository =
        JournaledBrokerStateRepository::new(snapshot_path, Some(journal_path.clone()), policy);
    let mut restarted = StandaloneConsensusAdapter::new(repository)?;
    assert_owner_status(
        &restarted.command_session_owner_status(&session_id)?,
        1,
        "owner-response-loss-instance",
    )?;
    assert_eq!(
        restarted.acquire_command_session_owner(
            session_id.clone(),
            SessionOwnerEpoch::INITIAL,
            owner,
        )?,
        SessionOwnerEpoch::INITIAL
    );
    assert_eq!(fs::read(&journal_path)?, journal_before_retry);
    assert_eq!(
        restarted
            .command_session_owner_status(&session_id)?
            .applied_index,
        1
    );
    Ok(())
}

#[test]
fn standalone_owner_status_projects_the_exact_legacy_owner_without_mutation()
-> Result<(), Box<dyn Error>> {
    use std::fs;

    const SESSION_ID: &str = "orch-control-00000000000000000000000000000001";
    const LEGACY_AUTHORITY_ID: &str = "orch-owner-auth-903ded47-cd16-4075-3259-a144b016e449";

    let directory = tempdir()?;
    let snapshot_path = directory.path().join("legacy-owner-state.json");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let session_id = CommandSessionId::new(SESSION_ID)?;
    let repository = JournaledBrokerStateRepository::new(snapshot_path, None, policy);
    let journal_path = repository.journal_path().to_path_buf();
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    adapter.propose(legacy_owner_record(
        &session_id,
        1,
        LEGACY_AUTHORITY_ID,
        "owner-C",
    )?)?;
    let journal_before_status = fs::read(&journal_path)?;

    assert_owner_status(
        &adapter.command_session_owner_status(&session_id)?,
        1,
        "owner-C",
    )?;
    assert_eq!(fs::read(&journal_path)?, journal_before_status);
    Ok(())
}

#[test]
fn standalone_owner_verifies_the_archived_production_legacy_vector() -> Result<(), Box<dyn Error>> {
    const SESSION_ID: &str = "orch-control-01a1ee0f0f2172a1b6913a926b1885f6";
    const OWNER_INSTANCE_ID: &str = "orch-process-01a1f6a8373d7bb0a38f6b3084de473e";
    const AUTHORITY_ID: &str = "orch-owner-auth-479d244b-7ae3-fdb5-5bea-2216ef7e0896";

    let directory = tempdir()?;
    let snapshot_path = directory.path().join("archived-legacy-owner.json");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let session_id = CommandSessionId::new(SESSION_ID)?;
    let owner_instance_id = SessionOwnerInstanceId::new(OWNER_INSTANCE_ID)?;
    let repository = JournaledBrokerStateRepository::new(snapshot_path.clone(), None, policy);
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    adapter.propose(legacy_owner_record(
        &session_id,
        1,
        AUTHORITY_ID,
        OWNER_INSTANCE_ID,
    )?)?;
    assert_owner_status(
        &adapter.command_session_owner_status(&session_id)?,
        1,
        OWNER_INSTANCE_ID,
    )?;
    assert_eq!(
        adapter.acquire_command_session_owner(
            session_id.clone(),
            SessionOwnerEpoch::new(1)?,
            owner_instance_id,
        )?,
        SessionOwnerEpoch::new(1)?,
        "the production legacy record verifies the same owner at the same epoch"
    );
    drop(adapter);

    let repository = JournaledBrokerStateRepository::new(snapshot_path, None, policy);
    let mut restarted = StandaloneConsensusAdapter::new(repository)?;
    assert_owner_status(
        &restarted.command_session_owner_status(&session_id)?,
        1,
        OWNER_INSTANCE_ID,
    )?;
    assert_eq!(
        restarted
            .command_session_owner_status(&session_id)?
            .applied_index,
        2
    );
    Ok(())
}

#[test]
fn standalone_owner_verifies_legacy_same_instance_without_advancing_epoch()
-> Result<(), Box<dyn Error>> {
    const SESSION_ID: &str = "orch-control-00000000000000000000000000000001";
    const LEGACY_AUTHORITY_ID: &str = "orch-owner-auth-903ded47-cd16-4075-3259-a144b016e449";

    let directory = tempdir()?;
    let snapshot_path = directory.path().join("legacy-owner-verification.json");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let session_id = CommandSessionId::new(SESSION_ID)?;
    let repository = JournaledBrokerStateRepository::new(snapshot_path.clone(), None, policy);
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    adapter.propose(legacy_owner_record(
        &session_id,
        1,
        LEGACY_AUTHORITY_ID,
        "owner-C",
    )?)?;

    assert_eq!(
        adapter.acquire_command_session_owner(
            session_id.clone(),
            SessionOwnerEpoch::new(1)?,
            SessionOwnerInstanceId::new("owner-C")?,
        )?,
        SessionOwnerEpoch::new(1)?,
        "same-instance legacy verification promotes without taking a new epoch"
    );
    assert_eq!(
        adapter
            .command_session_owner_status(&session_id)?
            .applied_index,
        2,
        "same-instance promotion is a durable state transition even though epoch is unchanged"
    );
    assert_owner_status(
        &adapter.command_session_owner_status(&session_id)?,
        1,
        "owner-C",
    )?;
    drop(adapter);

    let repository = JournaledBrokerStateRepository::new(snapshot_path, None, policy);
    let mut restarted = StandaloneConsensusAdapter::new(repository)?;
    assert_owner_status(
        &restarted.command_session_owner_status(&session_id)?,
        1,
        "owner-C",
    )?;
    assert_eq!(
        restarted
            .command_session_owner_status(&session_id)?
            .applied_index,
        2
    );
    Ok(())
}

#[test]
fn standalone_owner_rejects_a_generic_fence_without_the_canonical_owner_identity()
-> Result<(), Box<dyn Error>> {
    const SESSION_ID: &str = "orch-control-00000000000000000000000000000001";

    let directory = tempdir()?;
    let snapshot_path = directory.path().join("unrelated-generic-fence.json");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let session_id = CommandSessionId::new(SESSION_ID)?;
    let repository = JournaledBrokerStateRepository::new(snapshot_path, None, policy);
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    adapter.propose(legacy_owner_record(
        &session_id,
        1,
        "unrelated-generic-authority",
        "owner-C",
    )?)?;

    let status = adapter.command_session_owner_status(&session_id);
    let Err(status_error) = status else {
        return Err("noncanonical generic authority must not appear as command owner".into());
    };
    assert_eq!(status_error.code(), BrokerErrorCode::StaleFence);

    let acquisition = adapter.acquire_command_session_owner(
        session_id,
        SessionOwnerEpoch::new(1)?,
        SessionOwnerInstanceId::new("owner-B")?,
    );
    let Err(acquisition_error) = acquisition else {
        return Err("noncanonical generic authority must not be adopted".into());
    };
    assert_eq!(acquisition_error.code(), BrokerErrorCode::StaleFence);
    Ok(())
}

#[test]
fn standalone_owner_migrates_only_the_exact_legacy_tuple_and_blocks_generic_replay()
-> Result<(), Box<dyn Error>> {
    const SESSION_ID: &str = "orch-control-00000000000000000000000000000001";
    const LEGACY_AUTHORITY_ID: &str = "orch-owner-auth-903ded47-cd16-4075-3259-a144b016e449";

    let directory = tempdir()?;
    let snapshot_path = directory.path().join("legacy-owner-migration.json");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let session_id = CommandSessionId::new(SESSION_ID)?;
    let repository = JournaledBrokerStateRepository::new(snapshot_path.clone(), None, policy);
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    adapter.propose(legacy_owner_record(
        &session_id,
        1,
        LEGACY_AUTHORITY_ID,
        "owner-C",
    )?)?;

    let owner_b = SessionOwnerInstanceId::new("owner-B")?;
    assert_eq!(
        adapter.acquire_command_session_owner(
            session_id.clone(),
            SessionOwnerEpoch::new(1)?,
            owner_b.clone(),
        )?,
        SessionOwnerEpoch::new(2)?,
        "takeover must verify legacy owner-C@1 and advance exactly once"
    );
    assert_eq!(
        adapter.acquire_command_session_owner(
            session_id.clone(),
            SessionOwnerEpoch::new(1)?,
            owner_b.clone(),
        )?,
        SessionOwnerEpoch::new(2)?,
        "exact retry must return the committed epoch"
    );
    assert_owner_status(
        &adapter.command_session_owner_status(&session_id)?,
        2,
        "owner-B",
    )?;
    assert_eq!(
        adapter
            .command_session_owner_status(&session_id)?
            .applied_index,
        2
    );
    drop(adapter);

    let repository = JournaledBrokerStateRepository::new(snapshot_path, None, policy);
    let mut restarted = StandaloneConsensusAdapter::new(repository)?;
    assert_owner_status(
        &restarted.command_session_owner_status(&session_id)?,
        2,
        "owner-B",
    )?;
    assert_eq!(
        restarted
            .command_session_owner_status(&session_id)?
            .applied_index,
        2
    );
    let generic_replay = restarted.propose(legacy_owner_record(
        &session_id,
        2,
        "legacy-authority",
        "owner-C",
    )?);
    let Err(error) = generic_replay else {
        return Err("legacy generic acquisition must stay fenced after typed promotion".into());
    };
    assert_eq!(error.code(), BrokerErrorCode::StaleFence);
    Ok(())
}

#[test]
fn standalone_typed_owner_survives_compacted_snapshot_as_schema_v2() -> Result<(), Box<dyn Error>> {
    let directory = tempdir()?;
    let snapshot_path = directory.path().join("owner-snapshot-v2.json");
    let policy = JournalCompactionPolicy::new(1, 64 * 1024 * 1024)?;
    let session_id = CommandSessionId::new("owner-session-compact")?;
    let owner = SessionOwnerInstanceId::new("owner-compact")?;
    let repository = JournaledBrokerStateRepository::new(snapshot_path.clone(), None, policy);
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    adapter.acquire_command_session_owner(session_id.clone(), SessionOwnerEpoch::INITIAL, owner)?;
    drop(adapter);

    let snapshot: serde_json::Value = serde_json::from_slice(&std::fs::read(&snapshot_path)?)?;
    assert_eq!(snapshot["schema_version"], 2);
    assert!(snapshot["command_session_owners"].is_array());
    assert_eq!(snapshot["standalone_commit_position"], 1);

    let repository = JournaledBrokerStateRepository::new(snapshot_path, None, policy);
    let mut restarted = StandaloneConsensusAdapter::new(repository)?;
    assert_owner_status(
        &restarted.command_session_owner_status(&session_id)?,
        1,
        "owner-compact",
    )?;
    Ok(())
}

#[test]
fn standalone_owner_compaction_failure_defers_wal_growth_until_recovery()
-> Result<(), Box<dyn Error>> {
    use std::fs;

    let directory = tempdir()?;
    let snapshot_path = directory.path().join("deferred-owner-snapshot.json");
    let journal_path = directory.path().join("deferred-owner.journal");
    let policy = JournalCompactionPolicy::new(1, 64 * 1024 * 1024)?;
    let session_one = CommandSessionId::new("deferred-owner-one")?;
    let owner_one = SessionOwnerInstanceId::new("deferred-instance-one")?;
    let session_two = CommandSessionId::new("deferred-owner-two")?;
    let owner_two = SessionOwnerInstanceId::new("deferred-instance-two")?;
    let repository = JournaledBrokerStateRepository::new(
        snapshot_path.clone(),
        Some(journal_path.clone()),
        policy,
    );
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;

    // Force snapshot replacement to fail after the transition is fsynced to the WAL.
    fs::create_dir(&snapshot_path)?;
    assert_eq!(
        adapter.acquire_command_session_owner(
            session_one.clone(),
            SessionOwnerEpoch::INITIAL,
            owner_one.clone(),
        )?,
        SessionOwnerEpoch::INITIAL
    );
    assert_eq!(
        adapter
            .command_session_owner_status(&session_one)?
            .applied_index,
        1
    );
    let journal_after_durable_transition = fs::read(&journal_path)?;

    let blocked = adapter.acquire_command_session_owner(
        session_two.clone(),
        SessionOwnerEpoch::INITIAL,
        owner_two.clone(),
    );
    let Err(error) = blocked else {
        return Err("deferred compaction must block another WAL owner transition".into());
    };
    assert_eq!(error.code(), BrokerErrorCode::PersistenceError);
    assert!(adapter.is_poisoned());
    assert_eq!(fs::read(&journal_path)?, journal_after_durable_transition);
    fs::remove_dir(&snapshot_path)?;
    drop(adapter);

    let repository = JournaledBrokerStateRepository::new(
        snapshot_path.clone(),
        Some(journal_path.clone()),
        policy,
    );
    let mut restarted = StandaloneConsensusAdapter::new(repository)?;
    assert_owner_status(
        &restarted.command_session_owner_status(&session_one)?,
        1,
        "deferred-instance-one",
    )?;
    assert_eq!(
        restarted.acquire_command_session_owner(
            session_one.clone(),
            SessionOwnerEpoch::INITIAL,
            owner_one,
        )?,
        SessionOwnerEpoch::INITIAL,
        "the fsynced transition is authoritative after reopening"
    );
    assert_eq!(
        restarted.acquire_command_session_owner(
            session_two.clone(),
            SessionOwnerEpoch::INITIAL,
            owner_two,
        )?,
        SessionOwnerEpoch::INITIAL
    );
    assert_eq!(
        restarted
            .command_session_owner_status(&session_two)?
            .applied_index,
        2
    );
    let snapshot: serde_json::Value = serde_json::from_slice(&fs::read(&snapshot_path)?)?;
    assert_eq!(snapshot["schema_version"], 2);
    assert_eq!(snapshot["standalone_commit_position"], 2);
    assert_eq!(fs::metadata(journal_path)?.len(), 0);
    Ok(())
}

#[test]
fn standalone_group_directory_is_side_effect_free_and_current() -> Result<(), Box<dyn Error>> {
    let repository = FakeRepository {
        checkpoint: BrokerStateMachine::default().state().checkpoint(),
        fail_load: false,
        fail_commit: false,
    };
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    let namespace_id = NamespaceId::new("project-a")?;
    let group_id = ConsumerGroupId::new("backend-company")?;

    adapter.propose(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: namespace_id.clone(),
        max_namespaces: 64,
    }))?;
    adapter.propose(BrokerCommand::EnsureConsumerGroup(
        EnsureConsumerGroupCommand {
            namespace_id: namespace_id.clone(),
            group_id: group_id.clone(),
            max_namespace_groups: 64,
        },
    ))?;
    adapter.propose(BrokerCommand::JoinConsumerGroup(JoinConsumerGroupCommand {
        group_id: group_id.clone(),
        member_id: ConsumerId::new("consumer-a")?,
        capabilities: Capabilities::new(["code", "rust"])?,
        now_ms: TimestampMs::new(1_000),
        max_group_members: 64,
    }))?;

    let before_revision = adapter.revision();
    let directory = adapter.group_directory()?;
    assert_eq!(adapter.revision(), before_revision);
    assert_eq!(directory.revision(), before_revision);
    let Some(group) = directory.group(&group_id) else {
        return Err("group directory must contain the committed Company".into());
    };
    assert_eq!(group.namespace_id(), &namespace_id);
    assert_eq!(group.generation().get(), 1);
    assert_eq!(group.consumer_count(), 1);
    Ok(())
}

#[test]
fn journaled_authority_fences_survive_restart_and_keep_their_floor() -> Result<(), Box<dyn Error>> {
    use agent_broker_domain::commands::{
        RecordAuthorityFenceCommand, ReleaseAuthorityFenceCommand,
    };
    use agent_broker_domain::results::BrokerMutationResult;
    use agent_broker_domain::{
        AuthorityFence, AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision,
    };

    let fence_key = AuthorityFenceKey::new("leader:shard-a")?;
    let record =
        |revision: u64, authority: &str, owner: &str| -> Result<BrokerCommand, Box<dyn Error>> {
            Ok(BrokerCommand::RecordAuthorityFence(
                RecordAuthorityFenceCommand {
                    key: fence_key.clone(),
                    revision: AuthorityRevision::new(revision)?,
                    authority_id: AuthorityId::new(authority)?,
                    owner_instance_id: AuthorityOwnerId::new(owner)?,
                    max_authority_fences: 4_096,
                },
            ))
        };

    let directory = tempdir()?;
    let snapshot_path = directory.path().join("authority-state.json");
    let policy = JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?;
    let repository = JournaledBrokerStateRepository::new(snapshot_path.clone(), None, policy);
    let mut adapter = StandaloneConsensusAdapter::new(repository)?;
    adapter.propose(record(5, "authority-a", "process-a")?)?;
    let revision_after_record = adapter.revision();
    adapter.propose(BrokerCommand::ReleaseAuthorityFence(
        ReleaseAuthorityFenceCommand {
            key: fence_key.clone(),
            expected_revision: AuthorityRevision::new(5)?,
            owner_instance_id: AuthorityOwnerId::new("process-a")?,
        },
    ))?;
    let revision_after_release = adapter.revision();
    assert_eq!(
        revision_after_release.get(),
        revision_after_record.get() + 1
    );
    drop(adapter);

    // Restart from the same journal: the tombstone floor survives the process.
    let repository = JournaledBrokerStateRepository::new(snapshot_path.clone(), None, policy);
    let mut restarted = StandaloneConsensusAdapter::new(repository)?;
    assert_eq!(restarted.revision(), revision_after_release);
    assert_eq!(
        restarted
            .state_machine()
            .state()
            .authority_fence(&fence_key),
        Some(&AuthorityFence::Released {
            revision: AuthorityRevision::new(5)?,
        })
    );

    // ABA protection survives the restart: revision <= floor stays fenced.
    let stale = restarted.propose(record(5, "authority-a", "process-a")?);
    let Err(error) = stale else {
        return Err("released floor must fence an equal revision after restart".into());
    };
    assert_eq!(error.code(), BrokerErrorCode::StaleFence);

    // Succession above the floor is still accepted and persisted.
    let succession = restarted.propose(record(6, "authority-b", "process-b")?)?;
    let BrokerMutationResult::AuthorityRecorded(recorded) = succession else {
        return Err("expected AuthorityRecorded result".into());
    };
    assert_eq!(recorded.recorded_revision, AuthorityRevision::new(6)?);
    drop(restarted);

    let repository = JournaledBrokerStateRepository::new(snapshot_path.clone(), None, policy);
    let final_adapter = StandaloneConsensusAdapter::new(repository)?;
    assert_eq!(
        final_adapter
            .state_machine()
            .state()
            .authority_fence(&fence_key),
        Some(&AuthorityFence::Record {
            revision: AuthorityRevision::new(6)?,
            authority_id: AuthorityId::new("authority-b")?,
            owner_instance_id: AuthorityOwnerId::new("process-b")?,
        })
    );
    Ok(())
}
