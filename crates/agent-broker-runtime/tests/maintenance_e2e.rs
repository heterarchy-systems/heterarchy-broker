use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use agent_broker_application::{
    BrokerApplicationService, BrokerError, BrokerErrorCode, ConsensusAdapter,
};
use agent_broker_consensus::StandaloneConsensusAdapter;
use agent_broker_domain::commands::{
    BrokerCommand, ClaimTaskCommand, CompleteTaskCommand, EnsureConsumerGroupCommand,
    EnsureNamespaceCommand, JoinConsumerGroupCommand, PublishTaskCommand,
};
use agent_broker_domain::results::{BrokerMutationResult, ClaimedTaskLease};
use agent_broker_domain::{
    BrokerCapacityPolicy, Capabilities, ConsumerGroupId, ConsumerId, Generation, LeaseEpoch,
    LeaseId, NamespaceId, Revision, TaskId, TaskObjective, TaskResult, TaskStatus, Term,
    TimestampMs,
};
use agent_broker_protocol::BrokerRequestDispatcher;
use agent_broker_runtime::{
    MaintenanceOutcome, MaintenancePolicy, MaintenanceResult, StateOwnerHandle, join_until,
    spawn_maintenance,
};
use agent_broker_storage::{JournalCompactionPolicy, JournaledBrokerStateRepository};
use tempfile::{TempDir, tempdir};

type Consensus = StandaloneConsensusAdapter<JournaledBrokerStateRepository>;

fn open(directory: &TempDir) -> Result<Consensus, Box<dyn Error>> {
    let repository = JournaledBrokerStateRepository::new(
        directory.path().join("broker-state.json"),
        JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?,
    );
    Ok(StandaloneConsensusAdapter::new(repository)?)
}

/// Run one maintenance tick through the state owner, then reopen what it committed.
fn maintain(
    consensus: Consensus,
    directory: &TempDir,
    policy: MaintenancePolicy,
    now_ms: u64,
) -> Result<(MaintenanceOutcome, Consensus), Box<dyn Error>> {
    let service = BrokerApplicationService::new(consensus, BrokerCapacityPolicy::default());
    let (owner, thread) = StateOwnerHandle::spawn(BrokerRequestDispatcher::new(service), 16)?;
    let outcome = owner.run_maintenance(policy, TimestampMs::new(now_ms))?;
    drop(owner);
    join_until(thread, Instant::now() + Duration::from_secs(10))??;
    Ok((outcome, open(directory)?))
}

#[derive(Debug)]
struct NonLeaderConsensus {
    proposal_count: Arc<AtomicUsize>,
}

impl ConsensusAdapter for NonLeaderConsensus {
    fn term(&self) -> Term {
        Term::INITIAL
    }

    fn revision(&self) -> Revision {
        Revision::new(0)
    }

    fn maintenance_authority(&mut self) -> Result<bool, BrokerError> {
        Ok(false)
    }

    fn propose(&mut self, _command: BrokerCommand) -> Result<BrokerMutationResult, BrokerError> {
        self.proposal_count.fetch_add(1, Ordering::Relaxed);
        Err(BrokerError::new(
            BrokerErrorCode::InternalError,
            "non-leader maintenance attempted a proposal",
        ))
    }

    fn stop(&mut self) -> Result<(), BrokerError> {
        Err(BrokerError::new(
            BrokerErrorCode::InternalError,
            "non-leader consensus failed to stop",
        ))
    }
}

fn publish(task_id: &TaskId, created_at_ms: u64) -> Result<BrokerCommand, Box<dyn Error>> {
    Ok(BrokerCommand::PublishTask(PublishTaskCommand {
        namespace_id: NamespaceId::new("project-a")?,
        task_id: task_id.clone(),
        objective: TaskObjective::new("maintenance")?,
        created_at_ms: TimestampMs::new(created_at_ms),
        max_namespace_tasks: 16,
    }))
}

/// Join one member of the `engineering` group and let it claim the oldest ready Task.
fn join_and_claim(
    consensus: &mut Consensus,
    member: &str,
    lease: &str,
    now_ms: u64,
) -> Result<(Generation, ClaimedTaskLease), Box<dyn Error>> {
    let group_id = ConsumerGroupId::new("engineering")?;
    let member_id = ConsumerId::new(member)?;
    let joined = consensus.propose(BrokerCommand::JoinConsumerGroup(JoinConsumerGroupCommand {
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        capabilities: Capabilities::new(["code"])?,
        now_ms: TimestampMs::new(now_ms),
        max_group_members: 16,
    }))?;
    let BrokerMutationResult::ConsumerGroup(joined) = joined else {
        return Err("join must return a ConsumerGroup result".into());
    };
    let claim = consensus.propose(BrokerCommand::ClaimTask(ClaimTaskCommand {
        group_id,
        member_id,
        expected_term: Term::INITIAL,
        expected_generation: joined.generation,
        lease_id: LeaseId::new(lease)?,
        now_ms: TimestampMs::new(now_ms),
        lease_duration_ms: 60_000,
    }))?;
    let BrokerMutationResult::TaskClaim(claim) = claim else {
        return Err("claim must return a TaskClaim result".into());
    };
    Ok((
        joined.generation,
        claim.claimed.ok_or("claim must return a lease")?,
    ))
}

/// Commit one Task that `worker-a` holds under `lease-a`.
fn seed_claimed_task(
    consensus: &mut Consensus,
    task_id: &TaskId,
) -> Result<(Generation, ClaimedTaskLease), Box<dyn Error>> {
    let namespace_id = NamespaceId::new("project-a")?;
    consensus.propose(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: namespace_id.clone(),
        max_namespaces: 16,
    }))?;
    consensus.propose(BrokerCommand::EnsureConsumerGroup(
        EnsureConsumerGroupCommand {
            namespace_id,
            group_id: ConsumerGroupId::new("engineering")?,
            max_namespace_groups: 16,
        },
    ))?;
    consensus.propose(publish(task_id, 500)?)?;
    join_and_claim(consensus, "worker-a", "lease-a", 1_000)
}

#[test]
fn maintenance_reaps_stale_member_and_requeues_owned_lease() -> Result<(), Box<dyn Error>> {
    let directory = tempdir()?;
    let mut consensus = open(&directory)?;
    let task_id = TaskId::new("task-1")?;
    seed_claimed_task(&mut consensus, &task_id)?;

    let policy = MaintenancePolicy::new(24 * 60 * 60 * 1_000, 45_000, 5_000, 1_024, 4, 1_024, 4)?;
    let (outcome, mut consensus) = maintain(consensus, &directory, policy, 50_000)?;
    assert_eq!(
        outcome,
        MaintenanceOutcome::Applied(MaintenanceResult {
            pruned_completed_tasks: 0,
            reaped_stale_members: 1,
        })
    );

    let (generation, lease) = join_and_claim(&mut consensus, "worker-b", "lease-b", 51_000)?;
    assert_eq!(generation, Generation::new(3));
    assert_eq!(lease.task_id, task_id);
    assert_eq!(lease.lease_epoch, LeaseEpoch::new(2));
    Ok(())
}

#[test]
fn maintenance_prunes_expired_completed_task_and_releases_identity() -> Result<(), Box<dyn Error>> {
    let directory = tempdir()?;
    let mut consensus = open(&directory)?;
    let task_id = TaskId::new("task-prune")?;
    let (expected_generation, lease) = seed_claimed_task(&mut consensus, &task_id)?;
    consensus.propose(BrokerCommand::CompleteTask(CompleteTaskCommand {
        task_id: task_id.clone(),
        group_id: ConsumerGroupId::new("engineering")?,
        member_id: ConsumerId::new("worker-a")?,
        expected_term: Term::INITIAL,
        expected_generation,
        expected_lease_epoch: lease.lease_epoch,
        lease_id: lease.lease_id,
        result: TaskResult::new("done")?,
        completed_at_ms: TimestampMs::new(3_000),
    }))?;

    let policy = MaintenancePolicy::new(1_000, 1_000_000, 5_000, 1_024, 4, 1_024, 4)?;
    let (outcome, mut consensus) = maintain(consensus, &directory, policy, 10_000)?;
    assert_eq!(
        outcome,
        MaintenanceOutcome::Applied(MaintenanceResult {
            pruned_completed_tasks: 1,
            reaped_stale_members: 0,
        })
    );

    let republished = consensus.propose(publish(&task_id, 11_000)?)?;
    assert!(matches!(
        republished,
        BrokerMutationResult::TaskPublished(result) if result.status == TaskStatus::Queued
    ));
    Ok(())
}

#[test]
fn maintenance_policy_rejects_unbounded_or_zero_batches() {
    assert!(MaintenancePolicy::new(0, 0, 99, 1, 1, 1, 1).is_err());
    assert!(MaintenancePolicy::new(0, 0, 100, 0, 1, 1, 1).is_err());
    assert!(MaintenancePolicy::new(0, 0, 100, 1, 65, 1, 1).is_err());
    assert!(MaintenancePolicy::new(0, 0, 100, 1, 1, 4_097, 1).is_err());
}

#[test]
fn non_leader_maintenance_tick_skips_without_submitting_mutations() -> Result<(), Box<dyn Error>> {
    let proposal_count = Arc::new(AtomicUsize::new(0));
    let service = BrokerApplicationService::new(
        NonLeaderConsensus {
            proposal_count: Arc::clone(&proposal_count),
        },
        BrokerCapacityPolicy::default(),
    );
    let (owner, _thread) = StateOwnerHandle::spawn(BrokerRequestDispatcher::new(service), 4)?;
    let policy = MaintenancePolicy::new(1_000, 1_000, 100, 1, 1, 1, 1)?;

    let result = owner.run_maintenance(policy, TimestampMs::new(10_000))?;

    assert_eq!(result, MaintenanceOutcome::SkippedNotLeader);
    assert_eq!(proposal_count.load(Ordering::Relaxed), 0);
    Ok(())
}

#[test]
fn a_failed_consensus_stop_is_the_state_owner_join_result() -> Result<(), Box<dyn Error>> {
    let service = BrokerApplicationService::new(
        NonLeaderConsensus {
            proposal_count: Arc::new(AtomicUsize::new(0)),
        },
        BrokerCapacityPolicy::default(),
    );
    let (owner, thread) = StateOwnerHandle::spawn(BrokerRequestDispatcher::new(service), 1)?;

    drop(owner);
    let stopped = join_until(thread, Instant::now() + Duration::from_secs(10))?;

    assert_eq!(
        stopped.err().map(|error| error.code()),
        Some(BrokerErrorCode::InternalError)
    );
    Ok(())
}

#[test]
fn unparked_maintenance_thread_stops_without_waiting_for_its_interval() -> Result<(), Box<dyn Error>>
{
    const INTERVAL: Duration = Duration::from_secs(30);
    let directory = tempdir()?;
    let service = BrokerApplicationService::new(open(&directory)?, BrokerCapacityPolicy::default());
    let (owner, _thread) = StateOwnerHandle::spawn(BrokerRequestDispatcher::new(service), 16)?;
    let policy = MaintenancePolicy::new(1_000, 1_000, 30_000, 1, 1, 1, 1)?;
    let stop = Arc::new(AtomicBool::new(false));
    let started = Instant::now();
    let maintenance = spawn_maintenance(owner, policy, Arc::clone(&stop))?;

    stop.store(true, Ordering::Release);
    maintenance.thread().unpark();
    maintenance
        .join()
        .map_err(|_| "maintenance thread panicked")?;

    assert!(started.elapsed() < INTERVAL);
    Ok(())
}
