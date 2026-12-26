use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use agent_broker_application::{
    BrokerApplicationService, BrokerError, BrokerErrorCode, ConsensusAdapter,
};
use agent_broker_consensus::StandaloneConsensusAdapter;
use agent_broker_domain::commands::BrokerCommand;
use agent_broker_domain::results::BrokerMutationResult;
use agent_broker_domain::{
    BrokerCapacityPolicy, ConsumerGroupId, ConsumerId, Generation, LeaseDurationMs, LeaseEpoch,
    LeaseId, NamespaceId, Revision, TaskId, TaskObjective, TaskResult, Term, TimestampMs,
};
use agent_broker_protocol::{
    BrokerRequest, BrokerRequestDispatcher, BrokerResponse, BrokerWireRequest, ClaimTaskRequest,
    CompleteTaskRequest, DeclaredCapabilities, EnsureConsumerGroupRequest, EnsureNamespaceRequest,
    JoinConsumerGroupRequest, PublishTaskRequest, RequestId, SuccessPayload,
};
use agent_broker_runtime::{
    MaintenanceOutcome, MaintenancePolicy, MaintenanceResult, StateOwnerHandle, join_until,
    spawn_maintenance,
};
use agent_broker_storage::{JournalCompactionPolicy, JournaledBrokerStateRepository};
use tempfile::{TempDir, tempdir};

fn state_owner() -> Result<(StateOwnerHandle, TempDir), Box<dyn Error>> {
    let directory = tempdir()?;
    let state_path = directory.path().join("broker-state.json");
    let repository = JournaledBrokerStateRepository::new(
        state_path,
        JournalCompactionPolicy::new(10_000, 64 * 1024 * 1024)?,
    );
    let consensus = StandaloneConsensusAdapter::new(repository)?;
    let service = BrokerApplicationService::new(consensus, BrokerCapacityPolicy::default());
    let (owner, _thread) = StateOwnerHandle::spawn(BrokerRequestDispatcher::new(service), 16)?;
    Ok((owner, directory))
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

fn request_id(value: &str) -> Result<RequestId, Box<dyn Error>> {
    Ok(RequestId::new(value)?)
}

fn dispatch(
    owner: &StateOwnerHandle,
    request: BrokerRequest,
    observed_at_ms: u64,
) -> Result<SuccessPayload, Box<dyn Error>> {
    match owner.dispatch_wire(
        BrokerWireRequest::V1(request),
        TimestampMs::new(observed_at_ms),
    )? {
        BrokerResponse::Success { result, .. } => Ok(result),
        BrokerResponse::Error { error, .. } => Err(format!(
            "unexpected Broker error {}: {}",
            error.code.as_str(),
            error.message
        )
        .into()),
    }
}

fn bootstrap_member(
    owner: &StateOwnerHandle,
) -> Result<(NamespaceId, ConsumerGroupId, ConsumerId, Generation), Box<dyn Error>> {
    let namespace_id = NamespaceId::new("project-a")?;
    dispatch(
        owner,
        BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
            request_id: request_id("ns")?,
            namespace_id: namespace_id.clone(),
        }),
        500,
    )?;
    let group_id = ConsumerGroupId::new("engineering")?;
    dispatch(
        owner,
        BrokerRequest::EnsureConsumerGroup(EnsureConsumerGroupRequest {
            request_id: request_id("group")?,
            namespace_id: namespace_id.clone(),
            group_id: group_id.clone(),
        }),
        600,
    )?;
    let member_id = ConsumerId::new("worker-a")?;
    let joined = dispatch(
        owner,
        BrokerRequest::JoinConsumerGroup(JoinConsumerGroupRequest {
            request_id: request_id("join-a")?,
            group_id: group_id.clone(),
            member_id: member_id.clone(),
            capabilities: DeclaredCapabilities::new(["code"])?,
        }),
        1_000,
    )?;
    let SuccessPayload::ConsumerGroup { generation, .. } = joined else {
        return Err("join must return ConsumerGroup payload".into());
    };
    Ok((namespace_id, group_id, member_id, generation))
}

#[test]
fn maintenance_reaps_stale_member_and_requeues_owned_lease() -> Result<(), Box<dyn Error>> {
    let (owner, _directory) = state_owner()?;
    let (namespace_id, group_id, member_a, generation_a) = bootstrap_member(&owner)?;
    let task_id = TaskId::new("task-1")?;
    dispatch(
        &owner,
        BrokerRequest::PublishTask(PublishTaskRequest {
            request_id: request_id("publish")?,
            namespace_id,
            task_id: task_id.clone(),
            objective: TaskObjective::new("requeue after stale member")?,
        }),
        1_500,
    )?;
    dispatch(
        &owner,
        BrokerRequest::ClaimTask(ClaimTaskRequest {
            request_id: request_id("claim-a")?,
            group_id: group_id.clone(),
            member_id: member_a,
            expected_term: agent_broker_domain::Term::INITIAL,
            expected_generation: generation_a,
            lease_id: LeaseId::new("lease-a")?,
            lease_duration: LeaseDurationMs::new(60_000)?,
        }),
        2_000,
    )?;

    let policy = MaintenancePolicy::new(24 * 60 * 60 * 1_000, 45_000, 5_000, 1_024, 4, 1_024, 4)?;
    let result = owner.run_maintenance(policy, TimestampMs::new(50_000))?;
    assert_eq!(
        result,
        MaintenanceOutcome::Applied(MaintenanceResult {
            pruned_completed_tasks: 0,
            reaped_stale_members: 1,
        })
    );

    let member_b = ConsumerId::new("worker-b")?;
    let joined_b = dispatch(
        &owner,
        BrokerRequest::JoinConsumerGroup(JoinConsumerGroupRequest {
            request_id: request_id("join-b")?,
            group_id: group_id.clone(),
            member_id: member_b.clone(),
            capabilities: DeclaredCapabilities::new(["code"])?,
        }),
        51_000,
    )?;
    let SuccessPayload::ConsumerGroup {
        generation: generation_b,
        ..
    } = joined_b
    else {
        return Err("second join must return ConsumerGroup payload".into());
    };
    assert_eq!(generation_b, Generation::new(3));
    let reclaimed = dispatch(
        &owner,
        BrokerRequest::ClaimTask(ClaimTaskRequest {
            request_id: request_id("claim-b")?,
            group_id,
            member_id: member_b,
            expected_term: agent_broker_domain::Term::INITIAL,
            expected_generation: generation_b,
            lease_id: LeaseId::new("lease-b")?,
            lease_duration: LeaseDurationMs::new(60_000)?,
        }),
        52_000,
    )?;
    let SuccessPayload::TaskClaimed {
        claimed: Some(lease),
        ..
    } = reclaimed
    else {
        return Err("reclaim must return TaskClaimed payload".into());
    };
    assert_eq!(lease.task_id, task_id);
    assert_eq!(lease.lease_epoch, LeaseEpoch::new(2));
    Ok(())
}

#[test]
fn maintenance_prunes_expired_completed_task_and_releases_identity() -> Result<(), Box<dyn Error>> {
    let (owner, _directory) = state_owner()?;
    let (namespace_id, group_id, member_id, generation) = bootstrap_member(&owner)?;
    let task_id = TaskId::new("task-prune")?;
    dispatch(
        &owner,
        BrokerRequest::PublishTask(PublishTaskRequest {
            request_id: request_id("publish-prune")?,
            namespace_id: namespace_id.clone(),
            task_id: task_id.clone(),
            objective: TaskObjective::new("prune completed task")?,
        }),
        1_500,
    )?;
    let lease_id = LeaseId::new("lease-prune")?;
    let claim = dispatch(
        &owner,
        BrokerRequest::ClaimTask(ClaimTaskRequest {
            request_id: request_id("claim-prune")?,
            group_id: group_id.clone(),
            member_id: member_id.clone(),
            expected_term: agent_broker_domain::Term::INITIAL,
            expected_generation: generation,
            lease_id: lease_id.clone(),
            lease_duration: LeaseDurationMs::new(60_000)?,
        }),
        2_000,
    )?;
    let SuccessPayload::TaskClaimed {
        claimed: Some(lease),
        ..
    } = claim
    else {
        return Err("claim must return lease payload".into());
    };
    let lease_epoch = lease.lease_epoch;
    dispatch(
        &owner,
        BrokerRequest::CompleteTask(CompleteTaskRequest {
            request_id: request_id("complete-prune")?,
            task_id: task_id.clone(),
            group_id,
            member_id,
            expected_term: agent_broker_domain::Term::INITIAL,
            expected_generation: generation,
            expected_lease_epoch: lease_epoch,
            lease_id,
            result: TaskResult::new("done")?,
        }),
        3_000,
    )?;

    let policy = MaintenancePolicy::new(1_000, 1_000_000, 5_000, 1_024, 4, 1_024, 4)?;
    let result = owner.run_maintenance(policy, TimestampMs::new(10_000))?;
    assert_eq!(
        result,
        MaintenanceOutcome::Applied(MaintenanceResult {
            pruned_completed_tasks: 1,
            reaped_stale_members: 0,
        })
    );

    let republished = dispatch(
        &owner,
        BrokerRequest::PublishTask(PublishTaskRequest {
            request_id: request_id("republish-pruned")?,
            namespace_id,
            task_id,
            objective: TaskObjective::new("identity released after prune")?,
        }),
        11_000,
    )?;
    assert!(matches!(republished, SuccessPayload::TaskPublished { .. }));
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
    let (owner, _directory) = state_owner()?;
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
