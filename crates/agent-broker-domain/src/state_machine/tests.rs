use std::error::Error;

use super::{BrokerStateMachine, StateMachineError};
use crate::commands::{
    BrokerCommand, ClaimTaskCommand, CompleteTaskCommand, EnsureConsumerGroupCommand,
    EnsureNamespaceCommand, HeartbeatCommand, JoinConsumerGroupCommand, LeaveConsumerGroupCommand,
    PublishTaskCommand, ReapStaleMembersCommand, RenewTaskLeaseCommand,
};
use crate::results::{BrokerMutationResult, ClaimedTaskLease, ConsumerGroupResult, StateChangeSet};
use crate::{
    Capabilities, ConsumerGroupError, ConsumerGroupId, ConsumerId, Generation, LeaseEpoch, LeaseId,
    NamespaceId, TaskId, TaskObjective, TaskResult, TaskState, TaskStatus, TaskTransitionError,
    Term, TimestampMs,
};

fn namespace_id() -> Result<NamespaceId, Box<dyn Error>> {
    Ok(NamespaceId::new("project-a")?)
}

fn ensure_namespace(
    machine: &mut BrokerStateMachine,
    max_namespaces: usize,
) -> Result<(), Box<dyn Error>> {
    machine.apply(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: namespace_id()?,
        max_namespaces,
    }))?;
    Ok(())
}

fn ensure_group(machine: &mut BrokerStateMachine) -> Result<ConsumerGroupId, Box<dyn Error>> {
    ensure_namespace(machine, 8)?;
    let group_id = ConsumerGroupId::new("engineering")?;
    machine.apply(BrokerCommand::EnsureConsumerGroup(
        EnsureConsumerGroupCommand {
            namespace_id: namespace_id()?,
            group_id: group_id.clone(),
            max_namespace_groups: 8,
        },
    ))?;
    Ok(group_id)
}

fn expect_group(result: BrokerMutationResult) -> Result<ConsumerGroupResult, Box<dyn Error>> {
    let BrokerMutationResult::ConsumerGroup(group) = result else {
        return Err("expected ConsumerGroup result".into());
    };
    Ok(group)
}

fn expect_claimed(result: BrokerMutationResult) -> Result<ClaimedTaskLease, Box<dyn Error>> {
    let BrokerMutationResult::TaskClaim(claim) = result else {
        return Err("expected TaskClaim result".into());
    };
    Ok(claim.claimed.ok_or("claim must return lease payload")?)
}

fn join_member(
    machine: &mut BrokerStateMachine,
    group_id: &ConsumerGroupId,
    member_id: &ConsumerId,
    now_ms: u64,
) -> Result<ConsumerGroupResult, Box<dyn Error>> {
    let joined = machine.apply(BrokerCommand::JoinConsumerGroup(JoinConsumerGroupCommand {
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        capabilities: Capabilities::new(["code"])?,
        now_ms: TimestampMs::new(now_ms),
        max_group_members: 256,
    }))?;
    expect_group(joined.result)
}

fn join_worker(
    machine: &mut BrokerStateMachine,
    member_id: &ConsumerId,
) -> Result<(ConsumerGroupId, Generation), Box<dyn Error>> {
    let group_id = ensure_group(machine)?;
    let group = join_member(machine, &group_id, member_id, 1_000)?;
    Ok((group_id, group.generation))
}

fn publish_task(
    machine: &mut BrokerStateMachine,
    task_id: &str,
    created_at_ms: u64,
) -> Result<TaskId, Box<dyn Error>> {
    let task_id = TaskId::new(task_id)?;
    machine.apply(BrokerCommand::PublishTask(PublishTaskCommand {
        namespace_id: namespace_id()?,
        task_id: task_id.clone(),
        objective: TaskObjective::new(format!("objective-{task_id}"))?,
        created_at_ms: TimestampMs::new(created_at_ms),
        max_namespace_tasks: 64,
    }))?;
    Ok(task_id)
}

fn claim_cmd(
    group_id: &ConsumerGroupId,
    member_id: &ConsumerId,
    expected_generation: Generation,
    lease_id: &LeaseId,
    now_ms: u64,
    lease_duration_ms: u64,
) -> ClaimTaskCommand {
    ClaimTaskCommand {
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        expected_term: Term::INITIAL,
        expected_generation,
        lease_id: lease_id.clone(),
        now_ms: TimestampMs::new(now_ms),
        lease_duration_ms,
    }
}

#[test]
fn ensure_namespace_is_idempotent_and_capacity_only_applies_to_new_resources()
-> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    let first = machine.apply(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: namespace_id()?,
        max_namespaces: 1,
    }))?;
    assert_eq!(machine.state().revision().get(), 1);
    assert_eq!(first.changes.namespaces.len(), 1);

    let retry = machine.apply(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: namespace_id()?,
        max_namespaces: 0,
    }))?;
    assert_eq!(machine.state().revision().get(), 1);
    assert_eq!(retry.changes, StateChangeSet::default());

    let result = machine.apply(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: NamespaceId::new("project-b")?,
        max_namespaces: 1,
    }));
    assert!(matches!(
        result,
        Err(StateMachineError::CapacityExceeded {
            resource: "Broker namespace",
            max: 1
        })
    ));
    Ok(())
}

#[test]
fn publish_task_is_idempotent_and_rejects_conflicting_content() -> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    ensure_namespace(&mut machine, 8)?;
    let command = PublishTaskCommand {
        namespace_id: namespace_id()?,
        task_id: TaskId::new("task-1")?,
        objective: TaskObjective::new("Implement typed Broker state machine")?,
        created_at_ms: TimestampMs::new(1_001),
        max_namespace_tasks: 1,
    };
    let first = machine.apply(BrokerCommand::PublishTask(command.clone()))?;
    assert_eq!(machine.state().revision().get(), 2);
    assert_eq!(first.changes.tasks, [TaskId::new("task-1")?]);
    let BrokerMutationResult::TaskPublished(first_result) = first.result else {
        return Err("publish result must be TaskPublished".into());
    };
    assert_eq!(first_result.status, TaskStatus::Queued);

    let retry = machine.apply(BrokerCommand::PublishTask(PublishTaskCommand {
        max_namespace_tasks: 0,
        ..command.clone()
    }))?;
    assert_eq!(retry.changes, StateChangeSet::default());
    assert_eq!(machine.state().revision().get(), 2);

    let conflict = machine.apply(BrokerCommand::PublishTask(PublishTaskCommand {
        objective: TaskObjective::new("different")?,
        ..command
    }));
    assert!(matches!(conflict, Err(StateMachineError::TaskConflict(_))));
    Ok(())
}

#[test]
fn publish_task_requires_namespace_and_enforces_per_namespace_capacity()
-> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    let missing = machine.apply(BrokerCommand::PublishTask(PublishTaskCommand {
        namespace_id: namespace_id()?,
        task_id: TaskId::new("task-1")?,
        objective: TaskObjective::new("missing namespace")?,
        created_at_ms: TimestampMs::new(1),
        max_namespace_tasks: 1,
    }));
    assert!(matches!(
        missing,
        Err(StateMachineError::NamespaceNotFound(_))
    ));

    ensure_namespace(&mut machine, 8)?;
    machine.apply(BrokerCommand::PublishTask(PublishTaskCommand {
        namespace_id: namespace_id()?,
        task_id: TaskId::new("task-1")?,
        objective: TaskObjective::new("one")?,
        created_at_ms: TimestampMs::new(1),
        max_namespace_tasks: 1,
    }))?;
    let full = machine.apply(BrokerCommand::PublishTask(PublishTaskCommand {
        namespace_id: namespace_id()?,
        task_id: TaskId::new("task-2")?,
        objective: TaskObjective::new("two")?,
        created_at_ms: TimestampMs::new(2),
        max_namespace_tasks: 1,
    }));
    assert!(matches!(
        full,
        Err(StateMachineError::CapacityExceeded {
            resource: "Broker Task",
            max: 1
        })
    ));
    Ok(())
}

#[test]
fn ensure_consumer_group_initializes_defaults_and_rejects_namespace_conflict()
-> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    ensure_namespace(&mut machine, 8)?;
    machine.apply(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
        namespace_id: NamespaceId::new("project-b")?,
        max_namespaces: 8,
    }))?;
    let group_id = ConsumerGroupId::new("engineering")?;
    let first = machine.apply(BrokerCommand::EnsureConsumerGroup(
        EnsureConsumerGroupCommand {
            namespace_id: namespace_id()?,
            group_id: group_id.clone(),
            max_namespace_groups: 1,
        },
    ))?;
    let group = expect_group(first.result)?;
    assert_eq!(group.generation.get(), 0);
    assert_eq!(group.group_revision.get(), 1);
    assert_eq!(group.member_count, 0);

    let retry = machine.apply(BrokerCommand::EnsureConsumerGroup(
        EnsureConsumerGroupCommand {
            namespace_id: namespace_id()?,
            group_id: group_id.clone(),
            max_namespace_groups: 0,
        },
    ))?;
    assert_eq!(retry.changes, StateChangeSet::default());

    let conflict = machine.apply(BrokerCommand::EnsureConsumerGroup(
        EnsureConsumerGroupCommand {
            namespace_id: NamespaceId::new("project-b")?,
            group_id,
            max_namespace_groups: 8,
        },
    ));
    assert!(matches!(
        conflict,
        Err(StateMachineError::ConsumerGroupConflict(_))
    ));
    Ok(())
}

#[test]
fn join_retry_and_heartbeat_preserve_global_revision_semantics() -> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    let group_id = ensure_group(&mut machine)?;
    let member_id = ConsumerId::new("worker-a")?;
    let capabilities = Capabilities::new(["review", "code", "review"])?;
    let before_join_revision = machine.state().revision();

    let joined = machine.apply(BrokerCommand::JoinConsumerGroup(JoinConsumerGroupCommand {
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        capabilities: capabilities.clone(),
        now_ms: TimestampMs::new(1_000),
        max_group_members: 256,
    }))?;
    assert_eq!(
        machine.state().revision().get(),
        before_join_revision.get() + 1
    );
    assert_eq!(
        joined.changes.groups.as_slice(),
        std::slice::from_ref(&group_id)
    );
    let joined_group = expect_group(joined.result)?;
    assert_eq!(joined_group.generation.get(), 1);
    assert_eq!(joined_group.member_count, 1);

    let retry_revision = machine.state().revision();
    let retry = machine.apply(BrokerCommand::JoinConsumerGroup(JoinConsumerGroupCommand {
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        capabilities: Capabilities::new(["code", "review"])?,
        now_ms: TimestampMs::new(1_000),
        max_group_members: 0,
    }))?;
    assert_eq!(machine.state().revision(), retry_revision);
    assert_eq!(retry.changes, StateChangeSet::default());

    let refreshed = machine.apply(BrokerCommand::JoinConsumerGroup(JoinConsumerGroupCommand {
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        capabilities,
        now_ms: TimestampMs::new(2_000),
        max_group_members: 0,
    }))?;
    assert_eq!(machine.state().revision().get(), retry_revision.get() + 1);
    assert_eq!(expect_group(refreshed.result)?.generation.get(), 1);

    let heartbeat_revision = machine.state().revision();
    let unchanged = machine.apply(BrokerCommand::Heartbeat(HeartbeatCommand {
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        expected_generation: Generation::new(1),
        now_ms: TimestampMs::new(2_000),
    }))?;
    assert_eq!(machine.state().revision(), heartbeat_revision);
    assert_eq!(unchanged.changes, StateChangeSet::default());

    let updated = machine.apply(BrokerCommand::Heartbeat(HeartbeatCommand {
        group_id: group_id.clone(),
        member_id,
        expected_generation: Generation::new(1),
        now_ms: TimestampMs::new(3_000),
    }))?;
    assert_eq!(
        machine.state().revision().get(),
        heartbeat_revision.get() + 1
    );
    assert_eq!(updated.changes.groups, [group_id]);
    let BrokerMutationResult::Heartbeat(heartbeat) = updated.result else {
        return Err("heartbeat result must be Heartbeat".into());
    };
    assert_eq!(heartbeat.generation.get(), 1);
    assert_eq!(heartbeat.member_revision.get(), 3);
    Ok(())
}

#[test]
fn stale_generation_is_rejected_and_leave_advances_generation() -> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    let member_id = ConsumerId::new("worker-a")?;
    let (group_id, _) = join_worker(&mut machine, &member_id)?;

    let stale = machine.apply(BrokerCommand::Heartbeat(HeartbeatCommand {
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        expected_generation: Generation::new(0),
        now_ms: TimestampMs::new(2_000),
    }));
    assert!(matches!(
        stale,
        Err(StateMachineError::ConsumerGroupTransition(
            ConsumerGroupError::StaleGeneration { .. }
        ))
    ));

    let before_leave_revision = machine.state().revision();
    let left = machine.apply(BrokerCommand::LeaveConsumerGroup(
        LeaveConsumerGroupCommand {
            group_id: group_id.clone(),
            member_id,
            expected_generation: Generation::new(1),
        },
    ))?;
    assert_eq!(
        machine.state().revision().get(),
        before_leave_revision.get() + 1
    );
    assert_eq!(left.changes.groups, [group_id]);
    let left_group = expect_group(left.result)?;
    assert_eq!(left_group.generation.get(), 2);
    assert_eq!(left_group.member_count, 0);
    Ok(())
}

#[test]
fn membership_commands_reject_unknown_group() -> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    let group_id = ConsumerGroupId::new("missing")?;
    let join = machine.apply(BrokerCommand::JoinConsumerGroup(JoinConsumerGroupCommand {
        group_id: group_id.clone(),
        member_id: ConsumerId::new("worker-a")?,
        capabilities: Capabilities::new(["code"])?,
        now_ms: TimestampMs::new(1_000),
        max_group_members: 256,
    }));
    assert_eq!(
        join,
        Err(StateMachineError::ConsumerGroupNotFound(group_id))
    );
    Ok(())
}

#[test]
fn global_stale_reap_uses_oldest_heartbeat_order_and_one_revision_per_command()
-> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    ensure_namespace(&mut machine, 8)?;
    let group_a = ConsumerGroupId::new("group-a")?;
    let group_b = ConsumerGroupId::new("group-b")?;
    for group_id in [&group_a, &group_b] {
        machine.apply(BrokerCommand::EnsureConsumerGroup(
            EnsureConsumerGroupCommand {
                namespace_id: namespace_id()?,
                group_id: group_id.clone(),
                max_namespace_groups: 8,
            },
        ))?;
    }

    for (group_id, member_id, heartbeat_ms) in [
        (&group_a, "a-old", 1_000),
        (&group_b, "b-old", 2_000),
        (&group_a, "a-new", 4_000),
        (&group_b, "b-new", 5_000),
    ] {
        join_member(
            &mut machine,
            group_id,
            &ConsumerId::new(member_id)?,
            heartbeat_ms,
        )?;
    }

    let before_reap = machine.state().revision();
    let reaped = machine.apply(BrokerCommand::ReapStaleMembers(ReapStaleMembersCommand {
        stale_before_ms: TimestampMs::new(5_000),
        max_members: 2,
    }))?;
    assert_eq!(machine.state().revision().get(), before_reap.get() + 1);
    let BrokerMutationResult::StaleMembersReaped(result) = reaped.result else {
        return Err("reap result must be StaleMembersReaped".into());
    };
    assert_eq!(result.reaped_count, 2);
    assert_eq!(result.affected_group_count, 2);
    assert_eq!(reaped.changes.groups, [group_a.clone(), group_b.clone()]);

    for (group_id, expected) in [(&group_a, "a-new"), (&group_b, "b-new")] {
        let remaining = machine
            .state()
            .group(group_id)
            .map(|group| {
                group
                    .consumers()
                    .map(|member| member.consumer_id().as_str())
                    .collect::<Vec<_>>()
            })
            .ok_or("group must exist")?;
        assert_eq!(remaining, [expected]);
    }
    Ok(())
}

#[test]
fn stale_reap_observes_refreshed_heartbeat_and_noop_does_not_mutate() -> Result<(), Box<dyn Error>>
{
    let mut machine = BrokerStateMachine::default();
    let group_id = ensure_group(&mut machine)?;
    let member_id = ConsumerId::new("worker-a")?;
    join_member(&mut machine, &group_id, &member_id, 1_000)?;
    join_member(&mut machine, &group_id, &member_id, 10_000)?;

    let before_reap = machine.state().revision();
    let reaped = machine.apply(BrokerCommand::ReapStaleMembers(ReapStaleMembersCommand {
        stale_before_ms: TimestampMs::new(5_000),
        max_members: 8,
    }))?;
    assert_eq!(machine.state().revision(), before_reap);
    assert_eq!(reaped.changes, StateChangeSet::default());
    let BrokerMutationResult::StaleMembersReaped(result) = reaped.result else {
        return Err("reap result must be StaleMembersReaped".into());
    };
    assert_eq!(result.reaped_count, 0);
    assert_eq!(result.affected_group_count, 0);
    assert_eq!(
        machine
            .state()
            .group(&group_id)
            .map(crate::ConsumerGroup::consumer_count),
        Some(1)
    );
    Ok(())
}

#[test]
fn claim_uses_oldest_ready_task_and_is_idempotent_for_same_active_lease()
-> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    let member_id = ConsumerId::new("worker-a")?;
    let (group_id, generation) = join_worker(&mut machine, &member_id)?;
    let newer = publish_task(&mut machine, "task-newer", 2_000)?;
    let older = publish_task(&mut machine, "task-older", 1_000)?;
    let lease_id = LeaseId::new("lease-1")?;
    let before_claim = machine.state().revision();
    let command = claim_cmd(&group_id, &member_id, generation, &lease_id, 3_000, 10_000);

    let claimed = machine.apply(BrokerCommand::ClaimTask(command.clone()))?;
    assert_eq!(machine.state().revision().get(), before_claim.get() + 1);
    let lease = expect_claimed(claimed.result)?;
    assert_eq!(lease.task_id, older);
    assert_eq!(lease.lease_epoch, LeaseEpoch::new(1));
    assert_eq!(
        claimed.changes.tasks.as_slice(),
        std::slice::from_ref(&older)
    );
    assert_eq!(
        machine.state().task(&newer).map(crate::Task::status),
        Some(TaskStatus::Queued)
    );

    let revision_after_claim = machine.state().revision();
    let retry = machine.apply(BrokerCommand::ClaimTask(command))?;
    assert_eq!(machine.state().revision(), revision_after_claim);
    assert_eq!(retry.changes, StateChangeSet::default());
    let retry_lease = expect_claimed(retry.result)?;
    assert_eq!(retry_lease.task_id, older);
    assert_eq!(retry_lease.lease_id, lease_id);
    Ok(())
}

#[test]
fn claim_rejects_stale_term_generation_and_duplicate_lease_owner() -> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    let worker_a = ConsumerId::new("worker-a")?;
    let worker_b = ConsumerId::new("worker-b")?;
    let (group_id, _) = join_worker(&mut machine, &worker_a)?;
    let generation = join_member(&mut machine, &group_id, &worker_b, 1_100)?.generation;
    publish_task(&mut machine, "task-1", 2_000)?;
    let lease_id = LeaseId::new("lease-shared")?;

    let mut stale_term_cmd = claim_cmd(
        &group_id,
        &worker_a,
        generation,
        &LeaseId::new("lease-stale-term")?,
        3_000,
        10_000,
    );
    stale_term_cmd.expected_term = Term::new(2)?;
    assert!(matches!(
        machine.apply(BrokerCommand::ClaimTask(stale_term_cmd)),
        Err(StateMachineError::StaleTerm { .. })
    ));

    let stale_generation = machine.apply(BrokerCommand::ClaimTask(claim_cmd(
        &group_id,
        &worker_a,
        Generation::new(generation.get() - 1),
        &LeaseId::new("lease-stale-generation")?,
        3_000,
        10_000,
    )));
    assert!(matches!(
        stale_generation,
        Err(StateMachineError::ConsumerGroupTransition(
            ConsumerGroupError::StaleGeneration { .. }
        ))
    ));

    machine.apply(BrokerCommand::ClaimTask(claim_cmd(
        &group_id, &worker_a, generation, &lease_id, 3_000, 10_000,
    )))?;
    let duplicate = machine.apply(BrokerCommand::ClaimTask(claim_cmd(
        &group_id, &worker_b, generation, &lease_id, 3_001, 10_000,
    )));
    assert_eq!(duplicate, Err(StateMachineError::LeaseIdConflict(lease_id)));
    Ok(())
}

#[test]
fn expired_lease_requeues_and_reclaims_with_one_global_revision_and_next_epoch()
-> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    let member_id = ConsumerId::new("worker-a")?;
    let (group_id, generation) = join_worker(&mut machine, &member_id)?;
    let task_id = publish_task(&mut machine, "task-1", 1_500)?;
    machine.apply(BrokerCommand::ClaimTask(claim_cmd(
        &group_id,
        &member_id,
        generation,
        &LeaseId::new("lease-1")?,
        2_000,
        1_000,
    )))?;
    let before_reclaim = machine.state().revision();

    let reclaimed = machine.apply(BrokerCommand::ClaimTask(claim_cmd(
        &group_id,
        &member_id,
        generation,
        &LeaseId::new("lease-2")?,
        3_000,
        1_000,
    )))?;
    assert_eq!(machine.state().revision().get(), before_reclaim.get() + 1);
    let lease = expect_claimed(reclaimed.result)?;
    assert_eq!(lease.task_id, task_id);
    assert_eq!(lease.lease_epoch, LeaseEpoch::new(2));
    let TaskState::Leased(stored) = machine
        .state()
        .task(&task_id)
        .map(crate::Task::state)
        .ok_or("task must exist")?
    else {
        return Err("reclaimed task must be leased".into());
    };
    assert_eq!(stored.lease_epoch().get(), 2);
    Ok(())
}

#[test]
fn overflowing_claim_leaves_ready_and_expired_tasks_claimable() -> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    let member_id = ConsumerId::new("worker-a")?;
    let (group_id, generation) = join_worker(&mut machine, &member_id)?;
    let claim = |lease_id: &str, now_ms, duration_ms| -> Result<_, Box<dyn Error>> {
        Ok(BrokerCommand::ClaimTask(claim_cmd(
            &group_id,
            &member_id,
            generation,
            &LeaseId::new(lease_id)?,
            now_ms,
            duration_ms,
        )))
    };

    let empty = machine.apply(claim("lease-empty", 2_000, u64::MAX)?)?;
    assert!(expect_claimed(empty.result).is_err());

    let task_id = publish_task(&mut machine, "task-1", 1_500)?;
    let before_ready = machine.state().checkpoint();
    assert_eq!(
        machine.apply(claim("lease-1", 2_000, u64::MAX)?),
        Err(StateMachineError::TimestampOverflow)
    );
    assert_eq!(machine.state().checkpoint(), before_ready);
    let claimed = machine.apply(claim("lease-1", 2_000, 1_000)?)?;
    assert_eq!(expect_claimed(claimed.result)?.task_id, task_id);

    let before_expired = machine.state().checkpoint();
    assert_eq!(
        machine.apply(claim("lease-2", 3_000, u64::MAX)?),
        Err(StateMachineError::TimestampOverflow)
    );
    assert_eq!(machine.state().checkpoint(), before_expired);
    let reclaimed = machine.apply(claim("lease-2", 3_000, 1_000)?)?;
    let lease = expect_claimed(reclaimed.result)?;
    assert_eq!(lease.task_id, task_id);
    assert_eq!(lease.lease_epoch, LeaseEpoch::new(2));
    Ok(())
}

#[test]
fn renew_keeps_epoch_and_the_replaced_deadline_cannot_requeue() -> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    let member_id = ConsumerId::new("worker-a")?;
    let (group_id, generation) = join_worker(&mut machine, &member_id)?;
    let task_id = publish_task(&mut machine, "task-1", 1_500)?;
    let lease_id = LeaseId::new("lease-1")?;
    let claimed = machine.apply(BrokerCommand::ClaimTask(claim_cmd(
        &group_id, &member_id, generation, &lease_id, 2_000, 1_000,
    )))?;
    let lease_epoch = expect_claimed(claimed.result)?.lease_epoch;
    let before_renew = machine.state().revision();

    let renewed = machine.apply(BrokerCommand::RenewTaskLease(RenewTaskLeaseCommand {
        task_id: task_id.clone(),
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        expected_term: Term::INITIAL,
        expected_generation: generation,
        expected_lease_epoch: lease_epoch,
        lease_id,
        now_ms: TimestampMs::new(2_500),
        lease_duration_ms: 5_000,
    }))?;
    assert_eq!(machine.state().revision().get(), before_renew.get() + 1);
    let BrokerMutationResult::TaskLeaseRenewed(renewed) = renewed.result else {
        return Err("renew result must be TaskLeaseRenewed".into());
    };
    assert_eq!(renewed.lease_epoch, lease_epoch);
    assert_eq!(renewed.lease_expires_at_ms, TimestampMs::new(7_500));

    let no_ready = machine.apply(BrokerCommand::ClaimTask(claim_cmd(
        &group_id,
        &member_id,
        generation,
        &LeaseId::new("lease-2")?,
        3_000,
        1_000,
    )))?;
    let BrokerMutationResult::TaskClaim(no_ready) = no_ready.result else {
        return Err("claim result must be TaskClaim".into());
    };
    assert_eq!(no_ready.claimed, None);
    assert_eq!(
        machine.state().task(&task_id).map(crate::Task::status),
        Some(TaskStatus::Leased)
    );
    Ok(())
}

#[test]
fn complete_is_fenced_and_identical_retry_does_not_mutate() -> Result<(), Box<dyn Error>> {
    let mut machine = BrokerStateMachine::default();
    let member_id = ConsumerId::new("worker-a")?;
    let (group_id, generation) = join_worker(&mut machine, &member_id)?;
    let task_id = publish_task(&mut machine, "task-1", 1_500)?;
    let lease_id = LeaseId::new("lease-1")?;
    let claimed = machine.apply(BrokerCommand::ClaimTask(claim_cmd(
        &group_id, &member_id, generation, &lease_id, 2_000, 10_000,
    )))?;
    let lease_epoch = expect_claimed(claimed.result)?.lease_epoch;

    let completion = CompleteTaskCommand {
        task_id,
        group_id,
        member_id,
        expected_term: Term::INITIAL,
        expected_generation: generation,
        expected_lease_epoch: lease_epoch,
        lease_id,
        result: TaskResult::new("done")?,
        completed_at_ms: TimestampMs::new(3_000),
    };
    let stale = machine.apply(BrokerCommand::CompleteTask(CompleteTaskCommand {
        expected_lease_epoch: LeaseEpoch::new(lease_epoch.get() + 1),
        ..completion.clone()
    }));
    assert_eq!(
        stale,
        Err(StateMachineError::TaskTransition(
            TaskTransitionError::StaleLeaseEpoch
        ))
    );

    let before_complete = machine.state().revision();
    let completed = machine.apply(BrokerCommand::CompleteTask(completion.clone()))?;
    assert_eq!(machine.state().revision().get(), before_complete.get() + 1);
    let BrokerMutationResult::TaskCompleted(result) = completed.result else {
        return Err("complete result must be TaskCompleted".into());
    };
    assert_eq!(result.status, TaskStatus::Completed);

    let retry_revision = machine.state().revision();
    let retry = machine.apply(BrokerCommand::CompleteTask(completion.clone()))?;
    assert_eq!(machine.state().revision(), retry_revision);
    assert_eq!(retry.changes, StateChangeSet::default());

    let conflict = machine.apply(BrokerCommand::CompleteTask(CompleteTaskCommand {
        result: TaskResult::new("different")?,
        completed_at_ms: TimestampMs::new(3_001),
        ..completion
    }));
    assert_eq!(
        conflict,
        Err(StateMachineError::TaskTransition(
            TaskTransitionError::AlreadyCompleted
        ))
    );
    Ok(())
}
