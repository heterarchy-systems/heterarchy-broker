use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use crate::commands::{
    ClaimTaskCommand, CompleteTaskCommand, PruneCompletedTasksCommand, PublishTaskCommand,
    RenewTaskLeaseCommand,
};
use crate::results::{
    ClaimedTaskLease, CompletedTasksPrunedResult, TaskClaimResult, TaskCompletedResult,
    TaskLeaseRenewedResult, TaskPublishedResult,
};
use crate::{
    CompletionOutcome, ConsumerGroupId, ConsumerId, LeaseFence, LeaseGrant, NamespaceId, Task,
    TaskId, TaskState, TaskStatus, TaskTransitionError, TimestampMs,
};

use super::{BrokerStateMachine, StateMachineError};

impl BrokerStateMachine {
    pub(super) fn publish_task(
        &mut self,
        command: PublishTaskCommand,
    ) -> Result<TaskPublishedResult, StateMachineError> {
        self.require_namespace(&command.namespace_id)?;
        if let Some(task) = self.state.tasks.get(&command.task_id) {
            if task.namespace_id() != &command.namespace_id
                || task.objective() != &command.objective
            {
                return Err(StateMachineError::TaskConflict(command.task_id));
            }
            return Ok(TaskPublishedResult {
                metadata: self.metadata(),
                task_id: task.task_id().clone(),
                task_revision: task.revision(),
                status: task.status(),
            });
        }
        if command.max_namespace_tasks == 0 {
            return Err(StateMachineError::InvalidCapacity {
                field: "max_namespace_tasks",
            });
        }
        let current_count = self
            .namespace_task_counts
            .get(&command.namespace_id)
            .copied()
            .unwrap_or(0);
        if current_count >= command.max_namespace_tasks {
            return Err(StateMachineError::CapacityExceeded {
                resource: "Broker Task",
                max: command.max_namespace_tasks,
            });
        }

        let next_revision = self.state.revision.next()?;
        let namespace_id = command.namespace_id;
        let task_id = command.task_id;
        let task = Task::new(
            task_id.clone(),
            namespace_id.clone(),
            command.objective,
            command.created_at_ms,
        );
        let task_revision = task.revision();
        let status = task.status();
        self.state.tasks.insert(task_id.clone(), task);
        self.namespace_task_counts
            .insert(namespace_id.clone(), current_count + 1);
        self.ready_tasks
            .entry(namespace_id)
            .or_default()
            .push(Reverse((command.created_at_ms, task_id.clone())));
        self.state.revision = next_revision;
        self.changed_tasks.insert(task_id.clone());
        Ok(TaskPublishedResult {
            metadata: self.metadata(),
            task_id,
            task_revision,
            status,
        })
    }

    pub(super) fn claim_task(
        &mut self,
        command: ClaimTaskCommand,
    ) -> Result<TaskClaimResult, StateMachineError> {
        self.require_term(command.expected_term)?;
        let (namespace_id, generation) = self.require_group_member(
            &command.group_id,
            &command.member_id,
            command.expected_generation,
        )?;

        if let Some(existing_task_id) = self.active_lease_tasks.get(&command.lease_id) {
            let task = self
                .state
                .tasks
                .get(existing_task_id)
                .ok_or_else(|| StateMachineError::TaskNotFound(existing_task_id.clone()))?;
            if let TaskState::Leased(lease) = task.state()
                && lease.owner_member_id() == &command.member_id
                && lease.group_id() == &command.group_id
            {
                return Ok(TaskClaimResult {
                    metadata: self.metadata(),
                    claimed: Some(ClaimedTaskLease {
                        task_id: task.task_id().clone(),
                        objective: task.objective().clone(),
                        task_revision: task.revision(),
                        lease_id: lease.lease_id().clone(),
                        lease_epoch: lease.lease_epoch(),
                        lease_expires_at_ms: lease.expires_at_ms(),
                    }),
                    generation,
                });
            }
            return Err(StateMachineError::LeaseIdConflict(command.lease_id));
        }

        let recovered = self.recover_expired_leases(&namespace_id, command.now_ms)?;
        let Some(task_id) = self.pop_ready_task(&namespace_id) else {
            if recovered > 0 {
                self.state.revision = self.state.revision.next()?;
            }
            return Ok(TaskClaimResult {
                metadata: self.metadata(),
                claimed: None,
                generation,
            });
        };

        let expires_at_ms = Self::checked_deadline(command.now_ms, command.lease_duration_ms)?;
        let next_global_revision = self.state.revision.next()?;
        let claimed = {
            let task = self
                .state
                .tasks
                .get_mut(&task_id)
                .ok_or_else(|| StateMachineError::TaskNotFound(task_id.clone()))?;
            task.claim(LeaseGrant::new(
                command.lease_id.clone(),
                command.member_id.clone(),
                command.group_id.clone(),
                generation,
                expires_at_ms,
            ))?;
            let TaskState::Leased(lease) = task.state() else {
                return Err(StateMachineError::TaskTransition(
                    TaskTransitionError::NotLeased {
                        status: task.status(),
                    },
                ));
            };
            ClaimedTaskLease {
                task_id: task.task_id().clone(),
                objective: task.objective().clone(),
                task_revision: task.revision(),
                lease_id: lease.lease_id().clone(),
                lease_epoch: lease.lease_epoch(),
                lease_expires_at_ms: lease.expires_at_ms(),
            }
        };

        self.active_lease_tasks
            .insert(command.lease_id.clone(), task_id.clone());
        self.member_lease_tasks
            .entry((command.group_id.clone(), command.member_id.clone()))
            .or_default()
            .insert(task_id.clone());
        self.lease_expirations
            .entry(namespace_id)
            .or_default()
            .push(Reverse((
                expires_at_ms,
                task_id.clone(),
                claimed.lease_epoch,
            )));
        self.changed_tasks.insert(task_id);
        self.state.revision = next_global_revision;

        Ok(TaskClaimResult {
            metadata: self.metadata(),
            claimed: Some(claimed),
            generation,
        })
    }

    pub(super) fn renew_task_lease(
        &mut self,
        command: RenewTaskLeaseCommand,
    ) -> Result<TaskLeaseRenewedResult, StateMachineError> {
        self.require_term(command.expected_term)?;
        self.require_current_group_member(&command.group_id, &command.member_id)?;
        let expires_at_ms = Self::checked_deadline(command.now_ms, command.lease_duration_ms)?;
        let next_global_revision = self.state.revision.next()?;
        let (namespace_id, task_revision, lease_epoch) = {
            let task = self
                .state
                .tasks
                .get_mut(&command.task_id)
                .ok_or_else(|| StateMachineError::TaskNotFound(command.task_id.clone()))?;
            let namespace_id = task.namespace_id().clone();
            task.renew(
                LeaseFence::new(
                    &command.lease_id,
                    &command.member_id,
                    &command.group_id,
                    command.expected_generation,
                    command.expected_lease_epoch,
                    command.now_ms,
                ),
                expires_at_ms,
            )?;
            let TaskState::Leased(lease) = task.state() else {
                return Err(StateMachineError::TaskTransition(
                    TaskTransitionError::NotLeased {
                        status: task.status(),
                    },
                ));
            };
            (namespace_id, task.revision(), lease.lease_epoch())
        };

        self.lease_expirations
            .entry(namespace_id)
            .or_default()
            .push(Reverse((
                expires_at_ms,
                command.task_id.clone(),
                lease_epoch,
            )));
        self.changed_tasks.insert(command.task_id.clone());
        self.state.revision = next_global_revision;
        Ok(TaskLeaseRenewedResult {
            metadata: self.metadata(),
            task_id: command.task_id,
            task_revision,
            lease_id: command.lease_id,
            lease_epoch,
            lease_expires_at_ms: expires_at_ms,
            generation: command.expected_generation,
        })
    }

    pub(super) fn complete_task(
        &mut self,
        command: CompleteTaskCommand,
    ) -> Result<TaskCompletedResult, StateMachineError> {
        self.require_term(command.expected_term)?;
        self.require_current_group_member(&command.group_id, &command.member_id)?;
        let next_global_revision = self.state.revision.next()?;
        let (outcome, task_revision, status) = {
            let task = self
                .state
                .tasks
                .get_mut(&command.task_id)
                .ok_or_else(|| StateMachineError::TaskNotFound(command.task_id.clone()))?;
            let outcome = task.complete(
                LeaseFence::new(
                    &command.lease_id,
                    &command.member_id,
                    &command.group_id,
                    command.expected_generation,
                    command.expected_lease_epoch,
                    command.completed_at_ms,
                ),
                command.result,
            )?;
            (outcome, task.revision(), task.status())
        };

        if outcome == CompletionOutcome::Completed {
            self.active_lease_tasks.remove(&command.lease_id);
            self.remove_member_lease_task(&command.group_id, &command.member_id, &command.task_id);
            self.completed_tasks
                .push(Reverse((command.completed_at_ms, command.task_id.clone())));
            self.changed_tasks.insert(command.task_id.clone());
            self.state.revision = next_global_revision;
        }
        Ok(TaskCompletedResult {
            metadata: self.metadata(),
            task_id: command.task_id,
            task_revision,
            status,
        })
    }

    pub(super) fn prune_completed_tasks(
        &mut self,
        command: PruneCompletedTasksCommand,
    ) -> Result<CompletedTasksPrunedResult, StateMachineError> {
        if command.max_tasks == 0 {
            return Err(StateMachineError::InvalidCapacity { field: "max_tasks" });
        }

        let mut probe = self.completed_tasks.clone();
        let mut selected = Vec::new();
        while selected.len() < command.max_tasks {
            let Some(Reverse((completed_at_ms, task_id))) = probe.pop() else {
                break;
            };
            if completed_at_ms > command.completed_before_ms {
                break;
            }
            let Some(task) = self.state.tasks.get(&task_id) else {
                continue;
            };
            let TaskState::Completed(completed) = task.state() else {
                continue;
            };
            if completed.completed_at_ms() == completed_at_ms {
                selected.push((completed_at_ms, task_id, task.namespace_id().clone()));
            }
        }
        if selected.is_empty() {
            return Ok(CompletedTasksPrunedResult {
                metadata: self.metadata(),
                pruned_count: 0,
            });
        }

        let mut per_namespace = BTreeMap::<NamespaceId, usize>::new();
        for (_, _, namespace_id) in &selected {
            *per_namespace.entry(namespace_id.clone()).or_default() += 1;
        }
        for (namespace_id, selected_count) in &per_namespace {
            let current_count = self
                .namespace_task_counts
                .get(namespace_id)
                .copied()
                .unwrap_or(0);
            if current_count < *selected_count {
                return Err(StateMachineError::TaskCountUnderflow(namespace_id.clone()));
            }
        }
        let next_global_revision = self.state.revision.next()?;

        let mut pruned_count = 0;
        while pruned_count < selected.len() {
            let Some(Reverse((completed_at_ms, task_id))) = self.completed_tasks.pop() else {
                break;
            };
            if completed_at_ms > command.completed_before_ms {
                self.completed_tasks
                    .push(Reverse((completed_at_ms, task_id)));
                break;
            }
            let namespace_id = self.state.tasks.get(&task_id).and_then(|task| {
                let TaskState::Completed(completed) = task.state() else {
                    return None;
                };
                (completed.completed_at_ms() == completed_at_ms)
                    .then(|| task.namespace_id().clone())
            });
            let Some(namespace_id) = namespace_id else {
                continue;
            };
            self.state.tasks.remove(&task_id);
            let current_count = self
                .namespace_task_counts
                .get(&namespace_id)
                .copied()
                .ok_or_else(|| StateMachineError::TaskCountUnderflow(namespace_id.clone()))?;
            self.namespace_task_counts
                .insert(namespace_id, current_count - 1);
            self.deleted_tasks.insert(task_id);
            pruned_count += 1;
        }
        if pruned_count > 0 {
            self.state.revision = next_global_revision;
        }
        Ok(CompletedTasksPrunedResult {
            metadata: self.metadata(),
            pruned_count,
        })
    }

    fn checked_deadline(
        now_ms: TimestampMs,
        duration_ms: u64,
    ) -> Result<TimestampMs, StateMachineError> {
        now_ms
            .get()
            .checked_add(duration_ms)
            .map(TimestampMs::new)
            .ok_or(StateMachineError::TimestampOverflow)
    }

    fn pop_ready_task(&mut self, namespace_id: &NamespaceId) -> Option<TaskId> {
        let heap = self.ready_tasks.get_mut(namespace_id)?;
        while let Some(Reverse((_created_at_ms, task_id))) = heap.pop() {
            let is_ready = self
                .state
                .tasks
                .get(&task_id)
                .is_some_and(|task| task.status() == TaskStatus::Queued);
            if is_ready {
                return Some(task_id);
            }
        }
        None
    }

    fn recover_expired_leases(
        &mut self,
        namespace_id: &NamespaceId,
        now_ms: TimestampMs,
    ) -> Result<usize, StateMachineError> {
        let Some(heap) = self.lease_expirations.get_mut(namespace_id) else {
            return Ok(0);
        };
        let mut candidates = BTreeSet::new();
        while let Some(Reverse((expires_at_ms, task_id, lease_epoch))) = heap.peek().cloned() {
            if expires_at_ms > now_ms {
                break;
            }
            heap.pop();
            let Some(task) = self.state.tasks.get(&task_id) else {
                continue;
            };
            let TaskState::Leased(lease) = task.state() else {
                continue;
            };
            if lease.lease_epoch() == lease_epoch && lease.expires_at_ms() == expires_at_ms {
                candidates.insert(task_id);
            }
        }
        let mut recovered = 0;
        for task_id in candidates {
            let lease_identity = self.state.tasks.get(&task_id).and_then(|task| {
                let TaskState::Leased(lease) = task.state() else {
                    return None;
                };
                Some((
                    lease.lease_id().clone(),
                    lease.group_id().clone(),
                    lease.owner_member_id().clone(),
                    task.created_at_ms(),
                ))
            });
            let Some((lease_id, group_id, member_id, created_at_ms)) = lease_identity else {
                continue;
            };
            let requeued = self
                .state
                .tasks
                .get_mut(&task_id)
                .ok_or_else(|| StateMachineError::TaskNotFound(task_id.clone()))?
                .requeue_if_expired(now_ms)?;
            if !requeued {
                continue;
            }
            self.active_lease_tasks.remove(&lease_id);
            self.remove_member_lease_task(&group_id, &member_id, &task_id);
            self.ready_tasks
                .entry(namespace_id.clone())
                .or_default()
                .push(Reverse((created_at_ms, task_id.clone())));
            self.changed_tasks.insert(task_id);
            recovered += 1;
        }
        Ok(recovered)
    }

    fn remove_member_lease_task(
        &mut self,
        group_id: &ConsumerGroupId,
        member_id: &ConsumerId,
        task_id: &TaskId,
    ) {
        let key = (group_id.clone(), member_id.clone());
        let should_remove = self.member_lease_tasks.get_mut(&key).is_some_and(|tasks| {
            tasks.remove(task_id);
            tasks.is_empty()
        });
        if should_remove {
            self.member_lease_tasks.remove(&key);
        }
    }

    pub(super) fn preflight_member_lease_requeue(
        &self,
        group_id: &ConsumerGroupId,
        member_id: &ConsumerId,
    ) -> Result<(), StateMachineError> {
        let key = (group_id.clone(), member_id.clone());
        let Some(task_ids) = self.member_lease_tasks.get(&key) else {
            return Ok(());
        };
        for task_id in task_ids {
            let Some(task) = self.state.tasks.get(task_id) else {
                continue;
            };
            let TaskState::Leased(lease) = task.state() else {
                continue;
            };
            if lease.group_id() == group_id && lease.owner_member_id() == member_id {
                task.revision().next()?;
            }
        }
        Ok(())
    }

    pub(super) fn requeue_member_leases(
        &mut self,
        group_id: &ConsumerGroupId,
        member_id: &ConsumerId,
    ) -> Result<usize, StateMachineError> {
        let key = (group_id.clone(), member_id.clone());
        let task_ids = self.member_lease_tasks.remove(&key).unwrap_or_default();
        let mut requeued = 0;
        for task_id in task_ids {
            let lease_identity = self.state.tasks.get(&task_id).and_then(|task| {
                let TaskState::Leased(lease) = task.state() else {
                    return None;
                };
                if lease.group_id() != group_id || lease.owner_member_id() != member_id {
                    return None;
                }
                Some((lease.lease_id().clone(), task.created_at_ms()))
            });
            let Some((lease_id, created_at_ms)) = lease_identity else {
                continue;
            };
            let did_requeue = self
                .state
                .tasks
                .get_mut(&task_id)
                .ok_or_else(|| StateMachineError::TaskNotFound(task_id.clone()))?
                .requeue_for_member(group_id, member_id)?;
            if !did_requeue {
                continue;
            }
            self.active_lease_tasks.remove(&lease_id);
            let namespace_id = self
                .state
                .tasks
                .get(&task_id)
                .ok_or_else(|| StateMachineError::TaskNotFound(task_id.clone()))?
                .namespace_id()
                .clone();
            self.ready_tasks
                .entry(namespace_id)
                .or_default()
                .push(Reverse((created_at_ms, task_id.clone())));
            self.changed_tasks.insert(task_id);
            requeued += 1;
        }
        Ok(requeued)
    }
}
