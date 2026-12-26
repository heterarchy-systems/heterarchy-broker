use std::cmp::Reverse;

use crate::commands::{
    ClaimTaskCommand, CompleteTaskCommand, PruneCompletedTasksCommand, PublishTaskCommand,
    RenewTaskLeaseCommand,
};
use crate::results::{
    ClaimedTaskLease, CompletedTasksPrunedResult, TaskClaimResult, TaskCompletedResult,
    TaskLeaseRenewedResult, TaskPublishedResult,
};
use crate::{
    CompletionOutcome, ConsumerGroupId, ConsumerId, LeaseFence, LeaseGrant, LeasedTask,
    NamespaceId, Task, TaskId, TaskState, TaskStatus, TaskTransitionError, TimestampMs,
};

use super::{BrokerStateMachine, StateMachineError};

fn active_lease(task: &Task) -> Option<&LeasedTask> {
    match task.state() {
        TaskState::Leased(lease) => Some(lease),
        TaskState::Queued(_) | TaskState::Completed(_) => None,
    }
}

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
        let group = self.group(&command.group_id)?;
        group.require_generation(command.expected_generation)?;
        group.require_member(&command.member_id)?;
        let namespace_id = group.namespace_id().clone();
        let generation = group.generation();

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

        if self.has_claimable_task(&namespace_id, command.now_ms) {
            // An overflow must fail before a lease is recovered or a Task leaves the ready queue.
            Self::checked_deadline(command.now_ms, command.lease_duration_ms)?;
            self.state.revision.next()?;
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
            .insert((expires_at_ms, task_id.clone()));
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
        self.group(&command.group_id)?
            .require_member(&command.member_id)?;
        let expires_at_ms = Self::checked_deadline(command.now_ms, command.lease_duration_ms)?;
        let next_global_revision = self.state.revision.next()?;
        let task = self
            .state
            .tasks
            .get_mut(&command.task_id)
            .ok_or_else(|| StateMachineError::TaskNotFound(command.task_id.clone()))?;
        let previous_expires_at_ms = active_lease(task).map(LeasedTask::expires_at_ms);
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
        let task_revision = task.revision();
        let expirations = self
            .lease_expirations
            .entry(task.namespace_id().clone())
            .or_default();
        if let Some(previous_expires_at_ms) = previous_expires_at_ms {
            expirations.remove(&(previous_expires_at_ms, command.task_id.clone()));
        }
        expirations.insert((expires_at_ms, command.task_id.clone()));
        self.changed_tasks.insert(command.task_id.clone());
        self.state.revision = next_global_revision;
        Ok(TaskLeaseRenewedResult {
            metadata: self.metadata(),
            task_id: command.task_id,
            task_revision,
            lease_id: command.lease_id,
            lease_epoch: command.expected_lease_epoch,
            lease_expires_at_ms: expires_at_ms,
            generation: command.expected_generation,
        })
    }

    pub(super) fn complete_task(
        &mut self,
        command: CompleteTaskCommand,
    ) -> Result<TaskCompletedResult, StateMachineError> {
        self.require_term(command.expected_term)?;
        self.group(&command.group_id)?
            .require_member(&command.member_id)?;
        let next_global_revision = self.state.revision.next()?;
        let task = self
            .state
            .tasks
            .get_mut(&command.task_id)
            .ok_or_else(|| StateMachineError::TaskNotFound(command.task_id.clone()))?;
        let finished_lease = active_lease(task).cloned();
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
        let task_revision = task.revision();
        let status = task.status();
        let namespace_id = task.namespace_id().clone();

        if let (CompletionOutcome::Completed, Some(lease)) = (outcome, finished_lease) {
            self.unindex_lease(&namespace_id, &command.task_id, &lease);
            self.completed_tasks
                .insert((command.completed_at_ms, command.task_id.clone()));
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

        let selected = self
            .completed_tasks
            .iter()
            .take_while(|(completed_at_ms, _)| *completed_at_ms <= command.completed_before_ms)
            .take(command.max_tasks)
            .cloned()
            .collect::<Vec<_>>();
        if !selected.is_empty() {
            self.state.revision = self.state.revision.next()?;
        }
        let pruned_count = selected.len();
        for entry in selected {
            self.completed_tasks.remove(&entry);
            let (_, task_id) = entry;
            if let Some(task) = self.state.tasks.remove(&task_id)
                && let Some(count) = self.namespace_task_counts.get_mut(task.namespace_id())
            {
                *count -= 1;
            }
            self.deleted_tasks.insert(task_id);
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

    /// Whether a claim at `now_ms` would find a ready Task or an expired lease to recover.
    fn has_claimable_task(&self, namespace_id: &NamespaceId, now_ms: TimestampMs) -> bool {
        let is_queued = |task_id| {
            self.state
                .tasks
                .get(task_id)
                .is_some_and(|task| task.status() == TaskStatus::Queued)
        };
        self.ready_tasks
            .get(namespace_id)
            .is_some_and(|heap| heap.iter().any(|Reverse((_, task_id))| is_queued(task_id)))
            || self
                .lease_expirations
                .get(namespace_id)
                .and_then(|expirations| expirations.first())
                .is_some_and(|(expires_at_ms, _)| *expires_at_ms <= now_ms)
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
        let Some(expirations) = self.lease_expirations.get(namespace_id) else {
            return Ok(0);
        };
        let expired = expirations
            .iter()
            .take_while(|(expires_at_ms, _)| *expires_at_ms <= now_ms)
            .map(|(_, task_id)| task_id.clone())
            .collect::<Vec<_>>();
        let mut recovered = 0;
        for task_id in expired {
            if self.requeue_task(&task_id, |task| task.requeue_if_expired(now_ms))? {
                recovered += 1;
            }
        }
        Ok(recovered)
    }

    /// Apply one requeue transition and move the Task from the lease indexes to the ready queue.
    fn requeue_task(
        &mut self,
        task_id: &TaskId,
        requeue: impl FnOnce(&mut Task) -> Result<bool, TaskTransitionError>,
    ) -> Result<bool, StateMachineError> {
        let task = self
            .state
            .tasks
            .get_mut(task_id)
            .ok_or_else(|| StateMachineError::TaskNotFound(task_id.clone()))?;
        let Some(lease) = active_lease(task).cloned() else {
            return Ok(false);
        };
        if !requeue(task)? {
            return Ok(false);
        }
        let namespace_id = task.namespace_id().clone();
        let created_at_ms = task.created_at_ms();
        self.unindex_lease(&namespace_id, task_id, &lease);
        self.ready_tasks
            .entry(namespace_id)
            .or_default()
            .push(Reverse((created_at_ms, task_id.clone())));
        self.changed_tasks.insert(task_id.clone());
        Ok(true)
    }

    fn unindex_lease(&mut self, namespace_id: &NamespaceId, task_id: &TaskId, lease: &LeasedTask) {
        self.active_lease_tasks.remove(lease.lease_id());
        if let Some(expirations) = self.lease_expirations.get_mut(namespace_id) {
            expirations.remove(&(lease.expires_at_ms(), task_id.clone()));
        }
        let member = (lease.group_id().clone(), lease.owner_member_id().clone());
        if let Some(tasks) = self.member_lease_tasks.get_mut(&member) {
            tasks.remove(task_id);
            if tasks.is_empty() {
                self.member_lease_tasks.remove(&member);
            }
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
            if let Some(task) = self.state.tasks.get(task_id) {
                task.revision().next()?;
            }
        }
        Ok(())
    }

    pub(super) fn requeue_member_leases(
        &mut self,
        group_id: &ConsumerGroupId,
        member_id: &ConsumerId,
    ) -> Result<(), StateMachineError> {
        let member = (group_id.clone(), member_id.clone());
        for task_id in self.member_lease_tasks.remove(&member).unwrap_or_default() {
            self.requeue_task(&task_id, |task| {
                task.requeue_for_member(group_id, member_id)
            })?;
        }
        Ok(())
    }
}
