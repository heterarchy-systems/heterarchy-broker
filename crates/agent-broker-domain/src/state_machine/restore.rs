use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use crate::checkpoint::{
    AuthorityFenceCheckpoint, BrokerCheckpoint, CheckpointError, ConsumerGroupCheckpoint,
    NamespaceCheckpoint,
};
use crate::{
    ConsumerGroup, ConsumerGroupId, ConsumerId, LeaseId, NamespaceId, Revision, Task, TaskId,
    TaskState,
};

use super::{
    BrokerState, BrokerStateMachine, CompletedTaskHeap, LeaseExpirationHeap, Namespace,
    ReadyTaskHeap,
};

#[derive(Debug, Default)]
struct RestoredIndexes {
    ready_tasks: BTreeMap<NamespaceId, ReadyTaskHeap>,
    lease_expirations: BTreeMap<NamespaceId, LeaseExpirationHeap>,
    active_lease_tasks: BTreeMap<LeaseId, TaskId>,
    member_lease_tasks: BTreeMap<(ConsumerGroupId, ConsumerId), BTreeSet<TaskId>>,
    completed_tasks: CompletedTaskHeap,
    namespace_task_counts: BTreeMap<NamespaceId, usize>,
    namespace_group_counts: BTreeMap<NamespaceId, usize>,
}

impl BrokerStateMachine {
    /// Restore authoritative state from a logical checkpoint and deterministically rebuild every
    /// derived runtime index.
    ///
    /// # Errors
    ///
    /// Returns [`CheckpointError`] for duplicate records, zero entity revisions, unknown namespace
    /// references, or duplicate active lease identities that cannot be represented safely.
    pub fn from_checkpoint(checkpoint: BrokerCheckpoint) -> Result<Self, CheckpointError> {
        if !checkpoint.command_session_owners.is_empty() {
            return Err(CheckpointError::CommandSessionOwnersRequireConsensusAdapter);
        }
        let state = Self::restore_state(checkpoint)?;
        let indexes = Self::rebuild_indexes(&state)?;
        Ok(Self {
            state,
            ready_tasks: indexes.ready_tasks,
            lease_expirations: indexes.lease_expirations,
            active_lease_tasks: indexes.active_lease_tasks,
            member_lease_tasks: indexes.member_lease_tasks,
            completed_tasks: indexes.completed_tasks,
            namespace_task_counts: indexes.namespace_task_counts,
            namespace_group_counts: indexes.namespace_group_counts,
            changed_namespaces: BTreeSet::new(),
            changed_tasks: BTreeSet::new(),
            deleted_tasks: BTreeSet::new(),
            changed_groups: BTreeSet::new(),
            changed_authority_fences: BTreeSet::new(),
        })
    }

    fn restore_state(checkpoint: BrokerCheckpoint) -> Result<BrokerState, CheckpointError> {
        let BrokerCheckpoint {
            term,
            revision,
            standalone_commit_position: _,
            namespaces,
            tasks,
            groups,
            authority_fences,
            command_session_owners: _,
        } = checkpoint;
        let mut state = BrokerState {
            term,
            revision,
            namespaces: BTreeMap::new(),
            tasks: BTreeMap::new(),
            groups: BTreeMap::new(),
            authority_fences: BTreeMap::new(),
        };

        for namespace_checkpoint in namespaces {
            Self::restore_namespace(&mut state, namespace_checkpoint)?;
        }
        for group_checkpoint in groups {
            Self::restore_group(&mut state, group_checkpoint)?;
        }
        for task_checkpoint in tasks {
            Self::restore_task(&mut state, task_checkpoint)?;
        }
        for fence_checkpoint in authority_fences {
            Self::restore_authority_fence(&mut state, fence_checkpoint)?;
        }
        Ok(state)
    }

    fn restore_authority_fence(
        state: &mut BrokerState,
        checkpoint: AuthorityFenceCheckpoint,
    ) -> Result<(), CheckpointError> {
        let key = checkpoint.key;
        if state
            .authority_fences
            .insert(key.clone(), checkpoint.fence)
            .is_some()
        {
            return Err(CheckpointError::DuplicateAuthorityFence(key));
        }
        Ok(())
    }

    fn restore_namespace(
        state: &mut BrokerState,
        checkpoint: NamespaceCheckpoint,
    ) -> Result<(), CheckpointError> {
        Self::require_positive_revision("namespace", checkpoint.revision)?;
        let namespace_id = checkpoint.namespace_id.clone();
        if state
            .namespaces
            .insert(namespace_id.clone(), Namespace::from_checkpoint(checkpoint))
            .is_some()
        {
            return Err(CheckpointError::DuplicateNamespace(namespace_id));
        }
        Ok(())
    }

    fn restore_group(
        state: &mut BrokerState,
        checkpoint: ConsumerGroupCheckpoint,
    ) -> Result<(), CheckpointError> {
        Self::require_positive_revision("Consumer Group", checkpoint.revision)?;
        for member in &checkpoint.members {
            Self::require_positive_revision("member", member.revision)?;
        }
        let group_id = checkpoint.group_id.clone();
        let namespace_id = checkpoint.namespace_id.clone();
        if !state.namespaces.contains_key(&namespace_id) {
            return Err(CheckpointError::UnknownNamespace {
                entity: "Consumer Group",
                namespace_id,
            });
        }
        let group = ConsumerGroup::from_checkpoint(checkpoint)?;
        if state.groups.insert(group_id.clone(), group).is_some() {
            return Err(CheckpointError::DuplicateConsumerGroup(group_id));
        }
        Ok(())
    }

    fn restore_task(
        state: &mut BrokerState,
        checkpoint: crate::TaskCheckpoint,
    ) -> Result<(), CheckpointError> {
        Self::require_positive_revision("task", checkpoint.revision)?;
        let task_id = checkpoint.task_id.clone();
        let namespace_id = checkpoint.namespace_id.clone();
        if !state.namespaces.contains_key(&namespace_id) {
            return Err(CheckpointError::UnknownNamespace {
                entity: "task",
                namespace_id,
            });
        }
        if state
            .tasks
            .insert(task_id.clone(), Task::from_checkpoint(checkpoint))
            .is_some()
        {
            return Err(CheckpointError::DuplicateTask(task_id));
        }
        Ok(())
    }

    fn require_positive_revision(
        entity: &'static str,
        revision: Revision,
    ) -> Result<(), CheckpointError> {
        if revision.get() == 0 {
            return Err(CheckpointError::ZeroEntityRevision { entity });
        }
        Ok(())
    }

    fn rebuild_indexes(state: &BrokerState) -> Result<RestoredIndexes, CheckpointError> {
        let mut indexes = RestoredIndexes::default();
        for group in state.groups.values() {
            *indexes
                .namespace_group_counts
                .entry(group.namespace_id().clone())
                .or_default() += 1;
        }
        for task in state.tasks.values() {
            *indexes
                .namespace_task_counts
                .entry(task.namespace_id().clone())
                .or_default() += 1;
            Self::rebuild_task_indexes(&mut indexes, task)?;
        }
        Ok(indexes)
    }

    fn rebuild_task_indexes(
        indexes: &mut RestoredIndexes,
        task: &Task,
    ) -> Result<(), CheckpointError> {
        match task.state() {
            TaskState::Queued(_) => {
                indexes
                    .ready_tasks
                    .entry(task.namespace_id().clone())
                    .or_default()
                    .push(Reverse((task.created_at_ms(), task.task_id().clone())));
            }
            TaskState::Leased(lease) => {
                if indexes
                    .active_lease_tasks
                    .insert(lease.lease_id().clone(), task.task_id().clone())
                    .is_some()
                {
                    return Err(CheckpointError::DuplicateActiveLease(
                        lease.lease_id().clone(),
                    ));
                }
                indexes
                    .member_lease_tasks
                    .entry((lease.group_id().clone(), lease.owner_member_id().clone()))
                    .or_default()
                    .insert(task.task_id().clone());
                indexes
                    .lease_expirations
                    .entry(task.namespace_id().clone())
                    .or_default()
                    .push(Reverse((
                        lease.expires_at_ms(),
                        task.task_id().clone(),
                        lease.lease_epoch(),
                    )));
            }
            TaskState::Completed(completed) => {
                indexes.completed_tasks.push(Reverse((
                    completed.completed_at_ms(),
                    task.task_id().clone(),
                )));
            }
        }
        Ok(())
    }
}
