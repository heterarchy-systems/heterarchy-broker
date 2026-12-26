mod membership;
mod restore;
mod tasks;
#[cfg(test)]
mod tests;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::error::Error;
use std::fmt;

use crate::authority::{AuthorityFence, AuthorityFenceError};
use crate::checkpoint::{AuthorityFenceCheckpoint, BrokerCheckpoint, NamespaceCheckpoint};
use crate::commands::BrokerCommand;
use crate::group::{GroupCoordinator, GroupCoordinatorError};
use crate::results::{AppliedMutation, BrokerMutationResult, MutationMetadata, StateChangeSet};
use crate::{
    AuthorityFenceKey, Capabilities, ConsumerGroup, ConsumerGroupDirectory, ConsumerGroupError,
    ConsumerGroupId, ConsumerGroupSummary, ConsumerId, LeaseEpoch, LeaseId, NamespaceId, Revision,
    Task, TaskId, TaskTransitionError, Term, TimestampMs,
};

type ReadyTaskHeap = BinaryHeap<Reverse<(TimestampMs, TaskId)>>;
type LeaseExpirationHeap = BinaryHeap<Reverse<(TimestampMs, TaskId, LeaseEpoch)>>;
type CompletedTaskHeap = BinaryHeap<Reverse<(TimestampMs, TaskId)>>;

/// Namespace record retained by the authoritative Broker state.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Namespace {
    id: NamespaceId,
    revision: Revision,
}

impl Namespace {
    fn new(id: NamespaceId) -> Self {
        Self {
            id,
            revision: Revision::new(1),
        }
    }

    /// Borrow the namespace ID.
    #[must_use]
    pub const fn namespace_id(&self) -> &NamespaceId {
        &self.id
    }

    /// Return namespace-local revision.
    #[must_use]
    pub const fn revision(&self) -> Revision {
        self.revision
    }

    /// Export this namespace into the logical persistence/replication checkpoint contract.
    #[must_use]
    pub fn checkpoint(&self) -> NamespaceCheckpoint {
        NamespaceCheckpoint {
            namespace_id: self.id.clone(),
            revision: self.revision,
        }
    }

    fn from_checkpoint(checkpoint: NamespaceCheckpoint) -> Self {
        Self {
            id: checkpoint.namespace_id,
            revision: checkpoint.revision,
        }
    }
}

/// Provider-independent authoritative Broker state.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct BrokerState {
    term: crate::Term,
    revision: Revision,
    namespaces: BTreeMap<NamespaceId, Namespace>,
    tasks: BTreeMap<TaskId, Task>,
    groups: BTreeMap<ConsumerGroupId, ConsumerGroup>,
    authority_fences: BTreeMap<AuthorityFenceKey, AuthorityFence>,
}

impl Default for BrokerState {
    fn default() -> Self {
        Self {
            term: crate::Term::INITIAL,
            revision: Revision::new(0),
            namespaces: BTreeMap::new(),
            tasks: BTreeMap::new(),
            groups: BTreeMap::new(),
            authority_fences: BTreeMap::new(),
        }
    }
}

impl BrokerState {
    /// Return current Broker term.
    #[must_use]
    pub const fn term(&self) -> crate::Term {
        self.term
    }

    /// Return global Broker state revision.
    #[must_use]
    pub const fn revision(&self) -> Revision {
        self.revision
    }

    /// Borrow a namespace by ID.
    #[must_use]
    pub fn namespace(&self, namespace_id: &NamespaceId) -> Option<&Namespace> {
        self.namespaces.get(namespace_id)
    }

    /// Borrow a task by ID.
    #[must_use]
    pub fn task(&self, task_id: &TaskId) -> Option<&Task> {
        self.tasks.get(task_id)
    }

    /// Borrow a Consumer Group by ID.
    #[must_use]
    pub fn group(&self, group_id: &ConsumerGroupId) -> Option<&ConsumerGroup> {
        self.groups.get(group_id)
    }

    /// Return namespace count.
    #[must_use]
    pub fn namespace_count(&self) -> usize {
        self.namespaces.len()
    }

    /// Return retained task count.
    #[must_use]
    pub fn task_count(&self) -> usize {
        self.tasks.len()
    }

    /// Return Consumer Group count.
    #[must_use]
    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    /// Return retained authority fence record count, including tombstones.
    #[must_use]
    pub fn authority_fence_count(&self) -> usize {
        self.authority_fences.len()
    }

    /// Borrow one generic authority fence by key.
    #[must_use]
    pub fn authority_fence(&self, key: &AuthorityFenceKey) -> Option<&AuthorityFence> {
        self.authority_fences.get(key)
    }

    /// Return deterministic Consumer Group summaries ordered by Group ID.
    #[must_use]
    pub fn group_summaries(&self) -> Vec<ConsumerGroupSummary> {
        self.groups.values().map(ConsumerGroup::summary).collect()
    }

    /// Return one Consumer Group summary without exposing mutable Group state.
    #[must_use]
    pub fn group_summary(&self, group_id: &ConsumerGroupId) -> Option<ConsumerGroupSummary> {
        self.groups.get(group_id).map(ConsumerGroup::summary)
    }

    /// Return one internally consistent read-only Group directory snapshot.
    #[must_use]
    pub fn group_directory(&self) -> ConsumerGroupDirectory {
        ConsumerGroupDirectory::new(self.term, self.revision, self.group_summaries())
    }

    /// Export the complete logical authoritative state without derived runtime indexes.
    #[must_use]
    pub fn checkpoint(&self) -> BrokerCheckpoint {
        BrokerCheckpoint {
            term: self.term,
            revision: self.revision,
            standalone_commit_position: self.revision.get(),
            namespaces: self
                .namespaces
                .values()
                .map(Namespace::checkpoint)
                .collect(),
            tasks: self.tasks.values().map(Task::checkpoint).collect(),
            groups: self
                .groups
                .values()
                .map(ConsumerGroup::checkpoint)
                .collect(),
            authority_fences: self
                .authority_fences
                .iter()
                .map(|(key, fence)| AuthorityFenceCheckpoint {
                    key: key.clone(),
                    fence: fence.clone(),
                })
                .collect(),
            command_session_owners: Vec::new(),
        }
    }
}

/// Stable deterministic state-machine failure categories.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum StateMachineError {
    /// Capacity argument is invalid for a new resource.
    InvalidCapacity { field: &'static str },
    /// New resource admission exceeded a bounded capacity.
    CapacityExceeded { resource: &'static str, max: usize },
    /// Namespace does not exist.
    NamespaceNotFound(NamespaceId),
    /// Task identity already exists with different content.
    TaskConflict(TaskId),
    /// Requested Task does not exist.
    TaskNotFound(TaskId),
    /// Lease ID is already active for another Task/member/group.
    LeaseIdConflict(LeaseId),
    /// Client observed a stale Broker term.
    StaleTerm { expected: Term, actual: Term },
    /// A proposed new Broker term is not strictly greater than the current term.
    NewTermNotGreater { current: Term, proposed: Term },
    /// Namespace Task accounting would underflow during completed-Task pruning.
    TaskCountUnderflow(NamespaceId),
    /// Timestamp arithmetic overflowed instead of wrapping.
    TimestampOverflow,
    /// Task transition rejected stale lease/state fencing.
    TaskTransition(TaskTransitionError),
    /// Consumer Group identity is already bound to another namespace.
    ConsumerGroupConflict(ConsumerGroupId),
    /// Requested Consumer Group does not exist.
    ConsumerGroupNotFound(ConsumerGroupId),
    /// Consumer Group/member transition rejected the command.
    ConsumerGroupTransition(ConsumerGroupError),
    /// Generic authority fence transition rejected the command.
    AuthorityFence(AuthorityFenceError),
    /// Global Broker revision could not advance safely.
    FencingValue(crate::FencingValueError),
}

impl fmt::Display for StateMachineError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCapacity { field } => write!(formatter, "{field} must be positive"),
            Self::CapacityExceeded { resource, max } => {
                write!(formatter, "{resource} capacity reached ({max})")
            }
            Self::NamespaceNotFound(namespace_id) => {
                write!(formatter, "namespace {namespace_id} does not exist")
            }
            Self::TaskConflict(task_id) => {
                write!(
                    formatter,
                    "task {task_id} already exists with different content"
                )
            }
            Self::TaskNotFound(task_id) => write!(formatter, "task {task_id} does not exist"),
            Self::LeaseIdConflict(lease_id) => {
                write!(formatter, "lease ID {lease_id} is already in use")
            }
            Self::StaleTerm { expected, actual } => write!(
                formatter,
                "Broker term is stale: expected {}, actual {}",
                expected.get(),
                actual.get()
            ),
            Self::NewTermNotGreater { current, proposed } => write!(
                formatter,
                "new Broker term {} must be greater than current term {}",
                proposed.get(),
                current.get()
            ),
            Self::TaskCountUnderflow(namespace_id) => write!(
                formatter,
                "namespace {namespace_id} task count underflow during pruning"
            ),
            Self::TimestampOverflow => formatter.write_str("timestamp arithmetic overflowed"),
            Self::TaskTransition(error) => error.fmt(formatter),
            Self::ConsumerGroupConflict(group_id) => {
                write!(
                    formatter,
                    "Consumer Group {group_id} belongs to another namespace"
                )
            }
            Self::ConsumerGroupNotFound(group_id) => {
                write!(formatter, "Consumer Group {group_id} does not exist")
            }
            Self::ConsumerGroupTransition(error) => error.fmt(formatter),
            Self::AuthorityFence(error) => authority_fence_error_message(error).fmt(formatter),
            Self::FencingValue(error) => error.fmt(formatter),
        }
    }
}

fn authority_fence_error_message(error: &AuthorityFenceError) -> String {
    match error {
        AuthorityFenceError::ReplayConflict {
            key,
            recorded,
            requested,
        } => format!(
            "authority fence {key} is already bound to authority revision {} and cannot replay at revision {}",
            recorded.get(),
            requested.get()
        ),
        AuthorityFenceError::Superseded {
            key,
            recorded,
            requested,
        } => format!(
            "authority fence {key} is already superseded at revision {}; requested revision {} is stale",
            recorded.get(),
            requested.get()
        ),
        AuthorityFenceError::NotOwner { key } => {
            format!("authority fence {key} is not owned by the releasing instance")
        }
        AuthorityFenceError::NotFound(key) => {
            format!("authority fence {key} does not exist")
        }
        AuthorityFenceError::CapacityExceeded { max } => {
            format!("authority fence capacity reached ({max})")
        }
    }
}

impl Error for StateMachineError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::ConsumerGroupTransition(error) => Some(error),
            Self::TaskTransition(error) => Some(error),
            Self::FencingValue(error) => Some(error),
            _ => None,
        }
    }
}

impl From<crate::FencingValueError> for StateMachineError {
    fn from(error: crate::FencingValueError) -> Self {
        Self::FencingValue(error)
    }
}

impl From<ConsumerGroupError> for StateMachineError {
    fn from(error: ConsumerGroupError) -> Self {
        Self::ConsumerGroupTransition(error)
    }
}

impl From<GroupCoordinatorError> for StateMachineError {
    fn from(error: GroupCoordinatorError) -> Self {
        match error {
            GroupCoordinatorError::GroupNotFound(group_id) => Self::ConsumerGroupNotFound(group_id),
            GroupCoordinatorError::Transition(error) => Self::ConsumerGroupTransition(error),
        }
    }
}

impl From<TaskTransitionError> for StateMachineError {
    fn from(error: TaskTransitionError) -> Self {
        Self::TaskTransition(error)
    }
}

/// Deterministic Broker state machine shared by standalone and replicated Raft commit paths.
#[derive(Debug, Default)]
pub struct BrokerStateMachine {
    state: BrokerState,
    ready_tasks: BTreeMap<NamespaceId, ReadyTaskHeap>,
    lease_expirations: BTreeMap<NamespaceId, LeaseExpirationHeap>,
    active_lease_tasks: BTreeMap<LeaseId, TaskId>,
    member_lease_tasks: BTreeMap<(ConsumerGroupId, ConsumerId), BTreeSet<TaskId>>,
    completed_tasks: CompletedTaskHeap,
    namespace_task_counts: BTreeMap<NamespaceId, usize>,
    namespace_group_counts: BTreeMap<NamespaceId, usize>,
    changed_namespaces: BTreeSet<NamespaceId>,
    changed_tasks: BTreeSet<TaskId>,
    deleted_tasks: BTreeSet<TaskId>,
    changed_groups: BTreeSet<ConsumerGroupId>,
    changed_authority_fences: BTreeSet<AuthorityFenceKey>,
}

impl BrokerStateMachine {
    /// Borrow current authoritative state.
    #[must_use]
    pub const fn state(&self) -> &BrokerState {
        &self.state
    }

    /// Return logical consumers in `group_id` matching every required capability (read-only, no
    /// task assignment).
    ///
    /// # Errors
    ///
    /// Returns [`StateMachineError::ConsumerGroupNotFound`] when `group_id` is not registered.
    pub fn consumers_matching_capabilities(
        &self,
        group_id: &ConsumerGroupId,
        required_capabilities: &Capabilities,
    ) -> Result<Vec<ConsumerId>, StateMachineError> {
        GroupCoordinator::consumers_matching_capabilities(
            &self.state.groups,
            group_id,
            required_capabilities,
        )
        .map_err(StateMachineError::from)
    }

    /// Apply one deterministic command and return its typed result plus explicit changed entities.
    ///
    /// # Errors
    ///
    /// Returns [`StateMachineError`] when validation, capacity, conflict, or monotonic revision
    /// invariants reject the command.
    pub fn apply(&mut self, command: BrokerCommand) -> Result<AppliedMutation, StateMachineError> {
        self.clear_changes();
        let result = match command {
            BrokerCommand::EnsureNamespace(command) => {
                BrokerMutationResult::Namespace(self.ensure_namespace(command)?)
            }
            BrokerCommand::PublishTask(command) => {
                BrokerMutationResult::TaskPublished(self.publish_task(command)?)
            }
            BrokerCommand::EnsureConsumerGroup(command) => {
                BrokerMutationResult::ConsumerGroup(self.ensure_consumer_group(command)?)
            }
            BrokerCommand::JoinConsumerGroup(command) => {
                BrokerMutationResult::ConsumerGroup(self.join_consumer_group(command)?)
            }
            BrokerCommand::Heartbeat(command) => {
                BrokerMutationResult::Heartbeat(self.heartbeat(command)?)
            }
            BrokerCommand::LeaveConsumerGroup(command) => {
                BrokerMutationResult::ConsumerGroup(self.leave_consumer_group(&command)?)
            }
            BrokerCommand::ReapStaleMembers(command) => {
                BrokerMutationResult::StaleMembersReaped(self.reap_stale_members(command)?)
            }
            BrokerCommand::ClaimTask(command) => {
                BrokerMutationResult::TaskClaim(self.claim_task(command)?)
            }
            BrokerCommand::RenewTaskLease(command) => {
                BrokerMutationResult::TaskLeaseRenewed(self.renew_task_lease(command)?)
            }
            BrokerCommand::CompleteTask(command) => {
                BrokerMutationResult::TaskCompleted(self.complete_task(command)?)
            }
            BrokerCommand::PruneCompletedTasks(command) => {
                BrokerMutationResult::CompletedTasksPruned(self.prune_completed_tasks(command)?)
            }
            BrokerCommand::AdvanceTerm(command) => {
                BrokerMutationResult::TermAdvanced(self.advance_term(command)?)
            }
            BrokerCommand::RecordAuthorityFence(command) => {
                BrokerMutationResult::AuthorityRecorded(self.record_authority_fence(command)?)
            }
            BrokerCommand::ReleaseAuthorityFence(command) => {
                BrokerMutationResult::AuthorityReleased(self.release_authority_fence(command)?)
            }
        };
        Ok(AppliedMutation {
            result,
            changes: self.take_changes(),
        })
    }

    fn metadata(&self) -> MutationMetadata {
        MutationMetadata {
            term: self.state.term,
            revision: self.state.revision,
        }
    }

    fn clear_changes(&mut self) {
        self.changed_namespaces.clear();
        self.changed_tasks.clear();
        self.deleted_tasks.clear();
        self.changed_groups.clear();
        self.changed_authority_fences.clear();
    }

    fn take_changes(&self) -> StateChangeSet {
        StateChangeSet {
            namespaces: self.changed_namespaces.iter().cloned().collect(),
            tasks: self.changed_tasks.iter().cloned().collect(),
            deleted_tasks: self.deleted_tasks.iter().cloned().collect(),
            groups: self.changed_groups.iter().cloned().collect(),
            authority_fences: self.changed_authority_fences.iter().cloned().collect(),
        }
    }
}
