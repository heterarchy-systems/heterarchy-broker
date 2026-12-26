#![forbid(unsafe_code)]
//! Provider-independent domain primitives shared by standalone and replicated Agent Broker modes.

mod authority;
mod checkpoint;
pub mod commands;
mod fencing;
mod group;
mod identifiers;
mod policy;
pub mod results;
mod state_machine;
mod task;

pub use authority::{AuthorityFence, AuthorityFenceError};
pub use checkpoint::{
    AuthorityFenceCheckpoint, BrokerCheckpoint, CheckpointError, CommandSessionOwnerCheckpoint,
    ConsumerGroupCheckpoint, MemberCheckpoint, NamespaceCheckpoint, TaskCheckpoint,
    TaskCheckpointState,
};
pub use fencing::{AuthorityRevision, FencingValueError, Generation, LeaseEpoch, Revision, Term};
pub use group::{
    Capabilities, CapabilitiesError, Capability, Consumer, ConsumerGroup, ConsumerGroupDirectory,
    ConsumerGroupError, ConsumerGroupSummary, HeartbeatOutcome, JoinOutcome,
};
pub use identifiers::{
    AuthorityFenceKey, AuthorityId, AuthorityOwnerId, ConsumerGroupId, ConsumerId, IdentifierError,
    LeaseId, NamespaceId, TaskId,
};
pub use policy::{
    BrokerCapacityPolicy, LeaseDurationMs, PolicyError, PruneTaskLimit, ReapMemberLimit,
};
pub use state_machine::{BrokerState, BrokerStateMachine, Namespace, StateMachineError};
pub use task::{
    CompletedTask, CompletionOutcome, LeaseFence, LeaseGrant, LeasedTask, QueuedTask, Task,
    TaskObjective, TaskResult, TaskState, TaskStatus, TaskTextError, TaskTransitionError,
    TimestampMs,
};
