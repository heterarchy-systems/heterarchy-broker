use std::error::Error;
use std::fmt;

use agent_broker_application::{BrokerError, BrokerErrorCode, BrokerErrorDisposition};
use agent_broker_domain::results::{
    AuthorityRecordedResult, AuthorityReleasedResult, BrokerMutationResult, ClaimedTaskLease,
    CompletedTasksPrunedResult, ConsumerGroupResult, HeartbeatResult, MutationMetadata,
    NamespaceResult, StaleMembersReapedResult, TaskClaimResult, TaskCompletedResult,
    TaskLeaseRenewedResult, TaskPublishedResult, TermAdvancedResult,
};
use agent_broker_domain::{
    AuthorityFenceKey, AuthorityRevision, ConsumerGroupId, ConsumerId, Generation, LeaseEpoch,
    LeaseId, NamespaceId, Revision, TaskId, TaskObjective, TaskStatus, Term, TimestampMs,
};
use serde::{Deserialize, Serialize};

/// Versioned response returned by the Raft state-machine apply path.
///
/// Business/domain failures are application data, not Raft transport/storage failures. Keeping them
/// inside the committed response means the caller observes the same deterministic result that every
/// replica produced while applying the committed command.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", content = "payload", rename_all = "snake_case")]
pub enum ReplicatedBrokerResponseV1 {
    /// Response placeholder for committed Raft blank/membership entries.
    RaftControl,
    /// Broker-authoritative command-session owner acquisition result.
    SessionOwnerAcquired {
        owner_epoch: u64,
    },
    Success(ReplicatedBrokerMutationResultV1),
    ApplicationError(ReplicatedBrokerErrorV1),
}

impl ReplicatedBrokerResponseV1 {
    /// Convert the deterministic Broker apply result into Raft application response data.
    ///
    /// # Errors
    ///
    /// Returns [`ReplicatedResponseError`] if a successful mutation result cannot be represented by
    /// the versioned replicated response format.
    pub fn from_application_result(
        result: Result<BrokerMutationResult, BrokerError>,
    ) -> Result<Self, ReplicatedResponseError> {
        match result {
            Ok(result) => Ok(Self::Success(result.try_into()?)),
            Err(error) => Ok(Self::ApplicationError(
                error
                    .with_disposition(BrokerErrorDisposition::Committed)
                    .into(),
            )),
        }
    }

    /// Encode a deterministic rejection that occurred before an identified command became a
    /// stored session outcome.
    ///
    /// # Errors
    ///
    /// This conversion is currently infallible; the result type preserves a stable interface with
    /// other replicated response constructors.
    pub fn from_pre_application_rejection(
        error: BrokerError,
    ) -> Result<Self, ReplicatedResponseError> {
        Ok(Self::ApplicationError(
            error
                .with_disposition(BrokerErrorDisposition::Rejected)
                .into(),
        ))
    }

    /// Normalize a response that was recovered from a persisted command-session `last_outcome`.
    ///
    /// Older snapshots predate commit-aware error disposition and therefore decode missing error
    /// disposition as `UNKNOWN`. Presence inside `last_outcome` is stronger evidence: only a domain
    /// application result is stored there, after the identified command passed pre-application
    /// fencing checks and became the authoritative session outcome. Such legacy errors are therefore
    /// committed and can be upgraded safely during snapshot recovery.
    pub(crate) fn normalize_stored_session_outcome(mut self) -> Self {
        if let Self::ApplicationError(error) = &mut self {
            error.disposition = ReplicatedBrokerErrorDispositionV1::Committed;
        }
        self
    }

    /// Recover the application-layer result after a committed Raft write completes.
    ///
    /// # Errors
    ///
    /// Returns [`ReplicatedResponseError`] for Raft control entries or when replicated application
    /// data fails domain validation while being reconstructed.
    pub fn into_application_result(
        self,
    ) -> Result<Result<BrokerMutationResult, BrokerError>, ReplicatedResponseError> {
        match self {
            Self::RaftControl | Self::SessionOwnerAcquired { .. } => Err(ReplicatedResponseError(
                "consensus control entry does not contain a Broker application result".to_owned(),
            )),
            Self::Success(result) => Ok(Ok(result.try_into()?)),
            Self::ApplicationError(error) => Ok(Err(error.into())),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplicatedBrokerErrorV1 {
    code: ReplicatedBrokerErrorCodeV1,
    message: String,
    #[serde(default)]
    disposition: ReplicatedBrokerErrorDispositionV1,
}

impl From<BrokerError> for ReplicatedBrokerErrorV1 {
    fn from(error: BrokerError) -> Self {
        Self {
            code: error.code().into(),
            message: error.message().to_owned(),
            disposition: error.disposition().into(),
        }
    }
}

impl From<ReplicatedBrokerErrorV1> for BrokerError {
    fn from(error: ReplicatedBrokerErrorV1) -> Self {
        Self::new(error.code.into(), error.message).with_disposition(error.disposition.into())
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum ReplicatedBrokerErrorDispositionV1 {
    Committed,
    Rejected,
    #[default]
    Unknown,
}

impl From<BrokerErrorDisposition> for ReplicatedBrokerErrorDispositionV1 {
    fn from(disposition: BrokerErrorDisposition) -> Self {
        match disposition {
            BrokerErrorDisposition::Committed => Self::Committed,
            BrokerErrorDisposition::Rejected => Self::Rejected,
            BrokerErrorDisposition::Unknown => Self::Unknown,
        }
    }
}

impl From<ReplicatedBrokerErrorDispositionV1> for BrokerErrorDisposition {
    fn from(disposition: ReplicatedBrokerErrorDispositionV1) -> Self {
        match disposition {
            ReplicatedBrokerErrorDispositionV1::Committed => Self::Committed,
            ReplicatedBrokerErrorDispositionV1::Rejected => Self::Rejected,
            ReplicatedBrokerErrorDispositionV1::Unknown => Self::Unknown,
        }
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum ReplicatedBrokerErrorCodeV1 {
    InvalidRequest,
    NotFound,
    Conflict,
    CapacityExceeded,
    StaleFence,
    PersistenceError,
    TransportError,
    CommitOutcomeUnknown,
    InternalError,
}

impl From<BrokerErrorCode> for ReplicatedBrokerErrorCodeV1 {
    fn from(code: BrokerErrorCode) -> Self {
        match code {
            BrokerErrorCode::InvalidRequest => Self::InvalidRequest,
            BrokerErrorCode::NotFound => Self::NotFound,
            BrokerErrorCode::Conflict => Self::Conflict,
            BrokerErrorCode::CapacityExceeded => Self::CapacityExceeded,
            BrokerErrorCode::StaleFence => Self::StaleFence,
            BrokerErrorCode::PersistenceError => Self::PersistenceError,
            BrokerErrorCode::TransportError => Self::TransportError,
            BrokerErrorCode::CommitOutcomeUnknown => Self::CommitOutcomeUnknown,
            BrokerErrorCode::InternalError => Self::InternalError,
        }
    }
}

impl From<ReplicatedBrokerErrorCodeV1> for BrokerErrorCode {
    fn from(code: ReplicatedBrokerErrorCodeV1) -> Self {
        match code {
            ReplicatedBrokerErrorCodeV1::InvalidRequest => Self::InvalidRequest,
            ReplicatedBrokerErrorCodeV1::NotFound => Self::NotFound,
            ReplicatedBrokerErrorCodeV1::Conflict => Self::Conflict,
            ReplicatedBrokerErrorCodeV1::CapacityExceeded => Self::CapacityExceeded,
            ReplicatedBrokerErrorCodeV1::StaleFence => Self::StaleFence,
            ReplicatedBrokerErrorCodeV1::PersistenceError => Self::PersistenceError,
            ReplicatedBrokerErrorCodeV1::TransportError => Self::TransportError,
            ReplicatedBrokerErrorCodeV1::CommitOutcomeUnknown => Self::CommitOutcomeUnknown,
            ReplicatedBrokerErrorCodeV1::InternalError => Self::InternalError,
        }
    }
}

/// Complete replicated lease payload for a successful `TaskClaim` response.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ReplicatedClaimedTaskLeaseV1 {
    pub task_id: String,
    pub objective: String,
    pub task_revision: u64,
    pub lease_id: String,
    pub lease_epoch: u64,
    pub lease_expires_at_ms: u64,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    try_from = "ReplicatedBrokerMutationResultWireV1",
    into = "ReplicatedBrokerMutationResultWireV1"
)]
pub enum ReplicatedBrokerMutationResultV1 {
    Namespace {
        metadata: ReplicatedMutationMetadataV1,
        namespace_id: String,
        namespace_revision: u64,
    },
    TaskPublished {
        metadata: ReplicatedMutationMetadataV1,
        task_id: String,
        task_revision: u64,
        status: ReplicatedTaskStatusV1,
    },
    ConsumerGroup {
        metadata: ReplicatedMutationMetadataV1,
        group_id: String,
        generation: u64,
        group_revision: u64,
        member_count: u64,
    },
    Heartbeat {
        metadata: ReplicatedMutationMetadataV1,
        group_id: String,
        member_id: String,
        generation: u64,
        member_revision: u64,
    },
    StaleMembersReaped {
        metadata: ReplicatedMutationMetadataV1,
        reaped_count: u64,
        affected_group_count: u64,
    },
    TaskClaim {
        metadata: ReplicatedMutationMetadataV1,
        claimed: Option<ReplicatedClaimedTaskLeaseV1>,
        generation: u64,
    },
    TaskLeaseRenewed {
        metadata: ReplicatedMutationMetadataV1,
        task_id: String,
        task_revision: u64,
        lease_id: String,
        lease_epoch: u64,
        lease_expires_at_ms: u64,
        generation: u64,
    },
    TaskCompleted {
        metadata: ReplicatedMutationMetadataV1,
        task_id: String,
        task_revision: u64,
        status: ReplicatedTaskStatusV1,
    },
    CompletedTasksPruned {
        metadata: ReplicatedMutationMetadataV1,
        pruned_count: u64,
    },
    TermAdvanced {
        metadata: ReplicatedMutationMetadataV1,
    },
    AuthorityRecorded {
        metadata: ReplicatedMutationMetadataV1,
        key: String,
        recorded_revision: u64,
    },
    AuthorityReleased {
        metadata: ReplicatedMutationMetadataV1,
        key: String,
        floor_revision: u64,
    },
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "result_type", rename_all = "snake_case")]
enum ReplicatedBrokerMutationResultWireV1 {
    Namespace {
        metadata: ReplicatedMutationMetadataV1,
        namespace_id: String,
        namespace_revision: u64,
    },
    TaskPublished {
        metadata: ReplicatedMutationMetadataV1,
        task_id: String,
        task_revision: u64,
        status: ReplicatedTaskStatusV1,
    },
    ConsumerGroup {
        metadata: ReplicatedMutationMetadataV1,
        group_id: String,
        generation: u64,
        group_revision: u64,
        member_count: u64,
    },
    Heartbeat {
        metadata: ReplicatedMutationMetadataV1,
        group_id: String,
        member_id: String,
        generation: u64,
        member_revision: u64,
    },
    StaleMembersReaped {
        metadata: ReplicatedMutationMetadataV1,
        reaped_count: u64,
        affected_group_count: u64,
    },
    TaskClaim {
        metadata: ReplicatedMutationMetadataV1,
        task_id: Option<String>,
        objective: Option<String>,
        task_revision: Option<u64>,
        lease_id: Option<String>,
        lease_epoch: Option<u64>,
        lease_expires_at_ms: Option<u64>,
        generation: u64,
    },
    TaskLeaseRenewed {
        metadata: ReplicatedMutationMetadataV1,
        task_id: String,
        task_revision: u64,
        lease_id: String,
        lease_epoch: u64,
        lease_expires_at_ms: u64,
        generation: u64,
    },
    TaskCompleted {
        metadata: ReplicatedMutationMetadataV1,
        task_id: String,
        task_revision: u64,
        status: ReplicatedTaskStatusV1,
    },
    CompletedTasksPruned {
        metadata: ReplicatedMutationMetadataV1,
        pruned_count: u64,
    },
    TermAdvanced {
        metadata: ReplicatedMutationMetadataV1,
    },
    AuthorityRecorded {
        metadata: ReplicatedMutationMetadataV1,
        key: String,
        recorded_revision: u64,
    },
    AuthorityReleased {
        metadata: ReplicatedMutationMetadataV1,
        key: String,
        floor_revision: u64,
    },
}

impl From<ReplicatedBrokerMutationResultV1> for ReplicatedBrokerMutationResultWireV1 {
    fn from(value: ReplicatedBrokerMutationResultV1) -> Self {
        match value {
            value @ (ReplicatedBrokerMutationResultV1::Namespace { .. }
            | ReplicatedBrokerMutationResultV1::TaskPublished { .. }
            | ReplicatedBrokerMutationResultV1::ConsumerGroup { .. }
            | ReplicatedBrokerMutationResultV1::Heartbeat { .. }
            | ReplicatedBrokerMutationResultV1::StaleMembersReaped { .. }) => {
                coordination_to_wire(value)
            }
            ReplicatedBrokerMutationResultV1::TaskClaim {
                metadata,
                claimed,
                generation,
            } => task_claim_to_wire(metadata, claimed, generation),
            ReplicatedBrokerMutationResultV1::TaskLeaseRenewed {
                metadata,
                task_id,
                task_revision,
                lease_id,
                lease_epoch,
                lease_expires_at_ms,
                generation,
            } => Self::TaskLeaseRenewed {
                metadata,
                task_id,
                task_revision,
                lease_id,
                lease_epoch,
                lease_expires_at_ms,
                generation,
            },
            ReplicatedBrokerMutationResultV1::TaskCompleted {
                metadata,
                task_id,
                task_revision,
                status,
            } => Self::TaskCompleted {
                metadata,
                task_id,
                task_revision,
                status,
            },
            ReplicatedBrokerMutationResultV1::CompletedTasksPruned {
                metadata,
                pruned_count,
            } => Self::CompletedTasksPruned {
                metadata,
                pruned_count,
            },
            ReplicatedBrokerMutationResultV1::TermAdvanced { metadata } => {
                Self::TermAdvanced { metadata }
            }
            ReplicatedBrokerMutationResultV1::AuthorityRecorded {
                metadata,
                key,
                recorded_revision,
            } => Self::AuthorityRecorded {
                metadata,
                key,
                recorded_revision,
            },
            ReplicatedBrokerMutationResultV1::AuthorityReleased {
                metadata,
                key,
                floor_revision,
            } => Self::AuthorityReleased {
                metadata,
                key,
                floor_revision,
            },
        }
    }
}

fn coordination_to_wire(
    value: ReplicatedBrokerMutationResultV1,
) -> ReplicatedBrokerMutationResultWireV1 {
    match value {
        ReplicatedBrokerMutationResultV1::Namespace {
            metadata,
            namespace_id,
            namespace_revision,
        } => ReplicatedBrokerMutationResultWireV1::Namespace {
            metadata,
            namespace_id,
            namespace_revision,
        },
        ReplicatedBrokerMutationResultV1::TaskPublished {
            metadata,
            task_id,
            task_revision,
            status,
        } => ReplicatedBrokerMutationResultWireV1::TaskPublished {
            metadata,
            task_id,
            task_revision,
            status,
        },
        ReplicatedBrokerMutationResultV1::ConsumerGroup {
            metadata,
            group_id,
            generation,
            group_revision,
            member_count,
        } => ReplicatedBrokerMutationResultWireV1::ConsumerGroup {
            metadata,
            group_id,
            generation,
            group_revision,
            member_count,
        },
        ReplicatedBrokerMutationResultV1::Heartbeat {
            metadata,
            group_id,
            member_id,
            generation,
            member_revision,
        } => ReplicatedBrokerMutationResultWireV1::Heartbeat {
            metadata,
            group_id,
            member_id,
            generation,
            member_revision,
        },
        ReplicatedBrokerMutationResultV1::StaleMembersReaped {
            metadata,
            reaped_count,
            affected_group_count,
        } => ReplicatedBrokerMutationResultWireV1::StaleMembersReaped {
            metadata,
            reaped_count,
            affected_group_count,
        },
        other => other.into(),
    }
}

fn task_claim_to_wire(
    metadata: ReplicatedMutationMetadataV1,
    claimed: Option<ReplicatedClaimedTaskLeaseV1>,
    generation: u64,
) -> ReplicatedBrokerMutationResultWireV1 {
    match claimed {
        Some(lease) => ReplicatedBrokerMutationResultWireV1::TaskClaim {
            metadata,
            task_id: Some(lease.task_id),
            objective: Some(lease.objective),
            task_revision: Some(lease.task_revision),
            lease_id: Some(lease.lease_id),
            lease_epoch: Some(lease.lease_epoch),
            lease_expires_at_ms: Some(lease.lease_expires_at_ms),
            generation,
        },
        None => ReplicatedBrokerMutationResultWireV1::TaskClaim {
            metadata,
            task_id: None,
            objective: None,
            task_revision: None,
            lease_id: None,
            lease_epoch: None,
            lease_expires_at_ms: None,
            generation,
        },
    }
}

impl TryFrom<ReplicatedBrokerMutationResultWireV1> for ReplicatedBrokerMutationResultV1 {
    type Error = ReplicatedResponseError;

    fn try_from(value: ReplicatedBrokerMutationResultWireV1) -> Result<Self, Self::Error> {
        Ok(match value {
            value @ (ReplicatedBrokerMutationResultWireV1::Namespace { .. }
            | ReplicatedBrokerMutationResultWireV1::TaskPublished { .. }
            | ReplicatedBrokerMutationResultWireV1::ConsumerGroup { .. }
            | ReplicatedBrokerMutationResultWireV1::Heartbeat { .. }
            | ReplicatedBrokerMutationResultWireV1::StaleMembersReaped { .. }) => {
                coordination_from_wire(value)?
            }
            ReplicatedBrokerMutationResultWireV1::TaskClaim {
                metadata,
                task_id,
                objective,
                task_revision,
                lease_id,
                lease_epoch,
                lease_expires_at_ms,
                generation,
            } => task_claim_from_wire(
                metadata,
                task_id,
                objective,
                task_revision,
                lease_id,
                lease_epoch,
                lease_expires_at_ms,
                generation,
            )?,
            ReplicatedBrokerMutationResultWireV1::TaskLeaseRenewed {
                metadata,
                task_id,
                task_revision,
                lease_id,
                lease_epoch,
                lease_expires_at_ms,
                generation,
            } => Self::TaskLeaseRenewed {
                metadata,
                task_id,
                task_revision,
                lease_id,
                lease_epoch,
                lease_expires_at_ms,
                generation,
            },
            ReplicatedBrokerMutationResultWireV1::TaskCompleted {
                metadata,
                task_id,
                task_revision,
                status,
            } => Self::TaskCompleted {
                metadata,
                task_id,
                task_revision,
                status,
            },
            ReplicatedBrokerMutationResultWireV1::CompletedTasksPruned {
                metadata,
                pruned_count,
            } => Self::CompletedTasksPruned {
                metadata,
                pruned_count,
            },
            ReplicatedBrokerMutationResultWireV1::TermAdvanced { metadata } => {
                Self::TermAdvanced { metadata }
            }
            ReplicatedBrokerMutationResultWireV1::AuthorityRecorded {
                metadata,
                key,
                recorded_revision,
            } => Self::AuthorityRecorded {
                metadata,
                key,
                recorded_revision,
            },
            ReplicatedBrokerMutationResultWireV1::AuthorityReleased {
                metadata,
                key,
                floor_revision,
            } => Self::AuthorityReleased {
                metadata,
                key,
                floor_revision,
            },
        })
    }
}

fn coordination_from_wire(
    value: ReplicatedBrokerMutationResultWireV1,
) -> Result<ReplicatedBrokerMutationResultV1, ReplicatedResponseError> {
    match value {
        ReplicatedBrokerMutationResultWireV1::Namespace {
            metadata,
            namespace_id,
            namespace_revision,
        } => Ok(ReplicatedBrokerMutationResultV1::Namespace {
            metadata,
            namespace_id,
            namespace_revision,
        }),
        ReplicatedBrokerMutationResultWireV1::TaskPublished {
            metadata,
            task_id,
            task_revision,
            status,
        } => Ok(ReplicatedBrokerMutationResultV1::TaskPublished {
            metadata,
            task_id,
            task_revision,
            status,
        }),
        ReplicatedBrokerMutationResultWireV1::ConsumerGroup {
            metadata,
            group_id,
            generation,
            group_revision,
            member_count,
        } => Ok(ReplicatedBrokerMutationResultV1::ConsumerGroup {
            metadata,
            group_id,
            generation,
            group_revision,
            member_count,
        }),
        ReplicatedBrokerMutationResultWireV1::Heartbeat {
            metadata,
            group_id,
            member_id,
            generation,
            member_revision,
        } => Ok(ReplicatedBrokerMutationResultV1::Heartbeat {
            metadata,
            group_id,
            member_id,
            generation,
            member_revision,
        }),
        ReplicatedBrokerMutationResultWireV1::StaleMembersReaped {
            metadata,
            reaped_count,
            affected_group_count,
        } => Ok(ReplicatedBrokerMutationResultV1::StaleMembersReaped {
            metadata,
            reaped_count,
            affected_group_count,
        }),
        _ => Err(ReplicatedResponseError(
            "replicated Broker wire response was routed to the wrong conversion family".to_owned(),
        )),
    }
}

#[allow(clippy::too_many_arguments)]
fn task_claim_from_wire(
    metadata: ReplicatedMutationMetadataV1,
    task_id: Option<String>,
    objective: Option<String>,
    task_revision: Option<u64>,
    lease_id: Option<String>,
    lease_epoch: Option<u64>,
    lease_expires_at_ms: Option<u64>,
    generation: u64,
) -> Result<ReplicatedBrokerMutationResultV1, ReplicatedResponseError> {
    let claimed = match (
        task_id,
        objective,
        task_revision,
        lease_id,
        lease_epoch,
        lease_expires_at_ms,
    ) {
        (None, None, None, None, None, None) => None,
        (
            Some(task_id),
            Some(objective),
            Some(task_revision),
            Some(lease_id),
            Some(lease_epoch),
            Some(lease_expires_at_ms),
        ) => Some(ReplicatedClaimedTaskLeaseV1 {
            task_id,
            objective,
            task_revision,
            lease_id,
            lease_epoch,
            lease_expires_at_ms,
        }),
        _ => {
            return Err(ReplicatedResponseError(
                "replicated TaskClaim response contains a partial lease payload".to_owned(),
            ));
        }
    };
    Ok(ReplicatedBrokerMutationResultV1::TaskClaim {
        metadata,
        claimed,
        generation,
    })
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplicatedMutationMetadataV1 {
    term: u64,
    revision: u64,
}

impl From<MutationMetadata> for ReplicatedMutationMetadataV1 {
    fn from(metadata: MutationMetadata) -> Self {
        Self {
            term: metadata.term.get(),
            revision: metadata.revision.get(),
        }
    }
}

impl TryFrom<ReplicatedMutationMetadataV1> for MutationMetadata {
    type Error = ReplicatedResponseError;

    fn try_from(metadata: ReplicatedMutationMetadataV1) -> Result<Self, Self::Error> {
        Ok(Self {
            term: Term::new(metadata.term).map_err(validation_error)?,
            revision: Revision::new(metadata.revision),
        })
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplicatedTaskStatusV1 {
    Queued,
    Leased,
    Completed,
}

impl From<TaskStatus> for ReplicatedTaskStatusV1 {
    fn from(status: TaskStatus) -> Self {
        match status {
            TaskStatus::Queued => Self::Queued,
            TaskStatus::Leased => Self::Leased,
            TaskStatus::Completed => Self::Completed,
        }
    }
}

impl From<ReplicatedTaskStatusV1> for TaskStatus {
    fn from(status: ReplicatedTaskStatusV1) -> Self {
        match status {
            ReplicatedTaskStatusV1::Queued => Self::Queued,
            ReplicatedTaskStatusV1::Leased => Self::Leased,
            ReplicatedTaskStatusV1::Completed => Self::Completed,
        }
    }
}

impl TryFrom<BrokerMutationResult> for ReplicatedBrokerMutationResultV1 {
    type Error = ReplicatedResponseError;

    fn try_from(result: BrokerMutationResult) -> Result<Self, Self::Error> {
        match result {
            BrokerMutationResult::Namespace(result) => Ok(Self::Namespace {
                metadata: result.metadata.into(),
                namespace_id: result.namespace_id.as_str().to_owned(),
                namespace_revision: result.namespace_revision.get(),
            }),
            BrokerMutationResult::TaskPublished(result) => Ok(Self::TaskPublished {
                metadata: result.metadata.into(),
                task_id: result.task_id.as_str().to_owned(),
                task_revision: result.task_revision.get(),
                status: result.status.into(),
            }),
            BrokerMutationResult::ConsumerGroup(result) => Ok(Self::ConsumerGroup {
                metadata: result.metadata.into(),
                group_id: result.group_id.as_str().to_owned(),
                generation: result.generation.get(),
                group_revision: result.group_revision.get(),
                member_count: usize_to_u64(result.member_count, "member_count")?,
            }),
            BrokerMutationResult::Heartbeat(result) => Ok(Self::Heartbeat {
                metadata: result.metadata.into(),
                group_id: result.group_id.as_str().to_owned(),
                member_id: result.member_id.as_str().to_owned(),
                generation: result.generation.get(),
                member_revision: result.member_revision.get(),
            }),
            BrokerMutationResult::StaleMembersReaped(result) => Ok(Self::StaleMembersReaped {
                metadata: result.metadata.into(),
                reaped_count: usize_to_u64(result.reaped_count, "reaped_count")?,
                affected_group_count: usize_to_u64(
                    result.affected_group_count,
                    "affected_group_count",
                )?,
            }),
            BrokerMutationResult::TaskClaim(result) => Ok(Self::TaskClaim {
                metadata: result.metadata.into(),
                claimed: result.claimed.map(|lease| ReplicatedClaimedTaskLeaseV1 {
                    task_id: lease.task_id.as_str().to_owned(),
                    objective: lease.objective.as_str().to_owned(),
                    task_revision: lease.task_revision.get(),
                    lease_id: lease.lease_id.as_str().to_owned(),
                    lease_epoch: lease.lease_epoch.get(),
                    lease_expires_at_ms: lease.lease_expires_at_ms.get(),
                }),
                generation: result.generation.get(),
            }),
            BrokerMutationResult::TaskLeaseRenewed(result) => Ok(Self::TaskLeaseRenewed {
                metadata: result.metadata.into(),
                task_id: result.task_id.as_str().to_owned(),
                task_revision: result.task_revision.get(),
                lease_id: result.lease_id.as_str().to_owned(),
                lease_epoch: result.lease_epoch.get(),
                lease_expires_at_ms: result.lease_expires_at_ms.get(),
                generation: result.generation.get(),
            }),
            BrokerMutationResult::TaskCompleted(result) => Ok(Self::TaskCompleted {
                metadata: result.metadata.into(),
                task_id: result.task_id.as_str().to_owned(),
                task_revision: result.task_revision.get(),
                status: result.status.into(),
            }),
            BrokerMutationResult::CompletedTasksPruned(result) => Ok(Self::CompletedTasksPruned {
                metadata: result.metadata.into(),
                pruned_count: usize_to_u64(result.pruned_count, "pruned_count")?,
            }),
            BrokerMutationResult::TermAdvanced(result) => Ok(Self::TermAdvanced {
                metadata: result.metadata.into(),
            }),
            BrokerMutationResult::AuthorityRecorded(result) => {
                Ok(authority_recorded_to_replicated(&result))
            }
            BrokerMutationResult::AuthorityReleased(result) => {
                Ok(authority_released_to_replicated(&result))
            }
        }
    }
}

impl TryFrom<ReplicatedBrokerMutationResultV1> for BrokerMutationResult {
    type Error = ReplicatedResponseError;

    fn try_from(result: ReplicatedBrokerMutationResultV1) -> Result<Self, Self::Error> {
        match result {
            result @ (ReplicatedBrokerMutationResultV1::Namespace { .. }
            | ReplicatedBrokerMutationResultV1::TaskPublished { .. }
            | ReplicatedBrokerMutationResultV1::ConsumerGroup { .. }
            | ReplicatedBrokerMutationResultV1::Heartbeat { .. }
            | ReplicatedBrokerMutationResultV1::StaleMembersReaped { .. }) => {
                convert_coordination_result(result)
            }
            ReplicatedBrokerMutationResultV1::TaskClaim {
                metadata,
                claimed,
                generation,
            } => {
                let claimed = claimed
                    .map(|lease| {
                        Ok::<_, ReplicatedResponseError>(ClaimedTaskLease {
                            task_id: TaskId::new(lease.task_id).map_err(validation_error)?,
                            objective: TaskObjective::new(lease.objective)
                                .map_err(validation_error)?,
                            task_revision: Revision::new(lease.task_revision),
                            lease_id: LeaseId::new(lease.lease_id).map_err(validation_error)?,
                            lease_epoch: LeaseEpoch::new(lease.lease_epoch),
                            lease_expires_at_ms: TimestampMs::new(lease.lease_expires_at_ms),
                        })
                    })
                    .transpose()?;
                Ok(Self::TaskClaim(TaskClaimResult {
                    metadata: metadata.try_into()?,
                    claimed,
                    generation: Generation::new(generation),
                }))
            }
            ReplicatedBrokerMutationResultV1::TaskLeaseRenewed {
                metadata,
                task_id,
                task_revision,
                lease_id,
                lease_epoch,
                lease_expires_at_ms,
                generation,
            } => Ok(Self::TaskLeaseRenewed(TaskLeaseRenewedResult {
                metadata: metadata.try_into()?,
                task_id: TaskId::new(task_id).map_err(validation_error)?,
                task_revision: Revision::new(task_revision),
                lease_id: LeaseId::new(lease_id).map_err(validation_error)?,
                lease_epoch: LeaseEpoch::new(lease_epoch),
                lease_expires_at_ms: TimestampMs::new(lease_expires_at_ms),
                generation: Generation::new(generation),
            })),
            ReplicatedBrokerMutationResultV1::TaskCompleted {
                metadata,
                task_id,
                task_revision,
                status,
            } => Ok(Self::TaskCompleted(TaskCompletedResult {
                metadata: metadata.try_into()?,
                task_id: TaskId::new(task_id).map_err(validation_error)?,
                task_revision: Revision::new(task_revision),
                status: status.into(),
            })),
            ReplicatedBrokerMutationResultV1::CompletedTasksPruned {
                metadata,
                pruned_count,
            } => Ok(Self::CompletedTasksPruned(CompletedTasksPrunedResult {
                metadata: metadata.try_into()?,
                pruned_count: u64_to_usize(pruned_count, "pruned_count")?,
            })),
            ReplicatedBrokerMutationResultV1::TermAdvanced { metadata } => {
                Ok(Self::TermAdvanced(TermAdvancedResult {
                    metadata: metadata.try_into()?,
                }))
            }
            ReplicatedBrokerMutationResultV1::AuthorityRecorded { .. }
            | ReplicatedBrokerMutationResultV1::AuthorityReleased { .. } => {
                convert_authority_result(result)
            }
        }
    }
}

fn convert_coordination_result(
    result: ReplicatedBrokerMutationResultV1,
) -> Result<BrokerMutationResult, ReplicatedResponseError> {
    match result {
        ReplicatedBrokerMutationResultV1::Namespace {
            metadata,
            namespace_id,
            namespace_revision,
        } => Ok(BrokerMutationResult::Namespace(NamespaceResult {
            metadata: metadata.try_into()?,
            namespace_id: NamespaceId::new(namespace_id).map_err(validation_error)?,
            namespace_revision: Revision::new(namespace_revision),
        })),
        ReplicatedBrokerMutationResultV1::TaskPublished {
            metadata,
            task_id,
            task_revision,
            status,
        } => Ok(BrokerMutationResult::TaskPublished(TaskPublishedResult {
            metadata: metadata.try_into()?,
            task_id: TaskId::new(task_id).map_err(validation_error)?,
            task_revision: Revision::new(task_revision),
            status: status.into(),
        })),
        ReplicatedBrokerMutationResultV1::ConsumerGroup {
            metadata,
            group_id,
            generation,
            group_revision,
            member_count,
        } => Ok(BrokerMutationResult::ConsumerGroup(ConsumerGroupResult {
            metadata: metadata.try_into()?,
            group_id: ConsumerGroupId::new(group_id).map_err(validation_error)?,
            generation: Generation::new(generation),
            group_revision: Revision::new(group_revision),
            member_count: u64_to_usize(member_count, "member_count")?,
        })),
        ReplicatedBrokerMutationResultV1::Heartbeat {
            metadata,
            group_id,
            member_id,
            generation,
            member_revision,
        } => Ok(BrokerMutationResult::Heartbeat(HeartbeatResult {
            metadata: metadata.try_into()?,
            group_id: ConsumerGroupId::new(group_id).map_err(validation_error)?,
            member_id: ConsumerId::new(member_id).map_err(validation_error)?,
            generation: Generation::new(generation),
            member_revision: Revision::new(member_revision),
        })),
        ReplicatedBrokerMutationResultV1::StaleMembersReaped {
            metadata,
            reaped_count,
            affected_group_count,
        } => Ok(BrokerMutationResult::StaleMembersReaped(
            StaleMembersReapedResult {
                metadata: metadata.try_into()?,
                reaped_count: u64_to_usize(reaped_count, "reaped_count")?,
                affected_group_count: u64_to_usize(affected_group_count, "affected_group_count")?,
            },
        )),
        _ => Err(ReplicatedResponseError(
            "replicated Broker response was routed to the wrong conversion family".to_owned(),
        )),
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ReplicatedResponseError(String);

impl fmt::Display for ReplicatedResponseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Error for ReplicatedResponseError {}

fn validation_error(error: impl fmt::Display) -> ReplicatedResponseError {
    ReplicatedResponseError(format!(
        "replicated Broker response failed domain validation: {error}"
    ))
}

fn usize_to_u64(value: usize, field: &'static str) -> Result<u64, ReplicatedResponseError> {
    u64::try_from(value)
        .map_err(|_| ReplicatedResponseError(format!("{field} cannot be represented as u64")))
}

fn u64_to_usize(value: u64, field: &'static str) -> Result<usize, ReplicatedResponseError> {
    usize::try_from(value)
        .map_err(|_| ReplicatedResponseError(format!("{field} exceeds platform usize")))
}

fn authority_recorded_to_replicated(
    result: &AuthorityRecordedResult,
) -> ReplicatedBrokerMutationResultV1 {
    ReplicatedBrokerMutationResultV1::AuthorityRecorded {
        metadata: result.metadata.into(),
        key: result.key.as_str().to_owned(),
        recorded_revision: result.recorded_revision.get(),
    }
}

fn authority_released_to_replicated(
    result: &AuthorityReleasedResult,
) -> ReplicatedBrokerMutationResultV1 {
    ReplicatedBrokerMutationResultV1::AuthorityReleased {
        metadata: result.metadata.into(),
        key: result.key.as_str().to_owned(),
        floor_revision: result.floor_revision.get(),
    }
}

fn convert_authority_result(
    result: ReplicatedBrokerMutationResultV1,
) -> Result<BrokerMutationResult, ReplicatedResponseError> {
    match result {
        ReplicatedBrokerMutationResultV1::AuthorityRecorded {
            metadata,
            key,
            recorded_revision,
        } => Ok(BrokerMutationResult::AuthorityRecorded(
            AuthorityRecordedResult {
                metadata: metadata.try_into()?,
                key: AuthorityFenceKey::new(key).map_err(validation_error)?,
                recorded_revision: AuthorityRevision::new(recorded_revision)
                    .map_err(validation_error)?,
            },
        )),
        ReplicatedBrokerMutationResultV1::AuthorityReleased {
            metadata,
            key,
            floor_revision,
        } => Ok(BrokerMutationResult::AuthorityReleased(
            AuthorityReleasedResult {
                metadata: metadata.try_into()?,
                key: AuthorityFenceKey::new(key).map_err(validation_error)?,
                floor_revision: AuthorityRevision::new(floor_revision).map_err(validation_error)?,
            },
        )),
        _ => Err(ReplicatedResponseError(
            "non-authority replicated Broker response was routed to the authority converter"
                .to_owned(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use agent_broker_application::{BrokerErrorCode, BrokerErrorDisposition};

    use super::ReplicatedBrokerResponseV1;

    #[test]
    fn legacy_replicated_error_without_disposition_decodes_as_unknown()
    -> Result<(), Box<dyn std::error::Error>> {
        let legacy = br#"{"status":"application_error","payload":{"code":"CONFLICT","message":"legacy error"}}"#;
        let response: ReplicatedBrokerResponseV1 = serde_json::from_slice(legacy)?;
        let application_result = response.into_application_result()?;
        let error = match application_result {
            Ok(result) => {
                return Err(
                    format!("legacy error unexpectedly decoded as success: {result:?}").into(),
                );
            }
            Err(error) => error,
        };
        assert_eq!(error.code(), BrokerErrorCode::Conflict);
        assert_eq!(error.message(), "legacy error");
        assert_eq!(error.disposition(), BrokerErrorDisposition::Unknown);
        Ok(())
    }

    #[test]
    fn legacy_error_becomes_committed_when_recovered_as_stored_session_outcome()
    -> Result<(), Box<dyn std::error::Error>> {
        let legacy = br#"{"status":"application_error","payload":{"code":"NOT_FOUND","message":"legacy committed error"}}"#;
        let response: ReplicatedBrokerResponseV1 = serde_json::from_slice(legacy)?;
        let application_result = response
            .normalize_stored_session_outcome()
            .into_application_result()?;
        let error = match application_result {
            Ok(result) => {
                return Err(format!("legacy stored error decoded as success: {result:?}").into());
            }
            Err(error) => error,
        };
        assert_eq!(error.code(), BrokerErrorCode::NotFound);
        assert_eq!(error.disposition(), BrokerErrorDisposition::Committed);
        Ok(())
    }
}
