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
/// Domain failures are application data, not Raft failures, so every replica records the same
/// deterministic outcome and the caller observes it.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", content = "payload", rename_all = "snake_case")]
pub enum ReplicatedBrokerResponseV1 {
    /// Placeholder for committed Raft blank/membership entries.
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

    /// Reject an identified command before it can become a stored session outcome.
    pub(crate) fn rejected(code: BrokerErrorCode, message: impl Into<String>) -> Self {
        Self::ApplicationError(
            BrokerError::new(code, message)
                .with_disposition(BrokerErrorDisposition::Rejected)
                .into(),
        )
    }

    /// Mark an error recovered from a persisted session `last_outcome` as committed.
    ///
    /// Older snapshots carry no disposition and decode as `UNKNOWN`, but only committed domain
    /// results are ever stored as a session outcome.
    pub(crate) fn normalize_stored_session_outcome(mut self) -> Self {
        if let Self::ApplicationError(error) = &mut self {
            error.disposition = BrokerErrorDisposition::Committed;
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
    #[serde(with = "ReplicatedBrokerErrorCodeV1")]
    code: BrokerErrorCode,
    message: String,
    #[serde(default, with = "ReplicatedBrokerErrorDispositionV1")]
    disposition: BrokerErrorDisposition,
}

impl From<BrokerError> for ReplicatedBrokerErrorV1 {
    fn from(error: BrokerError) -> Self {
        Self {
            code: error.code(),
            message: error.message().to_owned(),
            disposition: error.disposition(),
        }
    }
}

impl From<ReplicatedBrokerErrorV1> for BrokerError {
    fn from(error: ReplicatedBrokerErrorV1) -> Self {
        Self::new(error.code, error.message).with_disposition(error.disposition)
    }
}

// Durable serde mappings for application and domain enums that stay serialization-free.

#[derive(Serialize, Deserialize)]
#[serde(remote = "BrokerErrorDisposition", rename_all = "SCREAMING_SNAKE_CASE")]
enum ReplicatedBrokerErrorDispositionV1 {
    Committed,
    Rejected,
    Unknown,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "BrokerErrorCode", rename_all = "SCREAMING_SNAKE_CASE")]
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

#[derive(Serialize, Deserialize)]
#[serde(remote = "TaskStatus", rename_all = "snake_case")]
enum ReplicatedTaskStatusV1 {
    Queued,
    Leased,
    Completed,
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

/// Durable claim shape: six flat fields that are all present or all null.
mod claimed_lease {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

    use super::ReplicatedClaimedTaskLeaseV1;

    #[derive(Default, Serialize, Deserialize)]
    struct Fields {
        task_id: Option<String>,
        objective: Option<String>,
        task_revision: Option<u64>,
        lease_id: Option<String>,
        lease_epoch: Option<u64>,
        lease_expires_at_ms: Option<u64>,
    }

    #[expect(clippy::ref_option, reason = "signature required by serde `with`")]
    pub(super) fn serialize<S: Serializer>(
        claimed: &Option<ReplicatedClaimedTaskLeaseV1>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        claimed
            .clone()
            .map_or_else(Fields::default, |lease| Fields {
                task_id: Some(lease.task_id),
                objective: Some(lease.objective),
                task_revision: Some(lease.task_revision),
                lease_id: Some(lease.lease_id),
                lease_epoch: Some(lease.lease_epoch),
                lease_expires_at_ms: Some(lease.lease_expires_at_ms),
            })
            .serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<ReplicatedClaimedTaskLeaseV1>, D::Error> {
        let fields = Fields::deserialize(deserializer)?;
        match (
            fields.task_id,
            fields.objective,
            fields.task_revision,
            fields.lease_id,
            fields.lease_epoch,
            fields.lease_expires_at_ms,
        ) {
            (None, None, None, None, None, None) => Ok(None),
            (
                Some(task_id),
                Some(objective),
                Some(task_revision),
                Some(lease_id),
                Some(lease_epoch),
                Some(lease_expires_at_ms),
            ) => Ok(Some(ReplicatedClaimedTaskLeaseV1 {
                task_id,
                objective,
                task_revision,
                lease_id,
                lease_epoch,
                lease_expires_at_ms,
            })),
            _ => Err(D::Error::custom(
                "replicated TaskClaim response contains a partial lease payload",
            )),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "result_type", rename_all = "snake_case")]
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
        #[serde(with = "ReplicatedTaskStatusV1")]
        status: TaskStatus,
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
        #[serde(flatten, with = "claimed_lease")]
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
        #[serde(with = "ReplicatedTaskStatusV1")]
        status: TaskStatus,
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
                status: result.status,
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
                status: result.status,
            }),
            BrokerMutationResult::CompletedTasksPruned(result) => Ok(Self::CompletedTasksPruned {
                metadata: result.metadata.into(),
                pruned_count: usize_to_u64(result.pruned_count, "pruned_count")?,
            }),
            BrokerMutationResult::TermAdvanced(result) => Ok(Self::TermAdvanced {
                metadata: result.metadata.into(),
            }),
            BrokerMutationResult::AuthorityRecorded(result) => Ok(Self::AuthorityRecorded {
                metadata: result.metadata.into(),
                key: result.key.as_str().to_owned(),
                recorded_revision: result.recorded_revision.get(),
            }),
            BrokerMutationResult::AuthorityReleased(result) => Ok(Self::AuthorityReleased {
                metadata: result.metadata.into(),
                key: result.key.as_str().to_owned(),
                floor_revision: result.floor_revision.get(),
            }),
        }
    }
}

impl TryFrom<ReplicatedBrokerMutationResultV1> for BrokerMutationResult {
    type Error = ReplicatedResponseError;

    #[expect(clippy::too_many_lines, reason = "exhaustive field mapping")]
    fn try_from(result: ReplicatedBrokerMutationResultV1) -> Result<Self, Self::Error> {
        match result {
            ReplicatedBrokerMutationResultV1::Namespace {
                metadata,
                namespace_id,
                namespace_revision,
            } => Ok(Self::Namespace(NamespaceResult {
                metadata: metadata.try_into()?,
                namespace_id: NamespaceId::new(namespace_id).map_err(validation_error)?,
                namespace_revision: Revision::new(namespace_revision),
            })),
            ReplicatedBrokerMutationResultV1::TaskPublished {
                metadata,
                task_id,
                task_revision,
                status,
            } => Ok(Self::TaskPublished(TaskPublishedResult {
                metadata: metadata.try_into()?,
                task_id: TaskId::new(task_id).map_err(validation_error)?,
                task_revision: Revision::new(task_revision),
                status,
            })),
            ReplicatedBrokerMutationResultV1::ConsumerGroup {
                metadata,
                group_id,
                generation,
                group_revision,
                member_count,
            } => Ok(Self::ConsumerGroup(ConsumerGroupResult {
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
            } => Ok(Self::Heartbeat(HeartbeatResult {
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
            } => Ok(Self::StaleMembersReaped(StaleMembersReapedResult {
                metadata: metadata.try_into()?,
                reaped_count: u64_to_usize(reaped_count, "reaped_count")?,
                affected_group_count: u64_to_usize(affected_group_count, "affected_group_count")?,
            })),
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
                status,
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
            ReplicatedBrokerMutationResultV1::AuthorityRecorded {
                metadata,
                key,
                recorded_revision,
            } => Ok(Self::AuthorityRecorded(AuthorityRecordedResult {
                metadata: metadata.try_into()?,
                key: AuthorityFenceKey::new(key).map_err(validation_error)?,
                recorded_revision: AuthorityRevision::new(recorded_revision)
                    .map_err(validation_error)?,
            })),
            ReplicatedBrokerMutationResultV1::AuthorityReleased {
                metadata,
                key,
                floor_revision,
            } => Ok(Self::AuthorityReleased(AuthorityReleasedResult {
                metadata: metadata.try_into()?,
                key: AuthorityFenceKey::new(key).map_err(validation_error)?,
                floor_revision: AuthorityRevision::new(floor_revision).map_err(validation_error)?,
            })),
        }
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
