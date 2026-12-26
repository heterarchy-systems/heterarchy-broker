use agent_broker_application::{BrokerError, BrokerErrorCode};
use agent_broker_domain::results::ClaimedTaskLease;
use agent_broker_domain::{
    ConsumerGroupId, ConsumerId, Generation, LeaseDurationMs, LeaseEpoch, LeaseId, NamespaceId,
    Revision, TaskId, TaskObjective, TaskResult, TaskStatus, Term, TimestampMs,
};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{
    BrokerRequest, ClaimTaskRequest, CompleteTaskRequest, DeclaredCapabilities,
    EnsureConsumerGroupRequest, EnsureNamespaceRequest, HealthRequest, HeartbeatRequest,
    JoinConsumerGroupRequest, LeaveConsumerGroupRequest, Operation, PROTOCOL_VERSION,
    PublishTaskRequest, RenewTaskLeaseRequest, RequestId, SuccessPayload,
};

use super::{
    DEFAULT_MAX_FRAME_BYTES, ProtocolCodecError, ResponseDecodeError, ensure_error_message_bound,
    ensure_frame_limit, invalid_field, invalid_request,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestEnvelopeWire {
    version: u32,
    request_id: String,
    operation: String,
    payload: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyPayload {}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NamespacePayload {
    namespace_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishTaskPayload {
    namespace_id: String,
    task_id: String,
    objective: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EnsureGroupPayload {
    namespace_id: String,
    group_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct JoinGroupPayload {
    group_id: String,
    member_id: String,
    capabilities: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MembershipPayload {
    group_id: String,
    member_id: String,
    expected_generation: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClaimTaskPayload {
    group_id: String,
    member_id: String,
    expected_term: u64,
    expected_generation: u64,
    lease_id: String,
    lease_duration_ms: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RenewTaskPayload {
    task_id: String,
    group_id: String,
    member_id: String,
    expected_term: u64,
    expected_generation: u64,
    expected_lease_epoch: u64,
    lease_id: String,
    lease_duration_ms: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CompleteTaskPayload {
    task_id: String,
    group_id: String,
    member_id: String,
    expected_term: u64,
    expected_generation: u64,
    expected_lease_epoch: u64,
    lease_id: String,
    result: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResponseEnvelopeWire {
    version: u32,
    request_id: String,
    ok: bool,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    error: Option<ResponseErrorWire>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResponseErrorWire {
    code: String,
    message: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HealthResultWire {
    protocol_version: u32,
    term: u64,
    revision: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NamespaceResultWire {
    term: u64,
    revision: u64,
    namespace_id: String,
    namespace_revision: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskPublishedResultWire {
    term: u64,
    revision: u64,
    task_id: String,
    task_revision: u64,
    status: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsumerGroupResultWire {
    term: u64,
    revision: u64,
    group_id: String,
    generation: u64,
    group_revision: u64,
    member_count: usize,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeartbeatResultWire {
    term: u64,
    revision: u64,
    group_id: String,
    member_id: String,
    generation: u64,
    member_revision: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskClaimResultWire {
    term: u64,
    revision: u64,
    task_id: Option<String>,
    objective: Option<String>,
    task_revision: Option<u64>,
    lease_id: Option<String>,
    lease_epoch: Option<u64>,
    lease_expires_at_ms: Option<u64>,
    generation: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskLeaseRenewedResultWire {
    term: u64,
    revision: u64,
    task_id: String,
    task_revision: u64,
    lease_id: String,
    lease_epoch: u64,
    lease_expires_at_ms: u64,
    generation: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskCompletedResultWire {
    term: u64,
    revision: u64,
    task_id: String,
    task_revision: u64,
    status: String,
}

/// Decode one bounded protocol-v1 JSON/NDJSON request frame.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] for oversize frames, invalid JSON, unknown fields/operations,
/// version mismatch, wrong JSON types, or values that violate validated Broker input contracts.
pub fn decode_request(frame: &[u8]) -> Result<BrokerRequest, ProtocolCodecError> {
    decode_request_with_limit(frame, DEFAULT_MAX_FRAME_BYTES)
}

/// Decode one protocol-v1 request using an explicit frame limit.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] under the same conditions as [`decode_request`].
pub fn decode_request_with_limit(
    frame: &[u8],
    max_frame_bytes: usize,
) -> Result<BrokerRequest, ProtocolCodecError> {
    ensure_frame_limit(frame.len(), max_frame_bytes)?;
    let envelope: RequestEnvelopeWire = serde_json::from_slice(frame).map_err(|error| {
        invalid_request(format!(
            "Request frame must be valid protocol-v1 JSON: {error}"
        ))
    })?;
    if envelope.version != PROTOCOL_VERSION {
        return Err(invalid_request(format!(
            "Unsupported protocol version {}.",
            envelope.version
        )));
    }
    let request_id =
        RequestId::new(envelope.request_id).map_err(|error| invalid_field("request_id", &error))?;
    let operation = Operation::try_from(envelope.operation.as_str())
        .map_err(|error| invalid_request(error.to_string()))?;
    decode_operation(operation, request_id, envelope.payload)
}

/// Decode one correlated response for the operation that produced it.
///
/// # Errors
///
/// Returns [`ResponseDecodeError::Protocol`] for malformed/mismatched response frames and
/// [`ResponseDecodeError::Broker`] when the Broker returned a stable application error.
pub fn decode_response_for_operation(
    frame: &[u8],
    expected_request_id: &RequestId,
    operation: Operation,
) -> Result<SuccessPayload, ResponseDecodeError> {
    decode_response_for_operation_with_limit(
        frame,
        expected_request_id,
        operation,
        DEFAULT_MAX_FRAME_BYTES,
    )
}

/// Decode a correlated response using an explicit frame limit.
///
/// # Errors
///
/// Returns the same error categories as [`decode_response_for_operation`].
pub fn decode_response_for_operation_with_limit(
    frame: &[u8],
    expected_request_id: &RequestId,
    operation: Operation,
    max_frame_bytes: usize,
) -> Result<SuccessPayload, ResponseDecodeError> {
    ensure_frame_limit(frame.len(), max_frame_bytes)?;
    let envelope: ResponseEnvelopeWire = serde_json::from_slice(frame).map_err(|error| {
        invalid_request(format!(
            "Response frame must be valid protocol-v1 JSON: {error}"
        ))
    })?;
    if envelope.version != PROTOCOL_VERSION {
        return Err(invalid_request(format!(
            "Unsupported response protocol version {}.",
            envelope.version
        ))
        .into());
    }
    if envelope.request_id != expected_request_id.as_str() {
        return Err(invalid_request("Response request_id does not match the request.").into());
    }
    if !envelope.ok {
        if envelope.result.is_some() {
            return Err(invalid_request("Error response must not contain result.").into());
        }
        let error = envelope
            .error
            .ok_or_else(|| invalid_request("Error response must contain error."))?;
        ensure_error_message_bound(&error.message)?;
        let code = parse_error_code(&error.code)?;
        return Err(ResponseDecodeError::Broker(BrokerError::new(
            code,
            error.message,
        )));
    }
    if envelope.error.is_some() {
        return Err(invalid_request("Success response must not contain error.").into());
    }
    let result = envelope
        .result
        .ok_or_else(|| invalid_request("Success response must contain result."))?;
    decode_success_payload(operation, result).map_err(ResponseDecodeError::from)
}

fn decode_success_payload(
    operation: Operation,
    value: Value,
) -> Result<SuccessPayload, ProtocolCodecError> {
    match operation {
        Operation::Health => decode_health_result(value),
        Operation::EnsureNamespace => decode_namespace_result(value),
        Operation::PublishTask => decode_task_published_result(value),
        Operation::EnsureConsumerGroup
        | Operation::JoinConsumerGroup
        | Operation::LeaveConsumerGroup => decode_consumer_group_result(value),
        Operation::Heartbeat => decode_heartbeat_result(value),
        Operation::ClaimTask => decode_task_claim_result(value),
        Operation::RenewTaskLease => decode_task_lease_renewed_result(value),
        Operation::CompleteTask => decode_task_completed_result(value),
    }
}

fn decode_health_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    require_object_keys(
        &value,
        &["protocol_version", "revision", "term"],
        "health result",
    )?;
    let wire: HealthResultWire = decode_payload(value)?;
    if wire.protocol_version != PROTOCOL_VERSION {
        return Err(invalid_request(
            "Health protocol_version does not match protocol-v1.",
        ));
    }
    Ok(SuccessPayload::Health {
        protocol_version: wire.protocol_version,
        term: term(wire.term, "term")?,
        revision: Revision::new(wire.revision),
    })
}

fn decode_namespace_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    require_object_keys(
        &value,
        &["namespace_id", "namespace_revision", "revision", "term"],
        "namespace result",
    )?;
    let wire: NamespaceResultWire = decode_payload(value)?;
    Ok(SuccessPayload::Namespace {
        term: term(wire.term, "term")?,
        revision: Revision::new(wire.revision),
        namespace_id: NamespaceId::new(wire.namespace_id)
            .map_err(|error| invalid_field("namespace_id", &error))?,
        namespace_revision: positive_revision(wire.namespace_revision, "namespace_revision")?,
    })
}

fn decode_task_published_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    require_object_keys(
        &value,
        &["revision", "status", "task_id", "task_revision", "term"],
        "task publish result",
    )?;
    let wire: TaskPublishedResultWire = decode_payload(value)?;
    Ok(SuccessPayload::TaskPublished {
        term: term(wire.term, "term")?,
        revision: Revision::new(wire.revision),
        task_id: TaskId::new(wire.task_id).map_err(|error| invalid_field("task_id", &error))?,
        task_revision: positive_revision(wire.task_revision, "task_revision")?,
        status: task_status(&wire.status)?,
    })
}

fn decode_consumer_group_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    require_object_keys(
        &value,
        &[
            "generation",
            "group_id",
            "group_revision",
            "member_count",
            "revision",
            "term",
        ],
        "Consumer Group result",
    )?;
    let wire: ConsumerGroupResultWire = decode_payload(value)?;
    Ok(SuccessPayload::ConsumerGroup {
        term: term(wire.term, "term")?,
        revision: Revision::new(wire.revision),
        group_id: ConsumerGroupId::new(wire.group_id)
            .map_err(|error| invalid_field("group_id", &error))?,
        generation: Generation::new(wire.generation),
        group_revision: positive_revision(wire.group_revision, "group_revision")?,
        member_count: wire.member_count,
    })
}

fn decode_heartbeat_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    require_object_keys(
        &value,
        &[
            "generation",
            "group_id",
            "member_id",
            "member_revision",
            "revision",
            "term",
        ],
        "heartbeat result",
    )?;
    let wire: HeartbeatResultWire = decode_payload(value)?;
    Ok(SuccessPayload::Heartbeat {
        term: term(wire.term, "term")?,
        revision: Revision::new(wire.revision),
        group_id: ConsumerGroupId::new(wire.group_id)
            .map_err(|error| invalid_field("group_id", &error))?,
        member_id: ConsumerId::new(wire.member_id)
            .map_err(|error| invalid_field("member_id", &error))?,
        generation: Generation::new(wire.generation),
        member_revision: positive_revision(wire.member_revision, "member_revision")?,
    })
}

fn decode_task_claim_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    require_object_keys(
        &value,
        &[
            "generation",
            "lease_epoch",
            "lease_expires_at_ms",
            "lease_id",
            "objective",
            "revision",
            "task_id",
            "task_revision",
            "term",
        ],
        "task claim result",
    )?;
    let wire: TaskClaimResultWire = decode_payload(value)?;
    let task_id = wire
        .task_id
        .map(TaskId::new)
        .transpose()
        .map_err(|error| invalid_field("task_id", &error))?;
    let objective = wire
        .objective
        .map(TaskObjective::new)
        .transpose()
        .map_err(|error| invalid_field("objective", &error))?;
    let lease_id = wire
        .lease_id
        .map(LeaseId::new)
        .transpose()
        .map_err(|error| invalid_field("lease_id", &error))?;
    let claimed = match (
        task_id,
        objective,
        wire.task_revision,
        lease_id,
        wire.lease_epoch,
        wire.lease_expires_at_ms,
    ) {
        (None, None, None, None, None, None) => None,
        (
            Some(task_id),
            Some(objective),
            Some(task_revision),
            Some(lease_id),
            Some(lease_epoch),
            Some(lease_expires_at_ms),
        ) => Some(ClaimedTaskLease {
            task_id,
            objective,
            task_revision: Revision::new(task_revision),
            lease_id,
            lease_epoch: LeaseEpoch::new(lease_epoch),
            lease_expires_at_ms: TimestampMs::new(lease_expires_at_ms),
        }),
        _ => {
            return Err(invalid_request(
                "Task claim result must contain either a complete lease payload or all null fields.",
            ));
        }
    };
    Ok(SuccessPayload::TaskClaimed {
        term: term(wire.term, "term")?,
        revision: Revision::new(wire.revision),
        claimed,
        generation: Generation::new(wire.generation),
    })
}

fn decode_task_lease_renewed_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    require_object_keys(
        &value,
        &[
            "generation",
            "lease_epoch",
            "lease_expires_at_ms",
            "lease_id",
            "revision",
            "task_id",
            "task_revision",
            "term",
        ],
        "task renew result",
    )?;
    let wire: TaskLeaseRenewedResultWire = decode_payload(value)?;
    Ok(SuccessPayload::TaskLeaseRenewed {
        term: term(wire.term, "term")?,
        revision: Revision::new(wire.revision),
        task_id: TaskId::new(wire.task_id).map_err(|error| invalid_field("task_id", &error))?,
        task_revision: positive_revision(wire.task_revision, "task_revision")?,
        lease_id: LeaseId::new(wire.lease_id).map_err(|error| invalid_field("lease_id", &error))?,
        lease_epoch: LeaseEpoch::new(wire.lease_epoch),
        lease_expires_at_ms: TimestampMs::new(wire.lease_expires_at_ms),
        generation: Generation::new(wire.generation),
    })
}

fn decode_task_completed_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    require_object_keys(
        &value,
        &["revision", "status", "task_id", "task_revision", "term"],
        "task complete result",
    )?;
    let wire: TaskCompletedResultWire = decode_payload(value)?;
    Ok(SuccessPayload::TaskCompleted {
        term: term(wire.term, "term")?,
        revision: Revision::new(wire.revision),
        task_id: TaskId::new(wire.task_id).map_err(|error| invalid_field("task_id", &error))?,
        task_revision: positive_revision(wire.task_revision, "task_revision")?,
        status: task_status(&wire.status)?,
    })
}

fn require_object_keys(
    value: &Value,
    expected: &[&str],
    label: &str,
) -> Result<(), ProtocolCodecError> {
    let Value::Object(object) = value else {
        return Err(invalid_request(format!("{label} must be a JSON object.")));
    };
    if object.len() != expected.len() || expected.iter().any(|key| !object.contains_key(*key)) {
        return Err(invalid_request(format!(
            "{label} fields do not match the protocol-v1 schema."
        )));
    }
    Ok(())
}

fn term(value: u64, field: &str) -> Result<Term, ProtocolCodecError> {
    Term::new(value).map_err(|error| invalid_field(field, &error))
}

fn positive_revision(value: u64, field: &str) -> Result<Revision, ProtocolCodecError> {
    if value == 0 {
        return Err(invalid_request(format!("{field} must be positive.")));
    }
    Ok(Revision::new(value))
}

fn task_status(value: &str) -> Result<TaskStatus, ProtocolCodecError> {
    match value {
        "queued" => Ok(TaskStatus::Queued),
        "leased" => Ok(TaskStatus::Leased),
        "completed" => Ok(TaskStatus::Completed),
        _ => Err(invalid_request(format!("Unknown task status {value:?}."))),
    }
}

fn parse_error_code(value: &str) -> Result<BrokerErrorCode, ProtocolCodecError> {
    match value {
        "INVALID_REQUEST" => Ok(BrokerErrorCode::InvalidRequest),
        "NOT_FOUND" => Ok(BrokerErrorCode::NotFound),
        "CONFLICT" => Ok(BrokerErrorCode::Conflict),
        "CAPACITY_EXCEEDED" => Ok(BrokerErrorCode::CapacityExceeded),
        "STALE_FENCE" => Ok(BrokerErrorCode::StaleFence),
        "PERSISTENCE_ERROR" => Ok(BrokerErrorCode::PersistenceError),
        "TRANSPORT_ERROR" => Ok(BrokerErrorCode::TransportError),
        "COMMIT_OUTCOME_UNKNOWN" => Ok(BrokerErrorCode::CommitOutcomeUnknown),
        "INTERNAL_ERROR" => Ok(BrokerErrorCode::InternalError),
        _ => Err(invalid_request(format!(
            "Unknown Broker error code {value:?}."
        ))),
    }
}

fn decode_operation(
    operation: Operation,
    request_id: RequestId,
    payload: Value,
) -> Result<BrokerRequest, ProtocolCodecError> {
    match operation {
        Operation::Health => {
            let _: EmptyPayload = decode_payload(payload)?;
            Ok(BrokerRequest::Health(HealthRequest { request_id }))
        }
        Operation::EnsureNamespace => {
            let payload: NamespacePayload = decode_payload(payload)?;
            Ok(BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
                request_id,
                namespace_id: NamespaceId::new(payload.namespace_id)
                    .map_err(|error| invalid_field("namespace_id", &error))?,
            }))
        }
        Operation::PublishTask => {
            let payload: PublishTaskPayload = decode_payload(payload)?;
            Ok(BrokerRequest::PublishTask(PublishTaskRequest {
                request_id,
                namespace_id: NamespaceId::new(payload.namespace_id)
                    .map_err(|error| invalid_field("namespace_id", &error))?,
                task_id: TaskId::new(payload.task_id)
                    .map_err(|error| invalid_field("task_id", &error))?,
                objective: TaskObjective::new(payload.objective)
                    .map_err(|error| invalid_field("objective", &error))?,
            }))
        }
        Operation::EnsureConsumerGroup
        | Operation::JoinConsumerGroup
        | Operation::Heartbeat
        | Operation::LeaveConsumerGroup => decode_group_operation(operation, request_id, payload),
        Operation::ClaimTask | Operation::RenewTaskLease | Operation::CompleteTask => {
            decode_lease_operation(operation, request_id, payload)
        }
    }
}

fn decode_group_operation(
    operation: Operation,
    request_id: RequestId,
    payload: Value,
) -> Result<BrokerRequest, ProtocolCodecError> {
    match operation {
        Operation::EnsureConsumerGroup => {
            let payload: EnsureGroupPayload = decode_payload(payload)?;
            Ok(BrokerRequest::EnsureConsumerGroup(
                EnsureConsumerGroupRequest {
                    request_id,
                    namespace_id: NamespaceId::new(payload.namespace_id)
                        .map_err(|error| invalid_field("namespace_id", &error))?,
                    group_id: ConsumerGroupId::new(payload.group_id)
                        .map_err(|error| invalid_field("group_id", &error))?,
                },
            ))
        }
        Operation::JoinConsumerGroup => {
            let payload: JoinGroupPayload = decode_payload(payload)?;
            Ok(BrokerRequest::JoinConsumerGroup(JoinConsumerGroupRequest {
                request_id,
                group_id: ConsumerGroupId::new(payload.group_id)
                    .map_err(|error| invalid_field("group_id", &error))?,
                member_id: ConsumerId::new(payload.member_id)
                    .map_err(|error| invalid_field("member_id", &error))?,
                capabilities: DeclaredCapabilities::new(payload.capabilities)
                    .map_err(|error| invalid_field("capabilities", &error))?,
            }))
        }
        Operation::Heartbeat => {
            let payload: MembershipPayload = decode_payload(payload)?;
            Ok(BrokerRequest::Heartbeat(HeartbeatRequest {
                request_id,
                group_id: ConsumerGroupId::new(payload.group_id)
                    .map_err(|error| invalid_field("group_id", &error))?,
                member_id: ConsumerId::new(payload.member_id)
                    .map_err(|error| invalid_field("member_id", &error))?,
                expected_generation: Generation::new(payload.expected_generation),
            }))
        }
        Operation::LeaveConsumerGroup => {
            let payload: MembershipPayload = decode_payload(payload)?;
            Ok(BrokerRequest::LeaveConsumerGroup(
                LeaveConsumerGroupRequest {
                    request_id,
                    group_id: ConsumerGroupId::new(payload.group_id)
                        .map_err(|error| invalid_field("group_id", &error))?,
                    member_id: ConsumerId::new(payload.member_id)
                        .map_err(|error| invalid_field("member_id", &error))?,
                    expected_generation: Generation::new(payload.expected_generation),
                },
            ))
        }
        _ => Err(invalid_request("unexpected non-group operation")),
    }
}

fn decode_lease_operation(
    operation: Operation,
    request_id: RequestId,
    payload: Value,
) -> Result<BrokerRequest, ProtocolCodecError> {
    match operation {
        Operation::ClaimTask => {
            let payload: ClaimTaskPayload = decode_payload(payload)?;
            Ok(BrokerRequest::ClaimTask(ClaimTaskRequest {
                request_id,
                group_id: ConsumerGroupId::new(payload.group_id)
                    .map_err(|error| invalid_field("group_id", &error))?,
                member_id: ConsumerId::new(payload.member_id)
                    .map_err(|error| invalid_field("member_id", &error))?,
                expected_term: term(payload.expected_term, "expected_term")?,
                expected_generation: Generation::new(payload.expected_generation),
                lease_id: LeaseId::new(payload.lease_id)
                    .map_err(|error| invalid_field("lease_id", &error))?,
                lease_duration: LeaseDurationMs::new(payload.lease_duration_ms)
                    .map_err(|error| invalid_field("lease_duration_ms", &error))?,
            }))
        }
        Operation::RenewTaskLease => {
            let payload: RenewTaskPayload = decode_payload(payload)?;
            Ok(BrokerRequest::RenewTaskLease(RenewTaskLeaseRequest {
                request_id,
                task_id: TaskId::new(payload.task_id)
                    .map_err(|error| invalid_field("task_id", &error))?,
                group_id: ConsumerGroupId::new(payload.group_id)
                    .map_err(|error| invalid_field("group_id", &error))?,
                member_id: ConsumerId::new(payload.member_id)
                    .map_err(|error| invalid_field("member_id", &error))?,
                expected_term: term(payload.expected_term, "expected_term")?,
                expected_generation: Generation::new(payload.expected_generation),
                expected_lease_epoch: LeaseEpoch::new(payload.expected_lease_epoch),
                lease_id: LeaseId::new(payload.lease_id)
                    .map_err(|error| invalid_field("lease_id", &error))?,
                lease_duration: LeaseDurationMs::new(payload.lease_duration_ms)
                    .map_err(|error| invalid_field("lease_duration_ms", &error))?,
            }))
        }
        Operation::CompleteTask => {
            let payload: CompleteTaskPayload = decode_payload(payload)?;
            Ok(BrokerRequest::CompleteTask(CompleteTaskRequest {
                request_id,
                task_id: TaskId::new(payload.task_id)
                    .map_err(|error| invalid_field("task_id", &error))?,
                group_id: ConsumerGroupId::new(payload.group_id)
                    .map_err(|error| invalid_field("group_id", &error))?,
                member_id: ConsumerId::new(payload.member_id)
                    .map_err(|error| invalid_field("member_id", &error))?,
                expected_term: term(payload.expected_term, "expected_term")?,
                expected_generation: Generation::new(payload.expected_generation),
                expected_lease_epoch: LeaseEpoch::new(payload.expected_lease_epoch),
                lease_id: LeaseId::new(payload.lease_id)
                    .map_err(|error| invalid_field("lease_id", &error))?,
                result: TaskResult::new(payload.result)
                    .map_err(|error| invalid_field("result", &error))?,
            }))
        }
        _ => Err(invalid_request("unexpected non-lease operation")),
    }
}

fn decode_payload<T: DeserializeOwned>(payload: Value) -> Result<T, ProtocolCodecError> {
    serde_json::from_value(payload)
        .map_err(|error| invalid_request(format!("Request payload does not match schema: {error}")))
}
