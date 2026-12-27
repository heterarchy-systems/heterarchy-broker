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
    JoinConsumerGroupRequest, LeaveConsumerGroupRequest, Operation, OperationParseError,
    PROTOCOL_VERSION, PublishTaskRequest, RenewTaskLeaseRequest, RequestId, SuccessPayload,
};

use super::{
    DEFAULT_MAX_FRAME_BYTES, ProtocolCodecError, ResponseDecodeError, ensure_error_message_bound,
    ensure_frame_limit, field, invalid_request,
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
struct TaskStatusResultWire {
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

/// An empty claim carries explicit nulls: `deserialize_with` makes serde reject an absent field.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskClaimResultWire {
    term: u64,
    revision: u64,
    #[serde(deserialize_with = "Option::deserialize")]
    task_id: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    objective: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    task_revision: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    lease_id: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    lease_epoch: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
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

/// Decode one bounded protocol-v1 JSON/NDJSON health request frame.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] for oversize frames, invalid JSON, unknown fields, any operation
/// other than `health`, version mismatch, wrong JSON types, or an invalid request ID.
pub fn decode_request(frame: &[u8]) -> Result<HealthRequest, ProtocolCodecError> {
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
) -> Result<HealthRequest, ProtocolCodecError> {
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
    let request_id = field("request_id", RequestId::new(envelope.request_id))?;
    if envelope.operation != Operation::Health.as_str() {
        return Err(invalid_request(
            OperationParseError(envelope.operation).to_string(),
        ));
    }
    let EmptyPayload {} = decode_payload(envelope.payload)?;
    Ok(HealthRequest { request_id })
}

/// Decode the mutation carried by a protocol-v3 envelope.
pub(crate) fn decode_mutation_parts(
    request_id: String,
    operation: &str,
    payload: Value,
) -> Result<BrokerRequest, ProtocolCodecError> {
    let request_id = field("request_id", RequestId::new(request_id))?;
    let operation =
        Operation::try_from(operation).map_err(|error| invalid_request(error.to_string()))?;
    decode_operation(operation, request_id, payload)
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
        return Err(ResponseDecodeError::Broker(broker_error(
            &error.code,
            error.message,
        )?));
    }
    if envelope.error.is_some() {
        return Err(invalid_request("Success response must not contain error.").into());
    }
    let result = envelope
        .result
        .ok_or_else(|| invalid_request("Success response must contain result."))?;
    decode_success_payload(operation, result).map_err(ResponseDecodeError::from)
}

/// Rebuild the application error carried by an error response.
pub(crate) fn broker_error(code: &str, message: String) -> Result<BrokerError, ProtocolCodecError> {
    ensure_error_message_bound(&message)?;
    Ok(BrokerError::new(parse_error_code(code)?, message))
}

pub(crate) fn decode_success_payload(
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
    let wire: HealthResultWire = decode_result(value, "health result")?;
    if wire.protocol_version != PROTOCOL_VERSION {
        return Err(invalid_request(
            "Health protocol_version does not match protocol-v1.",
        ));
    }
    Ok(SuccessPayload::Health {
        protocol_version: wire.protocol_version,
        term: field("term", Term::new(wire.term))?,
        revision: Revision::new(wire.revision),
    })
}

fn decode_namespace_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    let wire: NamespaceResultWire = decode_result(value, "namespace result")?;
    Ok(SuccessPayload::Namespace {
        term: field("term", Term::new(wire.term))?,
        revision: Revision::new(wire.revision),
        namespace_id: field("namespace_id", NamespaceId::new(wire.namespace_id))?,
        namespace_revision: positive_revision(wire.namespace_revision, "namespace_revision")?,
    })
}

fn decode_task_published_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    let wire: TaskStatusResultWire = decode_result(value, "task publish result")?;
    Ok(SuccessPayload::TaskPublished {
        term: field("term", Term::new(wire.term))?,
        revision: Revision::new(wire.revision),
        task_id: field("task_id", TaskId::new(wire.task_id))?,
        task_revision: positive_revision(wire.task_revision, "task_revision")?,
        status: task_status(&wire.status)?,
    })
}

fn decode_consumer_group_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    let wire: ConsumerGroupResultWire = decode_result(value, "Consumer Group result")?;
    Ok(SuccessPayload::ConsumerGroup {
        term: field("term", Term::new(wire.term))?,
        revision: Revision::new(wire.revision),
        group_id: field("group_id", ConsumerGroupId::new(wire.group_id))?,
        generation: Generation::new(wire.generation),
        group_revision: positive_revision(wire.group_revision, "group_revision")?,
        member_count: wire.member_count,
    })
}

fn decode_heartbeat_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    let wire: HeartbeatResultWire = decode_result(value, "heartbeat result")?;
    Ok(SuccessPayload::Heartbeat {
        term: field("term", Term::new(wire.term))?,
        revision: Revision::new(wire.revision),
        group_id: field("group_id", ConsumerGroupId::new(wire.group_id))?,
        member_id: field("member_id", ConsumerId::new(wire.member_id))?,
        generation: Generation::new(wire.generation),
        member_revision: positive_revision(wire.member_revision, "member_revision")?,
    })
}

fn decode_task_claim_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    let wire: TaskClaimResultWire = decode_result(value, "task claim result")?;
    let claimed = match (
        wire.task_id,
        wire.objective,
        wire.task_revision,
        wire.lease_id,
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
            task_id: field("task_id", TaskId::new(task_id))?,
            objective: field("objective", TaskObjective::new(objective))?,
            task_revision: Revision::new(task_revision),
            lease_id: field("lease_id", LeaseId::new(lease_id))?,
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
        term: field("term", Term::new(wire.term))?,
        revision: Revision::new(wire.revision),
        claimed,
        generation: Generation::new(wire.generation),
    })
}

fn decode_task_lease_renewed_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    let wire: TaskLeaseRenewedResultWire = decode_result(value, "task renew result")?;
    Ok(SuccessPayload::TaskLeaseRenewed {
        term: field("term", Term::new(wire.term))?,
        revision: Revision::new(wire.revision),
        task_id: field("task_id", TaskId::new(wire.task_id))?,
        task_revision: positive_revision(wire.task_revision, "task_revision")?,
        lease_id: field("lease_id", LeaseId::new(wire.lease_id))?,
        lease_epoch: LeaseEpoch::new(wire.lease_epoch),
        lease_expires_at_ms: TimestampMs::new(wire.lease_expires_at_ms),
        generation: Generation::new(wire.generation),
    })
}

fn decode_task_completed_result(value: Value) -> Result<SuccessPayload, ProtocolCodecError> {
    let wire: TaskStatusResultWire = decode_result(value, "task complete result")?;
    Ok(SuccessPayload::TaskCompleted {
        term: field("term", Term::new(wire.term))?,
        revision: Revision::new(wire.revision),
        task_id: field("task_id", TaskId::new(wire.task_id))?,
        task_revision: positive_revision(wire.task_revision, "task_revision")?,
        status: task_status(&wire.status)?,
    })
}

/// Decode a result object. Serde alone would also accept a positional JSON array.
fn decode_result<T: DeserializeOwned>(value: Value, label: &str) -> Result<T, ProtocolCodecError> {
    if !value.is_object() {
        return Err(invalid_request(format!("{label} must be a JSON object.")));
    }
    serde_json::from_value(value)
        .map_err(|error| invalid_request(format!("{label} does not match schema: {error}")))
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
        Operation::Health => Err(invalid_request(
            "protocol-v3 owner-aware requests are mutation-only; health remains protocol-v1/read-only",
        )),
        Operation::EnsureNamespace => {
            let wire: NamespacePayload = decode_payload(payload)?;
            Ok(BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
                request_id,
                namespace_id: field("namespace_id", NamespaceId::new(wire.namespace_id))?,
            }))
        }
        Operation::PublishTask => {
            let wire: PublishTaskPayload = decode_payload(payload)?;
            Ok(BrokerRequest::PublishTask(PublishTaskRequest {
                request_id,
                namespace_id: field("namespace_id", NamespaceId::new(wire.namespace_id))?,
                task_id: field("task_id", TaskId::new(wire.task_id))?,
                objective: field("objective", TaskObjective::new(wire.objective))?,
            }))
        }
        Operation::EnsureConsumerGroup => {
            let wire: EnsureGroupPayload = decode_payload(payload)?;
            Ok(BrokerRequest::EnsureConsumerGroup(
                EnsureConsumerGroupRequest {
                    request_id,
                    namespace_id: field("namespace_id", NamespaceId::new(wire.namespace_id))?,
                    group_id: field("group_id", ConsumerGroupId::new(wire.group_id))?,
                },
            ))
        }
        Operation::JoinConsumerGroup => {
            let wire: JoinGroupPayload = decode_payload(payload)?;
            Ok(BrokerRequest::JoinConsumerGroup(JoinConsumerGroupRequest {
                request_id,
                group_id: field("group_id", ConsumerGroupId::new(wire.group_id))?,
                member_id: field("member_id", ConsumerId::new(wire.member_id))?,
                capabilities: field("capabilities", DeclaredCapabilities::new(wire.capabilities))?,
            }))
        }
        Operation::Heartbeat => {
            let wire: MembershipPayload = decode_payload(payload)?;
            Ok(BrokerRequest::Heartbeat(HeartbeatRequest {
                request_id,
                group_id: field("group_id", ConsumerGroupId::new(wire.group_id))?,
                member_id: field("member_id", ConsumerId::new(wire.member_id))?,
                expected_generation: Generation::new(wire.expected_generation),
            }))
        }
        Operation::LeaveConsumerGroup => {
            let wire: MembershipPayload = decode_payload(payload)?;
            Ok(BrokerRequest::LeaveConsumerGroup(
                LeaveConsumerGroupRequest {
                    request_id,
                    group_id: field("group_id", ConsumerGroupId::new(wire.group_id))?,
                    member_id: field("member_id", ConsumerId::new(wire.member_id))?,
                    expected_generation: Generation::new(wire.expected_generation),
                },
            ))
        }
        Operation::ClaimTask => decode_claim(request_id, payload),
        Operation::RenewTaskLease => decode_renew(request_id, payload),
        Operation::CompleteTask => decode_complete(request_id, payload),
    }
}

fn decode_claim(
    request_id: RequestId,
    payload: Value,
) -> Result<BrokerRequest, ProtocolCodecError> {
    let wire: ClaimTaskPayload = decode_payload(payload)?;
    Ok(BrokerRequest::ClaimTask(ClaimTaskRequest {
        request_id,
        group_id: field("group_id", ConsumerGroupId::new(wire.group_id))?,
        member_id: field("member_id", ConsumerId::new(wire.member_id))?,
        expected_term: field("expected_term", Term::new(wire.expected_term))?,
        expected_generation: Generation::new(wire.expected_generation),
        lease_id: field("lease_id", LeaseId::new(wire.lease_id))?,
        lease_duration: field(
            "lease_duration_ms",
            LeaseDurationMs::new(wire.lease_duration_ms),
        )?,
    }))
}

fn decode_renew(
    request_id: RequestId,
    payload: Value,
) -> Result<BrokerRequest, ProtocolCodecError> {
    let wire: RenewTaskPayload = decode_payload(payload)?;
    Ok(BrokerRequest::RenewTaskLease(RenewTaskLeaseRequest {
        request_id,
        task_id: field("task_id", TaskId::new(wire.task_id))?,
        group_id: field("group_id", ConsumerGroupId::new(wire.group_id))?,
        member_id: field("member_id", ConsumerId::new(wire.member_id))?,
        expected_term: field("expected_term", Term::new(wire.expected_term))?,
        expected_generation: Generation::new(wire.expected_generation),
        expected_lease_epoch: LeaseEpoch::new(wire.expected_lease_epoch),
        lease_id: field("lease_id", LeaseId::new(wire.lease_id))?,
        lease_duration: field(
            "lease_duration_ms",
            LeaseDurationMs::new(wire.lease_duration_ms),
        )?,
    }))
}

fn decode_complete(
    request_id: RequestId,
    payload: Value,
) -> Result<BrokerRequest, ProtocolCodecError> {
    let wire: CompleteTaskPayload = decode_payload(payload)?;
    Ok(BrokerRequest::CompleteTask(CompleteTaskRequest {
        request_id,
        task_id: field("task_id", TaskId::new(wire.task_id))?,
        group_id: field("group_id", ConsumerGroupId::new(wire.group_id))?,
        member_id: field("member_id", ConsumerId::new(wire.member_id))?,
        expected_term: field("expected_term", Term::new(wire.expected_term))?,
        expected_generation: Generation::new(wire.expected_generation),
        expected_lease_epoch: LeaseEpoch::new(wire.expected_lease_epoch),
        lease_id: field("lease_id", LeaseId::new(wire.lease_id))?,
        result: field("result", TaskResult::new(wire.result))?,
    }))
}

fn decode_payload<T: DeserializeOwned>(payload: Value) -> Result<T, ProtocolCodecError> {
    serde_json::from_value(payload)
        .map_err(|error| invalid_request(format!("Request payload does not match schema: {error}")))
}
