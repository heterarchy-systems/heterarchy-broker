use agent_broker_domain::results::ClaimedTaskLease;
use agent_broker_domain::{
    ConsumerGroupId, ConsumerId, Generation, LeaseEpoch, LeaseId, NamespaceId, Revision, TaskId,
    TaskStatus, Term, TimestampMs,
};
use serde_json::Value;

use crate::{
    BrokerRequest, BrokerResponse, ClaimTaskRequest, CompleteTaskRequest, PROTOCOL_VERSION,
    RenewTaskLeaseRequest, SuccessPayload,
};

use super::{
    DEFAULT_MAX_FRAME_BYTES, ProtocolCodecError, encode_bounded, ensure_error_message_bound,
    invalid_request, object,
};

/// Encode one validated request with canonical protocol-v1 key ordering and NDJSON framing.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] if serialization fails or the encoded frame exceeds the default
/// bound.
pub fn encode_request(request: &BrokerRequest) -> Result<Vec<u8>, ProtocolCodecError> {
    encode_request_with_limit(request, DEFAULT_MAX_FRAME_BYTES)
}

/// Encode one request using an explicit frame limit.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] if serialization fails or the encoded frame exceeds the bound.
pub fn encode_request_with_limit(
    request: &BrokerRequest,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    let root = object([
        ("operation", Value::from(request.operation().as_str())),
        ("payload", request_payload(request)),
        ("request_id", Value::from(request.request_id().as_str())),
        ("version", Value::from(PROTOCOL_VERSION)),
    ]);
    encode_bounded(&root, max_frame_bytes)
}

pub(crate) fn request_payload(request: &BrokerRequest) -> Value {
    match request {
        BrokerRequest::Health(_) => object([]),
        BrokerRequest::EnsureNamespace(request) => {
            object([("namespace_id", Value::from(request.namespace_id.as_str()))])
        }
        BrokerRequest::PublishTask(request) => object([
            ("namespace_id", Value::from(request.namespace_id.as_str())),
            ("objective", Value::from(request.objective.as_str())),
            ("task_id", Value::from(request.task_id.as_str())),
        ]),
        BrokerRequest::EnsureConsumerGroup(request) => object([
            ("group_id", Value::from(request.group_id.as_str())),
            ("namespace_id", Value::from(request.namespace_id.as_str())),
        ]),
        BrokerRequest::JoinConsumerGroup(request) => object([
            ("capabilities", Value::from(request.capabilities.as_slice())),
            ("group_id", Value::from(request.group_id.as_str())),
            ("member_id", Value::from(request.member_id.as_str())),
        ]),
        BrokerRequest::Heartbeat(request) => membership_payload(
            &request.group_id,
            &request.member_id,
            request.expected_generation.get(),
        ),
        BrokerRequest::LeaveConsumerGroup(request) => membership_payload(
            &request.group_id,
            &request.member_id,
            request.expected_generation.get(),
        ),
        BrokerRequest::ClaimTask(request) => claim_payload(request),
        BrokerRequest::RenewTaskLease(request) => renew_payload(request),
        BrokerRequest::CompleteTask(request) => complete_payload(request),
    }
}

fn membership_payload(
    group_id: &ConsumerGroupId,
    member_id: &ConsumerId,
    expected_generation: u64,
) -> Value {
    object([
        ("expected_generation", Value::from(expected_generation)),
        ("group_id", Value::from(group_id.as_str())),
        ("member_id", Value::from(member_id.as_str())),
    ])
}

fn claim_payload(request: &ClaimTaskRequest) -> Value {
    object([
        (
            "expected_generation",
            Value::from(request.expected_generation.get()),
        ),
        ("expected_term", Value::from(request.expected_term.get())),
        ("group_id", Value::from(request.group_id.as_str())),
        (
            "lease_duration_ms",
            Value::from(request.lease_duration.get()),
        ),
        ("lease_id", Value::from(request.lease_id.as_str())),
        ("member_id", Value::from(request.member_id.as_str())),
    ])
}

fn renew_payload(request: &RenewTaskLeaseRequest) -> Value {
    object([
        (
            "expected_generation",
            Value::from(request.expected_generation.get()),
        ),
        (
            "expected_lease_epoch",
            Value::from(request.expected_lease_epoch.get()),
        ),
        ("expected_term", Value::from(request.expected_term.get())),
        ("group_id", Value::from(request.group_id.as_str())),
        (
            "lease_duration_ms",
            Value::from(request.lease_duration.get()),
        ),
        ("lease_id", Value::from(request.lease_id.as_str())),
        ("member_id", Value::from(request.member_id.as_str())),
        ("task_id", Value::from(request.task_id.as_str())),
    ])
}

fn complete_payload(request: &CompleteTaskRequest) -> Value {
    object([
        (
            "expected_generation",
            Value::from(request.expected_generation.get()),
        ),
        (
            "expected_lease_epoch",
            Value::from(request.expected_lease_epoch.get()),
        ),
        ("expected_term", Value::from(request.expected_term.get())),
        ("group_id", Value::from(request.group_id.as_str())),
        ("lease_id", Value::from(request.lease_id.as_str())),
        ("member_id", Value::from(request.member_id.as_str())),
        ("result", Value::from(request.result.as_str())),
        ("task_id", Value::from(request.task_id.as_str())),
    ])
}

/// Encode one typed Broker response with canonical protocol-v1 key ordering and NDJSON framing.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] if an error message is unbounded, serialization fails, or the
/// encoded response exceeds the default frame bound.
pub fn encode_response(response: &BrokerResponse) -> Result<Vec<u8>, ProtocolCodecError> {
    encode_response_with_limit(response, DEFAULT_MAX_FRAME_BYTES)
}

/// Encode one typed Broker response using an explicit frame limit.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] under the same conditions as [`encode_response`].
pub fn encode_response_with_limit(
    response: &BrokerResponse,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    encode_bounded(
        &response_object(response, PROTOCOL_VERSION)?,
        max_frame_bytes,
    )
}

/// Response envelope shared by every protocol version.
pub(crate) fn response_object(
    response: &BrokerResponse,
    version: u32,
) -> Result<Value, ProtocolCodecError> {
    Ok(match response {
        BrokerResponse::Success { request_id, result } => object([
            ("ok", Value::Bool(true)),
            ("request_id", Value::from(request_id.as_str())),
            ("result", success_payload(result)?),
            ("version", Value::from(version)),
        ]),
        BrokerResponse::Error { request_id, error } => {
            ensure_error_message_bound(&error.message)?;
            object([
                (
                    "error",
                    object([
                        ("code", Value::from(error.code.as_str())),
                        ("message", Value::from(error.message.as_str())),
                    ]),
                ),
                ("ok", Value::Bool(false)),
                ("request_id", Value::from(request_id.as_str())),
                ("version", Value::from(version)),
            ])
        }
    })
}

fn success_payload(payload: &SuccessPayload) -> Result<Value, ProtocolCodecError> {
    match payload {
        SuccessPayload::Health {
            protocol_version,
            term,
            revision,
        } => Ok(health_payload(*protocol_version, *term, *revision)),
        SuccessPayload::Namespace {
            term,
            revision,
            namespace_id: id,
            namespace_revision: rev,
        } => Ok(namespace_payload(*term, *revision, id, *rev)),
        SuccessPayload::TaskPublished {
            term,
            revision,
            task_id: id,
            task_revision: rev,
            status,
        }
        | SuccessPayload::TaskCompleted {
            term,
            revision,
            task_id: id,
            task_revision: rev,
            status,
        } => Ok(task_status_payload(*term, *revision, id, *rev, *status)),
        SuccessPayload::ConsumerGroup {
            term,
            revision,
            group_id: id,
            generation: g,
            group_revision: rev,
            member_count: n,
        } => Ok(group_payload((*term, *revision), id, *g, *rev, *n)),
        SuccessPayload::Heartbeat {
            term,
            revision,
            group_id: group,
            member_id: member,
            generation: g,
            member_revision: rev,
        } => Ok(heartbeat_payload(
            (*term, *revision),
            group,
            member,
            *g,
            *rev,
        )),
        SuccessPayload::TaskClaimed {
            term,
            revision,
            claimed,
            generation: g,
        } => Ok(claimed_payload(*term, *revision, claimed.as_ref(), *g)),
        SuccessPayload::TaskLeaseRenewed {
            term,
            revision,
            task_id: id,
            task_revision: rev,
            lease_id: lid,
            lease_epoch: epoch,
            lease_expires_at_ms: exp,
            generation: g,
        } => Ok(lease_renewed_payload(
            (*term, *revision),
            (id, *rev),
            (lid, *epoch, *exp),
            *g,
        )),
        SuccessPayload::SessionOwnerAcquired { .. } => Err(invalid_request(
            "command-session owner acquisition is not a protocol-v1 response",
        )),
        SuccessPayload::SessionOwnerStatus { .. } => Err(invalid_request(
            "command-session owner status is protocol-v3 only",
        )),
        SuccessPayload::AuthorityRecorded { .. } | SuccessPayload::AuthorityReleased { .. } => Err(
            invalid_request("authority fence responses are protocol-v3 only"),
        ),
    }
}

fn health_payload(protocol_version: u32, term: Term, revision: Revision) -> Value {
    object([
        ("protocol_version", Value::from(protocol_version)),
        ("revision", Value::from(revision.get())),
        ("term", Value::from(term.get())),
    ])
}

fn namespace_payload(
    term: Term,
    revision: Revision,
    namespace_id: &NamespaceId,
    namespace_revision: Revision,
) -> Value {
    object([
        ("namespace_id", Value::from(namespace_id.as_str())),
        ("namespace_revision", Value::from(namespace_revision.get())),
        ("revision", Value::from(revision.get())),
        ("term", Value::from(term.get())),
    ])
}

fn group_payload(
    (term, revision): (Term, Revision),
    group_id: &ConsumerGroupId,
    generation: Generation,
    group_revision: Revision,
    member_count: usize,
) -> Value {
    object([
        ("generation", Value::from(generation.get())),
        ("group_id", Value::from(group_id.as_str())),
        ("group_revision", Value::from(group_revision.get())),
        ("member_count", Value::from(member_count)),
        ("revision", Value::from(revision.get())),
        ("term", Value::from(term.get())),
    ])
}

fn heartbeat_payload(
    (term, revision): (Term, Revision),
    group_id: &ConsumerGroupId,
    member_id: &ConsumerId,
    generation: Generation,
    member_revision: Revision,
) -> Value {
    object([
        ("generation", Value::from(generation.get())),
        ("group_id", Value::from(group_id.as_str())),
        ("member_id", Value::from(member_id.as_str())),
        ("member_revision", Value::from(member_revision.get())),
        ("revision", Value::from(revision.get())),
        ("term", Value::from(term.get())),
    ])
}

fn lease_renewed_payload(
    (term, revision): (Term, Revision),
    (task_id, task_revision): (&TaskId, Revision),
    (lease_id, lease_epoch, lease_expires_at_ms): (&LeaseId, LeaseEpoch, TimestampMs),
    generation: Generation,
) -> Value {
    object([
        ("generation", Value::from(generation.get())),
        ("lease_epoch", Value::from(lease_epoch.get())),
        (
            "lease_expires_at_ms",
            Value::from(lease_expires_at_ms.get()),
        ),
        ("lease_id", Value::from(lease_id.as_str())),
        ("revision", Value::from(revision.get())),
        ("task_id", Value::from(task_id.as_str())),
        ("task_revision", Value::from(task_revision.get())),
        ("term", Value::from(term.get())),
    ])
}

fn task_status_payload(
    term: Term,
    revision: Revision,
    task_id: &TaskId,
    task_revision: Revision,
    status: TaskStatus,
) -> Value {
    object([
        ("revision", Value::from(revision.get())),
        ("status", Value::from(task_status_str(status))),
        ("task_id", Value::from(task_id.as_str())),
        ("task_revision", Value::from(task_revision.get())),
        ("term", Value::from(term.get())),
    ])
}

fn claimed_payload(
    term: Term,
    revision: Revision,
    claimed: Option<&ClaimedTaskLease>,
    generation: Generation,
) -> Value {
    object([
        ("generation", Value::from(generation.get())),
        (
            "lease_epoch",
            Value::from(claimed.map(|lease| lease.lease_epoch.get())),
        ),
        (
            "lease_expires_at_ms",
            Value::from(claimed.map(|lease| lease.lease_expires_at_ms.get())),
        ),
        (
            "lease_id",
            Value::from(claimed.map(|lease| lease.lease_id.as_str())),
        ),
        (
            "objective",
            Value::from(claimed.map(|lease| lease.objective.as_str())),
        ),
        ("revision", Value::from(revision.get())),
        (
            "task_id",
            Value::from(claimed.map(|lease| lease.task_id.as_str())),
        ),
        (
            "task_revision",
            Value::from(claimed.map(|lease| lease.task_revision.get())),
        ),
        ("term", Value::from(term.get())),
    ])
}

fn task_status_str(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Queued => "queued",
        TaskStatus::Leased => "leased",
        TaskStatus::Completed => "completed",
    }
}
