use std::fmt;

use agent_broker_application::{
    CommandIdentity, CommandSequence, CommandSessionId, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_domain::{AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::wire_v1::{
    decode_mutation_parts, encode_bounded, ensure_frame_limit, invalid_request, object,
    request_payload,
};
use crate::{ProtocolCodecError, RequestId};

use super::{
    ACQUIRE_COMMAND_SESSION_OWNER_OPERATION, AUTHORITY_RECORD_OPERATION,
    AUTHORITY_RELEASE_OPERATION, AuthorityRecordRequestV3, AuthorityReleaseRequestV3,
    BrokerRequestV3, OWNER_STATUS_OPERATION, OwnerAcquisitionRequestV3,
    OwnerIdentifiedBrokerRequestV3, OwnerStatusRequestV3, PROTOCOL_VERSION_V3,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestEnvelopeV3 {
    version: u32,
    request_id: String,
    operation: String,
    #[serde(default)]
    command_session_id: Option<String>,
    #[serde(default)]
    expected_owner_epoch: Option<u64>,
    #[serde(default)]
    owner_epoch: Option<u64>,
    owner_instance_id: String,
    #[serde(default)]
    command_sequence: Option<u64>,
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    revision: Option<u64>,
    #[serde(default)]
    expected_revision: Option<u64>,
    #[serde(default)]
    authority_id: Option<String>,
    payload: Value,
}

/// Decode one strict protocol-v3 owner acquisition, status, authority, or owner-aware mutation.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] for malformed JSON, frame overflow, unsupported versions,
/// invalid owner/session identity, invalid field combinations, or invalid Broker mutation payloads.
pub fn decode_request_v3_with_limit(
    frame: &[u8],
    max_frame_bytes: usize,
) -> Result<BrokerRequestV3, ProtocolCodecError> {
    ensure_frame_limit(frame.len(), max_frame_bytes)?;
    let envelope: RequestEnvelopeV3 = serde_json::from_slice(frame).map_err(|error| {
        invalid_request(format!(
            "Request frame must be valid protocol-v3 JSON: {error}"
        ))
    })?;
    if envelope.version != PROTOCOL_VERSION_V3 {
        return Err(invalid_request(format!(
            "Unsupported protocol-v3 request version {}.",
            envelope.version
        )));
    }
    match envelope.operation.as_str() {
        ACQUIRE_COMMAND_SESSION_OWNER_OPERATION => decode_owner_acquisition(envelope),
        OWNER_STATUS_OPERATION => decode_owner_status(envelope),
        AUTHORITY_RECORD_OPERATION => decode_authority_record(envelope),
        AUTHORITY_RELEASE_OPERATION => decode_authority_release(envelope),
        _ => decode_owner_mutation(envelope),
    }
}

fn valid<T, E: fmt::Display>(value: Result<T, E>) -> Result<T, ProtocolCodecError> {
    value.map_err(|error| invalid_request(error.to_string()))
}

fn required<T>(value: Option<T>, operation: &str, name: &str) -> Result<T, ProtocolCodecError> {
    value.ok_or_else(|| invalid_request(format!("protocol-v3 {operation} requires {name}")))
}

fn require_absent<T>(
    value: Option<&T>,
    operation: &str,
    name: &str,
) -> Result<(), ProtocolCodecError> {
    if value.is_some() {
        return Err(invalid_request(format!(
            "protocol-v3 {operation} must not contain {name}"
        )));
    }
    Ok(())
}

fn require_no_authority_fields(
    envelope: &RequestEnvelopeV3,
    operation: &str,
) -> Result<(), ProtocolCodecError> {
    if envelope.key.is_some()
        || envelope.revision.is_some()
        || envelope.expected_revision.is_some()
        || envelope.authority_id.is_some()
    {
        return Err(invalid_request(format!(
            "protocol-v3 {operation} must not contain authority fence fields"
        )));
    }
    Ok(())
}

fn require_no_session_fields(
    envelope: &RequestEnvelopeV3,
    operation: &str,
) -> Result<(), ProtocolCodecError> {
    if envelope.command_session_id.is_some()
        || envelope.expected_owner_epoch.is_some()
        || envelope.owner_epoch.is_some()
        || envelope.command_sequence.is_some()
    {
        return Err(invalid_request(format!(
            "protocol-v3 {operation} must not contain command-session fields"
        )));
    }
    Ok(())
}

fn require_empty_payload(payload: &Value, operation: &str) -> Result<(), ProtocolCodecError> {
    if !payload.as_object().is_some_and(Map::is_empty) {
        return Err(invalid_request(format!(
            "protocol-v3 {operation} payload must be an empty object"
        )));
    }
    Ok(())
}

fn decode_owner_status(envelope: RequestEnvelopeV3) -> Result<BrokerRequestV3, ProtocolCodecError> {
    let operation = OWNER_STATUS_OPERATION;
    require_absent(
        envelope.expected_owner_epoch.as_ref(),
        operation,
        "expected_owner_epoch",
    )?;
    require_absent(envelope.owner_epoch.as_ref(), operation, "owner_epoch")?;
    require_absent(
        envelope.command_sequence.as_ref(),
        operation,
        "command_sequence",
    )?;
    require_no_authority_fields(&envelope, operation)?;
    require_empty_payload(&envelope.payload, operation)?;
    let session_id = required(envelope.command_session_id, operation, "command_session_id")?;
    Ok(BrokerRequestV3::OwnerStatus(OwnerStatusRequestV3::new(
        valid(RequestId::new(envelope.request_id))?,
        valid(CommandSessionId::new(session_id))?,
        valid(SessionOwnerInstanceId::new(envelope.owner_instance_id))?,
    )))
}

fn decode_authority_record(
    envelope: RequestEnvelopeV3,
) -> Result<BrokerRequestV3, ProtocolCodecError> {
    let operation = AUTHORITY_RECORD_OPERATION;
    require_no_session_fields(&envelope, operation)?;
    require_absent(
        envelope.expected_revision.as_ref(),
        operation,
        "expected_revision",
    )?;
    require_empty_payload(&envelope.payload, operation)?;
    let key = required(envelope.key, operation, "key")?;
    let revision = required(envelope.revision, operation, "revision")?;
    let authority_id = required(envelope.authority_id, operation, "authority_id")?;
    Ok(BrokerRequestV3::AuthorityRecord(
        AuthorityRecordRequestV3::new(
            valid(RequestId::new(envelope.request_id))?,
            valid(AuthorityFenceKey::new(key))?,
            valid(AuthorityRevision::new(revision))?,
            valid(AuthorityId::new(authority_id))?,
            valid(AuthorityOwnerId::new(envelope.owner_instance_id))?,
        ),
    ))
}

fn decode_authority_release(
    envelope: RequestEnvelopeV3,
) -> Result<BrokerRequestV3, ProtocolCodecError> {
    let operation = AUTHORITY_RELEASE_OPERATION;
    require_no_session_fields(&envelope, operation)?;
    require_absent(envelope.revision.as_ref(), operation, "revision")?;
    require_absent(envelope.authority_id.as_ref(), operation, "authority_id")?;
    require_empty_payload(&envelope.payload, operation)?;
    let key = required(envelope.key, operation, "key")?;
    let expected_revision = required(envelope.expected_revision, operation, "expected_revision")?;
    Ok(BrokerRequestV3::AuthorityRelease(
        AuthorityReleaseRequestV3::new(
            valid(RequestId::new(envelope.request_id))?,
            valid(AuthorityFenceKey::new(key))?,
            valid(AuthorityRevision::new(expected_revision))?,
            valid(AuthorityOwnerId::new(envelope.owner_instance_id))?,
        ),
    ))
}

fn decode_owner_acquisition(
    envelope: RequestEnvelopeV3,
) -> Result<BrokerRequestV3, ProtocolCodecError> {
    let operation = "owner acquisition";
    let mutation_fields = "owner_epoch or command_sequence";
    require_absent(envelope.owner_epoch.as_ref(), operation, mutation_fields)?;
    require_absent(
        envelope.command_sequence.as_ref(),
        operation,
        mutation_fields,
    )?;
    require_no_authority_fields(&envelope, operation)?;
    let expected_owner_epoch = required(
        envelope.expected_owner_epoch,
        operation,
        "expected_owner_epoch",
    )?;
    require_empty_payload(&envelope.payload, operation)?;
    let session_id = required(envelope.command_session_id, operation, "command_session_id")?;
    Ok(BrokerRequestV3::AcquireOwner(
        OwnerAcquisitionRequestV3::new(
            valid(RequestId::new(envelope.request_id))?,
            valid(CommandSessionId::new(session_id))?,
            valid(SessionOwnerEpoch::new(expected_owner_epoch))?,
            valid(SessionOwnerInstanceId::new(envelope.owner_instance_id))?,
        ),
    ))
}

fn decode_owner_mutation(
    envelope: RequestEnvelopeV3,
) -> Result<BrokerRequestV3, ProtocolCodecError> {
    let operation = "owner-aware mutation";
    require_absent(
        envelope.expected_owner_epoch.as_ref(),
        operation,
        "expected_owner_epoch",
    )?;
    require_no_authority_fields(&envelope, operation)?;
    let owner_epoch = required(envelope.owner_epoch, operation, "owner_epoch")?;
    let sequence = required(envelope.command_sequence, operation, "command_sequence")?;
    let session_id = required(envelope.command_session_id, operation, "command_session_id")?;
    let identity = CommandIdentity::new_with_owner(
        valid(CommandSessionId::new(session_id))?,
        valid(SessionOwnerEpoch::new(owner_epoch))?,
        valid(SessionOwnerInstanceId::new(envelope.owner_instance_id))?,
        valid(CommandSequence::new(sequence))?,
    );
    let request =
        decode_mutation_parts(envelope.request_id, &envelope.operation, envelope.payload)?;
    OwnerIdentifiedBrokerRequestV3::new(identity, request).map(BrokerRequestV3::Mutation)
}

/// Encode one strict protocol-v3 owner acquisition request.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] when serialization fails or the encoded frame exceeds the bound.
pub fn encode_owner_acquisition_request_with_limit(
    request: &OwnerAcquisitionRequestV3,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    let root = object([
        (
            "command_session_id",
            Value::from(request.session_id().as_str()),
        ),
        (
            "expected_owner_epoch",
            Value::from(request.expected_owner_epoch().get()),
        ),
        (
            "operation",
            Value::from(ACQUIRE_COMMAND_SESSION_OWNER_OPERATION),
        ),
        (
            "owner_instance_id",
            Value::from(request.owner_instance_id().as_str()),
        ),
        ("payload", Value::Object(Map::new())),
        ("request_id", Value::from(request.request_id().as_str())),
        ("version", Value::from(PROTOCOL_VERSION_V3)),
    ]);
    encode_bounded(&root, max_frame_bytes)
}

/// Encode one strict protocol-v3 read-only `owner.status` request.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] when serialization fails or the encoded frame exceeds the bound.
pub fn encode_owner_status_request_with_limit(
    request: &OwnerStatusRequestV3,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    let root = object([
        (
            "command_session_id",
            Value::from(request.session_id().as_str()),
        ),
        ("operation", Value::from(OWNER_STATUS_OPERATION)),
        (
            "owner_instance_id",
            Value::from(request.caller_instance_id().as_str()),
        ),
        ("payload", Value::Object(Map::new())),
        ("request_id", Value::from(request.request_id().as_str())),
        ("version", Value::from(PROTOCOL_VERSION_V3)),
    ]);
    encode_bounded(&root, max_frame_bytes)
}

/// Encode one strict protocol-v3 owner-aware mutation request.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] when the owner identity is incomplete, serialization fails, or
/// the encoded frame exceeds the bound.
pub fn encode_owner_mutation_request_with_limit(
    request: &OwnerIdentifiedBrokerRequestV3,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    let owner_instance_id = request.identity().owner_instance_id().ok_or_else(|| {
        invalid_request("protocol-v3 owner-aware mutation omitted owner instance identity")
    })?;
    let root = object([
        (
            "command_sequence",
            Value::from(request.identity().sequence().get()),
        ),
        (
            "command_session_id",
            Value::from(request.identity().session_id().as_str()),
        ),
        ("operation", Value::from(request.operation().as_str())),
        (
            "owner_epoch",
            Value::from(request.identity().owner_epoch().get()),
        ),
        ("owner_instance_id", Value::from(owner_instance_id.as_str())),
        ("payload", request_payload(request.request())),
        ("request_id", Value::from(request.request_id().as_str())),
        ("version", Value::from(PROTOCOL_VERSION_V3)),
    ]);
    encode_bounded(&root, max_frame_bytes)
}

/// Encode one strict protocol-v3 `authority.record` request.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] when serialization fails or the encoded frame exceeds the bound.
pub fn encode_authority_record_request_with_limit(
    request: &AuthorityRecordRequestV3,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    let root = object([
        ("authority_id", Value::from(request.authority_id().as_str())),
        ("key", Value::from(request.key().as_str())),
        ("operation", Value::from(AUTHORITY_RECORD_OPERATION)),
        (
            "owner_instance_id",
            Value::from(request.owner_instance_id().as_str()),
        ),
        ("payload", Value::Object(Map::new())),
        ("request_id", Value::from(request.request_id().as_str())),
        ("revision", Value::from(request.revision().get())),
        ("version", Value::from(PROTOCOL_VERSION_V3)),
    ]);
    encode_bounded(&root, max_frame_bytes)
}

/// Encode one strict protocol-v3 `authority.release` request.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] when serialization fails or the encoded frame exceeds the bound.
pub fn encode_authority_release_request_with_limit(
    request: &AuthorityReleaseRequestV3,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    let root = object([
        (
            "expected_revision",
            Value::from(request.expected_revision().get()),
        ),
        ("key", Value::from(request.key().as_str())),
        ("operation", Value::from(AUTHORITY_RELEASE_OPERATION)),
        (
            "owner_instance_id",
            Value::from(request.owner_instance_id().as_str()),
        ),
        ("payload", Value::Object(Map::new())),
        ("request_id", Value::from(request.request_id().as_str())),
        ("version", Value::from(PROTOCOL_VERSION_V3)),
    ]);
    encode_bounded(&root, max_frame_bytes)
}
