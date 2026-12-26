use agent_broker_application::{
    CommandIdentity, CommandSequence, CommandSessionId, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_domain::{AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::{
    PROTOCOL_VERSION, ProtocolCodecError, RequestId, decode_request_with_limit,
    encode_request_with_limit,
};

use super::{
    ACQUIRE_COMMAND_SESSION_OWNER_OPERATION, AUTHORITY_RECORD_OPERATION,
    AUTHORITY_RELEASE_OPERATION, AuthorityRecordRequestV3, AuthorityReleaseRequestV3,
    BrokerRequestV3, OWNER_STATUS_OPERATION, OwnerAcquisitionRequestV3,
    OwnerIdentifiedBrokerRequestV3, OwnerStatusRequestV3, PROTOCOL_VERSION_V3, ensure_frame_limit,
    invalid_request, object, serialize_bounded,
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
        _ => decode_owner_mutation(envelope, max_frame_bytes),
    }
}

fn require_absent<T>(field: Option<&T>, message: &str) -> Result<(), ProtocolCodecError> {
    if field.is_some() {
        return Err(invalid_request(message));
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
    require_absent(
        envelope.expected_owner_epoch.as_ref(),
        "protocol-v3 owner.status must not contain expected_owner_epoch",
    )?;
    require_absent(
        envelope.owner_epoch.as_ref(),
        "protocol-v3 owner.status must not contain owner_epoch",
    )?;
    require_absent(
        envelope.command_sequence.as_ref(),
        "protocol-v3 owner.status must not contain command_sequence",
    )?;
    require_no_authority_fields(&envelope, "owner.status")?;
    require_empty_payload(&envelope.payload, "owner.status")?;
    let request_id =
        RequestId::new(envelope.request_id).map_err(|error| invalid_request(error.to_string()))?;
    let session_id =
        CommandSessionId::new(envelope.command_session_id.ok_or_else(|| {
            invalid_request("protocol-v3 owner.status requires command_session_id")
        })?)
        .map_err(|error| invalid_request(error.to_string()))?;
    let caller_instance_id = SessionOwnerInstanceId::new(envelope.owner_instance_id)
        .map_err(|error| invalid_request(error.to_string()))?;
    Ok(BrokerRequestV3::OwnerStatus(OwnerStatusRequestV3::new(
        request_id,
        session_id,
        caller_instance_id,
    )))
}

fn decode_authority_record(
    envelope: RequestEnvelopeV3,
) -> Result<BrokerRequestV3, ProtocolCodecError> {
    require_no_session_fields(&envelope, "authority.record")?;
    require_absent(
        envelope.expected_revision.as_ref(),
        "protocol-v3 authority.record must not contain expected_revision",
    )?;
    require_empty_payload(&envelope.payload, "authority.record")?;
    let request_id =
        RequestId::new(envelope.request_id).map_err(|error| invalid_request(error.to_string()))?;
    let key = AuthorityFenceKey::new(
        envelope
            .key
            .ok_or_else(|| invalid_request("protocol-v3 authority.record requires key"))?,
    )
    .map_err(|error| invalid_request(error.to_string()))?;
    let revision = AuthorityRevision::new(
        envelope
            .revision
            .ok_or_else(|| invalid_request("protocol-v3 authority.record requires revision"))?,
    )
    .map_err(|error| invalid_request(error.to_string()))?;
    let authority_id =
        AuthorityId::new(envelope.authority_id.ok_or_else(|| {
            invalid_request("protocol-v3 authority.record requires authority_id")
        })?)
        .map_err(|error| invalid_request(error.to_string()))?;
    let owner_instance_id = AuthorityOwnerId::new(envelope.owner_instance_id)
        .map_err(|error| invalid_request(error.to_string()))?;
    Ok(BrokerRequestV3::AuthorityRecord(
        AuthorityRecordRequestV3::new(request_id, key, revision, authority_id, owner_instance_id),
    ))
}

fn decode_authority_release(
    envelope: RequestEnvelopeV3,
) -> Result<BrokerRequestV3, ProtocolCodecError> {
    require_no_session_fields(&envelope, "authority.release")?;
    require_absent(
        envelope.revision.as_ref(),
        "protocol-v3 authority.release must not contain revision",
    )?;
    require_absent(
        envelope.authority_id.as_ref(),
        "protocol-v3 authority.release must not contain authority_id",
    )?;
    require_empty_payload(&envelope.payload, "authority.release")?;
    let request_id =
        RequestId::new(envelope.request_id).map_err(|error| invalid_request(error.to_string()))?;
    let key = AuthorityFenceKey::new(
        envelope
            .key
            .ok_or_else(|| invalid_request("protocol-v3 authority.release requires key"))?,
    )
    .map_err(|error| invalid_request(error.to_string()))?;
    let expected_revision =
        AuthorityRevision::new(envelope.expected_revision.ok_or_else(|| {
            invalid_request("protocol-v3 authority.release requires expected_revision")
        })?)
        .map_err(|error| invalid_request(error.to_string()))?;
    let owner_instance_id = AuthorityOwnerId::new(envelope.owner_instance_id)
        .map_err(|error| invalid_request(error.to_string()))?;
    Ok(BrokerRequestV3::AuthorityRelease(
        AuthorityReleaseRequestV3::new(request_id, key, expected_revision, owner_instance_id),
    ))
}

fn decode_owner_acquisition(
    envelope: RequestEnvelopeV3,
) -> Result<BrokerRequestV3, ProtocolCodecError> {
    require_absent(
        envelope.owner_epoch.as_ref(),
        "protocol-v3 owner acquisition must not contain owner_epoch or command_sequence",
    )?;
    require_absent(
        envelope.command_sequence.as_ref(),
        "protocol-v3 owner acquisition must not contain owner_epoch or command_sequence",
    )?;
    require_no_authority_fields(&envelope, "owner acquisition")?;
    let expected_owner_epoch = envelope.expected_owner_epoch.ok_or_else(|| {
        invalid_request("protocol-v3 owner acquisition requires expected_owner_epoch")
    })?;
    require_empty_payload(&envelope.payload, "owner acquisition")?;
    let request_id =
        RequestId::new(envelope.request_id).map_err(|error| invalid_request(error.to_string()))?;
    let session_id = CommandSessionId::new(envelope.command_session_id.ok_or_else(|| {
        invalid_request("protocol-v3 owner acquisition requires command_session_id")
    })?)
    .map_err(|error| invalid_request(error.to_string()))?;
    let expected_owner_epoch = SessionOwnerEpoch::new(expected_owner_epoch)
        .map_err(|error| invalid_request(error.to_string()))?;
    let owner_instance_id = SessionOwnerInstanceId::new(envelope.owner_instance_id)
        .map_err(|error| invalid_request(error.to_string()))?;
    Ok(BrokerRequestV3::AcquireOwner(
        OwnerAcquisitionRequestV3::new(
            request_id,
            session_id,
            expected_owner_epoch,
            owner_instance_id,
        ),
    ))
}

fn decode_owner_mutation(
    envelope: RequestEnvelopeV3,
    max_frame_bytes: usize,
) -> Result<BrokerRequestV3, ProtocolCodecError> {
    require_absent(
        envelope.expected_owner_epoch.as_ref(),
        "protocol-v3 owner-aware mutation must not contain expected_owner_epoch",
    )?;
    require_no_authority_fields(&envelope, "owner-aware mutation")?;
    let owner_epoch = envelope
        .owner_epoch
        .ok_or_else(|| invalid_request("protocol-v3 owner-aware mutation requires owner_epoch"))?;
    let command_sequence = envelope.command_sequence.ok_or_else(|| {
        invalid_request("protocol-v3 owner-aware mutation requires command_sequence")
    })?;
    let session_id = CommandSessionId::new(envelope.command_session_id.ok_or_else(|| {
        invalid_request("protocol-v3 owner-aware mutation requires command_session_id")
    })?)
    .map_err(|error| invalid_request(error.to_string()))?;
    let owner_epoch =
        SessionOwnerEpoch::new(owner_epoch).map_err(|error| invalid_request(error.to_string()))?;
    let owner_instance_id = SessionOwnerInstanceId::new(envelope.owner_instance_id)
        .map_err(|error| invalid_request(error.to_string()))?;
    let sequence = CommandSequence::new(command_sequence)
        .map_err(|error| invalid_request(error.to_string()))?;
    let identity =
        CommandIdentity::new_with_owner(session_id, owner_epoch, owner_instance_id, sequence);
    let v1 = object([
        ("operation", Value::String(envelope.operation)),
        ("payload", envelope.payload),
        ("request_id", Value::String(envelope.request_id)),
        ("version", Value::from(PROTOCOL_VERSION)),
    ]);
    let v1_frame = serialize_bounded(&v1, max_frame_bytes)?;
    let request = decode_request_with_limit(&v1_frame, max_frame_bytes)?;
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
            Value::String(request.session_id().as_str().to_owned()),
        ),
        (
            "expected_owner_epoch",
            Value::from(request.expected_owner_epoch().get()),
        ),
        (
            "operation",
            Value::String(ACQUIRE_COMMAND_SESSION_OWNER_OPERATION.to_owned()),
        ),
        (
            "owner_instance_id",
            Value::String(request.owner_instance_id().as_str().to_owned()),
        ),
        ("payload", Value::Object(Map::new())),
        (
            "request_id",
            Value::String(request.request_id().as_str().to_owned()),
        ),
        ("version", Value::from(PROTOCOL_VERSION_V3)),
    ]);
    serialize_bounded(&root, max_frame_bytes)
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
            Value::String(request.session_id().as_str().to_owned()),
        ),
        (
            "operation",
            Value::String(OWNER_STATUS_OPERATION.to_owned()),
        ),
        (
            "owner_instance_id",
            Value::String(request.caller_instance_id().as_str().to_owned()),
        ),
        ("payload", Value::Object(Map::new())),
        (
            "request_id",
            Value::String(request.request_id().as_str().to_owned()),
        ),
        ("version", Value::from(PROTOCOL_VERSION_V3)),
    ]);
    serialize_bounded(&root, max_frame_bytes)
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
    let v1_frame = encode_request_with_limit(request.request(), max_frame_bytes)?;
    let mut v1: Value = serde_json::from_slice(&v1_frame)
        .map_err(|error| ProtocolCodecError::Serialization(error.to_string()))?;
    let payload = v1
        .get_mut("payload")
        .map(Value::take)
        .ok_or_else(|| invalid_request("internal protocol-v1 request encoding omitted payload"))?;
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
            Value::String(request.identity().session_id().as_str().to_owned()),
        ),
        (
            "operation",
            Value::String(request.operation().as_str().to_owned()),
        ),
        (
            "owner_epoch",
            Value::from(request.identity().owner_epoch().get()),
        ),
        (
            "owner_instance_id",
            Value::String(owner_instance_id.as_str().to_owned()),
        ),
        ("payload", payload),
        (
            "request_id",
            Value::String(request.request_id().as_str().to_owned()),
        ),
        ("version", Value::from(PROTOCOL_VERSION_V3)),
    ]);
    serialize_bounded(&root, max_frame_bytes)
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
        (
            "authority_id",
            Value::String(request.authority_id().as_str().to_owned()),
        ),
        ("key", Value::String(request.key().as_str().to_owned())),
        (
            "operation",
            Value::String(AUTHORITY_RECORD_OPERATION.to_owned()),
        ),
        (
            "owner_instance_id",
            Value::String(request.owner_instance_id().as_str().to_owned()),
        ),
        ("payload", Value::Object(Map::new())),
        (
            "request_id",
            Value::String(request.request_id().as_str().to_owned()),
        ),
        ("revision", Value::from(request.revision().get())),
        ("version", Value::from(PROTOCOL_VERSION_V3)),
    ]);
    serialize_bounded(&root, max_frame_bytes)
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
        ("key", Value::String(request.key().as_str().to_owned())),
        (
            "operation",
            Value::String(AUTHORITY_RELEASE_OPERATION.to_owned()),
        ),
        (
            "owner_instance_id",
            Value::String(request.owner_instance_id().as_str().to_owned()),
        ),
        ("payload", Value::Object(Map::new())),
        (
            "request_id",
            Value::String(request.request_id().as_str().to_owned()),
        ),
        ("version", Value::from(PROTOCOL_VERSION_V3)),
    ]);
    serialize_bounded(&root, max_frame_bytes)
}
