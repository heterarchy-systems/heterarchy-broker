use agent_broker_application::{
    BrokerErrorDisposition, CommandSessionOwnerRecord, CommandSessionOwnerStatus,
    SessionOwnerBinding, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_domain::AuthorityRevision;
use serde::Deserialize;
use serde_json::Value;

use crate::{
    BrokerResponse, Operation, PROTOCOL_VERSION, ProtocolCodecError, RequestId,
    ResponseDecodeError, SuccessPayload, decode_response_for_operation_with_limit,
    encode_response_with_limit,
};

use super::{PROTOCOL_VERSION_V3, ensure_frame_limit, invalid_request, object, serialize_bounded};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResponseEnvelopeV3 {
    version: u32,
    request_id: String,
    ok: bool,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    error: Option<ResponseErrorV3>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResponseErrorV3 {
    code: String,
    message: String,
    disposition: String,
}

fn encode_v3_success(
    request_id: &RequestId,
    result: Value,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    serialize_bounded(
        &object([
            ("ok", Value::Bool(true)),
            ("request_id", Value::String(request_id.as_str().to_owned())),
            ("result", result),
            ("version", Value::from(PROTOCOL_VERSION_V3)),
        ]),
        max_frame_bytes,
    )
}

/// Encode one Broker response using the protocol-v3 envelope.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] when the response cannot be encoded or exceeds the frame bound.
pub fn encode_response_v3_with_limit(
    response: &BrokerResponse,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    if let BrokerResponse::Success { request_id, result } = response {
        match result {
            SuccessPayload::SessionOwnerAcquired { owner_epoch } => {
                return encode_v3_success(
                    request_id,
                    object([("owner_epoch", Value::from(owner_epoch.get()))]),
                    max_frame_bytes,
                );
            }
            SuccessPayload::SessionOwnerStatus {
                owner,
                applied_index,
            } => {
                return encode_v3_success(
                    request_id,
                    object([
                        ("applied_index", Value::from(*applied_index)),
                        (
                            "owner_epoch",
                            owner.as_ref().map_or(Value::Null, |record| {
                                Value::from(record.owner_epoch().get())
                            }),
                        ),
                        (
                            "owner_instance_id",
                            owner
                                .as_ref()
                                .and_then(CommandSessionOwnerRecord::owner_instance_id)
                                .map_or(Value::Null, |id| Value::String(id.as_str().to_owned())),
                        ),
                        ("session_found", Value::Bool(owner.is_some())),
                    ]),
                    max_frame_bytes,
                );
            }
            SuccessPayload::AuthorityRecorded {
                recorded_revision, ..
            } => {
                return encode_v3_success(
                    request_id,
                    object([("recorded_revision", Value::from(recorded_revision.get()))]),
                    max_frame_bytes,
                );
            }
            SuccessPayload::AuthorityReleased { floor_revision, .. } => {
                return encode_v3_success(
                    request_id,
                    object([("floor_revision", Value::from(floor_revision.get()))]),
                    max_frame_bytes,
                );
            }
            _ => {}
        }
    }
    let v1_frame = encode_response_with_limit(response, max_frame_bytes)?;
    let mut root: Value = serde_json::from_slice(&v1_frame)
        .map_err(|error| ProtocolCodecError::Serialization(error.to_string()))?;
    let object = root.as_object_mut().ok_or_else(|| {
        invalid_request("internal protocol-v1 response encoding was not an object")
    })?;
    if let BrokerResponse::Error { error, .. } = response {
        let error_object = object
            .get_mut("error")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| invalid_request("internal protocol-v1 error encoding omitted error"))?;
        error_object.insert(
            "disposition".to_owned(),
            Value::String(error.disposition.as_str().to_owned()),
        );
    }
    object.insert("version".to_owned(), Value::from(PROTOCOL_VERSION_V3));
    serialize_bounded(&root, max_frame_bytes)
}

/// Decode one correlated protocol-v3 owner-aware mutation response.
///
/// # Errors
///
/// Returns [`ResponseDecodeError::Protocol`] for malformed/mismatched frames and
/// [`ResponseDecodeError::Broker`] for stable Broker application errors.
pub fn decode_owner_mutation_response_with_limit(
    frame: &[u8],
    expected_request_id: &RequestId,
    operation: Operation,
    max_frame_bytes: usize,
) -> Result<SuccessPayload, ResponseDecodeError> {
    let envelope = parse_v3_response_envelope(frame, max_frame_bytes)?;
    let disposition = envelope
        .error
        .as_ref()
        .map(|error| parse_error_disposition(&error.disposition))
        .transpose()?;
    let root = match (envelope.ok, envelope.result, envelope.error) {
        (true, Some(result), None) => object([
            ("ok", Value::Bool(true)),
            ("request_id", Value::String(envelope.request_id)),
            ("result", result),
            ("version", Value::from(PROTOCOL_VERSION)),
        ]),
        (false, None, Some(error)) => v1_error_envelope(error, &envelope.request_id),
        (true, _, _) => {
            return Err(invalid_request(
                "protocol-v3 success response must contain result and no error",
            )
            .into());
        }
        (false, _, _) => {
            return Err(invalid_request(
                "protocol-v3 error response must contain error and no result",
            )
            .into());
        }
    };
    let v1_frame = serialize_bounded(&root, max_frame_bytes)?;
    match decode_response_for_operation_with_limit(
        &v1_frame,
        expected_request_id,
        operation,
        max_frame_bytes,
    ) {
        Err(ResponseDecodeError::Broker(error)) => Err(ResponseDecodeError::Broker(
            error.with_disposition(disposition.ok_or_else(|| {
                invalid_request("protocol-v3 error response omitted disposition")
            })?),
        )),
        other => other,
    }
}

/// Decode one correlated protocol-v3 owner acquisition response.
///
/// # Errors
///
/// Returns [`ResponseDecodeError::Protocol`] for malformed/mismatched frames and
/// [`ResponseDecodeError::Broker`] for stable Broker acquisition errors.
pub fn decode_owner_acquisition_response_with_limit(
    frame: &[u8],
    expected_request_id: &RequestId,
    max_frame_bytes: usize,
) -> Result<SessionOwnerEpoch, ResponseDecodeError> {
    let result = decode_v3_success_result(
        frame,
        expected_request_id,
        max_frame_bytes,
        "owner acquisition",
    )?;
    let object = result
        .as_object()
        .ok_or_else(|| invalid_request("protocol-v3 owner acquisition result must be an object"))?;
    if object.len() != 1 {
        return Err(invalid_request(
            "protocol-v3 owner acquisition result contains unknown fields",
        )
        .into());
    }
    let owner_epoch = object
        .get("owner_epoch")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            invalid_request("protocol-v3 owner acquisition result requires owner_epoch")
        })?;
    SessionOwnerEpoch::new(owner_epoch).map_err(|error| invalid_request(error.to_string()).into())
}

/// Decode one correlated protocol-v3 `owner.status` response.
///
/// # Errors
///
/// Returns [`ResponseDecodeError::Protocol`] for malformed/mismatched frames and
/// [`ResponseDecodeError::Broker`] for stable Broker read errors.
pub fn decode_owner_status_response_with_limit(
    frame: &[u8],
    expected_request_id: &RequestId,
    max_frame_bytes: usize,
) -> Result<CommandSessionOwnerStatus, ResponseDecodeError> {
    let result =
        decode_v3_success_result(frame, expected_request_id, max_frame_bytes, "owner.status")?;
    decode_owner_status_result(&result)
}

fn decode_owner_status_result(
    result: &Value,
) -> Result<CommandSessionOwnerStatus, ResponseDecodeError> {
    let object = result
        .as_object()
        .ok_or_else(|| invalid_request("protocol-v3 owner.status result must be an object"))?;
    if object.len() != 4 {
        return Err(invalid_request(
            "protocol-v3 owner.status result must contain exactly four fields",
        )
        .into());
    }
    let field = |name: &str| {
        object.get(name).ok_or_else(|| {
            invalid_request(format!("protocol-v3 owner.status result requires {name}"))
        })
    };
    let session_found = field("session_found")?
        .as_bool()
        .ok_or_else(|| invalid_request("protocol-v3 owner.status session_found must be bool"))?;
    let applied_index = field("applied_index")?
        .as_u64()
        .ok_or_else(|| invalid_request("protocol-v3 owner.status applied_index must be u64"))?;
    let epoch = field("owner_epoch")?;
    let instance = field("owner_instance_id")?;
    if !session_found {
        if !epoch.is_null() || !instance.is_null() {
            return Err(invalid_request(
                "protocol-v3 owner.status absent session must not carry owner fields",
            )
            .into());
        }
        return Ok(CommandSessionOwnerStatus {
            owner: None,
            applied_index,
        });
    }
    let owner_epoch = SessionOwnerEpoch::new(
        epoch
            .as_u64()
            .ok_or_else(|| invalid_request("protocol-v3 owner.status owner_epoch must be u64"))?,
    )
    .map_err(|error| invalid_request(error.to_string()))?;
    let owner_instance_id = match instance {
        Value::Null => None,
        Value::String(value) => Some(
            SessionOwnerInstanceId::new(value.clone())
                .map_err(|error| invalid_request(error.to_string()))?,
        ),
        _ => {
            return Err(invalid_request(
                "protocol-v3 owner.status owner_instance_id must be string or null",
            )
            .into());
        }
    };
    let binding = SessionOwnerBinding::from_parts(owner_epoch, owner_instance_id)
        .map_err(|error| invalid_request(error.to_string()))?;
    Ok(CommandSessionOwnerStatus {
        owner: Some(CommandSessionOwnerRecord { binding }),
        applied_index,
    })
}

/// Decode one correlated protocol-v3 `authority.record` response.
///
/// # Errors
///
/// Returns [`ResponseDecodeError::Protocol`] for malformed/mismatched frames and
/// [`ResponseDecodeError::Broker`] for stable Broker authority errors.
pub fn decode_authority_record_response_with_limit(
    frame: &[u8],
    expected_request_id: &RequestId,
    max_frame_bytes: usize,
) -> Result<AuthorityRevision, ResponseDecodeError> {
    decode_authority_response_revision(
        frame,
        expected_request_id,
        "recorded_revision",
        max_frame_bytes,
    )
}

/// Decode one correlated protocol-v3 `authority.release` response.
///
/// # Errors
///
/// Returns [`ResponseDecodeError::Protocol`] for malformed/mismatched frames and
/// [`ResponseDecodeError::Broker`] for stable Broker authority errors.
pub fn decode_authority_release_response_with_limit(
    frame: &[u8],
    expected_request_id: &RequestId,
    max_frame_bytes: usize,
) -> Result<AuthorityRevision, ResponseDecodeError> {
    decode_authority_response_revision(
        frame,
        expected_request_id,
        "floor_revision",
        max_frame_bytes,
    )
}

fn decode_authority_response_revision(
    frame: &[u8],
    expected_request_id: &RequestId,
    result_field: &'static str,
    max_frame_bytes: usize,
) -> Result<AuthorityRevision, ResponseDecodeError> {
    let result =
        decode_v3_success_result(frame, expected_request_id, max_frame_bytes, "authority")?;
    let object = result.as_object().ok_or_else(|| {
        invalid_request("protocol-v3 authority response result must be an object")
    })?;
    if object.len() != 1 {
        return Err(invalid_request(
            "protocol-v3 authority response result contains unknown fields",
        )
        .into());
    }
    let revision = object
        .get(result_field)
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            invalid_request(format!(
                "protocol-v3 authority response result requires {result_field}"
            ))
        })?;
    AuthorityRevision::new(revision).map_err(|error| invalid_request(error.to_string()).into())
}

fn parse_v3_response_envelope(
    frame: &[u8],
    max_frame_bytes: usize,
) -> Result<ResponseEnvelopeV3, ProtocolCodecError> {
    ensure_frame_limit(frame.len(), max_frame_bytes)?;
    let envelope: ResponseEnvelopeV3 = serde_json::from_slice(frame).map_err(|error| {
        invalid_request(format!(
            "Response frame must be valid protocol-v3 JSON: {error}"
        ))
    })?;
    if envelope.version != PROTOCOL_VERSION_V3 {
        return Err(invalid_request(format!(
            "Unsupported response protocol-v3 version {}.",
            envelope.version
        )));
    }
    Ok(envelope)
}

fn decode_v3_success_result(
    frame: &[u8],
    expected_request_id: &RequestId,
    max_frame_bytes: usize,
    context: &'static str,
) -> Result<Value, ResponseDecodeError> {
    let envelope = parse_v3_response_envelope(frame, max_frame_bytes)?;
    let request_id = RequestId::new(envelope.request_id.clone())
        .map_err(|error| invalid_request(error.to_string()))?;
    if &request_id != expected_request_id {
        return Err(invalid_request("Response request_id does not match request.").into());
    }
    match (envelope.ok, envelope.result, envelope.error) {
        (true, Some(result), None) => Ok(result),
        (false, None, Some(error)) => {
            let disposition = parse_error_disposition(&error.disposition)?;
            let root = v1_error_envelope(error, request_id.as_str());
            let v1_frame = serialize_bounded(&root, max_frame_bytes)?;
            match decode_response_for_operation_with_limit(
                &v1_frame,
                expected_request_id,
                Operation::EnsureNamespace,
                max_frame_bytes,
            ) {
                Err(ResponseDecodeError::Broker(error)) => Err(ResponseDecodeError::Broker(
                    error.with_disposition(disposition),
                )),
                Err(error) => Err(error),
                Ok(_) => Err(invalid_request(format!(
                    "protocol-v3 {context} error decoded as success"
                ))
                .into()),
            }
        }
        (true, _, _) => Err(invalid_request(
            "protocol-v3 success response must contain result and no error",
        )
        .into()),
        (false, _, _) => Err(invalid_request(
            "protocol-v3 error response must contain error and no result",
        )
        .into()),
    }
}

fn v1_error_envelope(error: ResponseErrorV3, request_id: &str) -> Value {
    object([
        (
            "error",
            object([
                ("code", Value::String(error.code)),
                ("message", Value::String(error.message)),
            ]),
        ),
        ("ok", Value::Bool(false)),
        ("request_id", Value::String(request_id.to_owned())),
        ("version", Value::from(PROTOCOL_VERSION)),
    ])
}

fn parse_error_disposition(value: &str) -> Result<BrokerErrorDisposition, ProtocolCodecError> {
    match value {
        "COMMITTED" => Ok(BrokerErrorDisposition::Committed),
        "REJECTED" => Ok(BrokerErrorDisposition::Rejected),
        "UNKNOWN" => Ok(BrokerErrorDisposition::Unknown),
        other => Err(invalid_request(format!(
            "Unsupported protocol-v3 error disposition {other}."
        ))),
    }
}
