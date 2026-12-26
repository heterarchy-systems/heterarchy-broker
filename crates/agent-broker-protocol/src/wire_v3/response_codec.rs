use agent_broker_application::{
    BrokerErrorDisposition, CommandSessionOwnerRecord, CommandSessionOwnerStatus,
    SessionOwnerBinding, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_domain::AuthorityRevision;
use serde::Deserialize;
use serde_json::Value;

use crate::wire_v1::{
    broker_error, decode_success_payload, encode_bounded, ensure_frame_limit, invalid_request,
    object, response_object,
};
use crate::{
    BrokerResponse, Operation, ProtocolCodecError, RequestId, ResponseDecodeError, SuccessPayload,
};

use super::PROTOCOL_VERSION_V3;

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

/// Encode one Broker response using the protocol-v3 envelope.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] when the response cannot be encoded or exceeds the frame bound.
pub fn encode_response_v3_with_limit(
    response: &BrokerResponse,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    let root = match response {
        BrokerResponse::Success { request_id, result } => match v3_only_result(result) {
            Some(result) => object([
                ("ok", Value::Bool(true)),
                ("request_id", Value::from(request_id.as_str())),
                ("result", result),
                ("version", Value::from(PROTOCOL_VERSION_V3)),
            ]),
            None => response_object(response, PROTOCOL_VERSION_V3)?,
        },
        BrokerResponse::Error { error, .. } => {
            let mut root = response_object(response, PROTOCOL_VERSION_V3)?;
            root["error"]["disposition"] = Value::from(error.disposition.as_str());
            root
        }
    };
    encode_bounded(&root, max_frame_bytes)
}

/// Results that exist only in protocol-v3.
fn v3_only_result(result: &SuccessPayload) -> Option<Value> {
    Some(match result {
        SuccessPayload::SessionOwnerAcquired { owner_epoch } => {
            object([("owner_epoch", Value::from(owner_epoch.get()))])
        }
        SuccessPayload::SessionOwnerStatus {
            owner,
            applied_index,
        } => object([
            ("applied_index", Value::from(*applied_index)),
            (
                "owner_epoch",
                Value::from(owner.as_ref().map(|record| record.owner_epoch().get())),
            ),
            (
                "owner_instance_id",
                Value::from(
                    owner
                        .as_ref()
                        .and_then(CommandSessionOwnerRecord::owner_instance_id)
                        .map(SessionOwnerInstanceId::as_str),
                ),
            ),
            ("session_found", Value::Bool(owner.is_some())),
        ]),
        SuccessPayload::AuthorityRecorded {
            recorded_revision, ..
        } => object([("recorded_revision", Value::from(recorded_revision.get()))]),
        SuccessPayload::AuthorityReleased { floor_revision, .. } => {
            object([("floor_revision", Value::from(floor_revision.get()))])
        }
        _ => return None,
    })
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
    let result = decode_v3_success_result(frame, expected_request_id, max_frame_bytes)?;
    Ok(decode_success_payload(operation, result)?)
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
    let owner_epoch =
        decode_single_u64(frame, expected_request_id, "owner_epoch", max_frame_bytes)?;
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
    let result = decode_v3_success_result(frame, expected_request_id, max_frame_bytes)?;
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
    let revision = decode_single_u64(
        frame,
        expected_request_id,
        "recorded_revision",
        max_frame_bytes,
    )?;
    AuthorityRevision::new(revision).map_err(|error| invalid_request(error.to_string()).into())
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
    let revision = decode_single_u64(
        frame,
        expected_request_id,
        "floor_revision",
        max_frame_bytes,
    )?;
    AuthorityRevision::new(revision).map_err(|error| invalid_request(error.to_string()).into())
}

/// Decode a success result that holds exactly one unsigned integer field.
fn decode_single_u64(
    frame: &[u8],
    expected_request_id: &RequestId,
    name: &str,
    max_frame_bytes: usize,
) -> Result<u64, ResponseDecodeError> {
    let result = decode_v3_success_result(frame, expected_request_id, max_frame_bytes)?;
    result
        .as_object()
        .filter(|fields| fields.len() == 1)
        .and_then(|fields| fields.get(name))
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            invalid_request(format!(
                "protocol-v3 result must be an object with only the integer field {name}"
            ))
            .into()
        })
}

fn decode_v3_success_result(
    frame: &[u8],
    expected_request_id: &RequestId,
    max_frame_bytes: usize,
) -> Result<Value, ResponseDecodeError> {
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
        ))
        .into());
    }
    if envelope.request_id != expected_request_id.as_str() {
        return Err(invalid_request("Response request_id does not match the request.").into());
    }
    match (envelope.ok, envelope.result, envelope.error) {
        (true, Some(result), None) => Ok(result),
        (false, None, Some(error)) => {
            let disposition = parse_error_disposition(&error.disposition)?;
            Err(ResponseDecodeError::Broker(
                broker_error(&error.code, error.message)?.with_disposition(disposition),
            ))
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
