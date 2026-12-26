//! Client half of protocol-v2. The daemon still serves v2, but only the cluster tests speak it.

use serde::Deserialize;
use serde_json::Value;

use super::{IdentifiedBrokerRequest, PROTOCOL_VERSION_V2};
use crate::wire_v1::{
    broker_error, decode_success_payload, encode_bounded, ensure_frame_limit, invalid_request,
    object, request_payload,
};
use crate::{
    DEFAULT_MAX_FRAME_BYTES, Operation, ProtocolCodecError, RequestId, ResponseDecodeError,
    SuccessPayload,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResponseEnvelopeV2 {
    version: u32,
    request_id: String,
    ok: bool,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    error: Option<ResponseErrorV2>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResponseErrorV2 {
    code: String,
    message: String,
}

/// Encode one strict protocol-v2 identified mutation request.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] when serialization fails or the encoded frame exceeds the
/// default bound.
pub fn encode_identified_request(
    request: &IdentifiedBrokerRequest,
) -> Result<Vec<u8>, ProtocolCodecError> {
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
        ("payload", request_payload(request.request())),
        ("request_id", Value::from(request.request_id().as_str())),
        ("version", Value::from(PROTOCOL_VERSION_V2)),
    ]);
    encode_bounded(&root, DEFAULT_MAX_FRAME_BYTES)
}

/// Decode one correlated protocol-v2 response using an explicit frame bound.
///
/// # Errors
///
/// Returns [`ResponseDecodeError::Protocol`] for malformed/mismatched response frames and
/// [`ResponseDecodeError::Broker`] for stable Broker application errors.
pub fn decode_response_v2_for_operation_with_limit(
    frame: &[u8],
    expected_request_id: &RequestId,
    operation: Operation,
    max_frame_bytes: usize,
) -> Result<SuccessPayload, ResponseDecodeError> {
    ensure_frame_limit(frame.len(), max_frame_bytes)?;
    let envelope: ResponseEnvelopeV2 = serde_json::from_slice(frame).map_err(|error| {
        invalid_request(format!(
            "Response frame must be valid protocol-v2 JSON: {error}"
        ))
    })?;
    if envelope.version != PROTOCOL_VERSION_V2 {
        return Err(invalid_request(format!(
            "Unsupported response protocol-v2 version {}.",
            envelope.version
        ))
        .into());
    }
    if envelope.request_id != expected_request_id.as_str() {
        return Err(invalid_request("Response request_id does not match the request.").into());
    }
    match (envelope.ok, envelope.result, envelope.error) {
        (true, Some(result), None) => Ok(decode_success_payload(operation, result)?),
        (false, None, Some(error)) => Err(ResponseDecodeError::Broker(broker_error(
            &error.code,
            error.message,
        )?)),
        (true, _, _) => Err(invalid_request(
            "protocol-v2 success response must contain result and no error",
        )
        .into()),
        (false, _, _) => Err(invalid_request(
            "protocol-v2 error response must contain error and no result",
        )
        .into()),
    }
}
