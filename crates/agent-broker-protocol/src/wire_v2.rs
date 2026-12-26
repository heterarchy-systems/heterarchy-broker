#[cfg(any(test, feature = "test-support"))]
mod test_support;

use agent_broker_application::{CommandIdentity, CommandSequence, CommandSessionId};
use serde::Deserialize;
use serde_json::Value;

use crate::wire_v1::{
    decode_request_parts, encode_bounded, ensure_frame_limit, invalid_request, response_object,
};
use crate::{
    BrokerRequest, BrokerRequestV3, BrokerResponse, Operation, PROTOCOL_VERSION,
    PROTOCOL_VERSION_V3, ProtocolCodecError, RequestId, decode_request_v3_with_limit,
    decode_request_with_limit,
};
#[cfg(any(test, feature = "test-support"))]
pub use test_support::{decode_response_v2_for_operation_with_limit, encode_identified_request};

pub const PROTOCOL_VERSION_V2: u32 = 2;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct IdentifiedBrokerRequest {
    identity: CommandIdentity,
    request: BrokerRequest,
}

impl IdentifiedBrokerRequest {
    /// Construct a mutation-only protocol-v2 request.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolCodecError`] when `request` is the read-only health operation.
    pub fn new(
        identity: CommandIdentity,
        request: BrokerRequest,
    ) -> Result<Self, ProtocolCodecError> {
        if request.operation() == Operation::Health {
            return Err(invalid_request(
                "protocol-v2 identified requests are mutation-only; health remains protocol-v1/read-only",
            ));
        }
        Ok(Self { identity, request })
    }

    #[must_use]
    pub const fn identity(&self) -> &CommandIdentity {
        &self.identity
    }

    #[must_use]
    pub const fn request(&self) -> &BrokerRequest {
        &self.request
    }

    #[must_use]
    pub fn request_id(&self) -> &RequestId {
        self.request.request_id()
    }

    #[must_use]
    pub const fn operation(&self) -> Operation {
        self.request.operation()
    }

    #[must_use]
    pub fn into_parts(self) -> (CommandIdentity, BrokerRequest) {
        (self.identity, self.request)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum BrokerWireRequest {
    V1(BrokerRequest),
    V2(IdentifiedBrokerRequest),
    V3(BrokerRequestV3),
}

#[must_use]
pub fn request_version_hint(frame: &[u8]) -> Option<u32> {
    serde_json::from_slice::<VersionProbe>(frame)
        .ok()
        .map(|probe| probe.version)
}

impl BrokerWireRequest {
    #[must_use]
    pub fn request_id(&self) -> &RequestId {
        match self {
            Self::V1(request) => request.request_id(),
            Self::V2(request) => request.request_id(),
            Self::V3(request) => request.request_id(),
        }
    }

    #[must_use]
    pub const fn protocol_version(&self) -> u32 {
        match self {
            Self::V1(_) => PROTOCOL_VERSION,
            Self::V2(_) => PROTOCOL_VERSION_V2,
            Self::V3(_) => PROTOCOL_VERSION_V3,
        }
    }
}

#[derive(Debug, Deserialize)]
struct VersionProbe {
    version: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestEnvelopeV2 {
    version: u32,
    request_id: String,
    operation: String,
    command_session_id: String,
    command_sequence: u64,
    payload: Value,
}

/// Decode a strict protocol-v1, identified protocol-v2 or owner-aware protocol-v3 request using an
/// explicit frame bound.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] for malformed JSON, unsupported versions, schema drift, invalid
/// identity, invalid Broker payloads, or frame-size violations.
pub fn decode_wire_request_with_limit(
    frame: &[u8],
    max_frame_bytes: usize,
) -> Result<BrokerWireRequest, ProtocolCodecError> {
    ensure_frame_limit(frame.len(), max_frame_bytes)?;
    let probe: VersionProbe = serde_json::from_slice(frame).map_err(|error| {
        invalid_request(format!("Request frame must be valid Broker JSON: {error}"))
    })?;
    match probe.version {
        PROTOCOL_VERSION => {
            decode_request_with_limit(frame, max_frame_bytes).map(BrokerWireRequest::V1)
        }
        PROTOCOL_VERSION_V2 => decode_identified_request(frame).map(BrokerWireRequest::V2),
        PROTOCOL_VERSION_V3 => {
            decode_request_v3_with_limit(frame, max_frame_bytes).map(BrokerWireRequest::V3)
        }
        version => Err(invalid_request(format!(
            "Unsupported protocol version {version}."
        ))),
    }
}

fn decode_identified_request(frame: &[u8]) -> Result<IdentifiedBrokerRequest, ProtocolCodecError> {
    let envelope: RequestEnvelopeV2 = serde_json::from_slice(frame).map_err(|error| {
        invalid_request(format!(
            "Request frame must be valid protocol-v2 JSON: {error}"
        ))
    })?;
    if envelope.version != PROTOCOL_VERSION_V2 {
        return Err(invalid_request(format!(
            "Unsupported protocol-v2 request version {}.",
            envelope.version
        )));
    }
    let session_id = CommandSessionId::new(envelope.command_session_id)
        .map_err(|error| invalid_request(error.to_string()))?;
    let sequence = CommandSequence::new(envelope.command_sequence)
        .map_err(|error| invalid_request(error.to_string()))?;
    let identity = CommandIdentity::new(session_id, sequence);
    let request = decode_request_parts(envelope.request_id, &envelope.operation, envelope.payload)?;
    IdentifiedBrokerRequest::new(identity, request)
}

/// Encode one protocol-v2 response using an explicit frame bound.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] when the response is invalid, serialization fails, or the encoded
/// frame exceeds the bound.
pub fn encode_response_v2_with_limit(
    response: &BrokerResponse,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    encode_bounded(
        &response_object(response, PROTOCOL_VERSION_V2)?,
        max_frame_bytes,
    )
}

#[cfg(test)]
mod tests {
    use agent_broker_application::{
        BrokerError, BrokerErrorCode, CommandIdentity, CommandSequence, CommandSessionId,
    };
    use agent_broker_domain::NamespaceId;

    use super::*;
    use crate::{
        DEFAULT_MAX_FRAME_BYTES, EnsureNamespaceRequest, HealthRequest, ResponseDecodeError,
    };

    #[test]
    fn v2_identified_request_round_trips_without_changing_v1_request_shape()
    -> Result<(), Box<dyn std::error::Error>> {
        let request_id = RequestId::new("v2-req-1")?;
        let identified = IdentifiedBrokerRequest::new(
            CommandIdentity::new(CommandSessionId::new("client-a")?, CommandSequence::new(7)?),
            BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
                request_id: request_id.clone(),
                namespace_id: NamespaceId::new("v2-ns")?,
            }),
        )?;
        let frame = encode_identified_request(&identified)?;
        let decoded = decode_wire_request_with_limit(&frame, DEFAULT_MAX_FRAME_BYTES)?;
        assert_eq!(decoded, BrokerWireRequest::V2(identified));
        assert_eq!(decoded.request_id(), &request_id);
        assert_eq!(decoded.protocol_version(), PROTOCOL_VERSION_V2);
        Ok(())
    }

    #[test]
    fn v2_rejects_health_and_invalid_sequence() -> Result<(), Box<dyn std::error::Error>> {
        let health = IdentifiedBrokerRequest::new(
            CommandIdentity::new(CommandSessionId::new("client-a")?, CommandSequence::new(1)?),
            BrokerRequest::Health(HealthRequest {
                request_id: RequestId::new("health-v2")?,
            }),
        );
        assert!(health.is_err());

        let invalid = br#"{"version":2,"request_id":"req","operation":"namespace.ensure","command_session_id":"client-a","command_sequence":0,"payload":{"namespace_id":"x"}}"#;
        assert!(decode_wire_request_with_limit(invalid, DEFAULT_MAX_FRAME_BYTES).is_err());
        Ok(())
    }

    #[test]
    fn v2_response_decodes_commit_outcome_unknown() -> Result<(), Box<dyn std::error::Error>> {
        let request_id = RequestId::new("v2-error")?;
        let response = BrokerResponse::error(
            request_id.clone(),
            BrokerError::new(
                BrokerErrorCode::CommitOutcomeUnknown,
                "submitted but unresolved",
            ),
        );
        let frame = encode_response_v2_with_limit(&response, DEFAULT_MAX_FRAME_BYTES)?;
        let decoded = decode_response_v2_for_operation_with_limit(
            &frame,
            &request_id,
            Operation::EnsureNamespace,
            DEFAULT_MAX_FRAME_BYTES,
        );
        let error = match decoded {
            Err(ResponseDecodeError::Broker(error)) => error,
            other => return Err(format!("unexpected v2 response decode result: {other:?}").into()),
        };
        assert_eq!(error.code(), BrokerErrorCode::CommitOutcomeUnknown);
        Ok(())
    }
}
