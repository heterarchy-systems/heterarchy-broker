use serde::Deserialize;

use crate::wire_v1::{ensure_frame_limit, invalid_request};
use crate::{
    BrokerRequestV3, HealthRequest, PROTOCOL_VERSION, PROTOCOL_VERSION_V3, ProtocolCodecError,
    RequestId, decode_request_v3_with_limit, decode_request_with_limit,
};

#[derive(Debug, Clone, Eq, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "every mutation is V3; boxing it would allocate per mutation to shrink only health"
)]
pub enum BrokerWireRequest {
    V1(HealthRequest),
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
            Self::V1(request) => &request.request_id,
            Self::V3(request) => request.request_id(),
        }
    }

    #[must_use]
    pub const fn protocol_version(&self) -> u32 {
        match self {
            Self::V1(_) => PROTOCOL_VERSION,
            Self::V3(_) => PROTOCOL_VERSION_V3,
        }
    }
}

#[derive(Debug, Deserialize)]
struct VersionProbe {
    version: u32,
}

/// Decode a strict protocol-v1 health or owner-aware protocol-v3 request using an explicit frame bound.
///
/// # Errors
///
/// Returns [`ProtocolCodecError`] for malformed JSON, unsupported versions or operations, schema
/// drift, invalid identity, invalid Broker payloads, or frame-size violations.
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
        PROTOCOL_VERSION_V3 => {
            decode_request_v3_with_limit(frame, max_frame_bytes).map(BrokerWireRequest::V3)
        }
        version => Err(invalid_request(format!(
            "Unsupported protocol version {version}."
        ))),
    }
}
