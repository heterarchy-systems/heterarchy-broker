mod decode;
mod encode;

use std::error::Error;
use std::fmt;

use agent_broker_application::BrokerError;
use serde_json::Value;

pub(crate) use decode::{broker_error, decode_request_parts, decode_success_payload};
pub use decode::{
    decode_request, decode_request_with_limit, decode_response_for_operation,
    decode_response_for_operation_with_limit,
};
pub(crate) use encode::{request_payload, response_object};

pub use encode::{
    encode_request, encode_request_with_limit, encode_response, encode_response_with_limit,
};

/// Default protocol-v1 NDJSON frame limit.
pub const DEFAULT_MAX_FRAME_BYTES: usize = 128 * 1024;
/// Maximum protocol error-message bytes emitted on the wire.
pub const MAX_ERROR_MESSAGE_BYTES: usize = 4 * 1024;

/// Strict protocol-v1 codec failure.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ProtocolCodecError {
    FrameTooLarge { actual: usize, max: usize },
    InvalidRequest(String),
    ErrorMessageTooLarge { actual: usize, max: usize },
    Serialization(String),
}

/// Failure while decoding a correlated Broker response for a known request operation.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ResponseDecodeError {
    Protocol(ProtocolCodecError),
    Broker(BrokerError),
}

impl fmt::Display for ResponseDecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(error) => error.fmt(formatter),
            Self::Broker(error) => error.fmt(formatter),
        }
    }
}

impl Error for ResponseDecodeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Protocol(error) => Some(error),
            Self::Broker(error) => Some(error),
        }
    }
}

impl From<ProtocolCodecError> for ResponseDecodeError {
    fn from(error: ProtocolCodecError) -> Self {
        Self::Protocol(error)
    }
}

impl fmt::Display for ProtocolCodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FrameTooLarge { actual, max } => {
                write!(
                    formatter,
                    "protocol frame is {actual} bytes; maximum is {max}"
                )
            }
            Self::InvalidRequest(message) | Self::Serialization(message) => {
                formatter.write_str(message)
            }
            Self::ErrorMessageTooLarge { actual, max } => write!(
                formatter,
                "protocol error message is {actual} bytes; maximum is {max}"
            ),
        }
    }
}

impl Error for ProtocolCodecError {}

/// JSON object with sorted keys, so encoded frames stay canonical even if a dependent crate turns on
/// `serde_json/preserve_order`.
pub(crate) fn object<const N: usize>(mut entries: [(&str, Value); N]) -> Value {
    entries.sort_unstable_by_key(|(key, _)| *key);
    Value::Object(
        entries
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    )
}

pub(crate) fn encode_bounded(
    value: &Value,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, ProtocolCodecError> {
    let mut encoded = serde_json::to_vec(value)
        .map_err(|error| ProtocolCodecError::Serialization(error.to_string()))?;
    encoded.push(b'\n');
    ensure_frame_limit(encoded.len(), max_frame_bytes)?;
    Ok(encoded)
}

pub(crate) fn ensure_frame_limit(actual: usize, max: usize) -> Result<(), ProtocolCodecError> {
    if actual <= max {
        return Ok(());
    }
    Err(ProtocolCodecError::FrameTooLarge { actual, max })
}

fn ensure_error_message_bound(message: &str) -> Result<(), ProtocolCodecError> {
    if message.len() <= MAX_ERROR_MESSAGE_BYTES {
        return Ok(());
    }
    Err(ProtocolCodecError::ErrorMessageTooLarge {
        actual: message.len(),
        max: MAX_ERROR_MESSAGE_BYTES,
    })
}

pub(crate) fn invalid_request(message: impl Into<String>) -> ProtocolCodecError {
    ProtocolCodecError::InvalidRequest(message.into())
}

/// Name the wire field in a domain validation failure.
fn field<T, E: fmt::Display>(name: &str, value: Result<T, E>) -> Result<T, ProtocolCodecError> {
    value.map_err(|error| invalid_request(format!("{name} is invalid: {error}")))
}
