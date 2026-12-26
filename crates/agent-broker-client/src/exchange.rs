//! Request frames paired with their correlated response decoders, shared by both clients and both
//! routers so sync and async paths cannot drift.

#[cfg(feature = "async")]
use agent_broker_application::CommandSessionOwnerStatus;
use agent_broker_application::{BrokerErrorDisposition, CommandIdentity, SessionOwnerEpoch};
use agent_broker_domain::AuthorityRevision;
use agent_broker_protocol::{
    AuthorityRecordRequestV3, AuthorityReleaseRequestV3, BrokerRequest, IdentifiedBrokerRequest,
    OwnerAcquisitionRequestV3, OwnerIdentifiedBrokerRequestV3, ProtocolCodecError, RequestId,
    ResponseDecodeError, SuccessPayload, decode_authority_record_response_with_limit,
    decode_authority_release_response_with_limit, decode_owner_acquisition_response_with_limit,
    decode_owner_mutation_response_with_limit, decode_response_for_operation_with_limit,
    decode_response_v2_for_operation_with_limit, encode_authority_record_request_with_limit,
    encode_authority_release_request_with_limit, encode_identified_request,
    encode_owner_acquisition_request_with_limit, encode_owner_mutation_request_with_limit,
    encode_request,
};
#[cfg(feature = "async")]
use agent_broker_protocol::{
    OwnerStatusRequestV3, decode_owner_status_response_with_limit,
    encode_owner_status_request_with_limit,
};

use crate::ClientError;

type ResponseDecoder<T> = Box<dyn Fn(&[u8]) -> Result<T, ClientError> + Send + Sync>;

/// One encoded request frame and the decoder for its response.
pub(crate) struct Exchange<T> {
    pub(crate) frame: Vec<u8>,
    pub(crate) decode: ResponseDecoder<T>,
}

fn exchange<T>(
    frame: Result<Vec<u8>, ProtocolCodecError>,
    decode: impl Fn(&[u8]) -> Result<T, ResponseDecodeError> + Send + Sync + 'static,
) -> Result<Exchange<T>, ClientError> {
    Ok(Exchange {
        frame: frame.map_err(ClientError::Protocol)?,
        decode: Box::new(move |response| {
            decode(response).map_err(|error| match error {
                ResponseDecodeError::Protocol(error) => ClientError::Protocol(error),
                ResponseDecodeError::Broker(error) => ClientError::Broker(error),
            })
        }),
    })
}

pub(crate) fn legacy(
    request: &BrokerRequest,
    max_bytes: usize,
) -> Result<Exchange<SuccessPayload>, ClientError> {
    let request_id = request.request_id().clone();
    let operation = request.operation();
    exchange(encode_request(request), move |response| {
        decode_response_for_operation_with_limit(response, &request_id, operation, max_bytes)
    })
}

pub(crate) fn identified(
    identity: &CommandIdentity,
    request: &BrokerRequest,
    max_bytes: usize,
) -> Result<Exchange<SuccessPayload>, ClientError> {
    let identified = IdentifiedBrokerRequest::new(identity.clone(), request.clone())
        .map_err(ClientError::Protocol)?;
    let request_id = request.request_id().clone();
    let operation = request.operation();
    exchange(encode_identified_request(&identified), move |response| {
        decode_response_v2_for_operation_with_limit(response, &request_id, operation, max_bytes)
    })
}

pub(crate) fn owned(
    identity: &CommandIdentity,
    request: &BrokerRequest,
    max_bytes: usize,
) -> Result<Exchange<SuccessPayload>, ClientError> {
    let owned = OwnerIdentifiedBrokerRequestV3::new(identity.clone(), request.clone())
        .map_err(ClientError::Protocol)?;
    let request_id = request.request_id().clone();
    let operation = request.operation();
    exchange(
        encode_owner_mutation_request_with_limit(&owned, max_bytes),
        move |response| {
            decode_owner_mutation_response_with_limit(response, &request_id, operation, max_bytes)
        },
    )
}

pub(crate) fn owner_acquisition(
    request: &OwnerAcquisitionRequestV3,
    max_bytes: usize,
) -> Result<Exchange<SessionOwnerEpoch>, ClientError> {
    let request_id = request.request_id().clone();
    exchange(
        encode_owner_acquisition_request_with_limit(request, max_bytes),
        move |response| {
            decode_owner_acquisition_response_with_limit(response, &request_id, max_bytes)
        },
    )
}

#[cfg(feature = "async")]
pub(crate) fn owner_status(
    request: &OwnerStatusRequestV3,
    max_bytes: usize,
) -> Result<Exchange<CommandSessionOwnerStatus>, ClientError> {
    let request_id = request.request_id().clone();
    exchange(
        encode_owner_status_request_with_limit(request, max_bytes),
        move |response| decode_owner_status_response_with_limit(response, &request_id, max_bytes),
    )
}

pub(crate) fn authority_record(
    request: &AuthorityRecordRequestV3,
    max_bytes: usize,
) -> Result<Exchange<AuthorityRevision>, ClientError> {
    let request_id = request.request_id().clone();
    exchange(
        encode_authority_record_request_with_limit(request, max_bytes),
        move |response| {
            decode_authority_record_response_with_limit(response, &request_id, max_bytes)
        },
    )
}

pub(crate) fn authority_release(
    request: &AuthorityReleaseRequestV3,
    max_bytes: usize,
) -> Result<Exchange<AuthorityRevision>, ClientError> {
    let request_id = request.request_id().clone();
    exchange(
        encode_authority_release_request_with_limit(request, max_bytes),
        move |response| {
            decode_authority_release_response_with_limit(response, &request_id, max_bytes)
        },
    )
}

/// What is known about the submitted command: `None` for local failures that are never retried.
pub(crate) fn outcome(error: &ClientError) -> Option<BrokerErrorDisposition> {
    match error {
        ClientError::Transport(_) => Some(BrokerErrorDisposition::Unknown),
        ClientError::Broker(error) => Some(error.disposition()),
        ClientError::Protocol(_)
        | ClientError::UnexpectedPayload(_)
        | ClientError::RequestIdExhausted => None,
    }
}

pub(crate) fn invalid_request(message: impl Into<String>) -> ClientError {
    ClientError::Protocol(ProtocolCodecError::InvalidRequest(message.into()))
}

pub(crate) fn request_id(prefix: &str, sequence: u64) -> Result<RequestId, ClientError> {
    RequestId::new(format!("{prefix}-{sequence}"))
        .map_err(|error| invalid_request(error.to_string()))
}
