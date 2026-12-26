mod request_codec;
mod response_codec;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use agent_broker_application::{
    CommandIdentity, CommandSessionId, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_domain::{AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision};
use serde_json::Value;

use crate::{BrokerRequest, Operation, ProtocolCodecError, RequestId};

pub use request_codec::{
    decode_request_v3_with_limit, encode_authority_record_request_with_limit,
    encode_authority_release_request_with_limit, encode_owner_acquisition_request_with_limit,
    encode_owner_mutation_request_with_limit, encode_owner_status_request_with_limit,
};
pub use response_codec::{
    decode_authority_record_response_with_limit, decode_authority_release_response_with_limit,
    decode_owner_acquisition_response_with_limit, decode_owner_mutation_response_with_limit,
    decode_owner_status_response_with_limit, encode_response_v3_with_limit,
};

pub const PROTOCOL_VERSION_V3: u32 = 3;
pub const ACQUIRE_COMMAND_SESSION_OWNER_OPERATION: &str = "acquire_command_session_owner";
pub const OWNER_STATUS_OPERATION: &str = "owner.status";
pub const AUTHORITY_RECORD_OPERATION: &str = "authority.record";
pub const AUTHORITY_RELEASE_OPERATION: &str = "authority.release";

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct OwnerAcquisitionRequestV3 {
    request_id: RequestId,
    session_id: CommandSessionId,
    expected_owner_epoch: SessionOwnerEpoch,
    owner_instance_id: SessionOwnerInstanceId,
}

impl OwnerAcquisitionRequestV3 {
    #[must_use]
    pub const fn new(
        request_id: RequestId,
        session_id: CommandSessionId,
        expected_owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Self {
        Self {
            request_id,
            session_id,
            expected_owner_epoch,
            owner_instance_id,
        }
    }

    #[must_use]
    pub const fn request_id(&self) -> &RequestId {
        &self.request_id
    }

    #[must_use]
    pub const fn session_id(&self) -> &CommandSessionId {
        &self.session_id
    }

    #[must_use]
    pub const fn expected_owner_epoch(&self) -> SessionOwnerEpoch {
        self.expected_owner_epoch
    }

    #[must_use]
    pub const fn owner_instance_id(&self) -> &SessionOwnerInstanceId {
        &self.owner_instance_id
    }
}

/// Read-only `owner.status` request.
///
/// `caller_instance_id` is informational: it is echoed into the envelope's required
/// `owner_instance_id` field and is never used for authorization or ownership.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct OwnerStatusRequestV3 {
    request: RequestId,
    session: CommandSessionId,
    caller_instance: SessionOwnerInstanceId,
}

impl OwnerStatusRequestV3 {
    #[must_use]
    pub const fn new(
        request_id: RequestId,
        session_id: CommandSessionId,
        caller_instance_id: SessionOwnerInstanceId,
    ) -> Self {
        Self {
            request: request_id,
            session: session_id,
            caller_instance: caller_instance_id,
        }
    }

    #[must_use]
    pub const fn request_id(&self) -> &RequestId {
        &self.request
    }

    #[must_use]
    pub const fn session_id(&self) -> &CommandSessionId {
        &self.session
    }

    #[must_use]
    pub const fn caller_instance_id(&self) -> &SessionOwnerInstanceId {
        &self.caller_instance
    }
}

/// Generic authority fence record request (`authority.record`).
///
/// `revision` is the caller's exact monotonic record value, not a compare-and-increment counter.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AuthorityRecordRequestV3 {
    request_id: RequestId,
    key: AuthorityFenceKey,
    revision: AuthorityRevision,
    authority_id: AuthorityId,
    owner_instance_id: AuthorityOwnerId,
}

impl AuthorityRecordRequestV3 {
    #[must_use]
    pub const fn new(
        request_id: RequestId,
        key: AuthorityFenceKey,
        revision: AuthorityRevision,
        authority_id: AuthorityId,
        owner_instance_id: AuthorityOwnerId,
    ) -> Self {
        Self {
            request_id,
            key,
            revision,
            authority_id,
            owner_instance_id,
        }
    }

    #[must_use]
    pub const fn request_id(&self) -> &RequestId {
        &self.request_id
    }

    #[must_use]
    pub const fn key(&self) -> &AuthorityFenceKey {
        &self.key
    }

    #[must_use]
    pub const fn revision(&self) -> AuthorityRevision {
        self.revision
    }

    #[must_use]
    pub const fn authority_id(&self) -> &AuthorityId {
        &self.authority_id
    }

    #[must_use]
    pub const fn owner_instance_id(&self) -> &AuthorityOwnerId {
        &self.owner_instance_id
    }
}

/// Generic authority fence release request (`authority.release`).
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AuthorityReleaseRequestV3 {
    request_id: RequestId,
    key: AuthorityFenceKey,
    expected_revision: AuthorityRevision,
    owner_instance_id: AuthorityOwnerId,
}

impl AuthorityReleaseRequestV3 {
    #[must_use]
    pub const fn new(
        request_id: RequestId,
        key: AuthorityFenceKey,
        expected_revision: AuthorityRevision,
        owner_instance_id: AuthorityOwnerId,
    ) -> Self {
        Self {
            request_id,
            key,
            expected_revision,
            owner_instance_id,
        }
    }

    #[must_use]
    pub const fn request_id(&self) -> &RequestId {
        &self.request_id
    }

    #[must_use]
    pub const fn key(&self) -> &AuthorityFenceKey {
        &self.key
    }

    #[must_use]
    pub const fn expected_revision(&self) -> AuthorityRevision {
        self.expected_revision
    }

    #[must_use]
    pub const fn owner_instance_id(&self) -> &AuthorityOwnerId {
        &self.owner_instance_id
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct OwnerIdentifiedBrokerRequestV3 {
    identity: CommandIdentity,
    request: BrokerRequest,
}

impl OwnerIdentifiedBrokerRequestV3 {
    /// Construct an owner-aware mutation-only request.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolCodecError`] when owner instance metadata is absent or `request` is health.
    pub fn new(
        identity: CommandIdentity,
        request: BrokerRequest,
    ) -> Result<Self, ProtocolCodecError> {
        if identity.owner_instance_id().is_none() {
            return Err(invalid_request(
                "protocol-v3 owner-aware mutation requires command_session_owner_instance_id",
            ));
        }
        if request.operation() == Operation::Health {
            return Err(invalid_request(
                "protocol-v3 owner-aware requests are mutation-only; health remains protocol-v1/read-only",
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
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum BrokerRequestV3 {
    AcquireOwner(OwnerAcquisitionRequestV3),
    OwnerStatus(OwnerStatusRequestV3),
    Mutation(OwnerIdentifiedBrokerRequestV3),
    AuthorityRecord(AuthorityRecordRequestV3),
    AuthorityRelease(AuthorityReleaseRequestV3),
}

impl BrokerRequestV3 {
    #[must_use]
    pub fn request_id(&self) -> &RequestId {
        match self {
            Self::AcquireOwner(request) => request.request_id(),
            Self::OwnerStatus(request) => request.request_id(),
            Self::Mutation(request) => request.request_id(),
            Self::AuthorityRecord(request) => request.request_id(),
            Self::AuthorityRelease(request) => request.request_id(),
        }
    }
}

fn ensure_frame_limit(actual: usize, max: usize) -> Result<(), ProtocolCodecError> {
    if actual > max {
        return Err(ProtocolCodecError::FrameTooLarge { actual, max });
    }
    Ok(())
}

fn serialize_bounded(value: &Value, max: usize) -> Result<Vec<u8>, ProtocolCodecError> {
    let mut encoded = serde_json::to_vec(value)
        .map_err(|error| ProtocolCodecError::Serialization(error.to_string()))?;
    encoded.push(b'\n');
    ensure_frame_limit(encoded.len(), max)?;
    Ok(encoded)
}

fn object<const N: usize>(entries: [(&'static str, Value); N]) -> Value {
    let ordered: BTreeMap<String, Value> = entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect();
    Value::Object(ordered.into_iter().collect())
}

fn invalid_request(message: impl Into<String>) -> ProtocolCodecError {
    ProtocolCodecError::InvalidRequest(message.into())
}
