//! Protocol-v2 and durable-retry execution on the synchronous client, used by the cluster tests.

use std::error::Error;
use std::fmt;
use std::num::NonZeroUsize;

use agent_broker_application::{BrokerErrorDisposition, CommandIdentity};
use agent_broker_protocol::{
    BrokerRequest, IdentifiedBrokerRequest, SuccessPayload,
    decode_response_v2_for_operation_with_limit, encode_identified_request,
};

use super::BrokerClient;
use crate::exchange::{exchange, outcome};
use crate::{ClientError, ClientSessionStoreError, DurableClientSessionStore, ReservedCommand};

/// Explicit bound for synchronous exact-identity retries using a durable protocol-v3 session.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct DurableRetryPolicy {
    max_attempts: NonZeroUsize,
}

impl DurableRetryPolicy {
    #[must_use]
    pub const fn new(max_attempts: NonZeroUsize) -> Self {
        Self { max_attempts }
    }

    #[must_use]
    pub const fn max_attempts(self) -> NonZeroUsize {
        self.max_attempts
    }
}

/// Failure from an explicitly opted-in durable protocol-v3 execution/recovery operation.
#[derive(Debug)]
pub enum DurableExecutionError {
    Client(ClientError),
    SessionStore(ClientSessionStoreError),
}

impl fmt::Display for DurableExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Client(error) => error.fmt(formatter),
            Self::SessionStore(error) => error.fmt(formatter),
        }
    }
}

impl Error for DurableExecutionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Client(error) => Some(error),
            Self::SessionStore(error) => Some(error),
        }
    }
}

impl From<ClientError> for DurableExecutionError {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

impl From<ClientSessionStoreError> for DurableExecutionError {
    fn from(error: ClientSessionStoreError) -> Self {
        Self::SessionStore(error)
    }
}

impl BrokerClient {
    /// Send a protocol-v2 mutation with caller-managed durable command identity (no auto-retry).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on invalid request, transport/protocol failure, or Broker error
    /// (including `COMMIT_OUTCOME_UNKNOWN`).
    pub fn execute_identified(
        &mut self,
        identity: &CommandIdentity,
        request: &BrokerRequest,
    ) -> Result<SuccessPayload, ClientError> {
        let max_bytes = self.config.max_response_frame_bytes;
        let identified = IdentifiedBrokerRequest::new(identity.clone(), request.clone())
            .map_err(ClientError::Protocol)?;
        let request_id = request.request_id().clone();
        let operation = request.operation();
        self.run(&exchange(
            encode_identified_request(&identified),
            move |response| {
                decode_response_v2_for_operation_with_limit(
                    response,
                    &request_id,
                    operation,
                    max_bytes,
                )
            },
        )?)
    }

    /// Reserve and execute a protocol-v3 mutation with durable write-ahead state, retrying only
    /// transport and `UNKNOWN` outcomes up to `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`DurableExecutionError`] on store failure or final client/Broker error; unresolved
    /// ambiguous commands remain persisted for explicit recovery.
    pub fn execute_durable(
        &mut self,
        store: &mut DurableClientSessionStore,
        request: BrokerRequest,
        policy: DurableRetryPolicy,
    ) -> Result<SuccessPayload, DurableExecutionError> {
        let reserved = store.reserve_command(request)?;
        self.execute_reserved_durable(store, &reserved, policy)
    }

    /// Retry the exact in-flight command recovered from a durable session store after process
    /// restart or previous retry exhaustion.
    ///
    /// # Errors
    ///
    /// Returns [`DurableExecutionError`] when no in-flight command exists, local persistence fails,
    /// or the bounded exact retry finishes with a client/Broker error.
    pub fn recover_durable_in_flight(
        &mut self,
        store: &mut DurableClientSessionStore,
        policy: DurableRetryPolicy,
    ) -> Result<SuccessPayload, DurableExecutionError> {
        let reserved = store.in_flight()?.ok_or_else(|| {
            ClientSessionStoreError::InvalidState(
                "cannot recover durable execution without an in-flight command".to_owned(),
            )
        })?;
        self.execute_reserved_durable(store, &reserved, policy)
    }

    fn execute_reserved_durable(
        &mut self,
        store: &mut DurableClientSessionStore,
        reserved: &ReservedCommand,
        policy: DurableRetryPolicy,
    ) -> Result<SuccessPayload, DurableExecutionError> {
        let mut remaining = policy.max_attempts.get();
        loop {
            remaining -= 1;
            let error = match self.execute_owned(reserved.identity(), reserved.request()) {
                Ok(payload) => {
                    store.acknowledge_in_flight_outcome(reserved.identity())?;
                    return Ok(payload);
                }
                Err(error) => error,
            };
            match outcome(&error) {
                Some(BrokerErrorDisposition::Committed) => {
                    store.acknowledge_in_flight_outcome(reserved.identity())?;
                }
                Some(BrokerErrorDisposition::Rejected) => {
                    store.release_rejected_in_flight(reserved.identity())?;
                }
                Some(BrokerErrorDisposition::Unknown) if remaining > 0 => continue,
                Some(BrokerErrorDisposition::Unknown) | None => {}
            }
            return Err(error.into());
        }
    }
}
