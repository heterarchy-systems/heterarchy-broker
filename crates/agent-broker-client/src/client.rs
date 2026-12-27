use std::io::{self, BufRead, BufReader, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::time::Duration;

use agent_broker_application::{
    BrokerHealth, CommandIdentity, CommandSessionId, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_domain::{AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision};
use agent_broker_protocol::{
    AuthorityRecordRequestV3, AuthorityReleaseRequestV3, BrokerRequest, HealthRequest, Operation,
    OwnerAcquisitionRequestV3, ProtocolCodecError, RequestId, SuccessPayload,
};

use crate::ClientError;
use crate::exchange::{self, Exchange, invalid_request};

const DEFAULT_MAX_RESPONSE_FRAME_BYTES: usize = 128 * 1024;
const MIN_FRAME_BYTES: usize = 4_096;
const MAX_FRAME_BYTES: usize = 1024 * 1024;
const DEFAULT_PORT: u16 = 8_811;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

/// Connection and response-bound policy for the synchronous Rust Broker client.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct BrokerClientConfig {
    pub address: SocketAddr,
    pub timeout: Duration,
    pub max_response_frame_bytes: usize,
}

impl Default for BrokerClientConfig {
    fn default() -> Self {
        Self {
            address: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), DEFAULT_PORT),
            timeout: DEFAULT_TIMEOUT,
            max_response_frame_bytes: DEFAULT_MAX_RESPONSE_FRAME_BYTES,
        }
    }
}

impl BrokerClientConfig {
    /// Validate bounded response framing and timeout configuration.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Protocol`] when the frame bound is outside the server-compatible
    /// range or the address is not loopback.
    pub fn validate(self) -> Result<Self, ClientError> {
        if !self.address.ip().is_loopback() {
            return Err(invalid_request(
                "Broker client address must be loopback-only.",
            ));
        }
        if !(MIN_FRAME_BYTES..=MAX_FRAME_BYTES).contains(&self.max_response_frame_bytes) {
            return Err(invalid_request(
                "max_response_frame_bytes must be between 4096 and 1048576.",
            ));
        }
        if self.timeout.is_zero() {
            return Err(invalid_request("Broker client timeout must be positive."));
        }
        Ok(self)
    }
}

/// Reusable synchronous protocol-v1/v3 client. No method retries.
pub struct BrokerClient {
    config: BrokerClientConfig,
    connection: Option<BufReader<TcpStream>>,
    request_sequence: u64,
}

impl BrokerClient {
    /// Construct a disconnected reusable client.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when configuration violates loopback/frame/timeout constraints.
    pub fn new(config: BrokerClientConfig) -> Result<Self, ClientError> {
        Ok(Self {
            config: config.validate()?,
            connection: None,
            request_sequence: 0,
        })
    }

    /// Close the current transport without changing client configuration or request sequencing.
    pub fn close(&mut self) {
        self.connection = None;
    }

    /// Acquire broker-authoritative ownership for one command session through protocol-v3.
    ///
    /// The caller owns `owner_instance_id` durably. Retrying after response loss must reuse the
    /// exact same session, expected epoch, and owner-instance identity. A missing session may be
    /// bootstrapped at owner epoch 1. This method itself does not retry or persist ownership.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] for transport/protocol failures or stable Broker rejection such as a
    /// stale expected owner epoch.
    pub fn acquire_command_session_owner(
        &mut self,
        session_id: CommandSessionId,
        expected_owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<SessionOwnerEpoch, ClientError> {
        let request = OwnerAcquisitionRequestV3::new(
            self.next_request_id()?,
            session_id,
            expected_owner_epoch,
            owner_instance_id,
        );
        self.run(&exchange::owner_acquisition(
            &request,
            self.config.max_response_frame_bytes,
        )?)
    }

    /// Record or supersede a generic authority fence via protocol-v3 using the caller's exact
    /// monotonic `revision` (no auto-retry).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on transport/protocol failure or Broker rejection (`CONFLICT`,
    /// `STALE_FENCE`, `CAPACITY_EXCEEDED`).
    pub fn authority_record(
        &mut self,
        key: AuthorityFenceKey,
        revision: AuthorityRevision,
        authority_id: AuthorityId,
        owner_instance_id: AuthorityOwnerId,
    ) -> Result<AuthorityRevision, ClientError> {
        let request = AuthorityRecordRequestV3::new(
            self.next_request_id()?,
            key,
            revision,
            authority_id,
            owner_instance_id,
        );
        self.run(&exchange::authority_record(
            &request,
            self.config.max_response_frame_bytes,
        )?)
    }

    /// Release one generic authority fence through protocol-v3, tombstoning the key at its
    /// recorded revision so later records at or below that floor are fenced (`STALE_FENCE`).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] for transport/protocol failures or stable Broker rejection such as
    /// `NOT_FOUND` or a stale owner/revision fence.
    pub fn authority_release(
        &mut self,
        key: AuthorityFenceKey,
        expected_revision: AuthorityRevision,
        owner_instance_id: AuthorityOwnerId,
    ) -> Result<AuthorityRevision, ClientError> {
        let request = AuthorityReleaseRequestV3::new(
            self.next_request_id()?,
            key,
            expected_revision,
            owner_instance_id,
        );
        self.run(&exchange::authority_release(
            &request,
            self.config.max_response_frame_bytes,
        )?)
    }

    /// Send one owner-aware mutation through protocol-v3.
    ///
    /// The supplied identity must contain the broker-acquired owner epoch and owner-instance ID.
    /// Sequence advancement and retries remain caller-owned.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] for invalid owner identity, transport/protocol failure, or a stable
    /// Broker error including stale-owner fencing and `COMMIT_OUTCOME_UNKNOWN`.
    pub fn execute_owned(
        &mut self,
        identity: &CommandIdentity,
        request: &BrokerRequest,
    ) -> Result<SuccessPayload, ClientError> {
        self.run(&exchange::owned(
            identity,
            request,
            self.config.max_response_frame_bytes,
        )?)
    }

    /// Read current Broker health without mutating state.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on transport/protocol/Broker failure.
    pub fn health(&mut self) -> Result<BrokerHealth, ClientError> {
        let request_id = self.next_request_id()?;
        health_result(&self.run(&exchange::health(
            &HealthRequest { request_id },
            self.config.max_response_frame_bytes,
        )?)?)
    }

    /// Exchange one frame, dropping the connection when it may be out of step with the Broker.
    fn run<T>(&mut self, exchange: &Exchange<T>) -> Result<T, ClientError> {
        let response = self.round_trip_encoded(&exchange.frame)?;
        let result = (exchange.decode)(&response);
        if matches!(result, Err(ClientError::Protocol(_))) {
            self.close();
        }
        result
    }

    pub(crate) fn round_trip_encoded(&mut self, frame: &[u8]) -> Result<Vec<u8>, ClientError> {
        // Taken out so that every failure below drops the connection.
        let mut connection = match self.connection.take() {
            Some(connection) => connection,
            None => self.connect().map_err(ClientError::Transport)?,
        };
        connection
            .get_mut()
            .write_all(frame)
            .map_err(ClientError::Transport)?;
        let response = read_bounded_frame(&mut connection, self.config.max_response_frame_bytes)?;
        self.connection = Some(connection);
        Ok(response)
    }

    fn connect(&self) -> io::Result<BufReader<TcpStream>> {
        let stream = TcpStream::connect_timeout(&self.config.address, self.config.timeout)?;
        stream.set_read_timeout(Some(self.config.timeout))?;
        stream.set_write_timeout(Some(self.config.timeout))?;
        stream.set_nodelay(true)?;
        Ok(BufReader::new(stream))
    }

    fn next_request_id(&mut self) -> Result<RequestId, ClientError> {
        self.request_sequence = self
            .request_sequence
            .checked_add(1)
            .ok_or(ClientError::RequestIdExhausted)?;
        exchange::request_id("rust-client", self.request_sequence)
    }
}

pub(crate) fn read_bounded_frame(
    reader: &mut impl BufRead,
    max_bytes: usize,
) -> Result<Vec<u8>, ClientError> {
    let mut frame = Vec::new();
    loop {
        let available = reader.fill_buf().map_err(ClientError::Transport)?;
        if available.is_empty() {
            return Err(ClientError::Transport(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Broker closed the connection before a complete response",
            )));
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let consumed = newline.map_or(available.len(), |position| position + 1);
        let actual = frame.len().saturating_add(consumed);
        if actual > max_bytes {
            return Err(ClientError::Protocol(ProtocolCodecError::FrameTooLarge {
                actual,
                max: max_bytes,
            }));
        }
        frame.extend_from_slice(&available[..consumed]);
        reader.consume(consumed);
        if newline.is_some() {
            return Ok(frame);
        }
    }
}

fn health_result(payload: &SuccessPayload) -> Result<BrokerHealth, ClientError> {
    let SuccessPayload::Health {
        protocol_version,
        term,
        revision,
    } = *payload
    else {
        return Err(ClientError::UnexpectedPayload(Operation::Health));
    };
    Ok(BrokerHealth {
        protocol_version,
        term,
        revision,
    })
}
