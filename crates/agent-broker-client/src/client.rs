use std::io::{self, BufRead, BufReader, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::num::NonZeroUsize;
use std::time::Duration;

use agent_broker_application::{
    BrokerErrorDisposition, BrokerHealth, CommandIdentity, CommandSessionId, SessionOwnerEpoch,
    SessionOwnerInstanceId,
};
use agent_broker_domain::results::{
    ConsumerGroupResult, HeartbeatResult, MutationMetadata, NamespaceResult, TaskClaimResult,
    TaskCompletedResult, TaskLeaseRenewedResult, TaskPublishedResult,
};
use agent_broker_domain::{
    AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision, ConsumerGroupId,
    ConsumerId, Generation, LeaseDurationMs, LeaseEpoch, LeaseId, NamespaceId, TaskId,
    TaskObjective, TaskResult, Term,
};
use agent_broker_protocol::{
    AuthorityRecordRequestV3, AuthorityReleaseRequestV3, BrokerRequest, ClaimTaskRequest,
    CompleteTaskRequest, DeclaredCapabilities, EnsureConsumerGroupRequest, EnsureNamespaceRequest,
    HealthRequest, HeartbeatRequest, JoinConsumerGroupRequest, LeaveConsumerGroupRequest,
    Operation, OwnerAcquisitionRequestV3, ProtocolCodecError, PublishTaskRequest,
    RenewTaskLeaseRequest, RequestId, SuccessPayload,
};

use crate::exchange::{self, Exchange, invalid_request, outcome};
use crate::session_store::{DurableClientSessionStore, ReservedCommand};
use crate::{ClientError, ClientSessionStoreError, DurableExecutionError};

const DEFAULT_MAX_RESPONSE_FRAME_BYTES: usize = 128 * 1024;
const MIN_FRAME_BYTES: usize = 4_096;
const MAX_FRAME_BYTES: usize = 1024 * 1024;
const DEFAULT_PORT: u16 = 8_811;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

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

/// Typed claim parameters.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ClaimInput {
    pub group_id: ConsumerGroupId,
    pub member_id: ConsumerId,
    pub expected_term: Term,
    pub expected_generation: Generation,
    pub lease_id: LeaseId,
    pub lease_duration: LeaseDurationMs,
}

impl ClaimInput {
    pub(crate) fn into_request(self, request_id: RequestId) -> BrokerRequest {
        BrokerRequest::ClaimTask(ClaimTaskRequest {
            request_id,
            group_id: self.group_id,
            member_id: self.member_id,
            expected_term: self.expected_term,
            expected_generation: self.expected_generation,
            lease_id: self.lease_id,
            lease_duration: self.lease_duration,
        })
    }
}

/// Typed lease-renewal parameters.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RenewInput {
    pub task_id: TaskId,
    pub group_id: ConsumerGroupId,
    pub member_id: ConsumerId,
    pub expected_term: Term,
    pub expected_generation: Generation,
    pub expected_lease_epoch: LeaseEpoch,
    pub lease_id: LeaseId,
    pub lease_duration: LeaseDurationMs,
}

impl RenewInput {
    pub(crate) fn into_request(self, request_id: RequestId) -> BrokerRequest {
        BrokerRequest::RenewTaskLease(RenewTaskLeaseRequest {
            request_id,
            task_id: self.task_id,
            group_id: self.group_id,
            member_id: self.member_id,
            expected_term: self.expected_term,
            expected_generation: self.expected_generation,
            expected_lease_epoch: self.expected_lease_epoch,
            lease_id: self.lease_id,
            lease_duration: self.lease_duration,
        })
    }
}

/// Typed completion parameters.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct CompleteInput {
    pub task_id: TaskId,
    pub group_id: ConsumerGroupId,
    pub member_id: ConsumerId,
    pub expected_term: Term,
    pub expected_generation: Generation,
    pub expected_lease_epoch: LeaseEpoch,
    pub lease_id: LeaseId,
    pub result: TaskResult,
}

impl CompleteInput {
    pub(crate) fn into_request(self, request_id: RequestId) -> BrokerRequest {
        BrokerRequest::CompleteTask(CompleteTaskRequest {
            request_id,
            task_id: self.task_id,
            group_id: self.group_id,
            member_id: self.member_id,
            expected_term: self.expected_term,
            expected_generation: self.expected_generation,
            expected_lease_epoch: self.expected_lease_epoch,
            lease_id: self.lease_id,
            result: self.result,
        })
    }
}

/// Reusable synchronous protocol-v1/v2/v3 client.
///
/// Only the durable protocol-v3 path retries, bounded by the caller's [`DurableRetryPolicy`].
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

    /// Send one already-typed request and decode the correlated operation-specific response.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] for connection/write/read failures, protocol mismatch, or a Broker
    /// application error. The method performs no automatic retry.
    pub fn execute(&mut self, request: &BrokerRequest) -> Result<SuccessPayload, ClientError> {
        self.run(&exchange::legacy(
            request,
            self.config.max_response_frame_bytes,
        )?)
    }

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
        self.run(&exchange::identified(
            identity,
            request,
            self.config.max_response_frame_bytes,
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
    /// Sequence advancement and retries remain caller-owned in this low-level method. Use
    /// [`Self::execute_durable`] only when the caller explicitly opts into durable bounded retry.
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
        health_result(&self.execute(&BrokerRequest::Health(HealthRequest { request_id }))?)
    }

    /// Idempotently ensure one namespace.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on transport/protocol/Broker failure.
    pub fn ensure_namespace(
        &mut self,
        namespace_id: NamespaceId,
    ) -> Result<NamespaceResult, ClientError> {
        let request_id = self.next_request_id()?;
        let payload = self.execute(&BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
            request_id,
            namespace_id,
        }))?;
        namespace_result(payload)
    }

    /// Publish one Task without automatic retries.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on transport/protocol/Broker failure.
    pub fn publish_task(
        &mut self,
        namespace_id: NamespaceId,
        task_id: TaskId,
        objective: TaskObjective,
    ) -> Result<TaskPublishedResult, ClientError> {
        let request_id = self.next_request_id()?;
        let payload = self.execute(&BrokerRequest::PublishTask(PublishTaskRequest {
            request_id,
            namespace_id,
            task_id,
            objective,
        }))?;
        task_published_result(payload)
    }

    /// Idempotently ensure one Consumer Group.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on transport/protocol/Broker failure.
    pub fn ensure_consumer_group(
        &mut self,
        namespace_id: NamespaceId,
        group_id: ConsumerGroupId,
    ) -> Result<ConsumerGroupResult, ClientError> {
        let request_id = self.next_request_id()?;
        let payload = self.execute(&BrokerRequest::EnsureConsumerGroup(
            EnsureConsumerGroupRequest {
                request_id,
                namespace_id,
                group_id,
            },
        ))?;
        consumer_group_result(payload)
    }

    /// Join a Consumer Group with wire-order-preserving capability declarations.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on transport/protocol/Broker failure.
    pub fn join_consumer_group(
        &mut self,
        group_id: ConsumerGroupId,
        member_id: ConsumerId,
        capabilities: DeclaredCapabilities,
    ) -> Result<ConsumerGroupResult, ClientError> {
        let request_id = self.next_request_id()?;
        let payload = self.execute(&BrokerRequest::JoinConsumerGroup(
            JoinConsumerGroupRequest {
                request_id,
                group_id,
                member_id,
                capabilities,
            },
        ))?;
        consumer_group_result(payload)
    }

    /// Send a fenced Consumer Group heartbeat.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on transport/protocol/Broker failure.
    pub fn heartbeat(
        &mut self,
        group_id: ConsumerGroupId,
        member_id: ConsumerId,
        expected_generation: Generation,
    ) -> Result<HeartbeatResult, ClientError> {
        let request_id = self.next_request_id()?;
        let payload = self.execute(&BrokerRequest::Heartbeat(HeartbeatRequest {
            request_id,
            group_id,
            member_id,
            expected_generation,
        }))?;
        heartbeat_result(payload)
    }

    /// Leave a Consumer Group using the current generation fence.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on transport/protocol/Broker failure.
    pub fn leave_consumer_group(
        &mut self,
        group_id: ConsumerGroupId,
        member_id: ConsumerId,
        expected_generation: Generation,
    ) -> Result<ConsumerGroupResult, ClientError> {
        let request_id = self.next_request_id()?;
        let payload = self.execute(&BrokerRequest::LeaveConsumerGroup(
            LeaveConsumerGroupRequest {
                request_id,
                group_id,
                member_id,
                expected_generation,
            },
        ))?;
        consumer_group_result(payload)
    }

    /// Claim the oldest ready Task using an explicit term/generation/lease fence.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on transport/protocol/Broker failure.
    pub fn claim_task(&mut self, input: ClaimInput) -> Result<TaskClaimResult, ClientError> {
        let request = input.into_request(self.next_request_id()?);
        task_claim_result(self.execute(&request)?)
    }

    /// Renew an active Task lease without changing its lease epoch.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on transport/protocol/Broker failure.
    pub fn renew_task_lease(
        &mut self,
        input: RenewInput,
    ) -> Result<TaskLeaseRenewedResult, ClientError> {
        let request = input.into_request(self.next_request_id()?);
        task_lease_renewed_result(self.execute(&request)?)
    }

    /// Complete an active Task lease without automatic retry.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on transport/protocol/Broker failure.
    pub fn complete_task(
        &mut self,
        input: CompleteInput,
    ) -> Result<TaskCompletedResult, ClientError> {
        let request = input.into_request(self.next_request_id()?);
        task_completed_result(self.execute(&request)?)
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

pub(crate) fn health_result(payload: &SuccessPayload) -> Result<BrokerHealth, ClientError> {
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

fn metadata(term: Term, revision: agent_broker_domain::Revision) -> MutationMetadata {
    MutationMetadata { term, revision }
}

pub(crate) fn namespace_result(payload: SuccessPayload) -> Result<NamespaceResult, ClientError> {
    let SuccessPayload::Namespace {
        term,
        revision,
        namespace_id,
        namespace_revision,
    } = payload
    else {
        return Err(ClientError::UnexpectedPayload(Operation::EnsureNamespace));
    };
    Ok(NamespaceResult {
        metadata: metadata(term, revision),
        namespace_id,
        namespace_revision,
    })
}

pub(crate) fn task_published_result(
    payload: SuccessPayload,
) -> Result<TaskPublishedResult, ClientError> {
    let SuccessPayload::TaskPublished {
        term,
        revision,
        task_id,
        task_revision,
        status,
    } = payload
    else {
        return Err(ClientError::UnexpectedPayload(Operation::PublishTask));
    };
    Ok(TaskPublishedResult {
        metadata: metadata(term, revision),
        task_id,
        task_revision,
        status,
    })
}

pub(crate) fn consumer_group_result(
    payload: SuccessPayload,
) -> Result<ConsumerGroupResult, ClientError> {
    let SuccessPayload::ConsumerGroup {
        term,
        revision,
        group_id,
        generation,
        group_revision,
        member_count,
    } = payload
    else {
        return Err(ClientError::UnexpectedPayload(
            Operation::EnsureConsumerGroup,
        ));
    };
    Ok(ConsumerGroupResult {
        metadata: metadata(term, revision),
        group_id,
        generation,
        group_revision,
        member_count,
    })
}

pub(crate) fn heartbeat_result(payload: SuccessPayload) -> Result<HeartbeatResult, ClientError> {
    let SuccessPayload::Heartbeat {
        term,
        revision,
        group_id,
        member_id,
        generation,
        member_revision,
    } = payload
    else {
        return Err(ClientError::UnexpectedPayload(Operation::Heartbeat));
    };
    Ok(HeartbeatResult {
        metadata: metadata(term, revision),
        group_id,
        member_id,
        generation,
        member_revision,
    })
}

pub(crate) fn task_claim_result(payload: SuccessPayload) -> Result<TaskClaimResult, ClientError> {
    let SuccessPayload::TaskClaimed {
        term,
        revision,
        claimed,
        generation,
    } = payload
    else {
        return Err(ClientError::UnexpectedPayload(Operation::ClaimTask));
    };
    Ok(TaskClaimResult {
        metadata: metadata(term, revision),
        claimed,
        generation,
    })
}

pub(crate) fn task_lease_renewed_result(
    payload: SuccessPayload,
) -> Result<TaskLeaseRenewedResult, ClientError> {
    let SuccessPayload::TaskLeaseRenewed {
        term,
        revision,
        task_id,
        task_revision,
        lease_id,
        lease_epoch,
        lease_expires_at_ms,
        generation,
    } = payload
    else {
        return Err(ClientError::UnexpectedPayload(Operation::RenewTaskLease));
    };
    Ok(TaskLeaseRenewedResult {
        metadata: metadata(term, revision),
        task_id,
        task_revision,
        lease_id,
        lease_epoch,
        lease_expires_at_ms,
        generation,
    })
}

pub(crate) fn task_completed_result(
    payload: SuccessPayload,
) -> Result<TaskCompletedResult, ClientError> {
    let SuccessPayload::TaskCompleted {
        term,
        revision,
        task_id,
        task_revision,
        status,
    } = payload
    else {
        return Err(ClientError::UnexpectedPayload(Operation::CompleteTask));
    };
    Ok(TaskCompletedResult {
        metadata: metadata(term, revision),
        task_id,
        task_revision,
        status,
    })
}
