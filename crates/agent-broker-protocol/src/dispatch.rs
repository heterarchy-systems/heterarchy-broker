use agent_broker_application::{
    BrokerApplicationService, BrokerError, BrokerErrorCode, BrokerHealth, ClaimTaskInput,
    CommandIdentity, CommandSessionId, CommandSessionOwnerStatus, CompleteTaskInput,
    ConsensusAdapter, RenewTaskLeaseInput, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_domain::TimestampMs;
use agent_broker_domain::results::{
    AuthorityRecordedResult, AuthorityReleasedResult, ConsumerGroupResult, HeartbeatResult,
    NamespaceResult, TaskClaimResult, TaskCompletedResult, TaskLeaseRenewedResult,
    TaskPublishedResult,
};
use agent_broker_domain::{AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision};

use crate::BrokerRequest;

/// Typed result returned after a validated protocol request reaches the application boundary.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DispatchResult {
    Health(BrokerHealth),
    Namespace(NamespaceResult),
    TaskPublished(TaskPublishedResult),
    ConsumerGroup(ConsumerGroupResult),
    Heartbeat(HeartbeatResult),
    TaskClaimed(TaskClaimResult),
    TaskLeaseRenewed(TaskLeaseRenewedResult),
    TaskCompleted(TaskCompletedResult),
    SessionOwnerAcquired(SessionOwnerEpoch),
    SessionOwnerStatus(CommandSessionOwnerStatus),
    AuthorityRecorded(AuthorityRecordedResult),
    AuthorityReleased(AuthorityReleasedResult),
}

/// Maps validated protocol requests into Broker application use cases.
///
/// The runtime supplies the observation timestamp; the dispatcher never reads the clock.
pub struct BrokerRequestDispatcher<C> {
    service: BrokerApplicationService<C>,
}

impl<C> BrokerRequestDispatcher<C>
where
    C: ConsensusAdapter,
{
    #[must_use]
    pub const fn new(service: BrokerApplicationService<C>) -> Self {
        Self { service }
    }

    /// Borrow the application service for runtime-owned maintenance, which has no wire operation.
    #[must_use]
    pub fn application_service_mut(&mut self) -> &mut BrokerApplicationService<C> {
        &mut self.service
    }

    /// Acquire or bootstrap broker-authoritative ownership for one command session.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when the expected owner epoch is stale, the owner instance conflicts,
    /// or consensus/persistence rejects the acquisition.
    pub fn dispatch_owner_acquisition(
        &mut self,
        session_id: CommandSessionId,
        expected_owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<DispatchResult, BrokerError> {
        self.service
            .acquire_command_session_owner(session_id, expected_owner_epoch, owner_instance_id)
            .map(DispatchResult::SessionOwnerAcquired)
    }

    /// Read the committed owner record of one command session. Never mutates state.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when a linearizable read cannot be established.
    pub fn dispatch_owner_status(
        &mut self,
        session_id: &CommandSessionId,
    ) -> Result<DispatchResult, BrokerError> {
        self.service
            .command_session_owner_status(session_id)
            .map(DispatchResult::SessionOwnerStatus)
    }

    /// Record or succeed one generic authority fence.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when the transition violates the deterministic fence rules
    /// (`CONFLICT`/`STALE_FENCE`), capacity is exhausted, or consensus/persistence rejects it.
    pub fn dispatch_authority_record(
        &mut self,
        key: AuthorityFenceKey,
        revision: AuthorityRevision,
        authority_id: AuthorityId,
        owner_instance_id: AuthorityOwnerId,
    ) -> Result<DispatchResult, BrokerError> {
        self.service
            .authority_record(key, revision, authority_id, owner_instance_id)
            .map(DispatchResult::AuthorityRecorded)
    }

    /// Release one generic authority fence into an ABA-protecting tombstone.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when the key is unknown, the owner/revision fence is stale, or
    /// consensus/persistence rejects the release.
    pub fn dispatch_authority_release(
        &mut self,
        key: AuthorityFenceKey,
        expected_revision: AuthorityRevision,
        owner_instance_id: AuthorityOwnerId,
    ) -> Result<DispatchResult, BrokerError> {
        self.service
            .authority_release(key, expected_revision, owner_instance_id)
            .map(DispatchResult::AuthorityReleased)
    }

    /// Dispatch one validated protocol request using the runtime-supplied observation time.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when application, fencing, capacity, or consensus validation rejects
    /// the request.
    pub fn dispatch(
        &mut self,
        request: BrokerRequest,
        observed_at_ms: TimestampMs,
    ) -> Result<DispatchResult, BrokerError> {
        match request {
            BrokerRequest::Health(_) => Ok(DispatchResult::Health(self.service.health())),
            request => self.dispatch_mutation(None, request, observed_at_ms),
        }
    }

    /// Dispatch one mutation with a durable command identity.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] for health, capability normalization, application rejection,
    /// consensus failure, or `COMMIT_OUTCOME_UNKNOWN` after a post-submit response deadline.
    pub fn dispatch_identified(
        &mut self,
        identity: CommandIdentity,
        request: BrokerRequest,
        observed_at_ms: TimestampMs,
    ) -> Result<DispatchResult, BrokerError> {
        self.dispatch_mutation(Some(identity), request, observed_at_ms)
    }

    fn dispatch_mutation(
        &mut self,
        identity: Option<CommandIdentity>,
        request: BrokerRequest,
        observed_at_ms: TimestampMs,
    ) -> Result<DispatchResult, BrokerError> {
        let service = &mut self.service;
        match request {
            BrokerRequest::Health(_) => Err(BrokerError::new(
                BrokerErrorCode::InvalidRequest,
                "identified protocol requests are mutation-only",
            )),
            BrokerRequest::EnsureNamespace(request) => service
                .ensure_namespace(identity, request.namespace_id)
                .map(DispatchResult::Namespace),
            BrokerRequest::PublishTask(request) => service
                .publish_task(
                    identity,
                    request.namespace_id,
                    request.task_id,
                    request.objective,
                    observed_at_ms,
                )
                .map(DispatchResult::TaskPublished),
            BrokerRequest::EnsureConsumerGroup(request) => service
                .ensure_consumer_group(identity, request.namespace_id, request.group_id)
                .map(DispatchResult::ConsumerGroup),
            BrokerRequest::JoinConsumerGroup(request) => {
                let capabilities = request.capabilities.into_normalized().map_err(|error| {
                    BrokerError::new(BrokerErrorCode::InvalidRequest, error.to_string())
                })?;
                service
                    .join_consumer_group(
                        identity,
                        request.group_id,
                        request.member_id,
                        capabilities,
                        observed_at_ms,
                    )
                    .map(DispatchResult::ConsumerGroup)
            }
            BrokerRequest::Heartbeat(request) => service
                .heartbeat(
                    identity,
                    request.group_id,
                    request.member_id,
                    request.expected_generation,
                    observed_at_ms,
                )
                .map(DispatchResult::Heartbeat),
            BrokerRequest::LeaveConsumerGroup(request) => service
                .leave_consumer_group(
                    identity,
                    request.group_id,
                    request.member_id,
                    request.expected_generation,
                )
                .map(DispatchResult::ConsumerGroup),
            BrokerRequest::ClaimTask(request) => service
                .claim_task(
                    identity,
                    ClaimTaskInput {
                        group_id: request.group_id,
                        member_id: request.member_id,
                        expected_term: request.expected_term,
                        expected_generation: request.expected_generation,
                        lease_id: request.lease_id,
                        now_ms: observed_at_ms,
                        lease_duration: request.lease_duration,
                    },
                )
                .map(DispatchResult::TaskClaimed),
            BrokerRequest::RenewTaskLease(request) => service
                .renew_task_lease(
                    identity,
                    RenewTaskLeaseInput {
                        task_id: request.task_id,
                        group_id: request.group_id,
                        member_id: request.member_id,
                        expected_term: request.expected_term,
                        expected_generation: request.expected_generation,
                        expected_lease_epoch: request.expected_lease_epoch,
                        lease_id: request.lease_id,
                        now_ms: observed_at_ms,
                        lease_duration: request.lease_duration,
                    },
                )
                .map(DispatchResult::TaskLeaseRenewed),
            BrokerRequest::CompleteTask(request) => service
                .complete_task(
                    identity,
                    CompleteTaskInput {
                        task_id: request.task_id,
                        group_id: request.group_id,
                        member_id: request.member_id,
                        expected_term: request.expected_term,
                        expected_generation: request.expected_generation,
                        expected_lease_epoch: request.expected_lease_epoch,
                        lease_id: request.lease_id,
                        result: request.result,
                        completed_at_ms: observed_at_ms,
                    },
                )
                .map(DispatchResult::TaskCompleted),
        }
    }
}
