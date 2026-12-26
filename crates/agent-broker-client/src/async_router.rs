use std::sync::atomic::{AtomicU64, Ordering};

use agent_broker_application::{
    BrokerErrorDisposition, CommandIdentity, CommandSessionId, CommandSessionOwnerStatus,
    SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_domain::{AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision};
use agent_broker_protocol::{
    AuthorityRecordRequestV3, AuthorityReleaseRequestV3, BrokerRequest, OwnerAcquisitionRequestV3,
    OwnerStatusRequestV3, RequestId, SuccessPayload,
};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::{Instant, timeout_at};

use crate::async_client::read_bounded_frame;
use crate::exchange::{self, Exchange, outcome};
use crate::router::{
    OPERATIONS_READINESS_REQUEST, invalid_configuration, readiness, unique_leader,
};
use crate::{
    AsyncBrokerClient, ClientError, StaticClusterNode, StaticClusterRouterConfig,
    StaticClusterRoutingError,
};

const TIMEOUT_RANGE_MESSAGE: &str =
    "static cluster async timeout exceeds the platform instant range";

/// Native-Tokio fixed-three-node leader router.
pub struct AsyncStaticClusterRouter {
    config: StaticClusterRouterConfig,
    request_sequence: AtomicU64,
}

impl AsyncStaticClusterRouter {
    /// Construct an async router with the same fail-closed topology constraints as the sync router.
    ///
    /// # Errors
    /// Returns a static cluster configuration error for unsafe inputs.
    pub fn new(config: StaticClusterRouterConfig) -> Result<Self, StaticClusterRoutingError> {
        let config = config.validate()?;
        if Instant::now().checked_add(config.timeout).is_none() {
            return Err(invalid_configuration(TIMEOUT_RANGE_MESSAGE));
        }
        Ok(Self {
            config,
            request_sequence: AtomicU64::new(0),
        })
    }

    /// Concurrently probe all operations endpoints and require exactly one verified writer.
    ///
    /// # Errors
    /// Returns fail-closed routing errors for malformed, ambiguous, or absent authority.
    pub async fn discover_write_leader(
        &self,
    ) -> Result<StaticClusterNode, StaticClusterRoutingError> {
        let [node_1, node_2, node_3] = self.config.nodes;
        let timeout = self.config.timeout;
        let max_response_frame_bytes = self.config.max_response_frame_bytes;
        let (result_1, result_2, result_3) = tokio::join!(
            probe_operations(node_1, timeout, max_response_frame_bytes),
            probe_operations(node_2, timeout, max_response_frame_bytes),
            probe_operations(node_3, timeout, max_response_frame_bytes),
        );
        let mut ready = Vec::with_capacity(1);
        for (node, result) in [(node_1, result_1), (node_2, result_2), (node_3, result_3)] {
            if result? {
                ready.push(node);
            }
        }
        unique_leader(&ready)
    }

    /// Acquire owner authority with exact-frame bounded rediscovery.
    ///
    /// # Errors
    /// Returns routing or client failure after bounded attempts.
    pub async fn acquire_command_session_owner(
        &self,
        session_id: CommandSessionId,
        expected_owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<SessionOwnerEpoch, StaticClusterRoutingError> {
        let request_id = self.next_request_id()?;
        self.acquire_command_session_owner_with_request_id(
            request_id,
            session_id,
            expected_owner_epoch,
            owner_instance_id,
        )
        .await
    }

    /// Acquire owner authority while preserving a caller-supplied request ID across recovery.
    ///
    /// # Errors
    /// Returns routing or client failure after bounded exact-frame attempts.
    pub async fn acquire_command_session_owner_with_request_id(
        &self,
        request_id: RequestId,
        session_id: CommandSessionId,
        expected_owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<SessionOwnerEpoch, StaticClusterRoutingError> {
        let request = OwnerAcquisitionRequestV3::new(
            request_id,
            session_id,
            expected_owner_epoch,
            owner_instance_id,
        );
        self.route(&exchange::owner_acquisition(
            &request,
            self.config.max_response_frame_bytes,
        )?)
        .await
    }

    /// Read the committed owner record of one command session from the verified leader.
    ///
    /// Reads are idempotent, so exact-frame rediscovery is always safe. The read never changes an
    /// owner epoch and grants no ownership.
    ///
    /// # Errors
    /// Returns routing, transport, protocol, or Broker errors after bounded exact-frame attempts.
    pub async fn owner_status(
        &self,
        session_id: CommandSessionId,
        caller_instance_id: SessionOwnerInstanceId,
    ) -> Result<CommandSessionOwnerStatus, StaticClusterRoutingError> {
        let request =
            OwnerStatusRequestV3::new(self.next_request_id()?, session_id, caller_instance_id);
        self.route(&exchange::owner_status(
            &request,
            self.config.max_response_frame_bytes,
        )?)
        .await
    }

    /// Record one generic authority fence through the fixed three-node cluster.
    ///
    /// # Errors
    /// Returns routing, transport, protocol, or Broker errors after bounded exact-frame attempts.
    pub async fn authority_record(
        &self,
        key: AuthorityFenceKey,
        revision: AuthorityRevision,
        authority_id: AuthorityId,
        owner_instance_id: AuthorityOwnerId,
    ) -> Result<AuthorityRevision, StaticClusterRoutingError> {
        let request_id = self.next_request_id()?;
        self.authority_record_with_request_id(
            request_id,
            key,
            revision,
            authority_id,
            owner_instance_id,
        )
        .await
    }

    /// Record one generic authority fence, keeping the caller-supplied request ID across every
    /// bounded rediscovery attempt.
    ///
    /// # Errors
    /// Returns routing, transport, protocol, or Broker errors after bounded
    /// exact-frame rediscovery.
    pub async fn authority_record_with_request_id(
        &self,
        request_id: RequestId,
        key: AuthorityFenceKey,
        revision: AuthorityRevision,
        authority_id: AuthorityId,
        owner_instance_id: AuthorityOwnerId,
    ) -> Result<AuthorityRevision, StaticClusterRoutingError> {
        let request = AuthorityRecordRequestV3::new(
            request_id,
            key,
            revision,
            authority_id,
            owner_instance_id,
        );
        self.route(&exchange::authority_record(
            &request,
            self.config.max_response_frame_bytes,
        )?)
        .await
    }

    /// Release one generic authority fence through the fixed three-node cluster.
    ///
    /// # Errors
    /// Returns routing, transport, protocol, or Broker errors after bounded exact-frame attempts.
    pub async fn authority_release(
        &self,
        key: AuthorityFenceKey,
        expected_revision: AuthorityRevision,
        owner_instance_id: AuthorityOwnerId,
    ) -> Result<AuthorityRevision, StaticClusterRoutingError> {
        let request_id = self.next_request_id()?;
        self.authority_release_with_request_id(
            request_id,
            key,
            expected_revision,
            owner_instance_id,
        )
        .await
    }

    /// Release one generic authority fence while preserving a caller-supplied request ID across
    /// every bounded rediscovery attempt.
    ///
    /// # Errors
    /// Returns routing, transport, protocol, or Broker errors after bounded exact-frame attempts.
    pub async fn authority_release_with_request_id(
        &self,
        request_id: RequestId,
        key: AuthorityFenceKey,
        expected_revision: AuthorityRevision,
        owner_instance_id: AuthorityOwnerId,
    ) -> Result<AuthorityRevision, StaticClusterRoutingError> {
        let request =
            AuthorityReleaseRequestV3::new(request_id, key, expected_revision, owner_instance_id);
        self.route(&exchange::authority_release(
            &request,
            self.config.max_response_frame_bytes,
        )?)
        .await
    }

    /// Execute one owner-aware mutation with exact-frame bounded rediscovery.
    ///
    /// # Errors
    /// Returns routing or client failure after bounded attempts.
    pub async fn execute_owned(
        &self,
        identity: &CommandIdentity,
        request: &BrokerRequest,
    ) -> Result<SuccessPayload, StaticClusterRoutingError> {
        self.route(&exchange::owned(
            identity,
            request,
            self.config.max_response_frame_bytes,
        )?)
        .await
    }

    /// Send one exact frame to the current leader, rediscovering it after unknown outcomes.
    async fn route<T>(&self, exchange: &Exchange<T>) -> Result<T, StaticClusterRoutingError> {
        let mut remaining = self.config.retry_policy.max_attempts().get();
        loop {
            remaining -= 1;
            let leader = self.discover_write_leader().await?;
            let result = AsyncBrokerClient::new(self.config.client_config(leader))?
                .round_trip_encoded(&exchange.frame)
                .await
                .and_then(|response| (exchange.decode)(&response));
            match result {
                Err(error)
                    if remaining > 0
                        && outcome(&error) == Some(BrokerErrorDisposition::Unknown) => {}
                result => return result.map_err(Into::into),
            }
        }
    }

    fn next_request_id(&self) -> Result<RequestId, StaticClusterRoutingError> {
        let previous = self
            .request_sequence
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .map_err(|_| ClientError::RequestIdExhausted)?;
        exchange::request_id("rust-async-cluster-router", previous + 1).map_err(Into::into)
    }
}

async fn probe_operations(
    node: StaticClusterNode,
    timeout: std::time::Duration,
    max_response_frame_bytes: usize,
) -> Result<bool, StaticClusterRoutingError> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| invalid_configuration(TIMEOUT_RANGE_MESSAGE))?;
    let operation = async {
        let mut stream = TcpStream::connect(node.operations_address)
            .await
            .map_err(ClientError::Transport)?;
        stream.set_nodelay(true).map_err(ClientError::Transport)?;
        stream
            .write_all(OPERATIONS_READINESS_REQUEST)
            .await
            .map_err(ClientError::Transport)?;
        read_bounded_frame(&mut BufReader::new(stream), max_response_frame_bytes).await
    };
    match timeout_at(deadline, operation).await {
        Ok(response) => readiness(node, response),
        Err(_elapsed) => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::AsyncStaticClusterRouter;
    use crate::{StaticClusterRouterConfig, StaticClusterRoutingError};

    #[test]
    fn async_router_rejects_unrepresentable_timeout_without_panicking() {
        let config = StaticClusterRouterConfig {
            timeout: Duration::MAX,
            ..StaticClusterRouterConfig::default()
        };
        assert!(matches!(
            AsyncStaticClusterRouter::new(config),
            Err(StaticClusterRoutingError::InvalidConfiguration(_))
        ));
    }
}
