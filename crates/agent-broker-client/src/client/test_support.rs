//! Protocol-v2 execution on the synchronous client, used by the cluster tests.

use agent_broker_application::CommandIdentity;
use agent_broker_protocol::{
    BrokerRequest, IdentifiedBrokerRequest, SuccessPayload,
    decode_response_v2_for_operation_with_limit, encode_identified_request,
};

use super::BrokerClient;
use crate::ClientError;
use crate::exchange::exchange;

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
}
