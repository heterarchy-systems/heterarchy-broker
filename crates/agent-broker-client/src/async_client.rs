use std::io;
use std::sync::atomic::{AtomicU64, Ordering};

use agent_broker_application::{
    CommandSessionId, CommandSessionOwnerStatus, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_protocol::{
    OwnerAcquisitionRequestV3, OwnerStatusRequestV3, ProtocolCodecError, RequestId,
};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::{Instant, timeout_at};

use crate::ClientError;
use crate::client::BrokerClientConfig;
use crate::exchange::{self, Exchange};

/// Native-Tokio Broker client.
///
/// Each request owns one TCP connection, so cancelling a call affects only that operation and no
/// connection lock is shared.
pub struct AsyncBrokerClient {
    config: BrokerClientConfig,
    request_sequence: AtomicU64,
}

impl AsyncBrokerClient {
    /// Construct a native async client using the same bounds as the synchronous client.
    ///
    /// # Errors
    /// Returns [`ClientError`] when the client configuration is invalid.
    pub fn new(config: BrokerClientConfig) -> Result<Self, ClientError> {
        let config = config.validate()?;
        if Instant::now().checked_add(config.timeout).is_none() {
            return Err(ClientError::Transport(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Broker async timeout exceeds the platform instant range",
            )));
        }
        Ok(Self {
            config,
            request_sequence: AtomicU64::new(0),
        })
    }

    /// Acquire command-session ownership with a caller-supplied correlation identity.
    ///
    /// This is the cancellation/recovery form: if the caller cannot know whether a prior owner
    /// acquisition response was lost, retrying with the same `request_id`, session, expected epoch,
    /// and owner-instance identity reproduces the exact protocol-v3 request frame.
    ///
    /// # Errors
    /// Returns transport/protocol/Broker errors. No automatic retry is performed.
    pub async fn acquire_command_session_owner_with_request_id(
        &self,
        request_id: RequestId,
        session_id: CommandSessionId,
        expected_owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<SessionOwnerEpoch, ClientError> {
        let request = OwnerAcquisitionRequestV3::new(
            request_id,
            session_id,
            expected_owner_epoch,
            owner_instance_id,
        );
        self.run(&exchange::owner_acquisition(
            &request,
            self.config.max_response_frame_bytes,
        )?)
        .await
    }

    /// Read the committed owner record of a command session through protocol-v3 `owner.status`.
    ///
    /// The read is linearizable on a Raft leader and fails closed otherwise. It never changes an
    /// owner epoch and grants no ownership. `caller_instance_id` is informational only.
    ///
    /// # Errors
    /// Returns transport/protocol/Broker errors. No automatic retry is performed.
    pub async fn owner_status(
        &self,
        session_id: CommandSessionId,
        caller_instance_id: SessionOwnerInstanceId,
    ) -> Result<CommandSessionOwnerStatus, ClientError> {
        let request =
            OwnerStatusRequestV3::new(self.next_request_id()?, session_id, caller_instance_id);
        self.run(&exchange::owner_status(
            &request,
            self.config.max_response_frame_bytes,
        )?)
        .await
    }

    async fn run<T>(&self, exchange: &Exchange<T>) -> Result<T, ClientError> {
        let response = self.round_trip_encoded(&exchange.frame).await?;
        (exchange.decode)(&response)
    }

    pub(crate) async fn round_trip_encoded(&self, frame: &[u8]) -> Result<Vec<u8>, ClientError> {
        let deadline = Instant::now()
            .checked_add(self.config.timeout)
            .ok_or_else(|| {
                ClientError::Transport(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Broker async timeout exceeds the platform instant range",
                ))
            })?;
        let operation = async {
            let mut stream = TcpStream::connect(self.config.address)
                .await
                .map_err(ClientError::Transport)?;
            stream.set_nodelay(true).map_err(ClientError::Transport)?;
            stream
                .write_all(frame)
                .await
                .map_err(ClientError::Transport)?;
            let mut reader = BufReader::new(stream);
            read_bounded_frame(&mut reader, self.config.max_response_frame_bytes).await
        };
        match timeout_at(deadline, operation).await {
            Ok(result) => result,
            Err(_elapsed) => Err(ClientError::Transport(io::Error::new(
                io::ErrorKind::TimedOut,
                "Broker async round trip exceeded its end-to-end deadline",
            ))),
        }
    }

    fn next_request_id(&self) -> Result<RequestId, ClientError> {
        let previous = self
            .request_sequence
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .map_err(|_| ClientError::RequestIdExhausted)?;
        exchange::request_id("rust-async-client", previous + 1)
    }
}

pub(crate) async fn read_bounded_frame(
    reader: &mut (impl AsyncBufRead + Unpin),
    max_bytes: usize,
) -> Result<Vec<u8>, ClientError> {
    let mut frame = Vec::new();
    loop {
        let available = reader.fill_buf().await.map_err(ClientError::Transport)?;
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

#[cfg(test)]
mod tests {
    use std::io;
    use std::time::Duration;

    use super::AsyncBrokerClient;
    use crate::{BrokerClientConfig, ClientError};

    #[test]
    fn async_client_rejects_unrepresentable_timeout_without_panicking() {
        let config = BrokerClientConfig {
            timeout: Duration::MAX,
            ..BrokerClientConfig::default()
        };
        assert!(matches!(
            AsyncBrokerClient::new(config),
            Err(ClientError::Transport(error)) if error.kind() == io::ErrorKind::InvalidInput
        ));
    }
}
