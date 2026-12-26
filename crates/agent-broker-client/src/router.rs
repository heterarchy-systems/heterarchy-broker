use std::error::Error;
use std::fmt;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::time::Duration;

use serde_json::Value;

use crate::{BrokerClientConfig, ClientError};

const OPERATIONS_SCHEMA_VERSION: u64 = 1;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_MAX_FRAME_BYTES: usize = 128 * 1024;
const MIN_FRAME_BYTES: usize = 4 * 1024;
const MAX_FRAME_BYTES: usize = 1024 * 1024;
pub(crate) const OPERATIONS_READINESS_REQUEST: &[u8] =
    b"{\"schema_version\":1,\"operation\":\"readiness\"}\n";

/// One fixed member of the currently supported static three-node client topology.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct StaticClusterNode {
    pub node_id: u64,
    pub broker_address: SocketAddr,
    pub operations_address: SocketAddr,
}

/// Bounded exact-frame retry policy for static cluster routing.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct StaticClusterRoutingRetryPolicy {
    max_attempts: NonZeroUsize,
}

impl StaticClusterRoutingRetryPolicy {
    #[must_use]
    pub const fn new(max_attempts: NonZeroUsize) -> Self {
        Self { max_attempts }
    }

    #[must_use]
    pub const fn max_attempts(self) -> NonZeroUsize {
        self.max_attempts
    }
}

impl Default for StaticClusterRoutingRetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: NonZeroUsize::new(3).unwrap_or(NonZeroUsize::MIN),
        }
    }
}

/// Configuration for fail-closed discovery of the single write-ready node in a static cluster.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct StaticClusterRouterConfig {
    pub nodes: [StaticClusterNode; 3],
    pub timeout: Duration,
    pub max_response_frame_bytes: usize,
    pub retry_policy: StaticClusterRoutingRetryPolicy,
}

impl StaticClusterRouterConfig {
    /// Validate fixed topology, loopback-only client surfaces, timeout, and response bounds.
    ///
    /// # Errors
    /// Returns [`StaticClusterRoutingError::InvalidConfiguration`] for unsafe or ambiguous input.
    pub fn validate(self) -> Result<Self, StaticClusterRoutingError> {
        if self.timeout.is_zero() {
            return Err(invalid_configuration(
                "static cluster router timeout must be positive",
            ));
        }
        if !(MIN_FRAME_BYTES..=MAX_FRAME_BYTES).contains(&self.max_response_frame_bytes) {
            return Err(invalid_configuration(
                "static cluster router max_response_frame_bytes must be in 4096..=1048576",
            ));
        }
        for node in self.nodes {
            if node.node_id == 0 {
                return Err(invalid_configuration(
                    "static cluster node_id must be positive",
                ));
            }
            if !node.broker_address.ip().is_loopback()
                || !node.operations_address.ip().is_loopback()
            {
                return Err(invalid_configuration(
                    "static cluster Broker and operations addresses must be loopback-only",
                ));
            }
            if node.broker_address == node.operations_address {
                return Err(invalid_configuration(
                    "static cluster Broker and operations addresses must be distinct",
                ));
            }
        }
        for left in 0..self.nodes.len() {
            for right in (left + 1)..self.nodes.len() {
                if self.nodes[left].node_id == self.nodes[right].node_id
                    || self.nodes[left].broker_address == self.nodes[right].broker_address
                    || self.nodes[left].operations_address == self.nodes[right].operations_address
                {
                    return Err(invalid_configuration(
                        "static cluster node IDs and endpoint addresses must be unique",
                    ));
                }
            }
        }
        Ok(self)
    }
}

impl StaticClusterRouterConfig {
    pub(crate) const fn client_config(&self, leader: StaticClusterNode) -> BrokerClientConfig {
        BrokerClientConfig {
            address: leader.broker_address,
            timeout: self.timeout,
            max_response_frame_bytes: self.max_response_frame_bytes,
        }
    }
}

impl Default for StaticClusterRouterConfig {
    fn default() -> Self {
        let localhost = std::net::Ipv4Addr::LOCALHOST;
        Self {
            nodes: [
                StaticClusterNode {
                    node_id: 1,
                    broker_address: SocketAddr::from((localhost, 8_811)),
                    operations_address: SocketAddr::from((localhost, 9_811)),
                },
                StaticClusterNode {
                    node_id: 2,
                    broker_address: SocketAddr::from((localhost, 8_812)),
                    operations_address: SocketAddr::from((localhost, 9_812)),
                },
                StaticClusterNode {
                    node_id: 3,
                    broker_address: SocketAddr::from((localhost, 8_813)),
                    operations_address: SocketAddr::from((localhost, 9_813)),
                },
            ],
            timeout: DEFAULT_TIMEOUT,
            max_response_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            retry_policy: StaticClusterRoutingRetryPolicy::default(),
        }
    }
}

pub(crate) fn invalid_configuration(message: &str) -> StaticClusterRoutingError {
    StaticClusterRoutingError::InvalidConfiguration(message.to_owned())
}

#[derive(Debug)]
pub enum StaticClusterRoutingError {
    InvalidConfiguration(String),
    InvalidOperationsResponse { node_id: u64, reason: String },
    NoWriteReadyLeader,
    MultipleWriteReadyLeaders(Vec<u64>),
    Client(ClientError),
}

impl fmt::Display for StaticClusterRoutingError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfiguration(reason) => {
                write!(
                    formatter,
                    "invalid static cluster router configuration: {reason}"
                )
            }
            Self::InvalidOperationsResponse { node_id, reason } => {
                write!(
                    formatter,
                    "invalid operations-v1 response from node {node_id}: {reason}"
                )
            }
            Self::NoWriteReadyLeader => {
                formatter.write_str("static cluster has no observed write-ready leader")
            }
            Self::MultipleWriteReadyLeaders(node_ids) => {
                write!(
                    formatter,
                    "static cluster reported multiple write-ready leaders: {node_ids:?}"
                )
            }
            Self::Client(error) => error.fmt(formatter),
        }
    }
}

impl Error for StaticClusterRoutingError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Client(error) => Some(error),
            Self::InvalidConfiguration(_)
            | Self::InvalidOperationsResponse { .. }
            | Self::NoWriteReadyLeader
            | Self::MultipleWriteReadyLeaders(_) => None,
        }
    }
}

impl From<ClientError> for StaticClusterRoutingError {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

/// Require exactly one write-ready node.
pub(crate) fn unique_leader(
    ready: &[StaticClusterNode],
) -> Result<StaticClusterNode, StaticClusterRoutingError> {
    match ready {
        [leader] => Ok(*leader),
        [] => Err(StaticClusterRoutingError::NoWriteReadyLeader),
        _ => Err(StaticClusterRoutingError::MultipleWriteReadyLeaders(
            ready.iter().map(|node| node.node_id).collect(),
        )),
    }
}

/// Classify one probe: an unreachable endpoint is not ready, a malformed one is an error.
pub(crate) fn readiness(
    node: StaticClusterNode,
    response: Result<Vec<u8>, ClientError>,
) -> Result<bool, StaticClusterRoutingError> {
    let invalid = |reason: String| StaticClusterRoutingError::InvalidOperationsResponse {
        node_id: node.node_id,
        reason,
    };
    let frame = match response {
        Ok(frame) => frame,
        Err(ClientError::Transport(_)) => return Ok(false),
        Err(error) => return Err(invalid(error.to_string())),
    };
    let value = serde_json::from_slice::<Value>(&frame)
        .map_err(|error| invalid(format!("invalid JSON: {error}")))?;
    if value["schema_version"] != OPERATIONS_SCHEMA_VERSION || value["operation"] != "readiness" {
        return Err(invalid("schema_version/operation mismatch".to_owned()));
    }
    let write_ready = value["write_ready"]
        .as_bool()
        .ok_or_else(|| invalid("write_ready must be boolean".to_owned()))?;
    if !write_ready {
        return Ok(false);
    }
    if value["live"] != true || value["reason"] != "ready" || value["maintenance_authority"] != true
    {
        return Err(invalid(
            "write-ready response lacked live/ready/maintenance authority".to_owned(),
        ));
    }
    let consensus = &value["consensus"];
    if consensus["status"] != "ready" || consensus["write_ready"] != true {
        return Err(invalid(
            "write-ready response had non-ready consensus".to_owned(),
        ));
    }
    let reported_node = &consensus["progress"]["node_id"];
    let current_leader = &consensus["progress"]["current_leader"];
    if *reported_node != node.node_id || *current_leader != node.node_id {
        return Err(invalid(format!(
            "write-ready identity mismatch: configured={}, reported={reported_node}, current_leader={current_leader}",
            node.node_id
        )));
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::io;
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr, TcpListener};
    use std::thread::{self, JoinHandle};
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::{StaticClusterNode, StaticClusterRouterConfig, StaticClusterRoutingError};
    use crate::AsyncStaticClusterRouter;

    fn start_operations_response(
        value: Value,
    ) -> io::Result<(SocketAddr, JoinHandle<io::Result<()>>)> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let address = listener.local_addr()?;
        let thread = thread::spawn(move || -> io::Result<()> {
            let (mut stream, _) = listener.accept()?;
            stream.set_read_timeout(Some(Duration::from_secs(1)))?;
            let mut request = [0_u8; 128];
            let read = stream.read(&mut request)?;
            assert!(request[..read].ends_with(b"\n"));
            let mut response = serde_json::to_vec(&value).map_err(io::Error::other)?;
            response.push(b'\n');
            stream.write_all(&response)?;
            Ok(())
        });
        Ok((address, thread))
    }

    fn unused_address() -> io::Result<SocketAddr> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let address = listener.local_addr()?;
        drop(listener);
        Ok(address)
    }

    fn join_operations_thread(thread: JoinHandle<io::Result<()>>) -> io::Result<()> {
        match thread.join() {
            Ok(result) => result,
            Err(_) => Err(io::Error::other("operations test thread panicked")),
        }
    }

    fn response(node_id: u64, ready: bool) -> Value {
        if !ready {
            return json!({
                "schema_version": 1,
                "operation": "readiness",
                "live": true,
                "write_ready": false,
                "reason": "follower",
                "maintenance_authority": false,
                "consensus": {"status": "follower", "write_ready": false, "progress": null}
            });
        }
        json!({
            "schema_version": 1,
            "operation": "readiness",
            "live": true,
            "write_ready": true,
            "reason": "ready",
            "maintenance_authority": true,
            "consensus": {
                "status": "ready",
                "write_ready": true,
                "progress": {"node_id": node_id, "current_leader": node_id}
            }
        })
    }

    fn config(operations: [SocketAddr; 3]) -> StaticClusterRouterConfig {
        let localhost = Ipv4Addr::LOCALHOST;
        StaticClusterRouterConfig {
            nodes: [
                StaticClusterNode {
                    node_id: 1,
                    broker_address: SocketAddr::from((localhost, 18_811)),
                    operations_address: operations[0],
                },
                StaticClusterNode {
                    node_id: 2,
                    broker_address: SocketAddr::from((localhost, 18_812)),
                    operations_address: operations[1],
                },
                StaticClusterNode {
                    node_id: 3,
                    broker_address: SocketAddr::from((localhost, 18_813)),
                    operations_address: operations[2],
                },
            ],
            ..StaticClusterRouterConfig::default()
        }
    }

    #[tokio::test]
    async fn discovery_accepts_one_verified_ready_node_with_one_unavailable_peer()
    -> Result<(), Box<dyn Error>> {
        let unavailable = unused_address()?;
        let (ops_two, two) = start_operations_response(response(2, true))?;
        let (ops_three, three) = start_operations_response(response(3, false))?;
        let router = AsyncStaticClusterRouter::new(config([unavailable, ops_two, ops_three]))?;
        let leader = router.discover_write_leader().await?;
        assert_eq!(leader.node_id, 2);
        join_operations_thread(two)?;
        join_operations_thread(three)?;
        Ok(())
    }

    #[tokio::test]
    async fn discovery_rejects_multiple_ready_nodes() -> Result<(), Box<dyn Error>> {
        let (ops_one, one) = start_operations_response(response(1, true))?;
        let (ops_two, two) = start_operations_response(response(2, true))?;
        let (ops_three, three) = start_operations_response(response(3, false))?;
        let router = AsyncStaticClusterRouter::new(config([ops_one, ops_two, ops_three]))?;
        assert!(matches!(
            router.discover_write_leader().await,
            Err(StaticClusterRoutingError::MultipleWriteReadyLeaders(ref nodes)) if nodes == &[1, 2]
        ));
        join_operations_thread(one)?;
        join_operations_thread(two)?;
        join_operations_thread(three)?;
        Ok(())
    }

    #[tokio::test]
    async fn discovery_rejects_ready_identity_mismatch() -> Result<(), Box<dyn Error>> {
        let (ops_one, one) = start_operations_response(response(2, true))?;
        let ops_two = unused_address()?;
        let ops_three = unused_address()?;
        let router = AsyncStaticClusterRouter::new(config([ops_one, ops_two, ops_three]))?;
        assert!(matches!(
            router.discover_write_leader().await,
            Err(StaticClusterRoutingError::InvalidOperationsResponse { node_id: 1, .. })
        ));
        join_operations_thread(one)?;
        Ok(())
    }

    #[test]
    fn config_rejects_duplicate_node_identity() {
        let mut config = StaticClusterRouterConfig::default();
        config.nodes[1].node_id = config.nodes[0].node_id;
        assert!(matches!(
            AsyncStaticClusterRouter::new(config),
            Err(StaticClusterRoutingError::InvalidConfiguration(_))
        ));
    }
}
