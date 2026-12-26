use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use agent_broker_application::{BrokerError, BrokerErrorCode};
use openraft::BasicNode;

use crate::cluster_tls::ClusterRaftTlsConfig;
use crate::raft_type_config::AgentBrokerRaftNodeId;

const DEFAULT_SNAPSHOT_LOG_INTERVAL: u64 = 256;
const DEFAULT_REPLICATION_LAG_THRESHOLD: u64 = 5_000;
const DEFAULT_MAX_IN_SNAPSHOT_LOG_TO_KEEP: u64 = 1_000;
const DEFAULT_IDENTIFIED_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_IDENTIFIED_WRITE_TIMEOUT: Duration = Duration::from_mins(1);
const DEFAULT_RPC_CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_RPC_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_ELECTION_TIMEOUT_MIN_MS: u64 = 1_000;
const DEFAULT_ELECTION_TIMEOUT_MAX_MS: u64 = 2_000;
const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 100;
const THREE_NODE_CLUSTER_SIZE: usize = 3;

/// Durable configuration for one member of the initial three-node Agent Broker Raft cluster.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ClusterRaftConfig {
    pub(super) node_id: AgentBrokerRaftNodeId,
    pub(super) state_path: PathBuf,
    pub(super) raft_bind_addr: SocketAddr,
    pub(super) nodes: BTreeMap<AgentBrokerRaftNodeId, BasicNode>,
    pub(super) tls: ClusterRaftTlsConfig,
    pub(super) bootstrap: bool,
    pub(super) snapshot_log_interval: u64,
    pub(super) replication_lag_threshold: u64,
    pub(super) max_in_snapshot_log_to_keep: u64,
    pub(super) identified_write_timeout: Duration,
    pub(super) rpc_connect_timeout: Duration,
    pub(super) election_timeout_min_ms: u64,
    pub(super) election_timeout_max_ms: u64,
    pub(super) heartbeat_interval_ms: u64,
}

impl ClusterRaftConfig {
    /// Construct one node configuration from the complete initial three-node address map.
    ///
    /// `nodes` maps stable Raft node IDs to pre-resolved IP socket addresses.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when node IDs/addresses are invalid, the local node is missing, or
    /// the initial topology is not exactly three nodes.
    pub fn new(
        node_id: AgentBrokerRaftNodeId,
        state_path: impl Into<PathBuf>,
        raft_bind_addr: SocketAddr,
        nodes: BTreeMap<AgentBrokerRaftNodeId, String>,
        tls: ClusterRaftTlsConfig,
        bootstrap: bool,
    ) -> Result<Self, BrokerError> {
        let nodes = nodes
            .into_iter()
            .map(|(id, address)| (id, BasicNode::new(address)))
            .collect::<BTreeMap<_, _>>();
        let config = Self {
            node_id,
            state_path: state_path.into(),
            raft_bind_addr,
            nodes,
            tls,
            bootstrap,
            snapshot_log_interval: DEFAULT_SNAPSHOT_LOG_INTERVAL,
            replication_lag_threshold: DEFAULT_REPLICATION_LAG_THRESHOLD,
            max_in_snapshot_log_to_keep: DEFAULT_MAX_IN_SNAPSHOT_LOG_TO_KEEP,
            identified_write_timeout: DEFAULT_IDENTIFIED_WRITE_TIMEOUT,
            rpc_connect_timeout: DEFAULT_RPC_CONNECT_TIMEOUT,
            election_timeout_min_ms: DEFAULT_ELECTION_TIMEOUT_MIN_MS,
            election_timeout_max_ms: DEFAULT_ELECTION_TIMEOUT_MAX_MS,
            heartbeat_interval_ms: DEFAULT_HEARTBEAT_INTERVAL_MS,
        };
        config.validate()?;
        Ok(config)
    }

    /// Test/fault-injection override for snapshot interval, lag threshold, and retained log count.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when `snapshot_log_interval` is zero or not below
    /// `replication_lag_threshold`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_snapshot_catch_up_policy(
        mut self,
        snapshot_log_interval: u64,
        replication_lag_threshold: u64,
        max_in_snapshot_log_to_keep: u64,
    ) -> Result<Self, BrokerError> {
        self.snapshot_log_interval = snapshot_log_interval;
        self.replication_lag_threshold = replication_lag_threshold;
        self.max_in_snapshot_log_to_keep = max_in_snapshot_log_to_keep;
        self.validate_snapshot_catch_up_policy()?;
        Ok(self)
    }

    /// Test/fault-injection override for the post-submit response deadline on identified writes.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when `timeout` is zero or exceeds 60 seconds.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_identified_write_timeout(mut self, timeout: Duration) -> Result<Self, BrokerError> {
        self.identified_write_timeout = timeout;
        self.validate_identified_write_timeout()?;
        Ok(self)
    }

    /// Test/fault-injection override for the outbound Raft TCP connect deadline.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when `timeout` is zero or exceeds 30 seconds.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_rpc_connect_timeout(mut self, timeout: Duration) -> Result<Self, BrokerError> {
        self.rpc_connect_timeout = timeout;
        self.validate_rpc_connect_timeout()?;
        Ok(self)
    }

    /// Test/fault-injection override for `OpenRaft` election and heartbeat intervals.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when any duration is below 1ms, overflows `u64` ms, or violates
    /// `heartbeat_interval < election_timeout_min < election_timeout_max`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_raft_timing(
        mut self,
        election_timeout_min: Duration,
        election_timeout_max: Duration,
        heartbeat_interval: Duration,
    ) -> Result<Self, BrokerError> {
        self.election_timeout_min_ms =
            duration_millis_u64(election_timeout_min, "cluster election_timeout_min")?;
        self.election_timeout_max_ms =
            duration_millis_u64(election_timeout_max, "cluster election_timeout_max")?;
        self.heartbeat_interval_ms =
            duration_millis_u64(heartbeat_interval, "cluster heartbeat_interval")?;
        self.validate_raft_timing()?;
        Ok(self)
    }

    #[must_use]
    pub const fn node_id(&self) -> AgentBrokerRaftNodeId {
        self.node_id
    }

    #[must_use]
    pub fn state_path(&self) -> &Path {
        &self.state_path
    }

    fn validate(&self) -> Result<(), BrokerError> {
        if self.node_id == 0 {
            return Err(BrokerError::new(
                BrokerErrorCode::InvalidRequest,
                "cluster Raft node_id must be greater than zero",
            ));
        }
        if self.nodes.len() != THREE_NODE_CLUSTER_SIZE {
            return Err(BrokerError::new(
                BrokerErrorCode::InvalidRequest,
                "initial Agent Broker cluster topology must contain exactly three nodes",
            ));
        }
        if !self.nodes.contains_key(&self.node_id) {
            return Err(BrokerError::new(
                BrokerErrorCode::InvalidRequest,
                "cluster Raft topology does not contain the local node_id",
            ));
        }
        if self
            .nodes
            .iter()
            .any(|(id, node)| *id == 0 || node.addr.parse::<SocketAddr>().is_err())
        {
            return Err(BrokerError::new(
                BrokerErrorCode::InvalidRequest,
                "cluster Raft node IDs must be positive and advertised addresses must be pre-resolved IP socket addresses",
            ));
        }
        self.validate_snapshot_catch_up_policy()?;
        self.validate_identified_write_timeout()?;
        self.validate_rpc_connect_timeout()?;
        self.tls.validate()?;
        self.validate_raft_timing()?;
        Ok(())
    }

    fn validate_snapshot_catch_up_policy(&self) -> Result<(), BrokerError> {
        if self.snapshot_log_interval == 0 {
            return Err(BrokerError::new(
                BrokerErrorCode::InvalidRequest,
                "cluster Raft snapshot log interval must be greater than zero",
            ));
        }
        if self.replication_lag_threshold <= self.snapshot_log_interval {
            return Err(BrokerError::new(
                BrokerErrorCode::InvalidRequest,
                "cluster Raft replication lag threshold must exceed the snapshot log interval",
            ));
        }
        Ok(())
    }

    fn validate_identified_write_timeout(&self) -> Result<(), BrokerError> {
        if self.identified_write_timeout.is_zero()
            || self.identified_write_timeout > MAX_IDENTIFIED_WRITE_TIMEOUT
        {
            return Err(BrokerError::new(
                BrokerErrorCode::InvalidRequest,
                "cluster identified write timeout must be between 1ns and 60s",
            ));
        }
        Ok(())
    }

    fn validate_rpc_connect_timeout(&self) -> Result<(), BrokerError> {
        if self.rpc_connect_timeout.is_zero() || self.rpc_connect_timeout > MAX_RPC_CONNECT_TIMEOUT
        {
            return Err(BrokerError::new(
                BrokerErrorCode::InvalidRequest,
                "cluster Raft RPC connect timeout must be between 1ns and 30s",
            ));
        }
        Ok(())
    }

    fn validate_raft_timing(&self) -> Result<(), BrokerError> {
        if self.election_timeout_min_ms >= self.election_timeout_max_ms {
            return Err(BrokerError::new(
                BrokerErrorCode::InvalidRequest,
                "cluster election_timeout_min must be below election_timeout_max",
            ));
        }
        if self.election_timeout_min_ms <= self.heartbeat_interval_ms {
            return Err(BrokerError::new(
                BrokerErrorCode::InvalidRequest,
                "cluster election_timeout_min must be greater than heartbeat_interval",
            ));
        }
        Ok(())
    }
}

#[cfg(any(test, feature = "test-support"))]
fn duration_millis_u64(duration: Duration, label: &'static str) -> Result<u64, BrokerError> {
    let millis = u64::try_from(duration.as_millis()).map_err(|_| {
        BrokerError::new(
            BrokerErrorCode::InvalidRequest,
            format!("{label} exceeds u64 milliseconds"),
        )
    })?;
    if millis == 0 {
        return Err(BrokerError::new(
            BrokerErrorCode::InvalidRequest,
            format!("{label} must be at least one millisecond"),
        ));
    }
    Ok(millis)
}
