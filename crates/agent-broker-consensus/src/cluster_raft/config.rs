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
const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 100;
// OpenRaft draws the election timeout once at start and checks it every 1.5 heartbeats, so two nodes
// that wait the same number of ticks split every vote. Keep the ranges more than one tick apart.
const LOWEST_ELECTION_TIMEOUT_MIN_MS: u64 = 1_500;
const ELECTION_TIMEOUT_RANK_STEP_MS: u64 = 225;
const ELECTION_TIMEOUT_SPREAD_MS: u64 = 50;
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
        // The position in the sorted map, because node IDs can be any positive number.
        let rank = nodes.range(..node_id).count() as u64;
        let election_timeout_min_ms =
            LOWEST_ELECTION_TIMEOUT_MIN_MS + ELECTION_TIMEOUT_RANK_STEP_MS * rank;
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
            election_timeout_min_ms,
            election_timeout_max_ms: election_timeout_min_ms + ELECTION_TIMEOUT_SPREAD_MS,
            heartbeat_interval_ms: DEFAULT_HEARTBEAT_INTERVAL_MS,
        };
        config.validate()?;
        Ok(config)
    }

    /// Test override for snapshot interval, lag threshold, and retained log count.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn with_snapshot_catch_up_policy(
        mut self,
        snapshot_log_interval: u64,
        replication_lag_threshold: u64,
        max_in_snapshot_log_to_keep: u64,
    ) -> Self {
        self.snapshot_log_interval = snapshot_log_interval;
        self.replication_lag_threshold = replication_lag_threshold;
        self.max_in_snapshot_log_to_keep = max_in_snapshot_log_to_keep;
        self
    }

    /// Test override for the post-submit response deadline on identified writes.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn with_identified_write_timeout(mut self, timeout: Duration) -> Self {
        self.identified_write_timeout = timeout;
        self
    }

    /// Test override for `OpenRaft` election and heartbeat intervals, in milliseconds.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn with_raft_timing_ms(
        mut self,
        election_timeout_min: u64,
        election_timeout_max: u64,
        heartbeat_interval: u64,
    ) -> Self {
        self.election_timeout_min_ms = election_timeout_min;
        self.election_timeout_max_ms = election_timeout_max;
        self.heartbeat_interval_ms = heartbeat_interval;
        self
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
            return Err(invalid_topology(
                "cluster Raft node_id must be greater than zero",
            ));
        }
        // Derive the election timeouts again if this check changes.
        if self.nodes.len() != THREE_NODE_CLUSTER_SIZE {
            return Err(invalid_topology(
                "initial Agent Broker cluster topology must contain exactly three nodes",
            ));
        }
        if !self.nodes.contains_key(&self.node_id) {
            return Err(invalid_topology(
                "cluster Raft topology does not contain the local node_id",
            ));
        }
        if self
            .nodes
            .iter()
            .any(|(id, node)| *id == 0 || node.addr.parse::<SocketAddr>().is_err())
        {
            return Err(invalid_topology(
                "cluster Raft node IDs must be positive and advertised addresses must be pre-resolved IP socket addresses",
            ));
        }
        Ok(())
    }
}

fn invalid_topology(message: &'static str) -> BrokerError {
    BrokerError::new(BrokerErrorCode::InvalidRequest, message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::error::Error;
    use std::net::SocketAddr;

    use super::ClusterRaftConfig;
    use crate::cluster_tls::ClusterRaftTlsConfig;

    #[test]
    fn election_timeout_ranges_stay_more_than_a_tick_apart() -> Result<(), Box<dyn Error>> {
        let address = SocketAddr::from(([127, 0, 0, 1], 18_811));
        // The first and last ID are equal modulo 3.
        let node_ids = [2, 7, 101];
        let nodes = BTreeMap::from(node_ids.map(|id| (id, address.to_string())));
        let mut ranges = Vec::new();
        for node_id in node_ids {
            let tls = ClusterRaftTlsConfig::new("unused-tls")?;
            let config =
                ClusterRaftConfig::new(node_id, "unused.redb", address, nodes.clone(), tls, false)?;
            assert!(config.election_timeout_min_ms < config.election_timeout_max_ms);
            ranges.push((
                config.election_timeout_min_ms,
                config.election_timeout_max_ms,
            ));
        }
        for pair in ranges.windows(2) {
            assert!(pair[1].0 >= pair[0].1 + 175, "{ranges:?}");
        }
        Ok(())
    }
}
