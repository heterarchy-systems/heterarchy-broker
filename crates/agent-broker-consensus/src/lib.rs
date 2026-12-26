#![forbid(unsafe_code)]
//! Standalone and replicated commit paths for the Agent Broker state machine.

mod cluster_diagnostics;
mod cluster_raft;
mod cluster_tls;
mod cluster_transport;
#[cfg(any(test, feature = "test-support"))]
mod one_node_network;
#[cfg(any(test, feature = "test-support"))]
mod one_node_raft;
mod raft_log_storage;
mod raft_observation;
mod raft_persistence;
mod raft_state_machine;
mod raft_type_config;
mod replicated_command;
mod replicated_proposal;
mod replicated_response;
mod standalone;

pub(crate) const MAX_COMMAND_SESSIONS: usize = 4_096;

pub use cluster_raft::{
    ClusterRaftConfig, ClusterRaftConsensusAdapter, ClusterRaftObserver, ClusterRaftProgress,
    ClusterRaftReadiness, ClusterRaftReadinessStatus,
};
pub use cluster_tls::ClusterRaftTlsConfig;
pub use cluster_transport::{is_accept_resource_exhaustion, is_retryable_accept_error};
#[cfg(any(test, feature = "test-support"))]
pub use one_node_raft::{OneNodeRaftConfig, OneNodeRaftConsensusAdapter, OneNodeRaftProgress};
pub use raft_type_config::{AgentBrokerRaftNodeId, AgentBrokerRaftTypeConfig};
pub use replicated_command::{ReplicatedBrokerCommandV1, ReplicatedCommandError};
pub use replicated_proposal::{ReplicatedBrokerProposalV1, ReplicatedCommandIdentityV1};
pub use replicated_response::{
    ReplicatedBrokerMutationResultV1, ReplicatedBrokerResponseV1, ReplicatedResponseError,
};
pub use standalone::StandaloneConsensusAdapter;
