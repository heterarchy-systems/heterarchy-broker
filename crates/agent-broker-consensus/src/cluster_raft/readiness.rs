use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender, TrySendError};
use std::time::Instant;

use agent_broker_domain::{Revision, Term};

use crate::raft_type_config::AgentBrokerRaftNodeId;

use super::DEFAULT_READINESS_PROBE_TIMEOUT;
use super::controller::ControllerRequest;

/// Observable replicated progress for one Agent Broker cluster member.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ClusterRaftProgress {
    pub node_id: AgentBrokerRaftNodeId,
    pub raft_rpc_addr: SocketAddr,
    pub raft_rpc_queued_connections: usize,
    pub raft_rpc_active_connections: usize,
    pub raft_term: u64,
    pub last_log_index: Option<u64>,
    pub committed_index: Option<u64>,
    pub applied_index: Option<u64>,
    pub snapshot_index: Option<u64>,
    pub purged_index: Option<u64>,
    pub broker_term: Term,
    pub broker_revision: Revision,
    pub current_leader: Option<AgentBrokerRaftNodeId>,
    pub voters: BTreeSet<AgentBrokerRaftNodeId>,
    pub learners: BTreeSet<AgentBrokerRaftNodeId>,
}

/// Fail-closed consensus readiness classification for one cluster member.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum ClusterRaftReadinessStatus {
    /// The local node is current leader and `OpenRaft` confirmed current-term quorum authority.
    Ready,
    /// The local node observes another node as leader.
    Follower,
    /// The local node does not currently observe a leader.
    NoLeader,
    /// The local node still appeared to be leader locally, but quorum confirmation failed.
    QuorumUnavailable,
    /// The local consensus adapter entered its fail-stop state.
    ConsensusFailStopped,
    /// The consensus controller is no longer reachable.
    ConsensusUnavailable,
    /// The bounded consensus control queue could not accept an observation request.
    ObservationSaturated,
    /// The bounded readiness deadline elapsed before a definitive observation completed.
    ProbeTimedOut,
}

impl ClusterRaftReadinessStatus {
    /// Stable machine-readable reason string for operations surfaces.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Follower => "follower",
            Self::NoLeader => "no_leader",
            Self::QuorumUnavailable => "quorum_unavailable",
            Self::ConsensusFailStopped => "consensus_fail_stopped",
            Self::ConsensusUnavailable => "consensus_unavailable",
            Self::ObservationSaturated => "observation_saturated",
            Self::ProbeTimedOut => "probe_timed_out",
        }
    }
}

/// Bounded read-only consensus readiness observation.
///
/// States that carry authoritative progress always require it at the type level, making illegal
/// combinations such as `Ready` without progress unrepresentable.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ClusterRaftReadiness {
    /// The local node is current leader and `OpenRaft` confirmed current-term quorum authority.
    Ready(ClusterRaftProgress),
    /// The local node observes another node as leader.
    Follower(ClusterRaftProgress),
    /// The local node does not currently observe a leader.
    NoLeader(ClusterRaftProgress),
    /// The local node still appeared to be leader locally, but quorum confirmation failed.
    QuorumUnavailable(ClusterRaftProgress),
    /// The local consensus adapter entered its fail-stop state.
    ConsensusFailStopped(Option<ClusterRaftProgress>),
    /// The bounded readiness deadline elapsed before a definitive observation completed.
    ProbeTimedOut(Option<ClusterRaftProgress>),
    /// The consensus controller is no longer reachable.
    ConsensusUnavailable,
    /// The bounded consensus control queue could not accept an observation request.
    ObservationSaturated,
}

impl ClusterRaftReadiness {
    /// Return the stable status discriminant for this readiness observation.
    #[must_use]
    pub const fn status(&self) -> ClusterRaftReadinessStatus {
        match self {
            Self::Ready(_) => ClusterRaftReadinessStatus::Ready,
            Self::Follower(_) => ClusterRaftReadinessStatus::Follower,
            Self::NoLeader(_) => ClusterRaftReadinessStatus::NoLeader,
            Self::QuorumUnavailable(_) => ClusterRaftReadinessStatus::QuorumUnavailable,
            Self::ConsensusFailStopped(_) => ClusterRaftReadinessStatus::ConsensusFailStopped,
            Self::ConsensusUnavailable => ClusterRaftReadinessStatus::ConsensusUnavailable,
            Self::ObservationSaturated => ClusterRaftReadinessStatus::ObservationSaturated,
            Self::ProbeTimedOut(_) => ClusterRaftReadinessStatus::ProbeTimedOut,
        }
    }

    /// Borrow the progress snapshot attached to this observation, when available.
    #[must_use]
    pub const fn progress(&self) -> Option<&ClusterRaftProgress> {
        match self {
            Self::Ready(progress)
            | Self::Follower(progress)
            | Self::NoLeader(progress)
            | Self::QuorumUnavailable(progress) => Some(progress),
            Self::ConsensusFailStopped(progress) | Self::ProbeTimedOut(progress) => {
                progress.as_ref()
            }
            Self::ConsensusUnavailable | Self::ObservationSaturated => None,
        }
    }

    /// Whether this observation proves current leader write-readiness.
    #[must_use]
    pub const fn is_write_ready(&self) -> bool {
        matches!(self, Self::Ready(_))
    }

    pub(super) fn non_leader(progress: ClusterRaftProgress) -> Self {
        if progress.current_leader.is_some() {
            Self::Follower(progress)
        } else {
            Self::NoLeader(progress)
        }
    }
}

/// Cloneable read-only observation handle for one cluster consensus controller.
#[derive(Clone)]
pub struct ClusterRaftObserver {
    pub(super) requests: SyncSender<ControllerRequest>,
    pub(super) fail_stopped: Arc<AtomicBool>,
}

impl std::fmt::Debug for ClusterRaftObserver {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClusterRaftObserver")
            .field("fail_stopped", &self.fail_stopped.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl ClusterRaftObserver {
    /// Perform one fail-closed bounded write-readiness observation.
    ///
    /// This never proposes Broker business state. Leaders are considered ready only after
    /// `OpenRaft::ensure_linearizable` confirms current-term quorum authority.
    #[must_use]
    pub fn readiness(&self) -> ClusterRaftReadiness {
        if self.fail_stopped.load(Ordering::Acquire) {
            return ClusterRaftReadiness::ConsensusFailStopped(None);
        }
        let (reply, receiver) = mpsc::sync_channel(1);
        let deadline = Instant::now() + DEFAULT_READINESS_PROBE_TIMEOUT;
        match self
            .requests
            .try_send(ControllerRequest::Readiness { deadline, reply })
        {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                return ClusterRaftReadiness::ObservationSaturated;
            }
            Err(TrySendError::Disconnected(_)) => {
                return ClusterRaftReadiness::ConsensusUnavailable;
            }
        }
        match receiver.recv_timeout(DEFAULT_READINESS_PROBE_TIMEOUT) {
            Ok(readiness) => {
                if readiness.status() == ClusterRaftReadinessStatus::ConsensusFailStopped {
                    self.fail_stopped.store(true, Ordering::Release);
                }
                readiness
            }
            Err(RecvTimeoutError::Timeout) => ClusterRaftReadiness::ProbeTimedOut(None),
            Err(RecvTimeoutError::Disconnected) => ClusterRaftReadiness::ConsensusUnavailable,
        }
    }
}
