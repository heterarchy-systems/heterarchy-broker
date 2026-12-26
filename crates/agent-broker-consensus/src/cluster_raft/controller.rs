use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, SyncSender};
use std::time::{Duration, Instant};

use agent_broker_application::{
    BrokerError, BrokerErrorCode, CommandIdentity, CommandSessionId, CommandSessionOwnerStatus,
    SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_domain::commands::{AdvanceTermCommand, BrokerCommand};
use agent_broker_domain::results::BrokerMutationResult;
use agent_broker_domain::{ConsumerGroupDirectory, Term};
use openraft::error::{CheckIsLeaderError, RaftError};
use openraft::raft::Raft;
use openraft::{BasicNode, Config, SnapshotPolicy};

use crate::cluster_transport::{RaftRpcServerHandle, TcpRaftNetworkFactory, start_raft_rpc_server};
use crate::raft_log_storage::AgentBrokerRaftLogStorage;
use crate::raft_observation::RaftBrokerObservation;
use crate::raft_persistence::RedbRaftPersistence;
use crate::raft_state_machine::AgentBrokerRaftStateMachine;
use crate::raft_type_config::{AgentBrokerRaftNodeId, AgentBrokerRaftTypeConfig};
use crate::{ReplicatedBrokerCommandV1, ReplicatedBrokerProposalV1, ReplicatedBrokerResponseV1};

use super::config::ClusterRaftConfig;
use super::readiness::{ClusterRaftProgress, ClusterRaftReadiness};

const INITIAL_LEADER_WAIT: Duration = Duration::from_millis(750);
const CLUSTER_BOOTSTRAP_WAIT: Duration = Duration::from_secs(15);
const LEADER_POLL_INTERVAL: Duration = Duration::from_millis(20);

pub(super) enum ControllerRequest {
    Propose {
        command: BrokerCommand,
        reply: SyncSender<Result<BrokerMutationResult, BrokerError>>,
    },
    ProposeIdentified {
        identity: CommandIdentity,
        command: BrokerCommand,
        reply: SyncSender<Result<BrokerMutationResult, BrokerError>>,
    },
    AcquireCommandSessionOwner {
        session_id: CommandSessionId,
        expected_owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
        reply: SyncSender<Result<SessionOwnerEpoch, BrokerError>>,
    },
    Progress {
        reply: SyncSender<Result<ClusterRaftProgress, BrokerError>>,
    },
    Readiness {
        deadline: Instant,
        reply: SyncSender<ClusterRaftReadiness>,
    },
    GroupDirectory {
        deadline: Instant,
        reply: SyncSender<Result<ConsumerGroupDirectory, BrokerError>>,
    },
    CommandSessionOwnerStatus {
        session_id: CommandSessionId,
        deadline: Instant,
        reply: SyncSender<Result<CommandSessionOwnerStatus, BrokerError>>,
    },
    Shutdown {
        reply: SyncSender<Result<(), BrokerError>>,
    },
}

struct RunningClusterRaft {
    node_id: AgentBrokerRaftNodeId,
    raft: Raft<AgentBrokerRaftTypeConfig>,
    observation: Arc<RaftBrokerObservation>,
    rpc_server: RaftRpcServerHandle,
    identified_write_timeout: Duration,
}

pub(super) fn run_controller(
    config: ClusterRaftConfig,
    receiver: &Receiver<ControllerRequest>,
    startup_sender: &SyncSender<Result<ClusterRaftProgress, BrokerError>>,
    observation: Arc<RaftBrokerObservation>,
) {
    let mut diagnostics = crate::cluster_diagnostics::Diagnostics::new(config.node_id());
    let mut output = crate::cluster_diagnostics::enqueue;
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .thread_name(format!("agent-broker-cluster-runtime-{}", config.node_id()))
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            diagnostics.startup_failure(BrokerErrorCode::InternalError, &mut output);
            let _send_result = startup_sender.send(Err(BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("failed to build cluster Raft Tokio runtime: {error}"),
            )));
            return;
        }
    };
    let bootstrap_nodes = config.bootstrap.then(|| config.nodes.clone());
    let running = match runtime.block_on(RunningClusterRaft::open(config, observation)) {
        Ok(running) => running,
        Err(error) => {
            diagnostics.startup_failure(error.code(), &mut output);
            let _send_result = startup_sender.send(Err(error));
            return;
        }
    };
    let startup = runtime.block_on(running.converge(bootstrap_nodes.as_ref()));
    diagnostics.startup(&startup, &mut output);
    if startup.is_err() {
        // The RPC listener and Raft engine are already running and must not outlive a failed start.
        diagnostics.shutdown(&running.stop(&runtime), &mut output);
        let _send_result = startup_sender.send(startup);
        return;
    }
    if startup_sender.send(startup).is_err() {
        diagnostics.shutdown(&running.stop(&runtime), &mut output);
        return;
    }
    while let Ok(request) = receiver.recv() {
        match request {
            ControllerRequest::Propose { command, reply } => {
                let _ = reply.send(runtime.block_on(running.propose(command)));
            }
            ControllerRequest::ProposeIdentified {
                identity,
                command,
                reply,
            } => {
                let _ = reply.send(runtime.block_on(running.propose_identified(identity, command)));
            }
            ControllerRequest::AcquireCommandSessionOwner {
                session_id,
                expected_owner_epoch,
                owner_instance_id,
                reply,
            } => {
                let _ = reply.send(runtime.block_on(running.acquire_command_session_owner(
                    session_id,
                    expected_owner_epoch,
                    owner_instance_id,
                )));
            }
            ControllerRequest::Progress { reply } => {
                let result = runtime.block_on(running.progress());
                if let Ok(progress) = &result {
                    diagnostics.progress(progress, &mut output);
                }
                let _ = reply.send(result);
            }
            ControllerRequest::Readiness { deadline, reply } => {
                let result = if Instant::now() >= deadline {
                    ClusterRaftReadiness::ProbeTimedOut(None)
                } else {
                    runtime.block_on(running.readiness(deadline))
                };
                diagnostics.readiness(&result, &mut output);
                let _ = reply.send(result);
            }
            ControllerRequest::GroupDirectory { deadline, reply } => {
                let _ = reply.send(runtime.block_on(running.group_directory(deadline)));
            }
            ControllerRequest::CommandSessionOwnerStatus {
                session_id,
                deadline,
                reply,
            } => {
                let _ = reply.send(
                    runtime.block_on(running.command_session_owner_status(&session_id, deadline)),
                );
            }
            ControllerRequest::Shutdown { reply } => {
                let result = running.stop(&runtime);
                diagnostics.shutdown(&result, &mut output);
                let _ = reply.send(result);
                return;
            }
        }
    }
    diagnostics.shutdown(&running.stop(&runtime), &mut output);
}

impl RunningClusterRaft {
    async fn open(
        config: ClusterRaftConfig,
        observation: Arc<RaftBrokerObservation>,
    ) -> Result<Self, BrokerError> {
        let persistence = RedbRaftPersistence::open(config.state_path()).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::PersistenceError,
                format!("failed to open cluster Raft redb store: {error}"),
            )
        })?;
        let log_store = AgentBrokerRaftLogStorage::new(persistence.clone());
        let state_machine =
            AgentBrokerRaftStateMachine::load(persistence, Arc::clone(&observation))
                .await
                .map_err(raft_storage_error)?;
        let raft_config = Config {
            cluster_name: "agent-broker-cluster".to_owned(),
            election_timeout_min: config.election_timeout_min_ms,
            election_timeout_max: config.election_timeout_max_ms,
            heartbeat_interval: config.heartbeat_interval_ms,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(config.snapshot_log_interval),
            replication_lag_threshold: config.replication_lag_threshold,
            max_in_snapshot_log_to_keep: config.max_in_snapshot_log_to_keep,
            ..Config::default()
        }
        .validate()
        .map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("invalid cluster Raft configuration: {error}"),
            )
        })?;
        let tls = Arc::new(
            config
                .tls
                .load(config.node_id, config.nodes.keys().copied())?,
        );
        let raft = Raft::new(
            config.node_id,
            Arc::new(raft_config),
            TcpRaftNetworkFactory {
                source_node_id: config.node_id,
                tls: Arc::clone(&tls),
            },
            log_store,
            state_machine,
        )
        .await
        .map_err(raft_fatal_error)?;
        let rpc_server =
            start_raft_rpc_server(&raft, config.raft_bind_addr, &tls).map_err(|error| {
                BrokerError::new(
                    BrokerErrorCode::TransportError,
                    format!("failed to bind cluster Raft RPC listener: {error}"),
                )
            })?;
        Ok(Self {
            node_id: config.node_id,
            raft,
            observation,
            rpc_server,
            identified_write_timeout: config.identified_write_timeout,
        })
    }

    /// Bootstrap membership when requested, catch up on committed entries, fence the term, and report
    /// the resulting progress.
    async fn converge(
        &self,
        bootstrap_nodes: Option<&BTreeMap<AgentBrokerRaftNodeId, BasicNode>>,
    ) -> Result<ClusterRaftProgress, BrokerError> {
        if let Some(nodes) = bootstrap_nodes {
            self.bootstrap(nodes).await?;
        }
        self.wait_until_committed_is_applied().await?;
        if self.raft.current_leader().await == Some(self.node_id) {
            self.sync_broker_term_to_raft(CLUSTER_BOOTSTRAP_WAIT)
                .await?;
        }
        self.progress().await
    }

    async fn bootstrap(
        &self,
        nodes: &BTreeMap<AgentBrokerRaftNodeId, BasicNode>,
    ) -> Result<(), BrokerError> {
        let desired_voters = nodes.keys().copied().collect::<BTreeSet<_>>();
        let initialized = self.raft.is_initialized().await.map_err(raft_fatal_error)?;
        if initialized && membership_converged(&self.raft, &desired_voters) {
            return Ok(());
        }
        if !initialized {
            let local_node = nodes.get(&self.node_id).cloned().ok_or_else(|| {
                BrokerError::new(
                    BrokerErrorCode::InvalidRequest,
                    "bootstrap topology is missing the local node",
                )
            })?;
            self.raft
                .initialize(BTreeMap::from([(self.node_id, local_node)]))
                .await
                .map_err(|error| raft_engine_error("initialize bootstrap node", error))?;
        }
        ensure_local_leader(&self.raft, self.node_id).await?;
        if membership_converged(&self.raft, &desired_voters) {
            return Ok(());
        }
        for (&node_id, node) in nodes {
            if node_id == self.node_id || current_members(&self.raft).contains(&node_id) {
                continue;
            }
            self.raft
                .add_learner(node_id, node.clone(), false)
                .await
                .map_err(|error| raft_engine_error("add cluster learner", error))?;
        }
        let deadline = tokio::time::Instant::now() + CLUSTER_BOOTSTRAP_WAIT;
        converge_voters(&self.raft, desired_voters, deadline).await
    }

    async fn ensure_leader_and_sync_term(&self) -> Result<(), BrokerError> {
        let leader = self.raft.current_leader().await;
        if leader != Some(self.node_id) {
            return Err(not_leader_error(self.node_id, leader));
        }
        self.sync_broker_term_to_raft(self.identified_write_timeout)
            .await
    }

    async fn propose(&self, command: BrokerCommand) -> Result<BrokerMutationResult, BrokerError> {
        self.ensure_leader_and_sync_term().await?;
        let proposal = ReplicatedBrokerProposalV1::legacy(encode_command(command)?);
        decode_response(
            self.write(proposal, "client_write", self.identified_write_timeout)
                .await?,
        )?
    }

    async fn write(
        &self,
        proposal: ReplicatedBrokerProposalV1,
        operation: &'static str,
        timeout: Duration,
    ) -> Result<ReplicatedBrokerResponseV1, BrokerError> {
        let write = self
            .raft
            .client_write::<tokio::sync::oneshot::error::RecvError>(proposal);
        match tokio::time::timeout(timeout, write).await {
            Ok(result) => result
                .map(|response| response.data)
                .map_err(|error| raft_engine_error(operation, error)),
            Err(_elapsed) => Err(BrokerError::new(
                BrokerErrorCode::CommitOutcomeUnknown,
                format!("cluster Raft {operation} deadline elapsed after submission"),
            )),
        }
    }

    async fn propose_identified(
        &self,
        identity: CommandIdentity,
        command: BrokerCommand,
    ) -> Result<BrokerMutationResult, BrokerError> {
        self.ensure_leader_and_sync_term().await?;
        let proposal = ReplicatedBrokerProposalV1::identified(&identity, encode_command(command)?);
        let receiver = self
            .raft
            .client_write_ff(proposal)
            .await
            .map_err(raft_fatal_error)?;
        let response = match tokio::time::timeout(self.identified_write_timeout, receiver).await {
            Err(_) => {
                return Err(BrokerError::new(
                    BrokerErrorCode::CommitOutcomeUnknown,
                    format!(
                        "identified mutation response deadline elapsed after submission: session={} sequence={}",
                        identity.session_id(),
                        identity.sequence().get()
                    ),
                ));
            }
            Ok(Err(error)) => {
                return Err(raft_engine_error("identified client_write response", error));
            }
            Ok(Ok(result)) => {
                result.map_err(|error| raft_engine_error("identified client_write", error))?
            }
        };
        decode_response(response.data)?
    }

    async fn acquire_command_session_owner(
        &self,
        session_id: CommandSessionId,
        expected_owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<SessionOwnerEpoch, BrokerError> {
        self.ensure_leader_and_sync_term().await?;
        let proposal = ReplicatedBrokerProposalV1::legacy(
            ReplicatedBrokerCommandV1::AcquireCommandSessionOwner {
                session_id: session_id.as_str().to_owned(),
                expected_owner_epoch: expected_owner_epoch.get(),
                owner_instance_id: owner_instance_id.as_str().to_owned(),
            },
        );
        let response = self
            .write(
                proposal,
                "command-session owner acquisition",
                self.identified_write_timeout,
            )
            .await?;
        match response {
            ReplicatedBrokerResponseV1::SessionOwnerAcquired { owner_epoch } => {
                SessionOwnerEpoch::new(owner_epoch).map_err(|error| {
                    BrokerError::new(
                        BrokerErrorCode::InternalError,
                        format!("committed command-session owner epoch was invalid: {error}"),
                    )
                })
            }
            ReplicatedBrokerResponseV1::ApplicationError(error) => Err(error.into()),
            other => Err(BrokerError::new(
                BrokerErrorCode::InternalError,
                format!(
                    "command-session owner acquisition returned unexpected response: {other:?}"
                ),
            )),
        }
    }

    async fn finish_joint_membership(&self) {
        let target = match self
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .get_joint_config()
            .as_slice()
        {
            [_, target] => target.clone(),
            _ => return,
        };
        // A leader lost after the joint entry leaves the cluster needing node 1 for every quorum.
        let _retried_by_next_write = tokio::time::timeout(
            self.identified_write_timeout,
            self.raft.change_membership(target, false),
        )
        .await;
    }

    async fn sync_broker_term_to_raft(&self, timeout: Duration) -> Result<(), BrokerError> {
        self.finish_joint_membership().await;
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            // Read before the Raft term: a term applied between the reads must not look like Raft
            // falling behind.
            let broker_term = self.observation.term();
            let raft_term = self.current_raft_term().await?;
            if raft_term < broker_term.get() {
                return Err(BrokerError::new(
                    BrokerErrorCode::PersistenceError,
                    format!(
                        "cluster Raft term {raft_term} is behind committed Broker term {}",
                        broker_term.get()
                    ),
                ));
            }
            if raft_term == broker_term.get() {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match self.advance_term(broker_term, raft_term, remaining).await? {
                Ok(BrokerMutationResult::TermAdvanced(_)) => return Ok(()),
                Ok(other) => {
                    return Err(BrokerError::new(
                        BrokerErrorCode::InternalError,
                        format!(
                            "cluster term synchronization returned unexpected result: {other:?}"
                        ),
                    ));
                }
                // An earlier synchronization that outlived its deadline has committed first.
                Err(_) if self.observation.term() != broker_term => {}
                Err(error) => {
                    return Err(BrokerError::new(
                        BrokerErrorCode::InternalError,
                        format!("cluster term synchronization was rejected: {error}"),
                    ));
                }
            }
        }
    }

    async fn advance_term(
        &self,
        expected_term: Term,
        raft_term: u64,
        timeout: Duration,
    ) -> Result<Result<BrokerMutationResult, BrokerError>, BrokerError> {
        let new_term = Term::new(raft_term).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("cluster Raft produced invalid Broker fencing term: {error}"),
            )
        })?;
        let command = encode_command(BrokerCommand::AdvanceTerm(AdvanceTermCommand {
            expected_term,
            new_term,
        }))?;
        let proposal = ReplicatedBrokerProposalV1::legacy(command);
        let response = self
            .write(proposal, "term synchronization", timeout)
            .await
            // The caller's own command was never submitted, so its outcome is not in doubt.
            .map_err(|error| BrokerError::new(BrokerErrorCode::TransportError, error.message()))?;
        decode_response(response)
    }

    async fn readiness(&self, deadline: Instant) -> ClusterRaftReadiness {
        let Ok(initial_progress) = self.progress().await else {
            return ClusterRaftReadiness::ConsensusFailStopped(None);
        };
        if initial_progress.current_leader != Some(self.node_id) {
            return ClusterRaftReadiness::non_leader(initial_progress);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return ClusterRaftReadiness::ProbeTimedOut(Some(initial_progress));
        }
        match tokio::time::timeout(remaining, self.raft.ensure_linearizable()).await {
            Err(_) => ClusterRaftReadiness::ProbeTimedOut(Some(initial_progress)),
            Ok(Ok(_read_log_id)) => match self.progress().await {
                Ok(progress) if progress.current_leader == Some(self.node_id) => {
                    ClusterRaftReadiness::Ready(progress)
                }
                Ok(progress) => ClusterRaftReadiness::non_leader(progress),
                Err(_) => ClusterRaftReadiness::ConsensusFailStopped(None),
            },
            Ok(Err(RaftError::APIError(CheckIsLeaderError::QuorumNotEnough(_)))) => {
                ClusterRaftReadiness::QuorumUnavailable(initial_progress)
            }
            Ok(Err(RaftError::APIError(CheckIsLeaderError::ForwardToLeader(_)))) => {
                match self.progress().await {
                    Ok(progress) => ClusterRaftReadiness::non_leader(progress),
                    Err(_) => ClusterRaftReadiness::ConsensusFailStopped(None),
                }
            }
            Ok(Err(RaftError::Fatal(_))) => {
                ClusterRaftReadiness::ConsensusFailStopped(Some(initial_progress))
            }
        }
    }

    async fn group_directory(
        &self,
        deadline: Instant,
    ) -> Result<ConsumerGroupDirectory, BrokerError> {
        let readiness = self.readiness(deadline).await;
        if readiness.is_write_ready() {
            return Ok(self.observation.group_directory());
        }
        Err(BrokerError::new(
            BrokerErrorCode::TransportError,
            format!(
                "Consumer Group directory read is unavailable: {}",
                readiness.status().as_str()
            ),
        ))
    }

    async fn command_session_owner_status(
        &self,
        session_id: &CommandSessionId,
        deadline: Instant,
    ) -> Result<CommandSessionOwnerStatus, BrokerError> {
        let readiness = self.readiness(deadline).await;
        if !readiness.is_write_ready() {
            return Err(BrokerError::new(
                BrokerErrorCode::TransportError,
                format!(
                    "command-session owner status read is unavailable: {}",
                    readiness.status().as_str()
                ),
            ));
        }
        // `ensure_linearizable` inside `readiness` waits for the applied index to reach the
        // quorum-confirmed read log id, so one projection read cannot mix two applied states.
        Ok(self.observation.session_owner_status(session_id))
    }

    async fn progress(&self) -> Result<ClusterRaftProgress, BrokerError> {
        let metrics = self.raft.metrics().borrow().clone();
        let committed_index = self.committed_index().await?;
        let membership = metrics.membership_config.membership();
        Ok(ClusterRaftProgress {
            node_id: self.node_id,
            raft_rpc_addr: self.rpc_server.local_addr(),
            raft_rpc_queued_connections: self.rpc_server.queued_connections(),
            raft_rpc_active_connections: self.rpc_server.active_connections(),
            raft_term: metrics.current_term,
            last_log_index: metrics.last_log_index,
            committed_index,
            applied_index: self.observation.applied_index(),
            snapshot_index: metrics.snapshot.map(|log_id| log_id.index),
            purged_index: metrics.purged.map(|log_id| log_id.index),
            broker_term: self.observation.term(),
            broker_revision: self.observation.revision(),
            current_leader: metrics.current_leader,
            voters: membership.voter_ids().collect(),
            #[cfg(any(test, feature = "test-support"))]
            joint: membership.get_joint_config().len() > 1,
            learners: membership.learner_ids().collect(),
        })
    }

    async fn current_raft_term(&self) -> Result<u64, BrokerError> {
        self.raft
            .with_raft_state(|state| state.vote_ref().leader_id.get_term())
            .await
            .map_err(raft_fatal_error)
    }

    async fn committed_index(&self) -> Result<Option<u64>, BrokerError> {
        self.raft
            .with_raft_state(|state| state.committed.map(|log_id| log_id.index))
            .await
            .map_err(raft_fatal_error)
    }

    async fn wait_until_committed_is_applied(&self) -> Result<(), BrokerError> {
        let Some(committed_index) = self.committed_index().await? else {
            return Ok(());
        };
        let deadline = tokio::time::Instant::now() + CLUSTER_BOOTSTRAP_WAIT;
        loop {
            if self
                .observation
                .applied_index()
                .is_some_and(|applied| applied >= committed_index)
            {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(BrokerError::new(
                    BrokerErrorCode::PersistenceError,
                    "cluster Raft committed log was not applied before the startup deadline",
                ));
            }
            tokio::time::sleep(LEADER_POLL_INTERVAL).await;
        }
    }

    /// Stop the RPC listener and the Raft engine, reporting the first failure of the two.
    fn stop(self, runtime: &tokio::runtime::Runtime) -> Result<(), BrokerError> {
        let rpc_server = self.rpc_server.stop().map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::TransportError,
                format!("cluster Raft RPC server shutdown failed: {error}"),
            )
        });
        let engine = runtime.block_on(self.raft.shutdown()).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("cluster Raft shutdown failed: {error}"),
            )
        });
        rpc_server.and(engine)
    }
}

fn encode_command(command: BrokerCommand) -> Result<ReplicatedBrokerCommandV1, BrokerError> {
    ReplicatedBrokerCommandV1::try_from(command).map_err(|error| {
        BrokerError::new(
            BrokerErrorCode::InternalError,
            format!("failed to encode Broker command for cluster Raft: {error}"),
        )
    })
}

fn decode_response(
    response: ReplicatedBrokerResponseV1,
) -> Result<Result<BrokerMutationResult, BrokerError>, BrokerError> {
    response.into_application_result().map_err(|error| {
        BrokerError::new(
            BrokerErrorCode::InternalError,
            format!("failed to decode committed cluster Raft response: {error}"),
        )
    })
}

async fn ensure_local_leader(
    raft: &Raft<AgentBrokerRaftTypeConfig>,
    node_id: AgentBrokerRaftNodeId,
) -> Result<(), BrokerError> {
    if wait_for_leader(raft, node_id, INITIAL_LEADER_WAIT).await {
        return Ok(());
    }
    raft.trigger().elect().await.map_err(raft_fatal_error)?;
    if wait_for_leader(raft, node_id, CLUSTER_BOOTSTRAP_WAIT).await {
        return Ok(());
    }
    Err(BrokerError::new(
        BrokerErrorCode::TransportError,
        format!("cluster bootstrap node {node_id} did not become leader before the deadline"),
    ))
}

async fn wait_for_leader(
    raft: &Raft<AgentBrokerRaftTypeConfig>,
    node_id: AgentBrokerRaftNodeId,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if raft.current_leader().await == Some(node_id) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(LEADER_POLL_INTERVAL).await;
    }
}

/// Returns `Ok` once every desired voter is in the effective membership, even while that change is
/// still joint and uncommitted at `deadline`. Readiness then reports the missing quorum, and a later
/// leader write finishes the change, exactly as after a restart in a joint configuration.
async fn converge_voters(
    raft: &Raft<AgentBrokerRaftTypeConfig>,
    desired_voters: BTreeSet<AgentBrokerRaftNodeId>,
    deadline: tokio::time::Instant,
) -> Result<(), BrokerError> {
    loop {
        if membership_converged(raft, &desired_voters) {
            return Ok(());
        }
        let change = raft.change_membership(desired_voters.clone(), false);
        match tokio::time::timeout_at(deadline, change).await {
            Ok(Err(error)) if tokio::time::Instant::now() >= deadline => {
                return Err(raft_engine_error("change cluster membership", error));
            }
            // Even after success the metrics read above can lag, so never retry in a tight loop.
            Ok(_) => tokio::time::sleep(LEADER_POLL_INTERVAL).await,
            Err(_elapsed) => {}
        }
        if tokio::time::Instant::now() >= deadline && !membership_converged(raft, &desired_voters) {
            return Err(BrokerError::new(
                BrokerErrorCode::TransportError,
                "cluster membership did not converge to three voters before the deadline",
            ));
        }
    }
}

fn membership_converged(
    raft: &Raft<AgentBrokerRaftTypeConfig>,
    desired_voters: &BTreeSet<AgentBrokerRaftNodeId>,
) -> bool {
    raft.metrics()
        .borrow()
        .membership_config
        .membership()
        .voter_ids()
        .eq(desired_voters.iter().copied())
}

fn current_members(raft: &Raft<AgentBrokerRaftTypeConfig>) -> BTreeSet<AgentBrokerRaftNodeId> {
    raft.metrics()
        .borrow()
        .membership_config
        .membership()
        .nodes()
        .map(|(node_id, _node)| *node_id)
        .collect()
}

fn not_leader_error(
    node_id: AgentBrokerRaftNodeId,
    leader: Option<AgentBrokerRaftNodeId>,
) -> BrokerError {
    BrokerError::new(
        BrokerErrorCode::TransportError,
        match leader {
            Some(leader) => {
                format!("cluster node {node_id} is not leader; current leader is {leader}")
            }
            None => format!("cluster node {node_id} is not leader and no current leader is known"),
        },
    )
}

fn raft_storage_error(error: impl std::fmt::Display) -> BrokerError {
    BrokerError::new(
        BrokerErrorCode::PersistenceError,
        format!("cluster Raft storage failed: {error}"),
    )
}

fn raft_fatal_error(error: impl std::fmt::Display) -> BrokerError {
    BrokerError::new(
        BrokerErrorCode::PersistenceError,
        format!("cluster Raft engine failed: {error}"),
    )
}

fn raft_engine_error(operation: &'static str, error: impl std::fmt::Display) -> BrokerError {
    BrokerError::new(
        BrokerErrorCode::TransportError,
        format!("cluster Raft {operation} failed: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::error::Error;
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use agent_broker_application::{
        BrokerErrorCode, CommandSessionId, SessionOwnerEpoch, SessionOwnerInstanceId,
    };
    use agent_broker_domain::commands::{
        AdvanceTermCommand, BrokerCommand, EnsureNamespaceCommand,
    };
    use agent_broker_domain::{BrokerState, NamespaceId, Term};
    use openraft::{BasicNode, CommittedLeaderId, Entry, EntryPayload, LogId, Membership, Vote};

    use super::{
        CLUSTER_BOOTSTRAP_WAIT, LEADER_POLL_INTERVAL, RunningClusterRaft, converge_voters,
        encode_command, ensure_local_leader,
    };
    use crate::ReplicatedBrokerProposalV1;
    use crate::cluster_raft::ClusterRaftConfig;
    use crate::cluster_tls::ClusterRaftTlsConfig;
    use crate::raft_observation::RaftBrokerObservation;
    use crate::raft_persistence::RedbRaftPersistence;
    use crate::raft_type_config::AgentBrokerRaftTypeConfig;

    mod tls_fixture {
        include!("../../test_support/tls_fixture.rs");
    }

    const LOST_QUORUM_DEADLINE: Duration = Duration::from_millis(100);

    /// Nodes 1 and 2 of a three-node cluster whose third member never starts, so losing either one
    /// loses the quorum.
    struct TwoOfThree {
        _directory: tempfile::TempDir,
        runtime: tokio::runtime::Runtime,
        configs: BTreeMap<u64, ClusterRaftConfig>,
    }

    impl TwoOfThree {
        /// Seed node 1 with a log holding only a membership entry for `voter_sets`.
        fn new(voter_sets: Vec<BTreeSet<u64>>) -> Result<Self, Box<dyn Error>> {
            let directory = tempfile::tempdir()?;
            let tls_directory = directory.path().join("raft-tls");
            tls_fixture::write_cluster_tls_fixture(&tls_directory, &[1, 2, 3])?;
            let tls = ClusterRaftTlsConfig::new(tls_directory)?;
            let mut listeners = Vec::new();
            let mut addresses = BTreeMap::new();
            for node_id in 1..=3_u64 {
                let listener = TcpListener::bind("127.0.0.1:0")?;
                addresses.insert(node_id, listener.local_addr()?);
                listeners.push(listener);
            }
            let nodes = addresses
                .iter()
                .map(|(&node_id, address)| (node_id, address.to_string()))
                .collect::<BTreeMap<_, _>>();
            let mut configs = BTreeMap::new();
            for (&node_id, &address) in &addresses {
                let config = ClusterRaftConfig::new(
                    node_id,
                    directory.path().join(format!("node-{node_id}.redb")),
                    address,
                    nodes.clone(),
                    tls.clone(),
                    false,
                )?
                .with_identified_write_timeout(CLUSTER_BOOTSTRAP_WAIT);
                configs.insert(node_id, config);
            }
            let membership = Membership::new(
                voter_sets,
                nodes
                    .iter()
                    .map(|(&node_id, address)| (node_id, BasicNode::new(address)))
                    .collect::<BTreeMap<_, _>>(),
            );
            let entry = Entry::<AgentBrokerRaftTypeConfig> {
                log_id: LogId::default(),
                payload: EntryPayload::Membership(membership),
            };
            RedbRaftPersistence::open(configs[&1].state_path())?
                .append_log_batch(&[(0, serde_json::to_vec(&entry)?)])?;
            Ok(Self {
                _directory: directory,
                runtime: tokio::runtime::Runtime::new()?,
                configs,
            })
        }

        fn open(&self, node_id: u64) -> Result<RunningClusterRaft, Box<dyn Error>> {
            let observation = Arc::new(RaftBrokerObservation::new(&BrokerState::default(), None));
            Ok(self.runtime.block_on(RunningClusterRaft::open(
                self.configs[&node_id].clone(),
                observation,
            ))?)
        }
    }

    fn voter_sets(node: &RunningClusterRaft) -> Vec<BTreeSet<u64>> {
        let metrics = node.raft.metrics().borrow().clone();
        metrics
            .membership_config
            .membership()
            .get_joint_config()
            .clone()
    }

    fn ensure_namespace(namespace: &str) -> Result<BrokerCommand, Box<dyn Error>> {
        Ok(BrokerCommand::EnsureNamespace(EnsureNamespaceCommand {
            namespace_id: NamespaceId::new(namespace)?,
            max_namespaces: 8,
        }))
    }

    #[test]
    fn leader_writes_finish_a_membership_change_left_joint() -> Result<(), Box<dyn Error>> {
        let desired = BTreeSet::from([1, 2, 3]);
        let joint = vec![BTreeSet::from([1]), desired.clone()];
        let cluster = TwoOfThree::new(joint.clone())?;
        let runtime = &cluster.runtime;
        let follower = cluster.open(2)?;
        let leader = cluster.open(1)?;

        runtime.block_on(ensure_local_leader(&leader.raft, 1))?;
        assert_eq!(voter_sets(&leader), joint);
        // The new leader's first write commits the joint entry; only then can the next one finish it.
        for namespace in ["project-a", "project-b"] {
            runtime.block_on(leader.propose(ensure_namespace(namespace)?))?;
        }
        assert_eq!(voter_sets(&leader), vec![desired]);

        leader.stop(runtime)?;
        follower.stop(runtime)?;
        Ok(())
    }

    #[test]
    fn growing_the_voters_without_quorum_returns_joint_and_a_later_write_finishes()
    -> Result<(), Box<dyn Error>> {
        let desired = BTreeSet::from([1, 2, 3]);
        let cluster = TwoOfThree::new(vec![BTreeSet::from([1])])?;
        let runtime = &cluster.runtime;
        let leader = cluster.open(1)?;
        runtime.block_on(ensure_local_leader(&leader.raft, 1))?;

        let started = tokio::time::Instant::now();
        let deadline = started + LOST_QUORUM_DEADLINE;
        runtime.block_on(async {
            let change = converge_voters(&leader.raft, desired.clone(), deadline);
            tokio::time::timeout(CLUSTER_BOOTSTRAP_WAIT, change).await
        })??;
        assert!(started.elapsed() >= LOST_QUORUM_DEADLINE);
        assert_eq!(
            voter_sets(&leader),
            vec![BTreeSet::from([1]), desired.clone()]
        );

        let follower = cluster.open(2)?;
        // The first write commits the joint entry; only then can the next one finish it.
        for namespace in ["project-a", "project-b"] {
            runtime.block_on(leader.propose(ensure_namespace(namespace)?))?;
        }
        assert_eq!(voter_sets(&leader), vec![desired]);
        leader.stop(runtime)?;
        follower.stop(runtime)?;
        Ok(())
    }

    #[test]
    fn a_term_sync_overtaken_by_an_abandoned_one_for_another_term_is_retried()
    -> Result<(), Box<dyn Error>> {
        let cluster = TwoOfThree::new(vec![BTreeSet::from([1, 2, 3])])?;
        // Node 1 abandoned a synchronization to term 2 before it became the leader of term 3.
        let abandoned = Entry::<AgentBrokerRaftTypeConfig> {
            log_id: LogId::new(CommittedLeaderId::new(2, 1), 1),
            payload: EntryPayload::Normal(ReplicatedBrokerProposalV1::legacy(encode_command(
                BrokerCommand::AdvanceTerm(AdvanceTermCommand {
                    expected_term: Term::INITIAL,
                    new_term: Term::new(2)?,
                }),
            )?)),
        };
        let persistence = RedbRaftPersistence::open(cluster.configs[&1].state_path())?;
        persistence.append_log_batch(&[(1, serde_json::to_vec(&abandoned)?)])?;
        let vote = Vote::<u64>::new_committed(3, 1);
        persistence.write_meta(&[("vote_v1", &serde_json::to_vec(&vote)?)])?;
        drop(persistence);
        let runtime = &cluster.runtime;
        let mut leader = cluster.open(1)?;
        runtime.block_on(ensure_local_leader(&leader.raft, 1))?;

        leader.identified_write_timeout = LOST_QUORUM_DEADLINE;
        let write = runtime.block_on(leader.propose(ensure_namespace("project-a")?));
        assert_eq!(
            write.err().map(|error| error.code()),
            Some(BrokerErrorCode::TransportError)
        );
        assert_eq!(leader.observation.term(), Term::INITIAL);

        // The log now holds 1 -> 2 and 1 -> 3. Submit another 1 -> 3 before they can commit.
        leader.identified_write_timeout = CLUSTER_BOOTSTRAP_WAIT;
        let last_log_index = || leader.raft.metrics().borrow().last_log_index;
        let abandoned_index = last_log_index();
        let (write, follower) = runtime.block_on(async {
            let command = ensure_namespace("project-a")?;
            let open_follower = async {
                while last_log_index() == abandoned_index {
                    tokio::time::sleep(LEADER_POLL_INTERVAL).await;
                }
                let observation =
                    Arc::new(RaftBrokerObservation::new(&BrokerState::default(), None));
                RunningClusterRaft::open(cluster.configs[&2].clone(), observation).await
            };
            let both = async { tokio::join!(leader.propose(command), open_follower) };
            let both = tokio::time::timeout(CLUSTER_BOOTSTRAP_WAIT, both).await?;
            Ok::<_, Box<dyn Error>>(both)
        })?;
        write?;
        assert_eq!(leader.observation.term(), Term::new(3)?);
        leader.stop(runtime)?;
        follower?.stop(runtime)?;
        Ok(())
    }

    #[test]
    fn a_leader_without_quorum_answers_writes_at_the_deadline() -> Result<(), Box<dyn Error>> {
        let voters = BTreeSet::from([1, 2, 3]);
        let cluster = TwoOfThree::new(vec![voters])?;
        // A vote in term 1 makes the first election open term 2, past the initial Broker term.
        RedbRaftPersistence::open(cluster.configs[&1].state_path())?
            .write_meta(&[("vote_v1", &serde_json::to_vec(&Vote::<u64>::new(1, 1))?)])?;
        let runtime = &cluster.runtime;
        let mut follower = cluster.open(2)?;
        let mut leader = cluster.open(1)?;
        runtime.block_on(ensure_local_leader(&leader.raft, 1))?;
        assert!(runtime.block_on(leader.current_raft_term())? > leader.observation.term().get());

        follower.stop(runtime)?;
        leader.identified_write_timeout = LOST_QUORUM_DEADLINE;
        for _unsynchronized_write in 0..2 {
            let Err(error) = runtime.block_on(leader.propose(ensure_namespace("project-a")?))
            else {
                return Err("term synchronization committed without a quorum".into());
            };
            assert_eq!(error.code(), BrokerErrorCode::TransportError);
            assert!(error.message().contains("term synchronization"));
        }

        // Both abandoned synchronizations commit once the quorum is back; the later one is stale.
        follower = cluster.open(2)?;
        leader.identified_write_timeout = CLUSTER_BOOTSTRAP_WAIT;
        let deadline = Instant::now() + CLUSTER_BOOTSTRAP_WAIT;
        while let Err(error) = runtime.block_on(leader.propose(ensure_namespace("project-a")?)) {
            // The returning follower may first call an election of its own.
            if error.code() != BrokerErrorCode::TransportError || Instant::now() >= deadline {
                return Err(error.into());
            }
            runtime.block_on(ensure_local_leader(&leader.raft, 1))?;
        }

        follower.stop(runtime)?;
        leader.identified_write_timeout = LOST_QUORUM_DEADLINE;
        let write = runtime.block_on(leader.propose(ensure_namespace("project-b")?));
        let acquisition = runtime.block_on(leader.acquire_command_session_owner(
            CommandSessionId::new("session-a")?,
            SessionOwnerEpoch::INITIAL,
            SessionOwnerInstanceId::new("owner-a")?,
        ));
        for error in [write.err(), acquisition.err()] {
            assert_eq!(
                error.map(|error| error.code()),
                Some(BrokerErrorCode::CommitOutcomeUnknown)
            );
        }
        leader.stop(runtime)?;
        Ok(())
    }
}
