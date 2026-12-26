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

use crate::ReplicatedBrokerCommandV1;
use crate::cluster_transport::{RaftRpcServerHandle, TcpRaftNetworkFactory, start_raft_rpc_server};
use crate::raft_log_storage::AgentBrokerRaftLogStorage;
use crate::raft_observation::RaftBrokerObservation;
use crate::raft_persistence::RedbRaftPersistence;
use crate::raft_state_machine::AgentBrokerRaftStateMachine;
use crate::raft_type_config::{AgentBrokerRaftNodeId, AgentBrokerRaftTypeConfig};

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
    let running = match runtime.block_on(RunningClusterRaft::open(config, observation)) {
        Ok(running) => running,
        Err(error) => {
            diagnostics.startup_failure(error.code(), &mut output);
            let _send_result = startup_sender.send(Err(error));
            return;
        }
    };
    let startup_progress = runtime.block_on(running.progress());
    diagnostics.startup(&startup_progress, &mut output);
    if startup_sender.send(startup_progress).is_err() {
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
            TcpRaftNetworkFactory::new(
                config.node_id,
                config.rpc_connect_timeout,
                Arc::clone(&tls),
            ),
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
        let mut running = Self {
            node_id: config.node_id,
            raft,
            observation,
            rpc_server,
            identified_write_timeout: config.identified_write_timeout,
        };
        if config.bootstrap {
            running.bootstrap(&config.nodes).await?;
        }
        running.wait_until_committed_is_applied().await?;
        if running.raft.current_leader().await == Some(running.node_id) {
            running.sync_broker_term_to_raft().await?;
        }
        Ok(running)
    }

    async fn bootstrap(
        &mut self,
        nodes: &BTreeMap<AgentBrokerRaftNodeId, BasicNode>,
    ) -> Result<(), BrokerError> {
        let desired_voters = nodes.keys().copied().collect::<BTreeSet<_>>();
        let initialized = self.raft.is_initialized().await.map_err(raft_fatal_error)?;
        if initialized && current_voters(&self.raft) == desired_voters {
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
        if current_voters(&self.raft) == desired_voters {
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
        converge_voters(&self.raft, desired_voters).await
    }

    async fn ensure_leader_and_sync_term(&self) -> Result<(), BrokerError> {
        let leader = self.raft.current_leader().await;
        if leader != Some(self.node_id) {
            return Err(not_leader_error(self.node_id, leader));
        }
        self.sync_broker_term_to_raft().await
    }

    async fn propose(&self, command: BrokerCommand) -> Result<BrokerMutationResult, BrokerError> {
        self.ensure_leader_and_sync_term().await?;
        let data = ReplicatedBrokerCommandV1::try_from(command).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("failed to encode Broker command for cluster Raft: {error}"),
            )
        })?;
        let proposal = crate::ReplicatedBrokerProposalV1::legacy(data);
        let response = self
            .raft
            .client_write::<tokio::sync::oneshot::error::RecvError>(proposal)
            .await
            .map_err(|error| raft_engine_error("client_write", error))?;
        response.data.into_application_result().map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("failed to decode committed cluster Raft response: {error}"),
            )
        })?
    }

    async fn propose_identified(
        &self,
        identity: CommandIdentity,
        command: BrokerCommand,
    ) -> Result<BrokerMutationResult, BrokerError> {
        self.ensure_leader_and_sync_term().await?;
        let data = ReplicatedBrokerCommandV1::try_from(command).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("failed to encode identified Broker command for cluster Raft: {error}"),
            )
        })?;
        let proposal = crate::ReplicatedBrokerProposalV1::identified(&identity, data);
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
        response.data.into_application_result().map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("failed to decode committed identified Raft response: {error}"),
            )
        })?
    }

    async fn acquire_command_session_owner(
        &self,
        session_id: CommandSessionId,
        expected_owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<SessionOwnerEpoch, BrokerError> {
        self.ensure_leader_and_sync_term().await?;
        let proposal = crate::ReplicatedBrokerProposalV1::legacy(
            ReplicatedBrokerCommandV1::AcquireCommandSessionOwner {
                session_id: session_id.as_str().to_owned(),
                expected_owner_epoch: expected_owner_epoch.get(),
                owner_instance_id: owner_instance_id.as_str().to_owned(),
            },
        );
        let response = self
            .raft
            .client_write::<tokio::sync::oneshot::error::RecvError>(proposal)
            .await
            .map_err(|error| raft_engine_error("command-session owner acquisition", error))?;
        match response.data {
            crate::ReplicatedBrokerResponseV1::SessionOwnerAcquired { owner_epoch } => {
                SessionOwnerEpoch::new(owner_epoch).map_err(|error| {
                    BrokerError::new(
                        BrokerErrorCode::InternalError,
                        format!("committed command-session owner epoch was invalid: {error}"),
                    )
                })
            }
            crate::ReplicatedBrokerResponseV1::ApplicationError(error) => Err(error.into()),
            other => Err(BrokerError::new(
                BrokerErrorCode::InternalError,
                format!(
                    "command-session owner acquisition returned unexpected response: {other:?}"
                ),
            )),
        }
    }

    async fn sync_broker_term_to_raft(&self) -> Result<(), BrokerError> {
        let raft_term = self.current_raft_term().await?;
        let broker_term = self.observation.term();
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
        let new_term = Term::new(raft_term).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("cluster Raft produced invalid Broker fencing term: {error}"),
            )
        })?;
        let data =
            ReplicatedBrokerCommandV1::try_from(BrokerCommand::AdvanceTerm(AdvanceTermCommand {
                expected_term: broker_term,
                new_term,
            }))
            .map_err(|error| {
                BrokerError::new(
                    BrokerErrorCode::InternalError,
                    format!("failed to encode cluster term-advance command: {error}"),
                )
            })?;
        let proposal = crate::ReplicatedBrokerProposalV1::legacy(data);
        let response = self
            .raft
            .client_write::<tokio::sync::oneshot::error::RecvError>(proposal)
            .await
            .map_err(|error| raft_engine_error("term synchronization", error))?;
        match response.data.into_application_result().map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("failed to decode cluster term response: {error}"),
            )
        })? {
            Ok(BrokerMutationResult::TermAdvanced(_)) => Ok(()),
            Ok(other) => Err(BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("cluster term synchronization returned unexpected result: {other:?}"),
            )),
            Err(error) => Err(BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("cluster term synchronization was rejected: {error}"),
            )),
        }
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
        let committed_index = self
            .raft
            .with_raft_state(|state| state.committed.map(|log_id| log_id.index))
            .await
            .map_err(raft_fatal_error)?;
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
            learners: membership.learner_ids().collect(),
        })
    }

    async fn current_raft_term(&self) -> Result<u64, BrokerError> {
        self.raft
            .with_raft_state(|state| state.vote_ref().leader_id.get_term())
            .await
            .map_err(raft_fatal_error)
    }

    async fn wait_until_committed_is_applied(&self) -> Result<(), BrokerError> {
        let committed_index = self
            .raft
            .with_raft_state(|state| state.committed.map(|log_id| log_id.index))
            .await
            .map_err(raft_fatal_error)?;
        let Some(committed_index) = committed_index else {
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

    fn stop(self, runtime: &tokio::runtime::Runtime) -> Result<(), BrokerError> {
        self.rpc_server.stop().map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::TransportError,
                format!("cluster Raft RPC server shutdown failed: {error}"),
            )
        })?;
        runtime.block_on(self.raft.shutdown()).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::InternalError,
                format!("cluster Raft shutdown failed: {error}"),
            )
        })
    }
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

async fn converge_voters(
    raft: &Raft<AgentBrokerRaftTypeConfig>,
    desired_voters: BTreeSet<AgentBrokerRaftNodeId>,
) -> Result<(), BrokerError> {
    let deadline = tokio::time::Instant::now() + CLUSTER_BOOTSTRAP_WAIT;
    loop {
        if current_voters(raft) == desired_voters {
            return Ok(());
        }
        match raft.change_membership(desired_voters.clone(), false).await {
            Ok(_) => {}
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(LEADER_POLL_INTERVAL).await;
            }
            Err(error) => return Err(raft_engine_error("change cluster membership", error)),
        }
        if tokio::time::Instant::now() >= deadline && current_voters(raft) != desired_voters {
            return Err(BrokerError::new(
                BrokerErrorCode::TransportError,
                "cluster membership did not converge to three voters before the deadline",
            ));
        }
    }
}

fn current_voters(raft: &Raft<AgentBrokerRaftTypeConfig>) -> BTreeSet<AgentBrokerRaftNodeId> {
    raft.metrics()
        .borrow()
        .membership_config
        .membership()
        .voter_ids()
        .collect()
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
