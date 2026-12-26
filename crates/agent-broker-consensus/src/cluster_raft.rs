mod config;
mod controller;
mod readiness;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use agent_broker_application::{
    BrokerError, BrokerErrorCode, CommandIdentity, CommandSessionId, CommandSessionOwnerStatus,
    ConsensusAdapter, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_domain::commands::BrokerCommand;
use agent_broker_domain::results::BrokerMutationResult;
use agent_broker_domain::{BrokerState, ConsumerGroupDirectory, Revision, Term};

use crate::raft_observation::RaftBrokerObservation;
use crate::raft_type_config::AgentBrokerRaftNodeId;

pub use config::ClusterRaftConfig;
pub use readiness::{
    ClusterRaftObserver, ClusterRaftProgress, ClusterRaftReadiness, ClusterRaftReadinessStatus,
};

use controller::{ControllerRequest, run_controller};

const CONTROL_QUEUE_CAPACITY: usize = 64;
const DEFAULT_READINESS_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// Synchronous application-facing adapter backed by one member of a real TCP `OpenRaft` cluster.
pub struct ClusterRaftConsensusAdapter {
    node_id: AgentBrokerRaftNodeId,
    requests: SyncSender<ControllerRequest>,
    /// `None` once the controller has been told to stop and joined.
    controller: Option<JoinHandle<()>>,
    observation: Arc<RaftBrokerObservation>,
    fail_stopped: Arc<AtomicBool>,
}

impl std::fmt::Debug for ClusterRaftConsensusAdapter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClusterRaftConsensusAdapter")
            .field("node_id", &self.node_id)
            .field("term", &self.term())
            .field("revision", &self.revision())
            .field("fail_stopped", &self.fail_stopped.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl ClusterRaftConsensusAdapter {
    /// Open one cluster member, start its Raft RPC listener, and optionally converge bootstrap
    /// membership when this node is the designated bootstrap node.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] for invalid durable state, Raft startup, RPC listener, bootstrap, or
    /// controller-thread failures.
    pub fn open(config: ClusterRaftConfig) -> Result<Self, BrokerError> {
        ensure_parent_directory(config.state_path())?;
        let node_id = config.node_id();
        let observation = Arc::new(RaftBrokerObservation::new(&BrokerState::default(), None));
        let controller_observation = Arc::clone(&observation);
        let fail_stopped = Arc::new(AtomicBool::new(false));
        let (requests, receiver) = mpsc::sync_channel(CONTROL_QUEUE_CAPACITY);
        let (startup_sender, startup_receiver) = mpsc::sync_channel(1);
        let controller = thread::Builder::new()
            .name(format!("agent-broker-cluster-raft-{node_id}"))
            .spawn(move || {
                run_controller(config, &receiver, &startup_sender, controller_observation);
            })
            .map_err(|error| {
                BrokerError::new(
                    BrokerErrorCode::InternalError,
                    format!("failed to start cluster Raft controller thread: {error}"),
                )
            })?;
        match startup_receiver.recv() {
            Ok(Ok(_progress)) => Ok(Self {
                node_id,
                requests,
                controller: Some(controller),
                observation,
                fail_stopped,
            }),
            Ok(Err(error)) => {
                let _join_result = controller.join();
                Err(error)
            }
            Err(error) => {
                let _join_result = controller.join();
                Err(BrokerError::new(
                    BrokerErrorCode::InternalError,
                    format!("cluster Raft controller exited during startup: {error}"),
                ))
            }
        }
    }

    /// Create a cloneable read-only operations observer before moving this adapter into the
    /// application state owner.
    #[must_use]
    pub fn observer(&self) -> ClusterRaftObserver {
        ClusterRaftObserver {
            requests: self.requests.clone(),
            fail_stopped: Arc::clone(&self.fail_stopped),
        }
    }

    /// Read Raft, Broker, and membership progress from the local cluster member.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when the adapter is fail-stopped or the controller cannot provide
    /// current Raft state.
    pub fn progress(&mut self) -> Result<ClusterRaftProgress, BrokerError> {
        self.ensure_available()?;
        self.request(|reply| ControllerRequest::Progress { reply })?
    }

    /// Shut down the Raft RPC listener, Raft engine, and controller thread.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when shutdown or controller joining fails.
    pub fn shutdown(mut self) -> Result<(), BrokerError> {
        self.stop()
    }

    fn ensure_available(&self) -> Result<(), BrokerError> {
        if self.fail_stopped.load(Ordering::Acquire) {
            return Err(BrokerError::new(
                BrokerErrorCode::PersistenceError,
                "cluster Raft consensus adapter is fail-stopped after an engine failure",
            ));
        }
        Ok(())
    }

    fn request<T>(
        &self,
        build: impl FnOnce(SyncSender<T>) -> ControllerRequest,
    ) -> Result<T, BrokerError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.requests.send(build(reply)).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::PersistenceError,
                format!("cluster Raft controller is unavailable: {error}"),
            )
        })?;
        receiver.recv().map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::PersistenceError,
                format!("cluster Raft controller dropped the response: {error}"),
            )
        })
    }

    fn execute_write<T>(
        &self,
        build: impl FnOnce(SyncSender<Result<T, BrokerError>>) -> ControllerRequest,
    ) -> Result<T, BrokerError> {
        self.ensure_available()?;
        let reply = match self.request(build) {
            Ok(reply) => reply,
            Err(error) => {
                self.fail_stopped.store(true, Ordering::Release);
                return Err(error);
            }
        };
        if let Err(error) = &reply
            && should_poison(error)
        {
            self.fail_stopped.store(true, Ordering::Release);
        }
        reply
    }
}

/// Safety net for an owner that failed before it could call `stop`: the engine must be done with the
/// durable store before the state lock is released.
impl Drop for ClusterRaftConsensusAdapter {
    fn drop(&mut self) {
        if let Err(error) = self.stop() {
            eprintln!("cluster Raft controller stop failed: {error}");
        }
    }
}

impl ConsensusAdapter for ClusterRaftConsensusAdapter {
    fn term(&self) -> Term {
        self.observation.term()
    }

    fn revision(&self) -> Revision {
        self.observation.revision()
    }

    fn group_directory(&mut self) -> Result<ConsumerGroupDirectory, BrokerError> {
        self.ensure_available()?;
        let deadline = Instant::now() + DEFAULT_READINESS_PROBE_TIMEOUT;
        self.request(|reply| ControllerRequest::GroupDirectory { deadline, reply })?
    }

    fn command_session_owner_status(
        &mut self,
        session_id: &CommandSessionId,
    ) -> Result<CommandSessionOwnerStatus, BrokerError> {
        self.ensure_available()?;
        let deadline = Instant::now() + DEFAULT_READINESS_PROBE_TIMEOUT;
        let session_id = session_id.clone();
        self.request(|reply| ControllerRequest::CommandSessionOwnerStatus {
            session_id,
            deadline,
            reply,
        })?
    }

    fn maintenance_authority(&mut self) -> Result<bool, BrokerError> {
        let progress = self.progress()?;
        Ok(progress.current_leader == Some(self.node_id))
    }

    fn propose(&mut self, command: BrokerCommand) -> Result<BrokerMutationResult, BrokerError> {
        reject_manual_term_advance(&command)?;
        self.execute_write(|reply| ControllerRequest::Propose { command, reply })
    }

    fn propose_identified(
        &mut self,
        identity: CommandIdentity,
        command: BrokerCommand,
    ) -> Result<BrokerMutationResult, BrokerError> {
        reject_manual_term_advance(&command)?;
        self.execute_write(|reply| ControllerRequest::ProposeIdentified {
            identity,
            command,
            reply,
        })
    }

    fn acquire_command_session_owner(
        &mut self,
        session_id: CommandSessionId,
        expected_owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<SessionOwnerEpoch, BrokerError> {
        self.execute_write(|reply| ControllerRequest::AcquireCommandSessionOwner {
            session_id,
            expected_owner_epoch,
            owner_instance_id,
            reply,
        })
    }

    fn stop(&mut self) -> Result<(), BrokerError> {
        let Some(controller) = self.controller.take() else {
            return Ok(());
        };
        // Observers keep the queue open, so even a fail-stopped controller must be told to stop or
        // the join below would never return.
        let stopped = self.request(|reply| ControllerRequest::Shutdown { reply });
        let shutdown_result = if self.fail_stopped.load(Ordering::Acquire) {
            Ok(())
        } else {
            stopped.and_then(std::convert::identity)
        };
        let join_result = controller.join().map_err(|_| {
            BrokerError::new(
                BrokerErrorCode::InternalError,
                "cluster Raft controller thread panicked",
            )
        });
        shutdown_result.and(join_result)
    }
}

fn reject_manual_term_advance(command: &BrokerCommand) -> Result<(), BrokerError> {
    if matches!(command, BrokerCommand::AdvanceTerm(_)) {
        return Err(BrokerError::new(
            BrokerErrorCode::InvalidRequest,
            "Broker term is owned by Raft in cluster consensus mode",
        ));
    }
    Ok(())
}

fn should_poison(error: &BrokerError) -> bool {
    matches!(
        error.code(),
        BrokerErrorCode::PersistenceError | BrokerErrorCode::InternalError
    )
}

fn ensure_parent_directory(path: &Path) -> Result<(), BrokerError> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    if parent.as_os_str().is_empty() {
        return Ok(());
    }
    std::fs::create_dir_all(parent).map_err(|error| {
        BrokerError::new(
            BrokerErrorCode::PersistenceError,
            format!("failed to create cluster Raft state directory: {error}"),
        )
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, mpsc};

    use agent_broker_domain::BrokerState;

    use super::controller::ControllerRequest;
    use super::{
        CONTROL_QUEUE_CAPACITY, ClusterRaftConsensusAdapter, ClusterRaftObserver,
        ClusterRaftReadinessStatus, RaftBrokerObservation,
    };

    /// An adapter whose controller only serves `Shutdown`, and a flag set as that thread ends.
    fn stoppable_adapter(fail_stopped: bool) -> (ClusterRaftConsensusAdapter, Arc<AtomicBool>) {
        let (requests, receiver) = mpsc::sync_channel(CONTROL_QUEUE_CAPACITY);
        let ended = Arc::new(AtomicBool::new(false));
        let controller_ended = Arc::clone(&ended);
        let controller = std::thread::spawn(move || {
            while let Ok(request) = receiver.recv() {
                if let ControllerRequest::Shutdown { reply } = request {
                    let _ = reply.send(Ok(()));
                    break;
                }
            }
            controller_ended.store(true, Ordering::Release);
        });
        let adapter = ClusterRaftConsensusAdapter {
            node_id: 1,
            requests,
            controller: Some(controller),
            observation: Arc::new(RaftBrokerObservation::new(&BrokerState::default(), None)),
            fail_stopped: Arc::new(AtomicBool::new(fail_stopped)),
        };
        (adapter, ended)
    }

    #[test]
    fn dropping_the_adapter_joins_the_controller_while_an_observer_is_alive() {
        let (adapter, ended) = stoppable_adapter(false);
        let _observer = adapter.observer();

        drop(adapter);

        assert!(ended.load(Ordering::Acquire));
    }

    #[test]
    fn fail_stopped_shutdown_joins_the_controller_while_an_observer_is_alive() {
        let (adapter, _ended) = stoppable_adapter(true);
        let observer = adapter.observer();

        assert!(adapter.shutdown().is_ok());
        assert_eq!(
            observer.readiness().status(),
            ClusterRaftReadinessStatus::ConsensusFailStopped
        );
    }

    #[test]
    fn readiness_fails_closed_when_consensus_fail_stop_is_latched() {
        let (requests, _receiver) = mpsc::sync_channel(CONTROL_QUEUE_CAPACITY);
        let observer = ClusterRaftObserver {
            requests,
            fail_stopped: Arc::new(AtomicBool::new(true)),
        };

        let readiness = observer.readiness();
        assert_eq!(
            readiness.status(),
            ClusterRaftReadinessStatus::ConsensusFailStopped
        );
        assert!(!readiness.is_write_ready());
        assert!(readiness.progress().is_none());
    }
}
