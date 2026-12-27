use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::io::{BufRead, BufReader, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use agent_broker_application::{
    BrokerApplicationService, BrokerError, BrokerErrorCode, BrokerErrorDisposition,
    CommandIdentity, CommandSequence, CommandSessionId, ConsensusAdapter, SessionOwnerEpoch,
    SessionOwnerInstanceId,
};
use agent_broker_client::{BrokerClient, BrokerClientConfig, ClientError};
use agent_broker_consensus::{
    ClusterRaftConfig, ClusterRaftConsensusAdapter, ClusterRaftTlsConfig,
};
use agent_broker_domain::commands::BrokerCommand;
use agent_broker_domain::results::BrokerMutationResult;
use agent_broker_domain::{
    AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision, BrokerCapacityPolicy,
    ConsumerGroupId, ConsumerId, LeaseDurationMs, LeaseId, NamespaceId, TaskId, TaskObjective,
    TaskResult, TaskStatus, Term,
};
use agent_broker_protocol::{
    BrokerRequest, BrokerRequestDispatcher, ClaimTaskRequest, CompleteTaskRequest,
    DeclaredCapabilities, EnsureConsumerGroupRequest, EnsureNamespaceRequest, HeartbeatRequest,
    JoinConsumerGroupRequest, LeaveConsumerGroupRequest, OwnerAcquisitionRequestV3,
    OwnerIdentifiedBrokerRequestV3, PublishTaskRequest, RenewTaskLeaseRequest, RequestId,
    SuccessPayload, encode_owner_acquisition_request_with_limit,
    encode_owner_mutation_request_with_limit,
};
use agent_broker_runtime::{
    BrokerBindPolicy, BrokerServerConfig, OperationsObserver, OperationsServer,
    OperationsServerConfig, RuntimeError, StateOwnerHandle, TcpBrokerServer,
};
use serde_json::Value;
use tempfile::{TempDir, tempdir};

#[path = "../../agent-broker-consensus/test_support/tls_fixture.rs"]
mod tls_fixture;

const CLUSTER_WAIT: Duration = Duration::from_secs(10);
const POLL_INTERVAL: Duration = Duration::from_millis(20);
const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_FRAME_BYTES: usize = 128 * 1024;

struct BlockingConsensus<C> {
    inner: C,
    entered: SyncSender<()>,
    release: Receiver<()>,
    block_first: bool,
}

impl<C: ConsensusAdapter> ConsensusAdapter for BlockingConsensus<C> {
    fn term(&self) -> Term {
        self.inner.term()
    }

    fn revision(&self) -> agent_broker_domain::Revision {
        self.inner.revision()
    }

    fn maintenance_authority(&mut self) -> Result<bool, BrokerError> {
        self.inner.maintenance_authority()
    }

    fn propose(&mut self, command: BrokerCommand) -> Result<BrokerMutationResult, BrokerError> {
        if self.block_first {
            self.block_first = false;
            self.entered.send(()).map_err(|_| {
                BrokerError::new(
                    BrokerErrorCode::InternalError,
                    "cluster saturation entry barrier disconnected",
                )
            })?;
            self.release.recv().map_err(|_| {
                BrokerError::new(
                    BrokerErrorCode::InternalError,
                    "cluster saturation release barrier disconnected",
                )
            })?;
        }
        self.inner.propose(command)
    }

    fn stop(&mut self) -> Result<(), BrokerError> {
        self.inner.stop()
    }
}

struct RunningTcpCluster {
    _directory: TempDir,
    state_owner: StateOwnerHandle,
    node_two: ClusterRaftConsensusAdapter,
    node_three: ClusterRaftConsensusAdapter,
    client_address: SocketAddr,
    operations_address: SocketAddr,
    stop: Arc<AtomicBool>,
    server_thread: Option<JoinHandle<Result<(), RuntimeError>>>,
    operations_thread: Option<JoinHandle<Result<(), RuntimeError>>>,
}

impl RunningTcpCluster {
    fn start() -> Result<Self, Box<dyn Error>> {
        Self::start_with(16, |node_one| node_one)
    }

    fn start_with<C, F>(
        max_inflight_requests: usize,
        wrap_leader: F,
    ) -> Result<Self, Box<dyn Error>>
    where
        C: ConsensusAdapter + Send + 'static,
        F: FnOnce(ClusterRaftConsensusAdapter) -> C,
    {
        let directory = tempdir()?;
        let (reservations, addresses) = reserve_three_ports()?;
        let tls_directory = directory.path().join("raft-tls");
        tls_fixture::write_cluster_tls_fixture(&tls_directory, &[1, 2, 3])?;
        let tls = ClusterRaftTlsConfig::new(tls_directory)?;
        let nodes = BTreeMap::from([
            (1, addresses[0].to_string()),
            (2, addresses[1].to_string()),
            (3, addresses[2].to_string()),
        ]);
        let mut configs = Vec::with_capacity(3);
        for (idx, &addr) in addresses.iter().enumerate() {
            let id = u64::try_from(idx + 1)?;
            configs.push(ClusterRaftConfig::new(
                id,
                directory.path().join(format!("node-{id}.redb")),
                addr,
                nodes.clone(),
                tls.clone(),
                id == 1,
            )?);
        }
        let [node_one_config, node_two_config, node_three_config] = configs
            .try_into()
            .map_err(|_| "expected exactly three cluster configs")?;

        let mut reservations = reservations.into_iter();
        let node_one_port = reservations.next().ok_or("missing node 1 reservation")?;
        let node_two_port = reservations.next().ok_or("missing node 2 reservation")?;
        let node_three_port = reservations.next().ok_or("missing node 3 reservation")?;

        drop(node_two_port);
        let mut node_two = ClusterRaftConsensusAdapter::open(node_two_config)?;
        drop(node_three_port);
        let mut node_three = ClusterRaftConsensusAdapter::open(node_three_config)?;
        drop(node_one_port);
        let mut node_one = ClusterRaftConsensusAdapter::open(node_one_config)?;

        let expected_voters = BTreeSet::from([1, 2, 3]);
        wait_for_cluster(&mut node_one, &expected_voters, 1)?;
        wait_for_cluster(&mut node_two, &expected_voters, 1)?;
        wait_for_cluster(&mut node_three, &expected_voters, 1)?;

        let consensus_observer = node_one.observer();
        let service =
            BrokerApplicationService::new(wrap_leader(node_one), BrokerCapacityPolicy::default());
        let dispatcher = BrokerRequestDispatcher::new(service);
        let (state_owner, _thread) = StateOwnerHandle::spawn(dispatcher, max_inflight_requests)?;
        let server = TcpBrokerServer::bind(
            BrokerServerConfig {
                address: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                max_frame_bytes: MAX_FRAME_BYTES,
                max_connections: 16,
                connection_io_timeout: CLIENT_TIMEOUT,
            },
            state_owner.clone(),
        )?;
        let client_address = server.local_addr()?;
        let operations_server = OperationsServer::bind(
            OperationsServerConfig {
                address: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                ..OperationsServerConfig::default()
            },
            OperationsObserver {
                state_owner: state_owner.clone(),
                broker_server: server.observer(),
                consensus: Some(consensus_observer),
            },
            BrokerBindPolicy::LocalOnly,
        )?;
        let operations_address = operations_server.local_addr()?;
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = Arc::clone(&stop);
        let server_thread = thread::Builder::new()
            .name("agent-broker-v2-cluster-tcp-e2e".to_owned())
            .spawn(move || server.serve_until(thread_stop.as_ref()))?;
        let operations_stop = Arc::clone(&stop);
        let operations_thread = thread::Builder::new()
            .name("agent-broker-operations-cluster-e2e".to_owned())
            .spawn(move || operations_server.serve_until(operations_stop.as_ref()))?;

        Ok(Self {
            _directory: directory,
            state_owner,
            node_two,
            node_three,
            client_address,
            operations_address,
            stop,
            server_thread: Some(server_thread),
            operations_thread: Some(operations_thread),
        })
    }

    fn client(&self) -> Result<BrokerClient, ClientError> {
        BrokerClient::new(BrokerClientConfig {
            address: self.client_address,
            timeout: CLIENT_TIMEOUT,
            max_response_frame_bytes: MAX_FRAME_BYTES,
        })
    }

    fn shutdown(mut self) -> Result<(), Box<dyn Error>> {
        self.stop.store(true, Ordering::Release);
        let server_thread = self
            .server_thread
            .take()
            .ok_or("server thread already joined")?;
        match server_thread.join() {
            Ok(result) => result?,
            Err(_) => return Err("cluster TCP server thread panicked".into()),
        }
        let operations_thread = self
            .operations_thread
            .take()
            .ok_or("operations server thread already joined")?;
        match operations_thread.join() {
            Ok(result) => result?,
            Err(_) => return Err("cluster operations server thread panicked".into()),
        }
        self.node_three.shutdown()?;
        self.node_two.shutdown()?;
        Ok(())
    }
}

fn operations_request(address: SocketAddr, operation: &str) -> Result<Value, Box<dyn Error>> {
    let mut stream = TcpStream::connect_timeout(&address, CLIENT_TIMEOUT)?;
    stream.set_read_timeout(Some(CLIENT_TIMEOUT))?;
    stream.set_write_timeout(Some(CLIENT_TIMEOUT))?;
    writeln!(
        stream,
        "{{\"schema_version\":1,\"operation\":\"{operation}\"}}"
    )?;
    stream.flush()?;
    let mut reader = BufReader::new(stream);
    let mut response = String::new();
    if reader.read_line(&mut response)? == 0 {
        return Err("operations server closed before a response".into());
    }
    Ok(serde_json::from_str(&response)?)
}

fn wait_for_operations_ready(address: SocketAddr) -> Result<Value, Box<dyn Error>> {
    let deadline = Instant::now() + CLUSTER_WAIT;
    loop {
        if let Ok(response) = operations_request(address, "readiness")
            && response.get("write_ready").and_then(Value::as_bool) == Some(true)
        {
            return Ok(response);
        }
        if Instant::now() >= deadline {
            return Err("operations readiness did not become ready before deadline".into());
        }
        thread::sleep(POLL_INTERVAL);
    }
}

fn assert_cluster_saturation_rejected(
    client: &mut BrokerClient,
    owner: &StateOwnerHandle,
    attempts: usize,
) -> Result<(), Box<dyn Error>> {
    let session_id = CommandSessionId::new("cluster-saturation-session")?;
    let owner_instance_id = SessionOwnerInstanceId::new("cluster-saturation-owner")?;
    for _ in 0..attempts {
        let result = client.acquire_command_session_owner(
            session_id.clone(),
            SessionOwnerEpoch::INITIAL,
            owner_instance_id.clone(),
        );
        let Err(ClientError::Broker(error)) = result else {
            return Err(format!("expected cluster saturation rejection, got {result:?}").into());
        };
        assert_eq!(error.code(), BrokerErrorCode::CapacityExceeded);
        assert_eq!(error.disposition(), BrokerErrorDisposition::Rejected);
        let load = owner.load();
        assert_eq!(load.active_jobs, 1);
        assert_eq!(load.queued_jobs, 1);
        assert_eq!(load.capacity, 1);
    }
    Ok(())
}

/// One fence record: a mutation that needs no command session, so every topology accepts it.
fn fence(
    key: &str,
) -> Result<
    (
        AuthorityFenceKey,
        AuthorityRevision,
        AuthorityId,
        AuthorityOwnerId,
    ),
    Box<dyn Error>,
> {
    Ok((
        AuthorityFenceKey::new(key)?,
        AuthorityRevision::new(1)?,
        AuthorityId::new("saturation-authority")?,
        AuthorityOwnerId::new("saturation-owner")?,
    ))
}

fn join_client_thread<T>(
    handle: JoinHandle<Result<T, ClientError>>,
    label: &'static str,
) -> Result<T, Box<dyn Error>> {
    match handle.join() {
        Ok(result) => Ok(result?),
        Err(_) => Err(format!("{label} thread panicked").into()),
    }
}

#[test]
fn cluster_operations_wire_reports_liveness_and_quorum_readiness() -> Result<(), Box<dyn Error>> {
    let cluster = RunningTcpCluster::start()?;
    let liveness = operations_request(cluster.operations_address, "liveness")?;
    assert_eq!(liveness.get("live").and_then(Value::as_bool), Some(true));

    let readiness = wait_for_operations_ready(cluster.operations_address)?;
    assert_eq!(
        readiness.get("reason").and_then(Value::as_str),
        Some("ready")
    );
    assert_eq!(
        readiness
            .pointer("/consensus/status")
            .and_then(Value::as_str),
        Some("ready")
    );
    assert_eq!(
        readiness
            .pointer("/consensus/progress/current_leader")
            .and_then(Value::as_u64),
        Some(1)
    );
    assert_eq!(
        readiness
            .pointer("/consensus/progress/node_id")
            .and_then(Value::as_u64),
        Some(1)
    );
    assert_eq!(
        readiness
            .get("maintenance_authority")
            .and_then(Value::as_bool),
        Some(true)
    );
    cluster.shutdown()
}

#[test]
fn cluster_application_queue_saturation_rejects_and_recovers_quorum_progress()
-> Result<(), Box<dyn Error>> {
    const OVERLOAD_ATTEMPTS: usize = 64;
    let (entered_sender, entered_receiver) = mpsc::sync_channel(1);
    let (release_sender, release_receiver) = mpsc::sync_channel(1);
    let mut cluster = RunningTcpCluster::start_with(1, |node_one| BlockingConsensus {
        inner: node_one,
        entered: entered_sender,
        release: release_receiver,
        block_first: true,
    })?;
    let address = cluster.client_address;

    let (key, revision, authority_id, owner_id) = fence("cluster-saturation-first")?;
    let first = thread::spawn(move || {
        let mut client = BrokerClient::new(BrokerClientConfig {
            address,
            timeout: CLIENT_TIMEOUT,
            max_response_frame_bytes: MAX_FRAME_BYTES,
        })?;
        client.authority_record(key, revision, authority_id, owner_id)
    });
    entered_receiver.recv_timeout(CLIENT_TIMEOUT)?;
    wait_for_state_owner_load(&cluster.state_owner, 1, 0)?;

    let (key, revision, authority_id, owner_id) = fence("cluster-saturation-second")?;
    let second = thread::spawn(move || {
        let mut client = BrokerClient::new(BrokerClientConfig {
            address,
            timeout: CLIENT_TIMEOUT,
            max_response_frame_bytes: MAX_FRAME_BYTES,
        })?;
        client.authority_record(key, revision, authority_id, owner_id)
    });
    wait_for_state_owner_load(&cluster.state_owner, 1, 1)?;

    let saturated = operations_request(cluster.operations_address, "status")?;
    assert_eq!(saturated.get("live").and_then(Value::as_bool), Some(true));
    assert_eq!(
        saturated.get("write_ready").and_then(Value::as_bool),
        Some(false)
    );
    assert_eq!(
        saturated.get("reason").and_then(Value::as_str),
        Some("state_owner_saturated")
    );
    assert_eq!(
        saturated
            .pointer("/consensus/status")
            .and_then(Value::as_str),
        Some("ready")
    );
    assert_eq!(
        saturated
            .pointer("/state_owner/saturated")
            .and_then(Value::as_bool),
        Some(true)
    );

    let mut overload_client = cluster.client()?;
    assert_cluster_saturation_rejected(
        &mut overload_client,
        &cluster.state_owner,
        OVERLOAD_ATTEMPTS,
    )?;
    release_sender.send(())?;
    let _ = join_client_thread(first, "first cluster saturation client")?;
    let _ = join_client_thread(second, "second cluster saturation client")?;
    wait_for_state_owner_drain(&cluster.state_owner)?;
    let recovered = wait_for_operations_ready(cluster.operations_address)?;
    assert_eq!(
        recovered.get("reason").and_then(Value::as_str),
        Some("ready")
    );
    assert_eq!(
        recovered
            .pointer("/state_owner/saturated")
            .and_then(Value::as_bool),
        Some(false)
    );

    let before = overload_client.health()?;
    let (key, revision, authority_id, owner_id) = fence("cluster-saturation-after-drain")?;
    overload_client.authority_record(key, revision, authority_id, owner_id)?;
    let after = overload_client.health()?;
    assert_eq!(after.revision.get(), before.revision.get() + 1);
    wait_for_revision(&mut cluster.node_two, after.revision.get())?;
    wait_for_revision(&mut cluster.node_three, after.revision.get())?;
    overload_client.close();
    cluster.shutdown()
}

#[test]
fn cluster_tcp_v3_lost_responses_recover_owner_epoch_and_outcome_without_duplicate_apply()
-> Result<(), Box<dyn Error>> {
    let mut cluster = RunningTcpCluster::start()?;
    let mut client = cluster.client()?;
    let session_id = CommandSessionId::new("tcp-v3-lost-acquisition")?;
    let seed_revision =
        seed_command_session(&mut client, &session_id, "tcp-v3-lost-acquisition-seed")?;
    wait_for_revision(&mut cluster.node_two, seed_revision)?;
    wait_for_revision(&mut cluster.node_three, seed_revision)?;
    let owner_instance = SessionOwnerInstanceId::new("tcp-v3-lost-owner-a")?;

    let acquisition = OwnerAcquisitionRequestV3::new(
        RequestId::new("tcp-v3-lost-acquisition-request")?,
        session_id.clone(),
        SessionOwnerEpoch::INITIAL,
        owner_instance.clone(),
    );
    let frame = encode_owner_acquisition_request_with_limit(&acquisition, MAX_FRAME_BYTES)?;
    drop_response_after_backend_completion(cluster.client_address, &frame)?;

    let owned_identity = CommandIdentity::new_with_owner(
        session_id.clone(),
        SessionOwnerEpoch::new(2)?,
        owner_instance.clone(),
        CommandSequence::new(1)?,
    );
    let owned_request = BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
        request_id: RequestId::new("tcp-v3-lost-acquisition-proof")?,
        namespace_id: NamespaceId::new("tcp-v3-lost-acquisition-proof")?,
    });
    let mutation =
        OwnerIdentifiedBrokerRequestV3::new(owned_identity.clone(), owned_request.clone())?;
    let frame = encode_owner_mutation_request_with_limit(&mutation, MAX_FRAME_BYTES)?;
    // This client closes as soon as it has sent the frame, without waiting for the reply.
    let mut abandoned = TcpStream::connect(cluster.client_address)?;
    abandoned.set_write_timeout(Some(CLIENT_TIMEOUT))?;
    abandoned.write_all(&frame)?;
    abandoned.shutdown(Shutdown::Both)?;
    drop(abandoned);
    wait_for_revision(&mut cluster.node_two, seed_revision + 1)?;
    wait_for_revision(&mut cluster.node_three, seed_revision + 1)?;
    let recovered = client.execute_owned(&owned_identity, &owned_request)?;
    let after_owned = client.health()?;
    assert_eq!(after_owned.revision.get(), seed_revision + 1);

    let recovered_epoch = client.acquire_command_session_owner(
        session_id,
        SessionOwnerEpoch::INITIAL,
        owner_instance,
    )?;
    assert_eq!(recovered_epoch.get(), 2);
    assert_eq!(client.health()?.revision, after_owned.revision);
    let exact_retry = client.execute_owned(&owned_identity, &owned_request)?;
    assert_eq!(exact_retry, recovered);
    assert_eq!(client.health()?.revision, after_owned.revision);
    wait_for_revision(&mut cluster.node_two, after_owned.revision.get())?;
    wait_for_revision(&mut cluster.node_three, after_owned.revision.get())?;
    client.close();
    cluster.shutdown()
}

#[test]
fn protocol_v3_distinguishes_committed_business_error_from_rejected_identity_error()
-> Result<(), Box<dyn Error>> {
    let mut cluster = RunningTcpCluster::start()?;
    let mut client = cluster.client()?;
    let revision_before = client.health()?.revision;
    let session_id = CommandSessionId::new("tcp-v3-disposition-session")?;
    let owner_a = SessionOwnerInstanceId::new("tcp-v3-disposition-owner-a")?;
    let owner_b = SessionOwnerInstanceId::new("tcp-v3-disposition-owner-b")?;
    let owner_epoch = client.acquire_command_session_owner(
        session_id.clone(),
        SessionOwnerEpoch::INITIAL,
        owner_a.clone(),
    )?;
    assert_eq!(owner_epoch, SessionOwnerEpoch::INITIAL);

    let first_identity = CommandIdentity::new_with_owner(
        session_id.clone(),
        owner_epoch,
        owner_a.clone(),
        CommandSequence::new(1)?,
    );
    let missing_namespace_publish = BrokerRequest::PublishTask(PublishTaskRequest {
        request_id: RequestId::new("tcp-v3-disposition-not-found")?,
        namespace_id: NamespaceId::new("tcp-v3-disposition-missing")?,
        task_id: TaskId::new("tcp-v3-disposition-task")?,
        objective: TaskObjective::new("prove committed business error disposition")?,
    });
    let committed_error = match client.execute_owned(&first_identity, &missing_namespace_publish) {
        Err(ClientError::Broker(error)) => error,
        other => return Err(format!("expected committed Broker error, got {other:?}").into()),
    };
    assert_eq!(committed_error.code(), BrokerErrorCode::NotFound);
    assert_eq!(
        committed_error.disposition(),
        BrokerErrorDisposition::Committed
    );
    assert_eq!(client.health()?.revision, revision_before);

    let exact_retry_error = match client.execute_owned(&first_identity, &missing_namespace_publish)
    {
        Err(ClientError::Broker(error)) => error,
        other => return Err(format!("expected committed retry error, got {other:?}").into()),
    };
    assert_eq!(exact_retry_error, committed_error);
    assert_eq!(client.health()?.revision, revision_before);

    let conflicting_request = BrokerRequest::PublishTask(PublishTaskRequest {
        request_id: RequestId::new("tcp-v3-disposition-conflict")?,
        namespace_id: NamespaceId::new("tcp-v3-disposition-missing")?,
        task_id: TaskId::new("tcp-v3-disposition-other-task")?,
        objective: TaskObjective::new("same sequence different command")?,
    });
    let rejected_conflict = match client.execute_owned(&first_identity, &conflicting_request) {
        Err(ClientError::Broker(error)) => error,
        other => return Err(format!("expected rejected sequence conflict, got {other:?}").into()),
    };
    assert_eq!(rejected_conflict.code(), BrokerErrorCode::Conflict);
    assert_eq!(
        rejected_conflict.disposition(),
        BrokerErrorDisposition::Rejected
    );

    let forged_identity = CommandIdentity::new_with_owner(
        session_id.clone(),
        owner_epoch,
        owner_b,
        CommandSequence::new(1)?,
    );
    let rejected_owner = match client.execute_owned(&forged_identity, &missing_namespace_publish) {
        Err(ClientError::Broker(error)) => error,
        other => return Err(format!("expected rejected owner fence, got {other:?}").into()),
    };
    assert_eq!(rejected_owner.code(), BrokerErrorCode::StaleFence);
    assert_eq!(
        rejected_owner.disposition(),
        BrokerErrorDisposition::Rejected
    );

    let second_identity =
        CommandIdentity::new_with_owner(session_id, owner_epoch, owner_a, CommandSequence::new(2)?);
    let second_request = BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
        request_id: RequestId::new("tcp-v3-disposition-sequence-two")?,
        namespace_id: NamespaceId::new("tcp-v3-disposition-sequence-two")?,
    });
    let _second = client.execute_owned(&second_identity, &second_request)?;
    let final_revision = revision_before.get() + 1;
    assert_eq!(client.health()?.revision.get(), final_revision);
    wait_for_revision(&mut cluster.node_two, final_revision)?;
    wait_for_revision(&mut cluster.node_three, final_revision)?;
    client.close();
    cluster.shutdown()
}

#[test]
#[expect(clippy::too_many_lines, reason = "one linear lifecycle")]
fn one_v3_session_runs_the_full_task_lifecycle_over_tcp() -> Result<(), Box<dyn Error>> {
    let cluster = RunningTcpCluster::start()?;
    let mut client = cluster.client()?;
    let expected_term = client.health()?.term;
    let session_id = CommandSessionId::new("tcp-v3-lifecycle")?;
    let owner = SessionOwnerInstanceId::new("tcp-v3-lifecycle-owner")?;
    let owner_epoch = client.acquire_command_session_owner(
        session_id.clone(),
        SessionOwnerEpoch::INITIAL,
        owner.clone(),
    )?;
    let mut sequence = 0;
    let mut execute = |request: BrokerRequest| -> Result<SuccessPayload, Box<dyn Error>> {
        sequence += 1;
        let identity = CommandIdentity::new_with_owner(
            session_id.clone(),
            owner_epoch,
            owner.clone(),
            CommandSequence::new(sequence)?,
        );
        Ok(client.execute_owned(&identity, &request)?)
    };
    let request_id = RequestId::new("tcp-v3-lifecycle")?;
    let namespace_id = NamespaceId::new("project-a")?;
    let task_id = TaskId::new("task-1")?;
    let group_id = ConsumerGroupId::new("engineering")?;
    let member_id = ConsumerId::new("worker-a")?;
    let lease_id = LeaseId::new("lease-1")?;
    let lease_duration = LeaseDurationMs::new(60_000)?;

    execute(BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
        request_id: request_id.clone(),
        namespace_id: namespace_id.clone(),
    }))?;
    execute(BrokerRequest::PublishTask(PublishTaskRequest {
        request_id: request_id.clone(),
        namespace_id: namespace_id.clone(),
        task_id: task_id.clone(),
        objective: TaskObjective::new("runtime e2e")?,
    }))?;
    execute(BrokerRequest::EnsureConsumerGroup(
        EnsureConsumerGroupRequest {
            request_id: request_id.clone(),
            namespace_id,
            group_id: group_id.clone(),
        },
    ))?;
    let joined = execute(BrokerRequest::JoinConsumerGroup(JoinConsumerGroupRequest {
        request_id: request_id.clone(),
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        capabilities: DeclaredCapabilities::new(["code", "review", "code"])?,
    }))?;
    let SuccessPayload::ConsumerGroup {
        generation: expected_generation,
        member_count: 1,
        ..
    } = joined
    else {
        return Err(format!("unexpected join result: {joined:?}").into());
    };
    let claimed = execute(BrokerRequest::ClaimTask(ClaimTaskRequest {
        request_id: request_id.clone(),
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        expected_term,
        expected_generation,
        lease_id: lease_id.clone(),
        lease_duration,
    }))?;
    let SuccessPayload::TaskClaimed {
        claimed: Some(lease),
        ..
    } = claimed
    else {
        return Err(format!("unexpected claim result: {claimed:?}").into());
    };
    assert_eq!(lease.task_id, task_id);
    let heartbeat = execute(BrokerRequest::Heartbeat(HeartbeatRequest {
        request_id: request_id.clone(),
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        expected_generation,
    }))?;
    assert!(matches!(heartbeat, SuccessPayload::Heartbeat { .. }));
    let renewed = execute(BrokerRequest::RenewTaskLease(RenewTaskLeaseRequest {
        request_id: request_id.clone(),
        task_id: task_id.clone(),
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        expected_term,
        expected_generation,
        expected_lease_epoch: lease.lease_epoch,
        lease_id: lease_id.clone(),
        lease_duration,
    }))?;
    assert!(matches!(
        renewed,
        SuccessPayload::TaskLeaseRenewed { lease_epoch, .. } if lease_epoch == lease.lease_epoch
    ));
    let completed = execute(BrokerRequest::CompleteTask(CompleteTaskRequest {
        request_id: request_id.clone(),
        task_id,
        group_id: group_id.clone(),
        member_id: member_id.clone(),
        expected_term,
        expected_generation,
        expected_lease_epoch: lease.lease_epoch,
        lease_id,
        result: TaskResult::new("done")?,
    }))?;
    assert!(matches!(
        completed,
        SuccessPayload::TaskCompleted {
            status: TaskStatus::Completed,
            ..
        }
    ));
    let left = execute(BrokerRequest::LeaveConsumerGroup(
        LeaveConsumerGroupRequest {
            request_id,
            group_id,
            member_id,
            expected_generation,
        },
    ))?;
    assert!(matches!(
        left,
        SuccessPayload::ConsumerGroup {
            member_count: 0,
            ..
        }
    ));
    client.close();
    cluster.shutdown()
}

fn seed_command_session(
    client: &mut BrokerClient,
    session_id: &CommandSessionId,
    namespace_id: &str,
) -> Result<u64, Box<dyn Error>> {
    let before = client.health()?;
    let owner = SessionOwnerInstanceId::new("tcp-v3-seed-owner")?;
    let owner_epoch = client.acquire_command_session_owner(
        session_id.clone(),
        SessionOwnerEpoch::INITIAL,
        owner.clone(),
    )?;
    let identity = CommandIdentity::new_with_owner(
        session_id.clone(),
        owner_epoch,
        owner,
        CommandSequence::new(1)?,
    );
    let request = BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
        request_id: RequestId::new(format!("seed-{namespace_id}"))?,
        namespace_id: NamespaceId::new(namespace_id)?,
    });
    let _seeded = client.execute_owned(&identity, &request)?;
    let after = client.health()?;
    assert_eq!(after.revision.get(), before.revision.get() + 1);
    Ok(after.revision.get())
}

fn relay_one_ndjson_round_trip(
    listener: &TcpListener,
    backend_address: SocketAddr,
) -> std::io::Result<BufReader<TcpStream>> {
    let (client, _peer) = listener.accept()?;
    client.set_read_timeout(Some(CLIENT_TIMEOUT))?;
    client.set_write_timeout(Some(CLIENT_TIMEOUT))?;
    let mut client_reader = BufReader::new(client);
    let mut request = Vec::new();
    client_reader.read_until(b'\n', &mut request)?;
    if request.last() != Some(&b'\n') {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "incomplete client request frame",
        ));
    }

    let backend = TcpStream::connect(backend_address)?;
    backend.set_read_timeout(Some(CLIENT_TIMEOUT))?;
    backend.set_write_timeout(Some(CLIENT_TIMEOUT))?;
    let mut backend_reader = BufReader::new(backend);
    backend_reader.get_mut().write_all(&request)?;
    backend_reader.get_mut().flush()?;
    let mut response = Vec::new();
    backend_reader.read_until(b'\n', &mut response)?;
    if response.last() != Some(&b'\n') {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "incomplete backend response frame",
        ));
    }
    Ok(client_reader)
}

fn drop_response_after_backend_completion(
    backend_address: SocketAddr,
    frame: &[u8],
) -> Result<(), Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let proxy_address = listener.local_addr()?;
    let proxy = thread::Builder::new()
        .name("agent-broker-drop-client-response-proxy".to_owned())
        .spawn(move || -> std::io::Result<()> {
            let mut client_reader = relay_one_ndjson_round_trip(&listener, backend_address)?;
            client_reader.get_mut().shutdown(Shutdown::Both)
        })?;

    let mut simulated_client = TcpStream::connect(proxy_address)?;
    simulated_client.set_write_timeout(Some(CLIENT_TIMEOUT))?;
    simulated_client.write_all(frame)?;
    simulated_client.flush()?;
    match proxy.join() {
        Ok(result) => result?,
        Err(_) => return Err("response-drop proxy thread panicked".into()),
    }
    drop(simulated_client);
    Ok(())
}

fn reserve_three_ports() -> Result<(Vec<TcpListener>, [SocketAddr; 3]), Box<dyn Error>> {
    let first = TcpListener::bind("127.0.0.1:0")?;
    let second = TcpListener::bind("127.0.0.1:0")?;
    let third = TcpListener::bind("127.0.0.1:0")?;
    let addresses = [
        first.local_addr()?,
        second.local_addr()?,
        third.local_addr()?,
    ];
    Ok((vec![first, second, third], addresses))
}

fn poll_progress(
    node: &mut ClusterRaftConsensusAdapter,
    description: &str,
    predicate: impl Fn(&agent_broker_consensus::ClusterRaftProgress) -> bool,
) -> Result<(), Box<dyn Error>> {
    let deadline = Instant::now() + CLUSTER_WAIT;
    loop {
        let progress = node.progress()?;
        if predicate(&progress) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("{description}: {progress:?}").into());
        }
        thread::sleep(POLL_INTERVAL);
    }
}

fn wait_for_cluster(
    node: &mut ClusterRaftConsensusAdapter,
    voters: &BTreeSet<u64>,
    leader: u64,
) -> Result<(), Box<dyn Error>> {
    poll_progress(node, "cluster did not converge", |progress| {
        progress.voters == *voters && !progress.joint && progress.current_leader == Some(leader)
    })
}

fn wait_for_revision(
    node: &mut ClusterRaftConsensusAdapter,
    revision: u64,
) -> Result<(), Box<dyn Error>> {
    poll_progress(
        node,
        &format!("node did not reach Broker revision {revision}"),
        |progress| {
            progress.broker_revision.get() >= revision
                && progress.applied_index == progress.committed_index
        },
    )
}

fn wait_for_state_owner_drain(owner: &StateOwnerHandle) -> Result<(), Box<dyn Error>> {
    wait_for_state_owner_load(owner, 0, 0)
}

fn wait_for_state_owner_load(
    owner: &StateOwnerHandle,
    active_jobs: usize,
    queued_jobs: usize,
) -> Result<(), Box<dyn Error>> {
    let deadline = Instant::now() + CLUSTER_WAIT;
    loop {
        let load = owner.load();
        if load.active_jobs == active_jobs && load.queued_jobs == queued_jobs {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "state owner did not reach active={active_jobs} queued={queued_jobs}: {load:?}"
            )
            .into());
        }
        thread::yield_now();
    }
}
