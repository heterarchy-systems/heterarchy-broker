use std::collections::BTreeMap;
use std::io::{self, Cursor};

use agent_broker_application::{
    CommandSequence, CommandSessionId, SessionOwnerBinding, SessionOwnerEpoch,
    SessionOwnerInstanceId,
};
use agent_broker_domain::{BrokerCheckpoint, BrokerStateMachine};
use agent_broker_storage::{decode_snapshot, encode_snapshot};
use openraft::storage::{RaftSnapshotBuilder, Snapshot};
use openraft::{BasicNode, LogId, SnapshotMeta, StorageError, StorageIOError, StoredMembership};
use serde::{Deserialize, Serialize};

use crate::raft_persistence::RedbRaftPersistence;
use crate::raft_type_config::{AgentBrokerRaftNodeId, AgentBrokerRaftTypeConfig};
use crate::{MAX_COMMAND_SESSIONS, ReplicatedBrokerCommandV1, ReplicatedBrokerResponseV1};

use super::{CommandSessionOutcome, CommandSessionRecord};

const SNAPSHOT_META_KEY: &str = "snapshot_meta_v1";
const SNAPSHOT_DATA_KEY: &str = "snapshot_data_v1";
const CONSENSUS_SNAPSHOT_MAGIC: &[u8; 8] = b"ABCSNP01";
const CONSENSUS_SNAPSHOT_VERSION: u32 = 1;
const CONSENSUS_SNAPSHOT_HEADER_BYTES: usize = 8 + 4 + 8 + 8;

#[derive(Debug, Clone)]
pub(crate) struct AgentBrokerRaftSnapshotBuilder {
    pub(super) persistence: RedbRaftPersistence,
    pub(super) checkpoint: BrokerCheckpoint,
    pub(super) command_sessions: BTreeMap<CommandSessionId, CommandSessionRecord>,
    pub(super) last_applied: Option<LogId<AgentBrokerRaftNodeId>>,
    pub(super) last_membership: StoredMembership<AgentBrokerRaftNodeId, BasicNode>,
}

impl RaftSnapshotBuilder<AgentBrokerRaftTypeConfig> for AgentBrokerRaftSnapshotBuilder {
    async fn build_snapshot(
        &mut self,
    ) -> Result<Snapshot<AgentBrokerRaftTypeConfig>, StorageError<AgentBrokerRaftNodeId>> {
        let data = encode_consensus_snapshot(&self.checkpoint, &self.command_sessions)
            .map_err(|error| StorageIOError::read_state_machine(&error))?;
        let snapshot_id = snapshot_id(self.last_applied, self.checkpoint.revision.get());
        let meta = SnapshotMeta {
            last_log_id: self.last_applied,
            last_membership: self.last_membership.clone(),
            snapshot_id,
        };
        persist_snapshot(self.persistence.clone(), &meta, &data).await?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

#[allow(clippy::unused_async_trait_impl, clippy::result_large_err)]
pub(super) async fn persist_snapshot(
    persistence: RedbRaftPersistence,
    meta: &SnapshotMeta<AgentBrokerRaftNodeId, BasicNode>,
    data: &[u8],
) -> Result<(), StorageError<AgentBrokerRaftNodeId>> {
    let encoded_meta = serde_json::to_vec(meta)
        .map_err(|error| StorageIOError::write_snapshot(Some(meta.signature()), &error))?;
    let snapshot_data = data.to_vec();
    let signature = meta.signature();
    run_persistence_io(move || {
        persistence.write_meta_pair(
            SNAPSHOT_META_KEY,
            &encoded_meta,
            SNAPSHOT_DATA_KEY,
            &snapshot_data,
        )
    })
    .await
    .map_err(|error| StorageIOError::write_snapshot(Some(signature), &error).into())
}

#[allow(clippy::unused_async_trait_impl, clippy::result_large_err)]
pub(super) async fn read_snapshot_pair(
    persistence: RedbRaftPersistence,
) -> Result<
    Option<(SnapshotMeta<AgentBrokerRaftNodeId, BasicNode>, Vec<u8>)>,
    StorageError<AgentBrokerRaftNodeId>,
> {
    let (encoded_meta, data) = run_persistence_io(move || {
        persistence.read_meta_pair(SNAPSHOT_META_KEY, SNAPSHOT_DATA_KEY)
    })
    .await
    .map_err(|error| StorageIOError::read(&error))?;

    match (encoded_meta, data) {
        (None, None) => Ok(None),
        (Some(encoded_meta), Some(data)) => {
            let meta = serde_json::from_slice(&encoded_meta)
                .map_err(|error| StorageIOError::read(&error))?;
            Ok(Some((meta, data)))
        }
        _ => Err(StorageIOError::read(&io::Error::new(
            io::ErrorKind::InvalidData,
            "persisted Raft snapshot metadata/data pair is incomplete",
        ))
        .into()),
    }
}

#[derive(Debug)]
pub(super) struct DecodedConsensusSnapshot {
    pub(super) checkpoint: BrokerCheckpoint,
    pub(super) command_sessions: BTreeMap<CommandSessionId, CommandSessionRecord>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CommandSessionsSnapshotV1 {
    version: u32,
    records: Vec<CommandSessionSnapshotRecordV1>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CommandSessionSnapshotRecordV1 {
    pub(super) session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) owner_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) owner_instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) command: Option<ReplicatedBrokerCommandV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) response: Option<ReplicatedBrokerResponseV1>,
}

fn encode_consensus_snapshot(
    checkpoint: &BrokerCheckpoint,
    command_sessions: &BTreeMap<CommandSessionId, CommandSessionRecord>,
) -> io::Result<Vec<u8>> {
    let broker_snapshot = encode_snapshot(checkpoint).map_err(invalid_snapshot_data)?;
    let sidecar = CommandSessionsSnapshotV1 {
        version: CONSENSUS_SNAPSHOT_VERSION,
        records: command_sessions
            .iter()
            .map(|(session_id, record)| {
                let (sequence, command, response) =
                    record
                        .last_outcome
                        .as_ref()
                        .map_or((None, None, None), |outcome| {
                            (
                                Some(outcome.sequence.get()),
                                Some(outcome.command.clone()),
                                Some(outcome.response.clone()),
                            )
                        });
                CommandSessionSnapshotRecordV1 {
                    session_id: session_id.as_str().to_owned(),
                    owner_epoch: Some(record.binding.owner_epoch().get()),
                    owner_instance_id: record
                        .binding
                        .owner_instance_id()
                        .map(|owner_instance_id| owner_instance_id.as_str().to_owned()),
                    sequence,
                    command,
                    response,
                }
            })
            .collect(),
    };
    let encoded_sidecar = serde_json::to_vec(&sidecar).map_err(invalid_snapshot_data)?;
    let broker_len = u64::try_from(broker_snapshot.len())
        .map_err(|_| invalid_snapshot_data("Broker snapshot length exceeds u64"))?;
    let sidecar_len = u64::try_from(encoded_sidecar.len())
        .map_err(|_| invalid_snapshot_data("command session snapshot length exceeds u64"))?;
    let capacity = CONSENSUS_SNAPSHOT_HEADER_BYTES
        .saturating_add(broker_snapshot.len())
        .saturating_add(encoded_sidecar.len());
    let mut output = Vec::with_capacity(capacity);
    output.extend_from_slice(CONSENSUS_SNAPSHOT_MAGIC);
    output.extend_from_slice(&CONSENSUS_SNAPSHOT_VERSION.to_be_bytes());
    output.extend_from_slice(&broker_len.to_be_bytes());
    output.extend_from_slice(&sidecar_len.to_be_bytes());
    output.extend_from_slice(&broker_snapshot);
    output.extend_from_slice(&encoded_sidecar);
    Ok(output)
}

pub(super) fn decode_consensus_snapshot(data: &[u8]) -> io::Result<DecodedConsensusSnapshot> {
    if !data.starts_with(CONSENSUS_SNAPSHOT_MAGIC) {
        return Ok(DecodedConsensusSnapshot {
            checkpoint: decode_checkpoint(data)?,
            command_sessions: BTreeMap::new(),
        });
    }
    if data.len() < CONSENSUS_SNAPSHOT_HEADER_BYTES {
        return Err(invalid_snapshot_data(
            "consensus snapshot header is truncated",
        ));
    }
    let version = u32::from_be_bytes(
        data[8..12]
            .try_into()
            .map_err(|_| invalid_snapshot_data("invalid consensus snapshot version bytes"))?,
    );
    if version != CONSENSUS_SNAPSHOT_VERSION {
        return Err(invalid_snapshot_data(format!(
            "unsupported consensus snapshot version {version}"
        )));
    }
    let broker_len =
        usize::try_from(u64::from_be_bytes(data[12..20].try_into().map_err(
            |_| invalid_snapshot_data("invalid Broker snapshot length bytes"),
        )?))
        .map_err(|_| invalid_snapshot_data("Broker snapshot length exceeds platform usize"))?;
    let sidecar_len =
        usize::try_from(u64::from_be_bytes(data[20..28].try_into().map_err(
            |_| invalid_snapshot_data("invalid command session length bytes"),
        )?))
        .map_err(|_| invalid_snapshot_data("command session length exceeds platform usize"))?;
    let broker_end = CONSENSUS_SNAPSHOT_HEADER_BYTES
        .checked_add(broker_len)
        .ok_or_else(|| invalid_snapshot_data("consensus snapshot Broker length overflow"))?;
    let expected_end = broker_end
        .checked_add(sidecar_len)
        .ok_or_else(|| invalid_snapshot_data("consensus snapshot sidecar length overflow"))?;
    if expected_end != data.len() {
        return Err(invalid_snapshot_data(
            "consensus snapshot length fields do not match payload length",
        ));
    }
    let checkpoint = decode_checkpoint(&data[CONSENSUS_SNAPSHOT_HEADER_BYTES..broker_end])?;
    let sidecar: CommandSessionsSnapshotV1 =
        serde_json::from_slice(&data[broker_end..]).map_err(invalid_snapshot_data)?;
    if sidecar.version != CONSENSUS_SNAPSHOT_VERSION {
        return Err(invalid_snapshot_data(format!(
            "unsupported command session snapshot version {}",
            sidecar.version
        )));
    }
    if sidecar.records.len() > MAX_COMMAND_SESSIONS {
        return Err(invalid_snapshot_data(format!(
            "command session snapshot exceeds capacity {MAX_COMMAND_SESSIONS}"
        )));
    }
    let command_sessions = decode_command_session_records(sidecar.records)?;
    Ok(DecodedConsensusSnapshot {
        checkpoint,
        command_sessions,
    })
}

pub(super) fn decode_command_session_records(
    records: Vec<CommandSessionSnapshotRecordV1>,
) -> io::Result<BTreeMap<CommandSessionId, CommandSessionRecord>> {
    let mut command_sessions = BTreeMap::new();
    for record in records {
        let CommandSessionSnapshotRecordV1 {
            session_id,
            owner_epoch,
            owner_instance_id,
            sequence,
            command,
            response,
        } = record;
        let session_id = CommandSessionId::new(session_id).map_err(invalid_snapshot_data)?;
        let owner_instance_id = owner_instance_id
            .map(SessionOwnerInstanceId::new)
            .transpose()
            .map_err(invalid_snapshot_data)?;
        let binding = match (owner_epoch, owner_instance_id) {
            (None, None) => SessionOwnerBinding::LegacyInitial,
            (None, Some(_)) => {
                return Err(invalid_snapshot_data(
                    "command session snapshot owner_epoch is required when owner_instance_id is present",
                ));
            }
            (Some(epoch), owner_instance_id) => {
                let owner_epoch = SessionOwnerEpoch::new(epoch).map_err(invalid_snapshot_data)?;
                SessionOwnerBinding::from_parts(owner_epoch, owner_instance_id)
                    .map_err(invalid_snapshot_data)?
            }
        };
        let last_outcome = decode_command_session_outcome(sequence, command, response)?;
        if command_sessions
            .insert(
                session_id,
                CommandSessionRecord {
                    binding,
                    last_outcome,
                },
            )
            .is_some()
        {
            return Err(invalid_snapshot_data(
                "command session snapshot contains duplicate session_id",
            ));
        }
    }
    Ok(command_sessions)
}

fn decode_command_session_outcome(
    sequence: Option<u64>,
    command: Option<ReplicatedBrokerCommandV1>,
    response: Option<ReplicatedBrokerResponseV1>,
) -> io::Result<Option<CommandSessionOutcome>> {
    match (sequence, command, response) {
        (None, None, None) => Ok(None),
        (Some(sequence), Some(command), Some(response)) => {
            let sequence = CommandSequence::new(sequence).map_err(invalid_snapshot_data)?;
            let _validated_command =
                agent_broker_domain::commands::BrokerCommand::try_from(command.clone())
                    .map_err(invalid_snapshot_data)?;
            let response = response.normalize_stored_session_outcome();
            let _validated_response = response
                .clone()
                .into_application_result()
                .map_err(invalid_snapshot_data)?;
            Ok(Some(CommandSessionOutcome {
                sequence,
                command,
                response,
            }))
        }
        _ => Err(invalid_snapshot_data(
            "command session snapshot outcome fields must be all present or all absent",
        )),
    }
}

fn decode_checkpoint(data: &[u8]) -> io::Result<BrokerCheckpoint> {
    let checkpoint = decode_snapshot(data).map_err(invalid_snapshot_data)?;
    BrokerStateMachine::from_checkpoint(checkpoint.clone()).map_err(invalid_snapshot_data)?;
    Ok(checkpoint)
}

fn invalid_snapshot_data(error: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

fn snapshot_id(last_applied: Option<LogId<AgentBrokerRaftNodeId>>, revision: u64) -> String {
    match last_applied {
        Some(log_id) => format!(
            "agent-broker-{}-{}-{revision}",
            log_id.leader_id, log_id.index
        ),
        None => format!("agent-broker-empty-{revision}"),
    }
}

async fn run_persistence_io<T, F>(operation: F) -> io::Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> io::Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(io::Error::other)?
}
