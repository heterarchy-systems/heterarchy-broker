mod snapshot;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::io::{self, Cursor};
use std::sync::Arc;

use agent_broker_application::{
    BrokerError, BrokerErrorCode, BrokerErrorDisposition, CommandIdentity, CommandSequence,
    CommandSessionId, CommandSessionOwnerRecord, SessionOwnerBinding, SessionOwnerEpoch,
    SessionOwnerInstanceId,
};
use agent_broker_domain::{BrokerState, BrokerStateMachine};
use openraft::storage::{RaftStateMachine, Snapshot};
use openraft::{
    BasicNode, EntryPayload, LogId, OptionalSend, SnapshotMeta, StorageError, StorageIOError,
    StoredMembership,
};

use crate::raft_observation::RaftBrokerObservation;
use crate::raft_persistence::RedbRaftPersistence;
use crate::raft_type_config::{AgentBrokerRaftNodeId, AgentBrokerRaftTypeConfig};
use crate::{
    MAX_COMMAND_SESSIONS, ReplicatedBrokerCommandV1, ReplicatedBrokerProposalV1,
    ReplicatedBrokerResponseV1,
};

use snapshot::{
    AgentBrokerRaftSnapshotBuilder, decode_consensus_snapshot, persist_snapshot, read_snapshot_pair,
};

#[derive(Debug, Clone, Eq, PartialEq)]
struct CommandSessionRecord {
    binding: SessionOwnerBinding,
    last_outcome: Option<CommandSessionOutcome>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct CommandSessionOutcome {
    sequence: CommandSequence,
    command: ReplicatedBrokerCommandV1,
    response: ReplicatedBrokerResponseV1,
}

#[derive(Debug)]
pub(crate) struct AgentBrokerRaftStateMachine {
    persistence: RedbRaftPersistence,
    broker: BrokerStateMachine,
    command_sessions: BTreeMap<CommandSessionId, CommandSessionRecord>,
    observation: Arc<RaftBrokerObservation>,
    last_applied: Option<LogId<AgentBrokerRaftNodeId>>,
    last_membership: StoredMembership<AgentBrokerRaftNodeId, BasicNode>,
}

impl AgentBrokerRaftStateMachine {
    #[allow(clippy::result_large_err)]
    pub(crate) async fn load(
        persistence: RedbRaftPersistence,
        observation: Arc<RaftBrokerObservation>,
    ) -> Result<Self, StorageError<AgentBrokerRaftNodeId>> {
        let persisted = read_snapshot_pair(persistence.clone()).await?;
        if let Some((meta, data)) = persisted {
            let decoded = decode_consensus_snapshot(&data)
                .map_err(|error| StorageIOError::read_snapshot(Some(meta.signature()), &error))?;
            let broker = BrokerStateMachine::from_checkpoint(decoded.checkpoint)
                .map_err(|error| StorageIOError::read_state_machine(&error))?;
            observation.update_state(broker.state());
            observation.replace_session_owner_projection(
                owner_projection(&decoded.command_sessions),
                meta.last_log_id.map(|log_id| log_id.index),
            );
            return Ok(Self {
                persistence,
                broker,
                command_sessions: decoded.command_sessions,
                observation,
                last_applied: meta.last_log_id,
                last_membership: meta.last_membership,
            });
        }

        let checkpoint = BrokerState::default().checkpoint();
        let broker = BrokerStateMachine::from_checkpoint(checkpoint)
            .map_err(|error| StorageIOError::read_state_machine(&error))?;
        observation.update_state(broker.state());
        observation.replace_session_owner_projection(BTreeMap::new(), None);
        Ok(Self {
            persistence,
            broker,
            command_sessions: BTreeMap::new(),
            observation,
            last_applied: None,
            last_membership: StoredMembership::default(),
        })
    }

    #[cfg(test)]
    fn apply_proposal(
        &mut self,
        proposal: ReplicatedBrokerProposalV1,
    ) -> io::Result<ReplicatedBrokerResponseV1> {
        self.apply_proposal_with_session_owner(proposal)
            .map(|(response, _)| response)
    }

    fn apply_proposal_with_session_owner(
        &mut self,
        proposal: ReplicatedBrokerProposalV1,
    ) -> io::Result<(ReplicatedBrokerResponseV1, Option<CommandSessionId>)> {
        let (identity, command) = proposal.into_parts().map_err(invalid_state_machine_data)?;
        match command {
            ReplicatedBrokerCommandV1::AcquireCommandSessionOwner {
                session_id,
                expected_owner_epoch,
                owner_instance_id,
            } => {
                if identity.is_some() {
                    return Err(invalid_state_machine_data(
                        "command-session owner acquisition must not carry identified mutation identity",
                    ));
                }
                let session_id =
                    CommandSessionId::new(session_id).map_err(invalid_state_machine_data)?;
                let response = self.acquire_command_session_owner(
                    &session_id,
                    expected_owner_epoch,
                    owner_instance_id,
                )?;
                Ok((response, Some(session_id)))
            }
            ReplicatedBrokerCommandV1::RecordAuthorityFence { .. }
            | ReplicatedBrokerCommandV1::ReleaseAuthorityFence { .. } => {
                if identity.is_some() {
                    return Err(invalid_state_machine_data(
                        "authority fence transitions must not carry identified mutation identity",
                    ));
                }
                self.apply_replicated_command(command)
                    .map(|response| (response, None))
            }
            command => match identity {
                Some(identity) => {
                    let touched_session = identity.session_id().clone();
                    self.apply_identified(&identity, command)
                        .map(|response| (response, Some(touched_session)))
                }
                None => self
                    .apply_replicated_command(command)
                    .map(|response| (response, None)),
            },
        }
    }

    fn apply_identified(
        &mut self,
        identity: &CommandIdentity,
        command: ReplicatedBrokerCommandV1,
    ) -> io::Result<ReplicatedBrokerResponseV1> {
        if let Some(record) = self.command_sessions.get(identity.session_id()) {
            if identity.owner_epoch() != record.binding.owner_epoch() {
                return replicated_application_error(
                    BrokerErrorCode::StaleFence,
                    format!(
                        "command session {} owner epoch {} does not match broker-authoritative epoch {}",
                        identity.session_id(),
                        identity.owner_epoch().get(),
                        record.binding.owner_epoch().get()
                    ),
                );
            }
            if identity.owner_instance_id() != record.binding.owner_instance_id() {
                return replicated_application_error(
                    BrokerErrorCode::StaleFence,
                    format!(
                        "command session {} owner instance does not match broker-authoritative owner instance",
                        identity.session_id()
                    ),
                );
            }
            if let Some(last_outcome) = &record.last_outcome {
                if identity.sequence() < last_outcome.sequence {
                    return replicated_application_error(
                        BrokerErrorCode::StaleFence,
                        format!(
                            "command_sequence {} is older than committed sequence {} for session {}",
                            identity.sequence().get(),
                            last_outcome.sequence.get(),
                            identity.session_id()
                        ),
                    );
                }
                if identity.sequence() == last_outcome.sequence {
                    if command.same_identified_request(&last_outcome.command) {
                        return Ok(last_outcome.response.clone());
                    }
                    return replicated_application_error(
                        BrokerErrorCode::Conflict,
                        format!(
                            "command_sequence {} for session {} is already committed with different command content",
                            identity.sequence().get(),
                            identity.session_id()
                        ),
                    );
                }
            } else if identity.sequence().get() != 1 {
                return replicated_application_error(
                    BrokerErrorCode::StaleFence,
                    format!(
                        "new owner epoch {} for session {} must restart command_sequence at 1, got {}",
                        identity.owner_epoch().get(),
                        identity.session_id(),
                        identity.sequence().get(),
                    ),
                );
            }
        } else {
            if identity.owner_epoch() != SessionOwnerEpoch::INITIAL {
                return replicated_application_error(
                    BrokerErrorCode::StaleFence,
                    format!(
                        "new command session {} must begin at broker-authoritative owner epoch 1, got {}",
                        identity.session_id(),
                        identity.owner_epoch().get()
                    ),
                );
            }
            if identity.owner_instance_id().is_some() {
                return replicated_application_error(
                    BrokerErrorCode::StaleFence,
                    format!(
                        "new command session {} cannot self-authorize an owner instance before broker acquisition",
                        identity.session_id()
                    ),
                );
            }
            if self.command_sessions.len() >= MAX_COMMAND_SESSIONS {
                return replicated_application_error(
                    BrokerErrorCode::CapacityExceeded,
                    format!(
                        "command session capacity reached: max {MAX_COMMAND_SESSIONS} active sessions"
                    ),
                );
            }
        }

        let response = self.apply_replicated_command(command.clone())?;
        self.command_sessions.insert(
            identity.session_id().clone(),
            CommandSessionRecord {
                binding: identity.binding().clone(),
                last_outcome: Some(CommandSessionOutcome {
                    sequence: identity.sequence(),
                    command,
                    response: response.clone(),
                }),
            },
        );
        Ok(response)
    }

    fn acquire_command_session_owner(
        &mut self,
        session_id: &CommandSessionId,
        expected_owner_epoch: u64,
        owner_instance_id: String,
    ) -> io::Result<ReplicatedBrokerResponseV1> {
        let expected_owner_epoch =
            SessionOwnerEpoch::new(expected_owner_epoch).map_err(invalid_state_machine_data)?;
        let owner_instance_id =
            SessionOwnerInstanceId::new(owner_instance_id).map_err(invalid_state_machine_data)?;
        let session_capacity_reached = self.command_sessions.len() >= MAX_COMMAND_SESSIONS;
        let record = match self.command_sessions.entry(session_id.clone()) {
            std::collections::btree_map::Entry::Vacant(vacant) => {
                if expected_owner_epoch != SessionOwnerEpoch::INITIAL {
                    return replicated_application_error(
                        BrokerErrorCode::StaleFence,
                        format!(
                            "new command session {} must begin at broker-authoritative owner epoch 1, got {}",
                            vacant.key(),
                            expected_owner_epoch.get()
                        ),
                    );
                }
                if session_capacity_reached {
                    return replicated_application_error(
                        BrokerErrorCode::CapacityExceeded,
                        format!(
                            "command session capacity reached: max {MAX_COMMAND_SESSIONS} active sessions"
                        ),
                    );
                }
                vacant.insert(CommandSessionRecord {
                    binding: SessionOwnerBinding::Acquired {
                        owner_epoch: SessionOwnerEpoch::INITIAL,
                        owner_instance_id,
                    },
                    last_outcome: None,
                });
                return Ok(ReplicatedBrokerResponseV1::SessionOwnerAcquired {
                    owner_epoch: SessionOwnerEpoch::INITIAL.get(),
                });
            }
            std::collections::btree_map::Entry::Occupied(occupied) => occupied.into_mut(),
        };
        if record.binding.owner_instance_id() == Some(&owner_instance_id) {
            let current_epoch = record.binding.owner_epoch().get();
            let retry_epoch = expected_owner_epoch.get().checked_add(1);
            if current_epoch == expected_owner_epoch.get() || retry_epoch == Some(current_epoch) {
                return Ok(ReplicatedBrokerResponseV1::SessionOwnerAcquired {
                    owner_epoch: current_epoch,
                });
            }
        }
        if record.binding.owner_epoch() != expected_owner_epoch {
            return replicated_application_error(
                BrokerErrorCode::StaleFence,
                format!(
                    "command session {session_id} expected owner epoch {} but broker-authoritative epoch is {}",
                    expected_owner_epoch.get(),
                    record.binding.owner_epoch().get()
                ),
            );
        }
        let Some(next_owner_epoch) = record.binding.owner_epoch().get().checked_add(1) else {
            return replicated_application_error(
                BrokerErrorCode::CapacityExceeded,
                format!("command session {session_id} owner epoch is exhausted"),
            );
        };
        let next_owner_epoch =
            SessionOwnerEpoch::new(next_owner_epoch).map_err(invalid_state_machine_data)?;
        record.binding = SessionOwnerBinding::Acquired {
            owner_epoch: next_owner_epoch,
            owner_instance_id,
        };
        record.last_outcome = None;
        Ok(ReplicatedBrokerResponseV1::SessionOwnerAcquired {
            owner_epoch: next_owner_epoch.get(),
        })
    }

    fn apply_replicated_command(
        &mut self,
        command: ReplicatedBrokerCommandV1,
    ) -> io::Result<ReplicatedBrokerResponseV1> {
        let command = agent_broker_domain::commands::BrokerCommand::try_from(command)
            .map_err(invalid_state_machine_data)?;
        let application_result = self
            .broker
            .apply(command)
            .map(|applied| applied.result)
            .map_err(BrokerError::from);
        ReplicatedBrokerResponseV1::from_application_result(application_result)
            .map_err(invalid_state_machine_data)
    }
}

fn session_owner_record(record: &CommandSessionRecord) -> CommandSessionOwnerRecord {
    CommandSessionOwnerRecord {
        binding: record.binding.clone(),
    }
}

fn owner_projection(
    sessions: &BTreeMap<CommandSessionId, CommandSessionRecord>,
) -> BTreeMap<CommandSessionId, CommandSessionOwnerRecord> {
    sessions
        .iter()
        .map(|(id, record)| (id.clone(), session_owner_record(record)))
        .collect()
}

impl RaftStateMachine<AgentBrokerRaftTypeConfig> for AgentBrokerRaftStateMachine {
    type SnapshotBuilder = AgentBrokerRaftSnapshotBuilder;

    #[allow(clippy::unused_async_trait_impl)]
    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogId<AgentBrokerRaftNodeId>>,
            StoredMembership<AgentBrokerRaftNodeId, BasicNode>,
        ),
        StorageError<AgentBrokerRaftNodeId>,
    > {
        Ok((self.last_applied, self.last_membership.clone()))
    }

    #[allow(clippy::unused_async_trait_impl)]
    async fn apply<I>(
        &mut self,
        entries: I,
    ) -> Result<Vec<ReplicatedBrokerResponseV1>, StorageError<AgentBrokerRaftNodeId>>
    where
        I: IntoIterator<Item = openraft::Entry<AgentBrokerRaftTypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut responses = Vec::new();
        for entry in entries {
            let log_id = entry.log_id;
            let (response, touched_session_id) = match entry.payload {
                EntryPayload::Blank => (ReplicatedBrokerResponseV1::RaftControl, None),
                EntryPayload::Membership(membership) => {
                    self.last_membership = StoredMembership::new(Some(log_id), membership);
                    (ReplicatedBrokerResponseV1::RaftControl, None)
                }
                EntryPayload::Normal(data) => self
                    .apply_proposal_with_session_owner(data)
                    .map_err(|error| StorageIOError::read_state_machine(&error))?,
            };
            self.last_applied = Some(log_id);
            self.observation.update_state(self.broker.state());
            let touched_owner = touched_session_id.as_ref().map(|session_id| {
                (
                    session_id,
                    self.command_sessions
                        .get(session_id)
                        .map(session_owner_record),
                )
            });
            self.observation
                .publish_applied_entry(log_id.index, touched_owner);
            responses.push(response);
        }
        Ok(responses)
    }

    #[allow(clippy::unused_async_trait_impl)]
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        AgentBrokerRaftSnapshotBuilder {
            persistence: self.persistence.clone(),
            checkpoint: self.broker.state().checkpoint(),
            command_sessions: self.command_sessions.clone(),
            last_applied: self.last_applied,
            last_membership: self.last_membership.clone(),
        }
    }

    #[allow(clippy::unused_async_trait_impl)]
    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<AgentBrokerRaftNodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<AgentBrokerRaftNodeId, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<AgentBrokerRaftNodeId>> {
        let data = snapshot.into_inner();
        let decoded = decode_consensus_snapshot(&data)
            .map_err(|error| StorageIOError::read_snapshot(Some(meta.signature()), &error))?;
        let replacement = BrokerStateMachine::from_checkpoint(decoded.checkpoint)
            .map_err(|error| StorageIOError::read_snapshot(Some(meta.signature()), &error))?;

        persist_snapshot(self.persistence.clone(), meta, &data).await?;

        self.broker = replacement;
        self.command_sessions = decoded.command_sessions;
        self.last_applied = meta.last_log_id;
        self.last_membership = meta.last_membership.clone();
        self.observation.update_state(self.broker.state());
        self.observation.replace_session_owner_projection(
            owner_projection(&self.command_sessions),
            self.last_applied.map(|applied| applied.index),
        );
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<AgentBrokerRaftTypeConfig>>, StorageError<AgentBrokerRaftNodeId>>
    {
        let Some((meta, data)) = read_snapshot_pair(self.persistence.clone()).await? else {
            return Ok(None);
        };
        // Read-back validates both snapshot bytes and Broker checkpoint invariants before exposing
        // it to OpenRaft. A corrupted durable snapshot is fatal rather than silently skipped.
        let _decoded = decode_consensus_snapshot(&data)
            .map_err(|error| StorageIOError::read_snapshot(Some(meta.signature()), &error))?;
        Ok(Some(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        }))
    }
}

fn replicated_application_error(
    code: BrokerErrorCode,
    message: impl Into<String>,
) -> io::Result<ReplicatedBrokerResponseV1> {
    let error = BrokerError::new(code, message).with_disposition(BrokerErrorDisposition::Rejected);
    ReplicatedBrokerResponseV1::from_pre_application_rejection(error)
        .map_err(invalid_state_machine_data)
}

fn invalid_state_machine_data(error: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}
