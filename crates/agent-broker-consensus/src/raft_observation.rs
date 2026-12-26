use std::collections::BTreeMap;
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use agent_broker_application::{
    CommandSessionId, CommandSessionOwnerRecord, CommandSessionOwnerStatus,
};
use agent_broker_domain::{BrokerState, ConsumerGroupDirectory, Revision, Term};

/// Read-only projection of the committed Broker state owned by `OpenRaft`.
///
/// The Raft state machine is the only writer; the synchronous `ConsensusAdapter` facade reads here.
#[derive(Debug)]
pub(crate) struct RaftBrokerObservation {
    group_directory: RwLock<ConsumerGroupDirectory>,
    session_owners: RwLock<SessionOwnerProjection>,
}

#[derive(Debug)]
struct SessionOwnerProjection {
    owners: BTreeMap<CommandSessionId, CommandSessionOwnerRecord>,
    applied_index: Option<u64>,
}

impl RaftBrokerObservation {
    pub(crate) fn new(state: &BrokerState, applied_index: Option<u64>) -> Self {
        Self {
            group_directory: RwLock::new(state.group_directory()),
            session_owners: RwLock::new(SessionOwnerProjection {
                owners: BTreeMap::new(),
                applied_index,
            }),
        }
    }

    pub(crate) fn update_state(&self, state: &BrokerState) {
        let directory = state.group_directory();
        *self
            .group_directory
            .write()
            .unwrap_or_else(PoisonError::into_inner) = directory;
    }

    /// Publish one applied log entry with its touched owner in the same projection write.
    pub(crate) fn publish_applied_entry(
        &self,
        applied_index: u64,
        touched_owner: Option<(&CommandSessionId, Option<CommandSessionOwnerRecord>)>,
    ) {
        let mut guard = self.write_owners();
        if let Some((session_id, record)) = touched_owner {
            match record {
                Some(record) => {
                    guard.owners.insert(session_id.clone(), record);
                }
                None => {
                    guard.owners.remove(session_id);
                }
            }
        }
        guard.applied_index = Some(applied_index);
    }

    /// Replace owners and their applied index together after load or snapshot installation.
    pub(crate) fn replace_session_owner_projection(
        &self,
        owners: BTreeMap<CommandSessionId, CommandSessionOwnerRecord>,
        applied_index: Option<u64>,
    ) {
        let mut guard = self.write_owners();
        guard.owners = owners;
        guard.applied_index = applied_index;
    }

    pub(crate) fn session_owner_status(
        &self,
        session_id: &CommandSessionId,
    ) -> CommandSessionOwnerStatus {
        let guard = self.read_owners();
        CommandSessionOwnerStatus {
            owner: guard.owners.get(session_id).cloned(),
            applied_index: guard.applied_index.unwrap_or(0),
        }
    }

    pub(crate) fn term(&self) -> Term {
        self.read_directory().term()
    }

    pub(crate) fn revision(&self) -> Revision {
        self.read_directory().revision()
    }

    pub(crate) fn group_directory(&self) -> ConsumerGroupDirectory {
        self.read_directory().clone()
    }

    pub(crate) fn applied_index(&self) -> Option<u64> {
        self.read_owners().applied_index
    }

    fn read_directory(&self) -> RwLockReadGuard<'_, ConsumerGroupDirectory> {
        self.group_directory
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn read_owners(&self) -> RwLockReadGuard<'_, SessionOwnerProjection> {
        self.session_owners
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn write_owners(&self) -> RwLockWriteGuard<'_, SessionOwnerProjection> {
        self.session_owners
            .write()
            .unwrap_or_else(PoisonError::into_inner)
    }
}
