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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, mpsc};
    use std::thread;

    use agent_broker_application::{
        CommandSessionId, CommandSessionOwnerRecord, SessionOwnerEpoch, SessionOwnerInstanceId,
    };
    use agent_broker_domain::BrokerState;

    use super::RaftBrokerObservation;

    #[test]
    fn owner_status_reads_after_projection_write_lock_releases()
    -> Result<(), Box<dyn std::error::Error>> {
        let session_id = CommandSessionId::new("owner-status-write-barrier-session")?;
        let owner = CommandSessionOwnerRecord::acquired(
            SessionOwnerEpoch::new(4)?,
            SessionOwnerInstanceId::new("owner-written")?,
        );
        let observation = Arc::new(RaftBrokerObservation::new(
            &BrokerState::default(),
            Some(20),
        ));
        let mut projection = observation.session_owners.write().map_err(|error| {
            std::io::Error::other(format!("owner projection lock poisoned: {error}"))
        })?;
        let (read_attempting_sender, read_attempting_receiver) = mpsc::channel();
        let reader_observation = Arc::clone(&observation);
        let reader_session_id = session_id.clone();
        let reader = thread::spawn(move || {
            let writer_holds_projection = matches!(
                reader_observation.session_owners.try_read(),
                Err(std::sync::TryLockError::WouldBlock)
            );
            let _send_result = read_attempting_sender.send(writer_holds_projection);
            reader_observation.session_owner_status(&reader_session_id)
        });

        assert!(read_attempting_receiver.recv()?);
        projection.owners.insert(session_id, owner.clone());
        projection.applied_index = Some(21);
        drop(projection);

        let status = reader
            .join()
            .map_err(|_| std::io::Error::other("owner-status reader panicked"))?;
        assert_eq!(status.owner, Some(owner));
        assert_eq!(status.applied_index, 21);
        Ok(())
    }
}
