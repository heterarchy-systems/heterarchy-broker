use std::ffi::OsString;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use agent_broker_application::{
    CommandIdentity, CommandSequence, CommandSessionId, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_protocol::{Operation, decode_request};
use serde::{Deserialize, Serialize};
use tempfile::Builder;

use super::{
    ClientSessionStoreError, DurableSessionOwner, InFlightEntry, OwnedActivity,
    PendingOwnerAcquisition, ReservedCommand, SESSION_STORE_VERSION, SessionLifecycle,
};

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PersistedSessionState {
    version: u32,
    session_id: String,
    owner: Option<PersistedOwner>,
    pending_owner_acquisition: Option<PersistedPendingOwnerAcquisition>,
    next_sequence: u64,
    in_flight: Option<PersistedInFlight>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedOwner {
    owner_epoch: u64,
    owner_instance_id: String,
}

impl From<&DurableSessionOwner> for PersistedOwner {
    fn from(owner: &DurableSessionOwner) -> Self {
        Self {
            owner_epoch: owner.owner_epoch.get(),
            owner_instance_id: owner.owner_instance_id.as_str().to_owned(),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedPendingOwnerAcquisition {
    expected_owner_epoch: u64,
    owner_instance_id: String,
}

impl From<&PendingOwnerAcquisition> for PersistedPendingOwnerAcquisition {
    fn from(pending: &PendingOwnerAcquisition) -> Self {
        Self {
            expected_owner_epoch: pending.expected_owner_epoch.get(),
            owner_instance_id: pending.owner_instance_id.as_str().to_owned(),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedInFlight {
    owner_epoch: u64,
    owner_instance_id: String,
    sequence: u64,
    request_frame: String,
}

impl SessionLifecycle {
    pub(super) fn to_persisted_state(
        &self,
        session_id: &CommandSessionId,
    ) -> PersistedSessionState {
        let (owner, pending_owner_acquisition, next_sequence, in_flight) = match self {
            Self::Unowned { pending } => (
                None,
                pending.as_ref().map(PersistedPendingOwnerAcquisition::from),
                1,
                None,
            ),
            Self::Owned {
                owner,
                next_sequence,
                active,
            } => {
                let (pending, in_flight) = match active {
                    OwnedActivity::Idle => (None, None),
                    OwnedActivity::PendingTakeover(pending) => {
                        (Some(PersistedPendingOwnerAcquisition::from(pending)), None)
                    }
                    OwnedActivity::InFlight(entry) => (
                        None,
                        Some(PersistedInFlight {
                            owner_epoch: owner.owner_epoch.get(),
                            owner_instance_id: owner.owner_instance_id.as_str().to_owned(),
                            sequence: next_sequence.get(),
                            request_frame: entry.request_frame.clone(),
                        }),
                    ),
                };
                (
                    Some(PersistedOwner::from(owner)),
                    pending,
                    next_sequence.get(),
                    in_flight,
                )
            }
        };
        PersistedSessionState {
            version: SESSION_STORE_VERSION,
            session_id: session_id.as_str().to_owned(),
            owner,
            pending_owner_acquisition,
            next_sequence,
            in_flight,
        }
    }
}

pub(super) fn load_state(
    path: &Path,
    expected_session_id: &CommandSessionId,
) -> Result<SessionLifecycle, ClientSessionStoreError> {
    let encoded = fs::read(path)
        .map_err(|error| ClientSessionStoreError::io("client session state read failed", error))?;
    let state: PersistedSessionState = serde_json::from_slice(&encoded).map_err(|error| {
        ClientSessionStoreError::InvalidState(format!("state JSON decode failed: {error}"))
    })?;
    decode_lifecycle(state, expected_session_id)
}

fn decode_lifecycle(
    state: PersistedSessionState,
    expected_session_id: &CommandSessionId,
) -> Result<SessionLifecycle, ClientSessionStoreError> {
    if state.version != SESSION_STORE_VERSION {
        return Err(ClientSessionStoreError::InvalidState(format!(
            "unsupported version {}",
            state.version
        )));
    }
    let stored_session_id = CommandSessionId::new(state.session_id.clone())
        .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?;
    if &stored_session_id != expected_session_id {
        return Err(ClientSessionStoreError::InvalidState(format!(
            "session id mismatch: expected {expected_session_id}, found {}",
            state.session_id
        )));
    }
    let next_sequence = CommandSequence::new(state.next_sequence)
        .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?;
    let owner = state.owner.as_ref().map(decode_owner).transpose()?;
    let pending = state
        .pending_owner_acquisition
        .as_ref()
        .map(|pending| decode_pending(expected_session_id, pending))
        .transpose()?;
    let in_flight = state
        .in_flight
        .map(|in_flight| decode_in_flight(expected_session_id, in_flight))
        .transpose()?;
    match (owner, pending, in_flight) {
        (_, Some(_), Some(_)) => Err(ClientSessionStoreError::InvalidState(
            "owner acquisition and command cannot both be in flight".to_owned(),
        )),
        (None, pending, None) => {
            if next_sequence.get() != 1 {
                return Err(ClientSessionStoreError::InvalidState(
                    "unowned session must keep next_sequence at 1".to_owned(),
                ));
            }
            Ok(SessionLifecycle::Unowned { pending })
        }
        (None, None, Some(_)) => Err(ClientSessionStoreError::InvalidState(
            "in-flight command requires a confirmed owner".to_owned(),
        )),
        (Some(owner), None, None) => Ok(SessionLifecycle::Owned {
            owner,
            next_sequence,
            active: OwnedActivity::Idle,
        }),
        (Some(owner), Some(pending), None) => Ok(SessionLifecycle::Owned {
            owner,
            next_sequence,
            active: OwnedActivity::PendingTakeover(pending),
        }),
        (Some(owner), None, Some(entry)) => {
            if entry.command.identity().owner_epoch() != owner.owner_epoch
                || entry.command.identity().owner_instance_id() != Some(&owner.owner_instance_id)
                || entry.command.identity().sequence() != next_sequence
            {
                return Err(ClientSessionStoreError::InvalidState(
                    "in-flight command identity does not match durable owner/next sequence"
                        .to_owned(),
                ));
            }
            Ok(SessionLifecycle::Owned {
                owner,
                next_sequence,
                active: OwnedActivity::InFlight(Box::new(entry)),
            })
        }
    }
}

fn decode_owner(owner: &PersistedOwner) -> Result<DurableSessionOwner, ClientSessionStoreError> {
    Ok(DurableSessionOwner {
        owner_epoch: SessionOwnerEpoch::new(owner.owner_epoch)
            .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?,
        owner_instance_id: SessionOwnerInstanceId::new(owner.owner_instance_id.clone())
            .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?,
    })
}

fn decode_pending(
    session_id: &CommandSessionId,
    pending: &PersistedPendingOwnerAcquisition,
) -> Result<PendingOwnerAcquisition, ClientSessionStoreError> {
    Ok(PendingOwnerAcquisition {
        session_id: session_id.clone(),
        expected_owner_epoch: SessionOwnerEpoch::new(pending.expected_owner_epoch)
            .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?,
        owner_instance_id: SessionOwnerInstanceId::new(pending.owner_instance_id.clone())
            .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?,
    })
}

fn decode_in_flight(
    session_id: &CommandSessionId,
    in_flight: PersistedInFlight,
) -> Result<InFlightEntry, ClientSessionStoreError> {
    let owner_epoch = SessionOwnerEpoch::new(in_flight.owner_epoch)
        .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?;
    let owner_instance_id = SessionOwnerInstanceId::new(in_flight.owner_instance_id)
        .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?;
    let sequence = CommandSequence::new(in_flight.sequence)
        .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?;
    let request = decode_request(in_flight.request_frame.as_bytes())?;
    if request.operation() == Operation::Health {
        return Err(ClientSessionStoreError::InvalidState(
            "in-flight durable command cannot be health".to_owned(),
        ));
    }
    Ok(InFlightEntry {
        command: ReservedCommand {
            identity: CommandIdentity::new_with_owner(
                session_id.clone(),
                owner_epoch,
                owner_instance_id,
                sequence,
            ),
            request,
        },
        request_frame: in_flight.request_frame,
    })
}

pub(super) fn persist_state(
    path: &Path,
    state: &PersistedSessionState,
) -> Result<(), ClientSessionStoreError> {
    let parent = ensure_parent(path)?;
    let encoded = serde_json::to_vec(state).map_err(|error| {
        ClientSessionStoreError::InvalidState(format!("state JSON encode failed: {error}"))
    })?;
    let mut temporary = Builder::new()
        .prefix(".agent-broker-client-session.")
        .suffix(".tmp")
        .tempfile_in(parent)
        .map_err(|error| {
            ClientSessionStoreError::io("client session tempfile creation failed", error)
        })?;
    secure_file_mode(temporary.as_file())?;
    temporary.write_all(&encoded).map_err(|error| {
        ClientSessionStoreError::io("client session tempfile write failed", error)
    })?;
    temporary.flush().map_err(|error| {
        ClientSessionStoreError::io("client session tempfile flush failed", error)
    })?;
    fsync_compatible(temporary.as_file()).map_err(|error| {
        ClientSessionStoreError::io("client session tempfile fsync failed", error)
    })?;
    temporary.persist(path).map_err(|error| {
        ClientSessionStoreError::io("client session atomic replace failed", error.error)
    })?;
    sync_directory(parent)
}

pub(super) fn acquire_state_lock(path: &Path) -> Result<(PathBuf, File), ClientSessionStoreError> {
    let parent = ensure_parent(path)?;
    let lock_path = lock_path_for(path);
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(&lock_path)
        .map_err(|error| ClientSessionStoreError::io("client session lock open failed", error))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Err(ClientSessionStoreError::StateAlreadyOwned),
        Err(TryLockError::Error(error)) => {
            return Err(ClientSessionStoreError::io(
                "client session lock acquisition failed",
                error,
            ));
        }
    }
    sync_directory(parent)?;
    Ok((lock_path, file))
}

fn lock_path_for(path: &Path) -> PathBuf {
    let mut extension = path
        .extension()
        .map_or_else(OsString::new, std::ffi::OsStr::to_os_string);
    if extension.is_empty() {
        extension.push("lock");
    } else {
        extension.push(".lock");
    }
    path.with_extension(extension)
}

fn ensure_parent(path: &Path) -> Result<&Path, ClientSessionStoreError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|error| {
        ClientSessionStoreError::io("client session directory creation failed", error)
    })?;
    Ok(parent)
}

fn sync_directory(directory: &Path) -> Result<(), ClientSessionStoreError> {
    let handle = File::open(directory).map_err(|error| {
        ClientSessionStoreError::io("client session directory open failed", error)
    })?;
    fsync_compatible(&handle).map_err(|error| {
        ClientSessionStoreError::io("client session directory fsync failed", error)
    })
}

fn fsync_compatible(file: &File) -> io::Result<()> {
    #[cfg(target_vendor = "apple")]
    {
        rustix::fs::fsync(file).map_err(io::Error::from)
    }
    #[cfg(not(target_vendor = "apple"))]
    {
        file.sync_all()
    }
}

fn secure_file_mode(file: &File) -> Result<(), ClientSessionStoreError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|error| {
                ClientSessionStoreError::io("client session file mode setup failed", error)
            })?;
    }
    Ok(())
}
