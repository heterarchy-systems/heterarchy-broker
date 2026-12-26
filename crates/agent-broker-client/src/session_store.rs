mod persistence;
#[cfg(test)]
mod tests;

use std::error::Error;
use std::fmt;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use agent_broker_application::{
    CommandIdentity, CommandSequence, CommandSessionId, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_protocol::{BrokerRequest, Operation, ProtocolCodecError, encode_request};

use persistence::{acquire_state_lock, load_state, persist_state};

const SESSION_STORE_VERSION: u32 = 1;

/// Durable local command-session state failure.
#[derive(Debug)]
pub enum ClientSessionStoreError {
    Io {
        context: &'static str,
        source: io::Error,
    },
    Protocol(ProtocolCodecError),
    InvalidState(String),
    StateAlreadyOwned,
    OperationBlocked(&'static str),
    SequenceExhausted,
}

impl ClientSessionStoreError {
    fn io(context: &'static str, source: io::Error) -> Self {
        Self::Io { context, source }
    }
}

impl fmt::Display for ClientSessionStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { context, source } => write!(formatter, "{context}: {source}"),
            Self::Protocol(error) => error.fmt(formatter),
            Self::InvalidState(message) => {
                write!(formatter, "invalid client session state: {message}")
            }
            Self::StateAlreadyOwned => {
                formatter.write_str("client session state is already owned by another process")
            }
            Self::OperationBlocked(message) => formatter.write_str(message),
            Self::SequenceExhausted => formatter.write_str("client command sequence is exhausted"),
        }
    }
}

impl Error for ClientSessionStoreError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Protocol(error) => Some(error),
            Self::InvalidState(_)
            | Self::StateAlreadyOwned
            | Self::OperationBlocked(_)
            | Self::SequenceExhausted => None,
        }
    }
}

impl From<ProtocolCodecError> for ClientSessionStoreError {
    fn from(error: ProtocolCodecError) -> Self {
        Self::Protocol(error)
    }
}

/// Broker owner acquisition that was durably reserved before any network send.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PendingOwnerAcquisition {
    session_id: CommandSessionId,
    expected_owner_epoch: SessionOwnerEpoch,
    owner_instance_id: SessionOwnerInstanceId,
}

impl PendingOwnerAcquisition {
    #[must_use]
    pub const fn session_id(&self) -> &CommandSessionId {
        &self.session_id
    }

    #[must_use]
    pub const fn expected_owner_epoch(&self) -> SessionOwnerEpoch {
        self.expected_owner_epoch
    }

    #[must_use]
    pub const fn owner_instance_id(&self) -> &SessionOwnerInstanceId {
        &self.owner_instance_id
    }
}

/// Exact owner-aware mutation identity and request durably reserved before network submission.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ReservedCommand {
    identity: CommandIdentity,
    request: BrokerRequest,
}

impl ReservedCommand {
    #[must_use]
    pub const fn identity(&self) -> &CommandIdentity {
        &self.identity
    }

    #[must_use]
    pub const fn request(&self) -> &BrokerRequest {
        &self.request
    }
}

/// Current durable owner identity for one logical command session.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DurableSessionOwner {
    owner_epoch: SessionOwnerEpoch,
    owner_instance_id: SessionOwnerInstanceId,
}

impl DurableSessionOwner {
    #[must_use]
    pub const fn owner_epoch(&self) -> SessionOwnerEpoch {
        self.owner_epoch
    }

    #[must_use]
    pub const fn owner_instance_id(&self) -> &SessionOwnerInstanceId {
        &self.owner_instance_id
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct InFlightEntry {
    command: ReservedCommand,
    request_frame: String,
}

#[derive(Debug, Clone, Eq, PartialEq)]
enum OwnedActivity {
    Idle,
    PendingTakeover(PendingOwnerAcquisition),
    InFlight(Box<InFlightEntry>),
}

#[derive(Debug, Clone, Eq, PartialEq)]
enum SessionLifecycle {
    Unowned {
        pending: Option<PendingOwnerAcquisition>,
    },
    Owned {
        owner: DurableSessionOwner,
        next_sequence: CommandSequence,
        active: OwnedActivity,
    },
}

/// Exclusive, crash-recoverable local state for one protocol-v3 command session.
///
/// The store never sends network requests or retries automatically; it persists write-ahead
/// ordering so callers can safely retry exact persisted identities.
#[derive(Debug)]
pub struct DurableClientSessionStore {
    path: PathBuf,
    lock_path: PathBuf,
    lock_file: File,
    session_id: CommandSessionId,
    lifecycle: SessionLifecycle,
}

impl DurableClientSessionStore {
    /// Open or create one durable logical command session and acquire exclusive local ownership.
    ///
    /// # Errors
    ///
    /// Returns an I/O error, [`ClientSessionStoreError::StateAlreadyOwned`] when another process has
    /// the state locked, or [`ClientSessionStoreError::InvalidState`] for corrupt/incompatible state.
    pub fn open_or_create(
        path: impl AsRef<Path>,
        session_id: CommandSessionId,
    ) -> Result<Self, ClientSessionStoreError> {
        let path = path.as_ref().to_path_buf();
        let (lock_path, lock_file) = acquire_state_lock(&path)?;
        let lifecycle = if path.try_exists().map_err(|error| {
            ClientSessionStoreError::io("client session existence check failed", error)
        })? {
            load_state(&path, &session_id)?
        } else {
            let lifecycle = SessionLifecycle::Unowned { pending: None };
            persist_state(&path, &lifecycle.to_persisted_state(&session_id))?;
            lifecycle
        };
        Ok(Self {
            path,
            lock_path,
            lock_file,
            session_id,
            lifecycle,
        })
    }

    #[must_use]
    pub fn session_id(&self) -> &CommandSessionId {
        &self.session_id
    }

    #[must_use]
    pub fn state_path(&self) -> &Path {
        &self.path
    }

    #[must_use]
    pub fn lock_path(&self) -> &Path {
        &self.lock_path
    }

    /// Return the next durable command sequence that will be reserved for the confirmed owner.
    ///
    /// # Errors
    ///
    /// Returns invalid-state only if the initial sequence constant cannot be constructed.
    pub fn next_sequence(&self) -> Result<CommandSequence, ClientSessionStoreError> {
        match &self.lifecycle {
            SessionLifecycle::Unowned { .. } => CommandSequence::new(1)
                .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string())),
            SessionLifecycle::Owned { next_sequence, .. } => Ok(*next_sequence),
        }
    }

    /// Return the currently confirmed Broker owner, if acquisition has completed locally.
    ///
    /// # Errors
    ///
    /// Infallible in-memory accessor; keeps `Result` for API stability.
    pub fn owner(&self) -> Result<Option<DurableSessionOwner>, ClientSessionStoreError> {
        Ok(match &self.lifecycle {
            SessionLifecycle::Unowned { .. } => None,
            SessionLifecycle::Owned { owner, .. } => Some(owner.clone()),
        })
    }

    /// Return a durably pending owner acquisition that must be retried with the exact same fields.
    ///
    /// # Errors
    ///
    /// Infallible in-memory accessor; keeps `Result` for API stability.
    pub fn pending_owner_acquisition(
        &self,
    ) -> Result<Option<PendingOwnerAcquisition>, ClientSessionStoreError> {
        Ok(match &self.lifecycle {
            SessionLifecycle::Unowned { pending } => pending.clone(),
            SessionLifecycle::Owned {
                active: OwnedActivity::PendingTakeover(pending),
                ..
            } => Some(pending.clone()),
            SessionLifecycle::Owned {
                active: OwnedActivity::Idle | OwnedActivity::InFlight(_),
                ..
            } => None,
        })
    }

    /// Durably reserve a Broker owner acquisition before any network send.
    ///
    /// # Errors
    ///
    /// Returns operation-blocked while a mutation/acquisition is unresolved or already owned by
    /// `owner_instance_id`, or durability errors.
    pub fn begin_owner_acquisition(
        &mut self,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<PendingOwnerAcquisition, ClientSessionStoreError> {
        self.reserve_owner_acquisition(owner_instance_id, None)
    }

    /// Durably reserve owner acquisition using an epoch read from linearizable `owner.status` for
    /// stale local receipt recovery (ownership is gained only when the Broker commits `observed + 1`).
    ///
    /// # Errors
    ///
    /// Returns operation-blocked if another operation is unresolved, `owner_instance_id` is already
    /// confirmed locally, or `observed_owner_epoch` is below the local confirmed epoch.
    pub fn begin_owner_acquisition_at_observed_epoch(
        &mut self,
        owner_instance_id: SessionOwnerInstanceId,
        observed_owner_epoch: SessionOwnerEpoch,
    ) -> Result<PendingOwnerAcquisition, ClientSessionStoreError> {
        self.reserve_owner_acquisition(owner_instance_id, Some(observed_owner_epoch))
    }

    fn reserve_owner_acquisition(
        &mut self,
        owner_instance_id: SessionOwnerInstanceId,
        observed_owner_epoch: Option<SessionOwnerEpoch>,
    ) -> Result<PendingOwnerAcquisition, ClientSessionStoreError> {
        let (pending, next) = match &self.lifecycle {
            SessionLifecycle::Unowned { pending: Some(_) }
            | SessionLifecycle::Owned {
                active: OwnedActivity::PendingTakeover(_),
                ..
            } => {
                return Err(ClientSessionStoreError::OperationBlocked(
                    "session owner acquisition is already pending",
                ));
            }
            SessionLifecycle::Owned {
                active: OwnedActivity::InFlight(_),
                ..
            } => {
                return Err(ClientSessionStoreError::OperationBlocked(
                    "cannot acquire a new session owner while an in-flight command is unresolved",
                ));
            }
            SessionLifecycle::Unowned { pending: None } => {
                let pending = PendingOwnerAcquisition {
                    session_id: self.session_id().clone(),
                    expected_owner_epoch: observed_owner_epoch
                        .unwrap_or(SessionOwnerEpoch::INITIAL),
                    owner_instance_id,
                };
                (
                    pending.clone(),
                    SessionLifecycle::Unowned {
                        pending: Some(pending),
                    },
                )
            }
            SessionLifecycle::Owned {
                owner,
                next_sequence,
                active: OwnedActivity::Idle,
            } => {
                if owner.owner_instance_id == owner_instance_id {
                    return Err(ClientSessionStoreError::OperationBlocked(
                        "confirmed owner instance must continue its current sequence domain instead of reacquiring ownership",
                    ));
                }
                let expected_owner_epoch = match observed_owner_epoch {
                    Some(observed) if observed < owner.owner_epoch => {
                        return Err(ClientSessionStoreError::OperationBlocked(
                            "observed Broker owner epoch is lower than the local confirmed owner epoch",
                        ));
                    }
                    Some(observed) => observed,
                    None => owner.owner_epoch,
                };
                let pending = PendingOwnerAcquisition {
                    session_id: self.session_id().clone(),
                    expected_owner_epoch,
                    owner_instance_id,
                };
                (
                    pending.clone(),
                    SessionLifecycle::Owned {
                        owner: owner.clone(),
                        next_sequence: *next_sequence,
                        active: OwnedActivity::PendingTakeover(pending),
                    },
                )
            }
        };
        self.commit_lifecycle(next)?;
        Ok(pending)
    }

    /// Durably discard a pending owner acquisition that the Broker definitively rejected.
    ///
    /// # Errors
    ///
    /// Returns invalid-state when `pending` does not match the durable pending acquisition.
    pub fn release_rejected_owner_acquisition(
        &mut self,
        pending: &PendingOwnerAcquisition,
    ) -> Result<(), ClientSessionStoreError> {
        let next = match &self.lifecycle {
            SessionLifecycle::Unowned {
                pending: Some(current),
            } => {
                if current != pending {
                    return Err(ClientSessionStoreError::InvalidState(
                        "rejected acquisition does not match the durable pending acquisition"
                            .to_owned(),
                    ));
                }
                SessionLifecycle::Unowned { pending: None }
            }
            SessionLifecycle::Owned {
                owner,
                next_sequence,
                active: OwnedActivity::PendingTakeover(current),
            } => {
                if current != pending {
                    return Err(ClientSessionStoreError::InvalidState(
                        "rejected acquisition does not match the durable pending acquisition"
                            .to_owned(),
                    ));
                }
                SessionLifecycle::Owned {
                    owner: owner.clone(),
                    next_sequence: *next_sequence,
                    active: OwnedActivity::Idle,
                }
            }
            SessionLifecycle::Unowned { pending: None }
            | SessionLifecycle::Owned {
                active: OwnedActivity::Idle | OwnedActivity::InFlight(_),
                ..
            } => {
                return Err(ClientSessionStoreError::InvalidState(
                    "cannot release a rejected acquisition without a pending acquisition"
                        .to_owned(),
                ));
            }
        };
        self.commit_lifecycle(next)
    }

    /// Commit a Broker-confirmed owner acquisition into local durable state.
    ///
    /// # Errors
    ///
    /// Returns invalid-state for a mismatched Broker response or when no acquisition is pending.
    pub fn confirm_owner_acquisition(
        &mut self,
        owner_epoch: SessionOwnerEpoch,
    ) -> Result<DurableSessionOwner, ClientSessionStoreError> {
        let (pending, replacing_confirmed_owner) = match &self.lifecycle {
            SessionLifecycle::Unowned {
                pending: Some(pending),
            } => (pending.clone(), false),
            SessionLifecycle::Owned {
                active: OwnedActivity::PendingTakeover(pending),
                ..
            } => (pending.clone(), true),
            SessionLifecycle::Unowned { pending: None }
            | SessionLifecycle::Owned {
                active: OwnedActivity::Idle | OwnedActivity::InFlight(_),
                ..
            } => {
                return Err(ClientSessionStoreError::InvalidState(
                    "owner acquisition response received without a durable pending acquisition"
                        .to_owned(),
                ));
            }
        };
        validate_acquired_epoch(
            pending.expected_owner_epoch,
            owner_epoch,
            replacing_confirmed_owner,
        )?;
        let owner = DurableSessionOwner {
            owner_epoch,
            owner_instance_id: pending.owner_instance_id,
        };
        let next_sequence = CommandSequence::new(1)
            .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?;
        let next = SessionLifecycle::Owned {
            owner: owner.clone(),
            next_sequence,
            active: OwnedActivity::Idle,
        };
        self.commit_lifecycle(next)?;
        Ok(owner)
    }

    /// Durably reserve one exact owner-aware mutation before network submission.
    ///
    /// # Errors
    ///
    /// Returns operation-blocked until ownership is confirmed and prior ambiguity is resolved,
    /// protocol errors while encoding the request, sequence exhaustion, or durability errors.
    pub fn reserve_command(
        &mut self,
        request: BrokerRequest,
    ) -> Result<ReservedCommand, ClientSessionStoreError> {
        let (owner, sequence) = match &self.lifecycle {
            SessionLifecycle::Unowned { pending: Some(_) }
            | SessionLifecycle::Owned {
                active: OwnedActivity::PendingTakeover(_),
                ..
            } => {
                return Err(ClientSessionStoreError::OperationBlocked(
                    "cannot reserve a command while owner acquisition is unresolved",
                ));
            }
            SessionLifecycle::Owned {
                active: OwnedActivity::InFlight(_),
                ..
            } => {
                return Err(ClientSessionStoreError::OperationBlocked(
                    "cannot reserve a second command while an in-flight command is unresolved",
                ));
            }
            SessionLifecycle::Unowned { pending: None } => {
                return Err(ClientSessionStoreError::OperationBlocked(
                    "cannot reserve a command before Broker owner acquisition",
                ));
            }
            SessionLifecycle::Owned {
                owner,
                next_sequence,
                active: OwnedActivity::Idle,
            } => (owner.clone(), *next_sequence),
        };
        if request.operation() == Operation::Health {
            return Err(ClientSessionStoreError::OperationBlocked(
                "durable command sessions are mutation-only",
            ));
        }
        if sequence.get() == u64::MAX {
            return Err(ClientSessionStoreError::SequenceExhausted);
        }
        let identity = CommandIdentity::new_with_owner(
            self.session_id().clone(),
            owner.owner_epoch,
            owner.owner_instance_id.clone(),
            sequence,
        );
        let request_frame = String::from_utf8(encode_request(&request)?)
            .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?;
        let reserved = ReservedCommand { identity, request };
        let next = SessionLifecycle::Owned {
            owner,
            next_sequence: sequence,
            active: OwnedActivity::InFlight(Box::new(InFlightEntry {
                command: reserved.clone(),
                request_frame,
            })),
        };
        self.commit_lifecycle(next)?;
        Ok(reserved)
    }

    /// Recover the exact in-flight mutation identity/request that remains ambiguous after a crash.
    ///
    /// # Errors
    ///
    /// Infallible in-memory accessor; keeps `Result` for API stability.
    pub fn in_flight(&self) -> Result<Option<ReservedCommand>, ClientSessionStoreError> {
        Ok(match &self.lifecycle {
            SessionLifecycle::Owned {
                active: OwnedActivity::InFlight(entry),
                ..
            } => Some(entry.command.clone()),
            SessionLifecycle::Unowned { .. }
            | SessionLifecycle::Owned {
                active: OwnedActivity::Idle | OwnedActivity::PendingTakeover(_),
                ..
            } => None,
        })
    }

    /// Acknowledge a definitive Broker outcome for the persisted command and advance the sequence.
    ///
    /// # Errors
    ///
    /// Returns invalid-state when `identity` does not match the current in-flight command, or on
    /// durability failure.
    pub fn acknowledge_in_flight_outcome(
        &mut self,
        identity: &CommandIdentity,
    ) -> Result<(), ClientSessionStoreError> {
        let owner = match &self.lifecycle {
            SessionLifecycle::Owned {
                owner,
                active: OwnedActivity::InFlight(entry),
                ..
            } => {
                if entry.command.identity() != identity {
                    return Err(ClientSessionStoreError::InvalidState(
                        "outcome identity does not match durable in-flight command".to_owned(),
                    ));
                }
                owner.clone()
            }
            SessionLifecycle::Unowned { .. }
            | SessionLifecycle::Owned {
                active: OwnedActivity::Idle | OwnedActivity::PendingTakeover(_),
                ..
            } => {
                return Err(ClientSessionStoreError::InvalidState(
                    "cannot acknowledge an outcome without an in-flight command".to_owned(),
                ));
            }
        };
        let next_sequence = identity
            .sequence()
            .get()
            .checked_add(1)
            .ok_or(ClientSessionStoreError::SequenceExhausted)?;
        let next_sequence = CommandSequence::new(next_sequence)
            .map_err(|error| ClientSessionStoreError::InvalidState(error.to_string()))?;
        let next = SessionLifecycle::Owned {
            owner,
            next_sequence,
            active: OwnedActivity::Idle,
        };
        self.commit_lifecycle(next)
    }

    /// Durably release an in-flight command explicitly classified as `REJECTED` without advancing
    /// the sequence (must never be called for `UNKNOWN` outcomes).
    ///
    /// # Errors
    ///
    /// Returns invalid-state when `identity` does not match the current in-flight command, or on
    /// durability failure.
    pub fn release_rejected_in_flight(
        &mut self,
        identity: &CommandIdentity,
    ) -> Result<(), ClientSessionStoreError> {
        let (owner, next_sequence) = match &self.lifecycle {
            SessionLifecycle::Owned {
                owner,
                next_sequence,
                active: OwnedActivity::InFlight(entry),
            } => {
                if entry.command.identity() != identity {
                    return Err(ClientSessionStoreError::InvalidState(
                        "rejected outcome identity does not match durable in-flight command"
                            .to_owned(),
                    ));
                }
                (owner.clone(), *next_sequence)
            }
            SessionLifecycle::Unowned { .. }
            | SessionLifecycle::Owned {
                active: OwnedActivity::Idle | OwnedActivity::PendingTakeover(_),
                ..
            } => {
                return Err(ClientSessionStoreError::InvalidState(
                    "cannot release a rejected command without an in-flight command".to_owned(),
                ));
            }
        };
        let next = SessionLifecycle::Owned {
            owner,
            next_sequence,
            active: OwnedActivity::Idle,
        };
        self.commit_lifecycle(next)
    }

    fn commit_lifecycle(&mut self, next: SessionLifecycle) -> Result<(), ClientSessionStoreError> {
        persist_state(&self.path, &next.to_persisted_state(self.session_id()))?;
        self.lifecycle = next;
        Ok(())
    }
}

impl Drop for DurableClientSessionStore {
    fn drop(&mut self) {
        let _ = self.lock_file.unlock();
    }
}

fn validate_acquired_epoch(
    expected: SessionOwnerEpoch,
    actual: SessionOwnerEpoch,
    replacing_confirmed_owner: bool,
) -> Result<(), ClientSessionStoreError> {
    let advanced = expected.get().checked_add(1);
    if replacing_confirmed_owner && advanced == Some(actual.get()) {
        return Ok(());
    }
    if !replacing_confirmed_owner && (actual == expected || advanced == Some(actual.get())) {
        return Ok(());
    }
    Err(ClientSessionStoreError::InvalidState(format!(
        "Broker returned owner epoch {} for expected epoch {}",
        actual.get(),
        expected.get()
    )))
}
