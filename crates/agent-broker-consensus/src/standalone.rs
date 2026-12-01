use std::collections::BTreeMap;

use agent_broker_application::{BrokerError, BrokerErrorCode, ConsensusAdapter};
use agent_broker_application::{
    CommandSessionId, CommandSessionOwnerRecord, CommandSessionOwnerStatus, SessionOwnerEpoch,
    SessionOwnerInstanceId,
};
use agent_broker_domain::authority::AuthorityFence;
use agent_broker_domain::commands::BrokerCommand;
use agent_broker_domain::results::BrokerMutationResult;
use agent_broker_domain::{
    AuthorityFenceCheckpoint, AuthorityFenceKey, AuthorityId, AuthorityOwnerId, BrokerStateMachine,
    CommandSessionOwnerCheckpoint, ConsumerGroupDirectory, Revision, Term,
};
use agent_broker_storage::{BrokerStateRepository, CommandSessionOwnerTransition, RepositoryError};
use ring::digest::{SHA256, digest};

const FAIL_STOPPED_MESSAGE: &str = "Standalone Broker is fail-stopped after a durability failure.";
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

enum StandaloneOwnerPlan {
    AlreadyOwned(SessionOwnerEpoch),
    Commit {
        owner_epoch: SessionOwnerEpoch,
        expected_owner: Option<CommandSessionOwnerCheckpoint>,
        legacy_authority_fence: Option<AuthorityFenceCheckpoint>,
    },
}

/// Single-node commit adapter preserving the same durability/fencing contract as future consensus.
#[derive(Debug)]
pub struct StandaloneConsensusAdapter<R> {
    repository: R,
    machine: BrokerStateMachine,
    command_session_owners: BTreeMap<CommandSessionId, CommandSessionOwnerRecord>,
    applied_index: u64,
    poisoned: bool,
}

impl<R: BrokerStateRepository> StandaloneConsensusAdapter<R> {
    /// Load durable state and construct the single-owner standalone consensus path.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerErrorCode::PersistenceError`] when durable recovery fails or the recovered
    /// checkpoint cannot reconstruct the deterministic state machine.
    pub fn new(mut repository: R) -> Result<Self, BrokerError> {
        let mut checkpoint = repository
            .load()
            .map_err(|error| persistence_error(&error))?;
        let applied_index = checkpoint.standalone_commit_position;
        let command_session_owners =
            decode_persisted_owners(std::mem::take(&mut checkpoint.command_session_owners))?;
        if command_session_owners.len() > crate::MAX_COMMAND_SESSIONS {
            return Err(BrokerError::new(
                BrokerErrorCode::PersistenceError,
                "durable command-session owner count exceeds the configured Broker limit",
            ));
        }
        let machine = BrokerStateMachine::from_checkpoint(checkpoint).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::PersistenceError,
                format!("durable Broker checkpoint is invalid: {error}"),
            )
        })?;
        Ok(Self {
            repository,
            machine,
            command_session_owners,
            applied_index,
            poisoned: false,
        })
    }

    /// Return whether a durability failure has permanently fail-stopped this adapter instance.
    #[must_use]
    pub const fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Borrow the current in-process state for diagnostics/read-model construction.
    #[must_use]
    pub const fn state_machine(&self) -> &BrokerStateMachine {
        &self.machine
    }
}

impl<R: BrokerStateRepository> ConsensusAdapter for StandaloneConsensusAdapter<R> {
    fn term(&self) -> Term {
        self.machine.state().term()
    }

    fn revision(&self) -> Revision {
        self.machine.state().revision()
    }

    fn group_directory(&mut self) -> Result<ConsumerGroupDirectory, BrokerError> {
        if self.poisoned {
            return Err(BrokerError::new(
                BrokerErrorCode::PersistenceError,
                FAIL_STOPPED_MESSAGE,
            ));
        }
        Ok(self.machine.state().group_directory())
    }

    fn propose(&mut self, command: BrokerCommand) -> Result<BrokerMutationResult, BrokerError> {
        if self.poisoned {
            return Err(BrokerError::new(
                BrokerErrorCode::PersistenceError,
                FAIL_STOPPED_MESSAGE,
            ));
        }

        if let Some(key) = generic_authority_key(&command)
            && self
                .command_session_owners
                .keys()
                .any(|session_id| session_id.as_str() == key)
        {
            return Err(BrokerError::new(
                BrokerErrorCode::StaleFence,
                "generic authority fences cannot mutate a typed command-session owner",
            ));
        }

        let before_revision = self.machine.state().revision();
        let applied = self.machine.apply(command).map_err(BrokerError::from)?;
        if self.machine.state().revision() == before_revision {
            return Ok(applied.result);
        }

        if let Err(error) = self
            .repository
            .commit(self.machine.state(), &applied.changes)
        {
            self.poisoned = true;
            return Err(persistence_error(&error));
        }
        self.applied_index = self
            .repository
            .standalone_commit_position()
            .max(self.applied_index);
        Ok(applied.result)
    }

    fn acquire_command_session_owner(
        &mut self,
        session_id: CommandSessionId,
        expected_owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<SessionOwnerEpoch, BrokerError> {
        if self.poisoned {
            return Err(BrokerError::new(
                BrokerErrorCode::PersistenceError,
                FAIL_STOPPED_MESSAGE,
            ));
        }

        let plan = plan_owner_transition(
            &self.command_session_owners,
            &self.machine,
            &session_id,
            expected_owner_epoch,
            &owner_instance_id,
        )?;
        let (next_owner_epoch, expected_owner, legacy_authority_fence) = match plan {
            StandaloneOwnerPlan::AlreadyOwned(owner_epoch) => return Ok(owner_epoch),
            StandaloneOwnerPlan::Commit {
                owner_epoch,
                expected_owner,
                legacy_authority_fence,
            } => (owner_epoch, expected_owner, legacy_authority_fence),
        };

        let next_owner = CommandSessionOwnerCheckpoint {
            session_id: session_id.as_str().to_owned(),
            owner_epoch: next_owner_epoch.get(),
            owner_instance_id: owner_instance_id.as_str().to_owned(),
        };
        let transition = CommandSessionOwnerTransition {
            expected_owner,
            legacy_authority_fence,
            next_owner,
        };
        if let Err(error) = self
            .repository
            .commit_command_session_owner_transition(self.machine.state(), &transition)
        {
            self.poisoned = true;
            return Err(persistence_error(&error));
        }
        self.applied_index = self
            .repository
            .standalone_commit_position()
            .max(self.applied_index);
        self.command_session_owners.insert(
            session_id,
            CommandSessionOwnerRecord {
                owner_epoch: next_owner_epoch,
                owner_instance_id: Some(owner_instance_id),
            },
        );
        Ok(next_owner_epoch)
    }

    fn command_session_owner_status(
        &mut self,
        session_id: &CommandSessionId,
    ) -> Result<CommandSessionOwnerStatus, BrokerError> {
        if self.poisoned {
            return Err(BrokerError::new(
                BrokerErrorCode::PersistenceError,
                FAIL_STOPPED_MESSAGE,
            ));
        }
        let owner = match self.command_session_owners.get(session_id) {
            Some(owner) => Some(owner.clone()),
            None => legacy_owner_record(&self.machine, session_id)?.map(|(owner, _)| owner),
        };
        Ok(CommandSessionOwnerStatus {
            owner,
            applied_index: self.applied_index,
        })
    }
}

fn plan_owner_transition(
    owners: &BTreeMap<CommandSessionId, CommandSessionOwnerRecord>,
    machine: &BrokerStateMachine,
    session_id: &CommandSessionId,
    expected_owner_epoch: SessionOwnerEpoch,
    owner_instance_id: &SessionOwnerInstanceId,
) -> Result<StandaloneOwnerPlan, BrokerError> {
    if let Some(current) = owners.get(session_id) {
        let current_instance = current.owner_instance_id.as_ref().ok_or_else(|| {
            BrokerError::new(
                BrokerErrorCode::PersistenceError,
                "durable command-session owner is missing its owner instance",
            )
        })?;
        let exact_retry = expected_owner_epoch
            .get()
            .checked_add(1)
            .is_some_and(|epoch| epoch == current.owner_epoch.get());
        if current_instance == owner_instance_id
            && (expected_owner_epoch == current.owner_epoch || exact_retry)
        {
            return Ok(StandaloneOwnerPlan::AlreadyOwned(current.owner_epoch));
        }
        if expected_owner_epoch != current.owner_epoch {
            return Err(stale_owner_epoch(
                session_id,
                expected_owner_epoch,
                current.owner_epoch,
            ));
        }
        return Ok(StandaloneOwnerPlan::Commit {
            owner_epoch: next_owner_epoch(session_id, current.owner_epoch)?,
            expected_owner: Some(owner_checkpoint(session_id, current)?),
            legacy_authority_fence: None,
        });
    }

    if owners.len() >= crate::MAX_COMMAND_SESSIONS {
        return Err(BrokerError::new(
            BrokerErrorCode::CapacityExceeded,
            format!(
                "command session capacity reached: max {} active sessions",
                crate::MAX_COMMAND_SESSIONS
            ),
        ));
    }
    if let Some((legacy_owner, legacy_fence)) = legacy_owner_record(machine, session_id)? {
        if expected_owner_epoch != legacy_owner.owner_epoch {
            return Err(stale_owner_epoch(
                session_id,
                expected_owner_epoch,
                legacy_owner.owner_epoch,
            ));
        }
        let legacy_instance = legacy_owner.owner_instance_id.as_ref().ok_or_else(|| {
            BrokerError::new(
                BrokerErrorCode::PersistenceError,
                "verified legacy owner is missing its owner instance",
            )
        })?;
        let next_epoch = if legacy_instance == owner_instance_id {
            legacy_owner.owner_epoch
        } else {
            next_owner_epoch(session_id, legacy_owner.owner_epoch)?
        };
        return Ok(StandaloneOwnerPlan::Commit {
            owner_epoch: next_epoch,
            expected_owner: None,
            legacy_authority_fence: Some(legacy_fence),
        });
    }
    if expected_owner_epoch != SessionOwnerEpoch::INITIAL {
        return Err(stale_owner_epoch(
            session_id,
            expected_owner_epoch,
            SessionOwnerEpoch::INITIAL,
        ));
    }
    Ok(StandaloneOwnerPlan::Commit {
        owner_epoch: SessionOwnerEpoch::INITIAL,
        expected_owner: None,
        legacy_authority_fence: None,
    })
}

fn decode_persisted_owners(
    owners: Vec<CommandSessionOwnerCheckpoint>,
) -> Result<BTreeMap<CommandSessionId, CommandSessionOwnerRecord>, BrokerError> {
    let mut decoded = BTreeMap::new();
    for owner in owners {
        let session_id = CommandSessionId::new(owner.session_id).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::PersistenceError,
                format!("durable command-session owner ID is invalid: {error}"),
            )
        })?;
        let owner_epoch = SessionOwnerEpoch::new(owner.owner_epoch).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::PersistenceError,
                format!("durable command-session owner epoch is invalid: {error}"),
            )
        })?;
        let owner_instance_id =
            SessionOwnerInstanceId::new(owner.owner_instance_id).map_err(|error| {
                BrokerError::new(
                    BrokerErrorCode::PersistenceError,
                    format!("durable command-session owner instance is invalid: {error}"),
                )
            })?;
        let record = CommandSessionOwnerRecord {
            owner_epoch,
            owner_instance_id: Some(owner_instance_id),
        };
        if decoded.insert(session_id, record).is_some() {
            return Err(BrokerError::new(
                BrokerErrorCode::PersistenceError,
                "durable command-session owner checkpoint contains duplicate sessions",
            ));
        }
    }
    Ok(decoded)
}

fn owner_checkpoint(
    session_id: &CommandSessionId,
    owner: &CommandSessionOwnerRecord,
) -> Result<CommandSessionOwnerCheckpoint, BrokerError> {
    let owner_instance_id = owner.owner_instance_id.as_ref().ok_or_else(|| {
        BrokerError::new(
            BrokerErrorCode::PersistenceError,
            "durable command-session owner is missing its owner instance",
        )
    })?;
    Ok(CommandSessionOwnerCheckpoint {
        session_id: session_id.as_str().to_owned(),
        owner_epoch: owner.owner_epoch.get(),
        owner_instance_id: owner_instance_id.as_str().to_owned(),
    })
}

fn legacy_owner_record(
    machine: &BrokerStateMachine,
    session_id: &CommandSessionId,
) -> Result<Option<(CommandSessionOwnerRecord, AuthorityFenceCheckpoint)>, BrokerError> {
    let key = AuthorityFenceKey::new(session_id.as_str()).map_err(|error| {
        BrokerError::new(
            BrokerErrorCode::InternalError,
            format!("command-session authority key is invalid: {error}"),
        )
    })?;
    let Some(fence) = machine.state().authority_fence(&key) else {
        return Ok(None);
    };
    let AuthorityFence::Record {
        revision,
        authority_id,
        owner_instance_id,
    } = fence
    else {
        return Err(BrokerError::new(
            BrokerErrorCode::StaleFence,
            "released generic authority fence cannot be adopted as a command-session owner",
        ));
    };
    let owner_epoch = SessionOwnerEpoch::new(revision.get()).map_err(|error| {
        BrokerError::new(
            BrokerErrorCode::StaleFence,
            format!("legacy command-session owner epoch is invalid: {error}"),
        )
    })?;
    let expected_authority_id =
        standalone_owner_authority_id(session_id, owner_epoch, owner_instance_id)?;
    if authority_id != &expected_authority_id {
        return Err(BrokerError::new(
            BrokerErrorCode::StaleFence,
            "generic authority record does not match the canonical command-session owner tuple",
        ));
    }
    let owner_instance_id =
        SessionOwnerInstanceId::new(owner_instance_id.as_str()).map_err(|error| {
            BrokerError::new(
                BrokerErrorCode::StaleFence,
                format!("legacy command-session owner instance is invalid: {error}"),
            )
        })?;
    let owner = CommandSessionOwnerRecord {
        owner_epoch,
        owner_instance_id: Some(owner_instance_id),
    };
    let checkpoint = AuthorityFenceCheckpoint {
        key,
        fence: fence.clone(),
    };
    Ok(Some((owner, checkpoint)))
}

fn standalone_owner_authority_id(
    session_id: &CommandSessionId,
    owner_epoch: SessionOwnerEpoch,
    owner_instance_id: &AuthorityOwnerId,
) -> Result<AuthorityId, BrokerError> {
    const REQUEST_DOMAIN: &[u8] = b"heterarchy-orchestration:broker-owner:v1";
    let mut input = Vec::with_capacity(
        REQUEST_DOMAIN.len()
            + 1
            + 21
            + 1
            + session_id.as_str().len()
            + 1
            + 8
            + 1
            + owner_instance_id.as_str().len(),
    );
    input.extend_from_slice(REQUEST_DOMAIN);
    input.extend_from_slice(b":standalone-authority");
    input.push(0);
    input.extend_from_slice(session_id.as_str().as_bytes());
    input.push(0);
    input.extend_from_slice(&owner_epoch.get().to_be_bytes());
    input.push(0);
    input.extend_from_slice(owner_instance_id.as_str().as_bytes());
    let digest = digest(&SHA256, &input);
    let mut hex = String::with_capacity(32);
    for byte in &digest.as_ref()[..16] {
        hex.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
        hex.push(char::from(HEX_DIGITS[usize::from(byte & 0x0f)]));
    }
    let value = format!(
        "orch-owner-auth-{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32],
    );
    AuthorityId::new(value).map_err(|error| {
        BrokerError::new(
            BrokerErrorCode::InternalError,
            format!("canonical command-session authority ID is invalid: {error}"),
        )
    })
}

fn generic_authority_key(command: &BrokerCommand) -> Option<&str> {
    match command {
        BrokerCommand::RecordAuthorityFence(command) => Some(command.key.as_str()),
        BrokerCommand::ReleaseAuthorityFence(command) => Some(command.key.as_str()),
        _ => None,
    }
}

fn next_owner_epoch(
    session_id: &CommandSessionId,
    current: SessionOwnerEpoch,
) -> Result<SessionOwnerEpoch, BrokerError> {
    let next = current.get().checked_add(1).ok_or_else(|| {
        BrokerError::new(
            BrokerErrorCode::CapacityExceeded,
            format!("command session {session_id} owner epoch is exhausted"),
        )
    })?;
    SessionOwnerEpoch::new(next)
        .map_err(|error| BrokerError::new(BrokerErrorCode::CapacityExceeded, error.to_string()))
}

fn stale_owner_epoch(
    session_id: &CommandSessionId,
    expected: SessionOwnerEpoch,
    actual: SessionOwnerEpoch,
) -> BrokerError {
    BrokerError::new(
        BrokerErrorCode::StaleFence,
        format!(
            "command session {session_id} expected owner epoch {} but Broker-authoritative epoch is {}",
            expected.get(),
            actual.get()
        ),
    )
}

fn persistence_error(error: &RepositoryError) -> BrokerError {
    BrokerError::new(BrokerErrorCode::PersistenceError, error.to_string())
}
