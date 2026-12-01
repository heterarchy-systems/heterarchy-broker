use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use agent_broker_domain::results::StateChangeSet;
use agent_broker_domain::{
    BrokerCheckpoint, BrokerState, CommandSessionOwnerCheckpoint, Revision, Term,
};

use crate::filesystem_durability::{
    append_synced, fsync_compatible, truncate_synced, write_snapshot_atomic,
};
use crate::journal_v1::{
    CommandSessionOwnerTransition, JournalMutation, encode_command_session_owner_transition,
    encode_journal_mutation_with_schema_version,
};
use crate::snapshot_v1::{SCHEMA_VERSION, SESSION_OWNER_SCHEMA_VERSION};
use crate::{
    RepositoryError, StorageError, apply_journal_mutation, decode_journal_mutation,
    decode_snapshot, encode_snapshot,
};

const DEFAULT_COMPACT_EVERY: u64 = 4_096;
const DEFAULT_MAX_JOURNAL_BYTES: u64 = 8 * 1024 * 1024;
const MIN_MAX_JOURNAL_BYTES: u64 = 4_096;
const MAX_JOURNAL_RECORD_BYTES: usize = 128 * 1024 * 1024;

/// Bounded compaction policy for the standalone durable journal.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct JournalCompactionPolicy {
    compact_every: NonZeroU64,
    max_journal_bytes: u64,
}

impl JournalCompactionPolicy {
    /// Construct a validated journal compaction policy.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryError::InvalidConfiguration`] for a zero commit interval or a byte
    /// threshold below the Python reference minimum of 4096 bytes.
    pub fn new(compact_every: u64, max_journal_bytes: u64) -> Result<Self, RepositoryError> {
        let compact_every = NonZeroU64::new(compact_every).ok_or(
            RepositoryError::InvalidConfiguration("compact_every must be positive"),
        )?;
        if max_journal_bytes < MIN_MAX_JOURNAL_BYTES {
            return Err(RepositoryError::InvalidConfiguration(
                "max_journal_bytes must be at least 4096",
            ));
        }
        Ok(Self {
            compact_every,
            max_journal_bytes,
        })
    }
}

impl Default for JournalCompactionPolicy {
    fn default() -> Self {
        Self {
            compact_every: NonZeroU64::new(DEFAULT_COMPACT_EVERY).unwrap_or(NonZeroU64::MIN),
            max_journal_bytes: DEFAULT_MAX_JOURNAL_BYTES,
        }
    }
}

/// Persistence port used by the single-node consensus implementation.
pub trait BrokerStateRepository {
    /// Load the latest durable logical checkpoint.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryError`] when snapshot/journal I/O or strict recovery validation fails.
    fn load(&mut self) -> Result<BrokerCheckpoint, RepositoryError>;

    /// Durably persist one already-validated state-machine mutation.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryError`] when journal encoding, append/fsync, or required deferred
    /// compaction cannot satisfy the durability contract.
    fn commit(
        &mut self,
        state: &BrokerState,
        changes: &StateChangeSet,
    ) -> Result<(), RepositoryError>;

    /// Durably compare-and-swap one command-session owner record.
    ///
    /// The exact prior typed owner or legacy generic fence is supplied as transition evidence.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryError`] when owner persistence is unsupported, the expected persisted
    /// owner does not match, or the owner journal cannot be durably committed.
    fn commit_command_session_owner_transition(
        &mut self,
        _state: &BrokerState,
        _transition: &CommandSessionOwnerTransition,
    ) -> Result<(), RepositoryError> {
        Err(RepositoryError::InvalidConfiguration(
            "command-session owner persistence is not supported by this repository",
        ))
    }

    /// Return the durable standalone commit position after the most recent committed mutation.
    #[must_use]
    fn standalone_commit_position(&self) -> u64 {
        0
    }
}

/// Incremental fsync journal with crash-safe periodic snapshot compaction.
#[derive(Debug)]
pub struct JournaledBrokerStateRepository {
    snapshot_path: PathBuf,
    journal_path: PathBuf,
    policy: JournalCompactionPolicy,
    commits_since_compaction: u64,
    journal_bytes: u64,
    compaction_deferred: bool,
    command_session_owners: Vec<CommandSessionOwnerCheckpoint>,
    commit_position: u64,
}

impl JournaledBrokerStateRepository {
    /// Construct a repository using the Python-compatible default journal path when omitted.
    #[must_use]
    pub fn new(
        snapshot_path: impl Into<PathBuf>,
        journal_path: Option<PathBuf>,
        policy: JournalCompactionPolicy,
    ) -> Self {
        let snapshot_path = snapshot_path.into();
        let journal_path = journal_path.unwrap_or_else(|| default_journal_path(&snapshot_path));
        Self {
            snapshot_path,
            journal_path,
            policy,
            commits_since_compaction: 0,
            journal_bytes: 0,
            compaction_deferred: false,
            command_session_owners: Vec::new(),
            commit_position: 0,
        }
    }

    /// Borrow the configured snapshot path.
    #[must_use]
    pub fn snapshot_path(&self) -> &Path {
        &self.snapshot_path
    }

    /// Borrow the configured journal path.
    #[must_use]
    pub fn journal_path(&self) -> &Path {
        &self.journal_path
    }

    /// Return whether the last post-commit compaction attempt failed after the WAL was durable.
    #[must_use]
    pub const fn compaction_deferred(&self) -> bool {
        self.compaction_deferred
    }

    fn should_compact(&self) -> bool {
        self.commits_since_compaction >= self.policy.compact_every.get()
            || self.journal_bytes >= self.policy.max_journal_bytes
    }

    fn compact(&mut self, state: &BrokerState) -> Result<(), RepositoryError> {
        let owners = self.command_session_owners.clone();
        self.compact_with_owner_state(state, &owners, self.commit_position)
    }

    fn compact_with_owner_state(
        &mut self,
        state: &BrokerState,
        owners: &[CommandSessionOwnerCheckpoint],
        commit_position: u64,
    ) -> Result<(), RepositoryError> {
        let mut checkpoint = state.checkpoint();
        checkpoint.command_session_owners.clear();
        checkpoint.command_session_owners.extend_from_slice(owners);
        checkpoint.standalone_commit_position = commit_position;
        let payload = encode_snapshot(&checkpoint)?;
        write_snapshot_atomic(&self.snapshot_path, &payload)?;
        truncate_synced(&self.journal_path)?;
        self.commits_since_compaction = 0;
        self.journal_bytes = 0;
        Ok(())
    }

    fn replay_journal(&self, checkpoint: &mut BrokerCheckpoint) -> Result<u64, RepositoryError> {
        let mut journal = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.journal_path)
            .map_err(|error| RepositoryError::io("journal open for replay failed", error))?;
        let size = journal
            .metadata()
            .map_err(|error| RepositoryError::io("journal metadata read failed", error))?
            .len();
        let reader_file = journal
            .try_clone()
            .map_err(|error| RepositoryError::io("journal replay handle clone failed", error))?;
        let mut reader = BufReader::new(reader_file);
        let mut offset = 0_u64;
        let mut applied_records = 0_u64;
        let mut line = Vec::new();

        while offset < size {
            line.clear();
            let read = read_bounded_record(&mut reader, &mut line)?;
            if read == 0 {
                break;
            }
            let read = u64::try_from(read).map_err(|_| {
                RepositoryError::Storage(StorageError::InvalidFormat(
                    "journal record length does not fit u64".to_owned(),
                ))
            })?;
            let next_offset = offset.checked_add(read).ok_or_else(|| {
                RepositoryError::Storage(StorageError::InvalidFormat(
                    "journal replay offset overflowed".to_owned(),
                ))
            })?;
            let is_final = next_offset == size;
            if !line.ends_with(b"\n") {
                if is_final {
                    truncate_torn_tail(&mut journal, offset)?;
                    return Ok(applied_records);
                }
                return Err(StorageError::InvalidFormat(
                    "journal contains a torn record before its tail".to_owned(),
                )
                .into());
            }
            if serde_json::from_slice::<serde_json::Value>(&line).is_err() {
                if is_final {
                    truncate_torn_tail(&mut journal, offset)?;
                    return Ok(applied_records);
                }
                return Err(StorageError::InvalidFormat(
                    "journal contains invalid JSON before its tail".to_owned(),
                )
                .into());
            }
            let mutation = decode_journal_mutation(&line)?;
            if apply_journal_mutation(checkpoint, mutation)? {
                applied_records = applied_records.checked_add(1).ok_or_else(|| {
                    RepositoryError::Storage(StorageError::InvalidFormat(
                        "journal commit accounting overflowed".to_owned(),
                    ))
                })?;
            }
            offset = next_offset;
        }
        Ok(applied_records)
    }
}

impl BrokerStateRepository for JournaledBrokerStateRepository {
    fn load(&mut self) -> Result<BrokerCheckpoint, RepositoryError> {
        let mut checkpoint = load_snapshot(&self.snapshot_path)?;
        self.journal_bytes = 0;
        let mut replayed_commits = 0;
        if self
            .journal_path
            .try_exists()
            .map_err(|error| RepositoryError::io("journal existence check failed", error))?
        {
            replayed_commits = self.replay_journal(&mut checkpoint)?;
            self.journal_bytes = self
                .journal_path
                .metadata()
                .map_err(|error| RepositoryError::io("journal size read failed", error))?
                .len();
        }
        self.command_session_owners
            .clone_from(&checkpoint.command_session_owners);
        self.commit_position = checkpoint.standalone_commit_position;
        self.commits_since_compaction = replayed_commits;
        self.compaction_deferred = false;
        Ok(checkpoint)
    }

    fn commit(
        &mut self,
        state: &BrokerState,
        changes: &StateChangeSet,
    ) -> Result<(), RepositoryError> {
        if self.compaction_deferred {
            let next_commit_position = self.commit_position.checked_add(1).ok_or_else(|| {
                StorageError::InvalidFormat("standalone commit position is exhausted".to_owned())
            })?;
            let owners = self.command_session_owners.clone();
            self.compact_with_owner_state(state, &owners, next_commit_position)?;
            self.commit_position = next_commit_position;
            self.compaction_deferred = false;
            return Ok(());
        }

        let schema_version = if self.command_session_owners.is_empty() {
            SCHEMA_VERSION
        } else {
            SESSION_OWNER_SCHEMA_VERSION
        };
        let next_commit_position = self.commit_position.checked_add(1).ok_or_else(|| {
            StorageError::InvalidFormat("standalone commit position is exhausted".to_owned())
        })?;
        if schema_version == SCHEMA_VERSION && next_commit_position != state.revision().get() {
            return Err(StorageError::InvalidFormat(
                "legacy schema cannot preserve an advanced standalone commit position".to_owned(),
            )
            .into());
        }
        let commit_position =
            (schema_version == SESSION_OWNER_SCHEMA_VERSION).then_some(next_commit_position);
        let payload = encode_journal_mutation_with_schema_version(
            state,
            changes,
            schema_version,
            commit_position,
        )?;
        append_synced(&self.journal_path, &payload)?;
        self.commit_position = next_commit_position;
        let payload_len = u64::try_from(payload.len()).map_err(|_| {
            RepositoryError::Storage(StorageError::InvalidFormat(
                "journal payload length does not fit u64".to_owned(),
            ))
        })?;
        self.journal_bytes = self.journal_bytes.checked_add(payload_len).ok_or_else(|| {
            RepositoryError::Storage(StorageError::InvalidFormat(
                "journal byte accounting overflowed".to_owned(),
            ))
        })?;
        self.commits_since_compaction =
            self.commits_since_compaction
                .checked_add(1)
                .ok_or_else(|| {
                    RepositoryError::Storage(StorageError::InvalidFormat(
                        "journal commit accounting overflowed".to_owned(),
                    ))
                })?;

        if self.should_compact() && self.compact(state).is_err() {
            self.compaction_deferred = true;
        }
        Ok(())
    }

    fn commit_command_session_owner_transition(
        &mut self,
        state: &BrokerState,
        transition: &CommandSessionOwnerTransition,
    ) -> Result<(), RepositoryError> {
        let mut candidate = state.checkpoint();
        candidate
            .command_session_owners
            .clone_from(&self.command_session_owners);
        candidate.standalone_commit_position = self.commit_position;
        let next_commit_position = self.commit_position.checked_add(1).ok_or_else(|| {
            StorageError::InvalidFormat("standalone commit position is exhausted".to_owned())
        })?;
        let mutation = JournalMutation {
            term: state.term(),
            revision: state.revision(),
            standalone_commit_position: Some(next_commit_position),
            namespaces: Vec::new(),
            tasks: Vec::new(),
            deleted_tasks: Vec::new(),
            groups: Vec::new(),
            authority_fences: Vec::new(),
            command_session_owner_transition: Some(transition.clone()),
        };
        if !apply_journal_mutation(&mut candidate, mutation)? {
            return Ok(());
        }
        if self.compaction_deferred {
            self.compact_with_owner_state(
                state,
                &candidate.command_session_owners,
                next_commit_position,
            )?;
            self.command_session_owners = candidate.command_session_owners;
            self.commit_position = next_commit_position;
            self.compaction_deferred = false;
            return Ok(());
        }
        let payload =
            encode_command_session_owner_transition(state, transition, next_commit_position)?;
        append_synced(&self.journal_path, &payload)?;
        self.command_session_owners = candidate.command_session_owners;
        self.commit_position = next_commit_position;
        let payload_len = u64::try_from(payload.len()).map_err(|_| {
            RepositoryError::Storage(StorageError::InvalidFormat(
                "journal payload length does not fit u64".to_owned(),
            ))
        })?;
        self.journal_bytes = self.journal_bytes.checked_add(payload_len).ok_or_else(|| {
            RepositoryError::Storage(StorageError::InvalidFormat(
                "journal byte accounting overflowed".to_owned(),
            ))
        })?;
        self.commits_since_compaction =
            self.commits_since_compaction
                .checked_add(1)
                .ok_or_else(|| {
                    RepositoryError::Storage(StorageError::InvalidFormat(
                        "journal commit accounting overflowed".to_owned(),
                    ))
                })?;
        if self.should_compact() && self.compact(state).is_err() {
            self.compaction_deferred = true;
        }
        Ok(())
    }

    fn standalone_commit_position(&self) -> u64 {
        self.commit_position
    }
}

fn load_snapshot(path: &Path) -> Result<BrokerCheckpoint, RepositoryError> {
    if !path
        .try_exists()
        .map_err(|error| RepositoryError::io("snapshot existence check failed", error))?
    {
        return Ok(empty_checkpoint());
    }
    let payload =
        fs::read(path).map_err(|error| RepositoryError::io("snapshot read failed", error))?;
    decode_snapshot(&payload).map_err(RepositoryError::from)
}

fn empty_checkpoint() -> BrokerCheckpoint {
    BrokerCheckpoint {
        term: Term::INITIAL,
        revision: Revision::new(0),
        standalone_commit_position: 0,
        namespaces: Vec::new(),
        tasks: Vec::new(),
        groups: Vec::new(),
        authority_fences: Vec::new(),
        command_session_owners: Vec::new(),
    }
}

fn default_journal_path(snapshot_path: &Path) -> PathBuf {
    let mut extension = snapshot_path
        .extension()
        .map_or_else(OsString::new, std::ffi::OsStr::to_os_string);
    if extension.is_empty() {
        extension.push("journal");
    } else {
        extension.push(".journal");
    }
    snapshot_path.with_extension(extension)
}

fn truncate_torn_tail(journal: &mut File, offset: u64) -> Result<(), RepositoryError> {
    journal
        .set_len(offset)
        .map_err(|error| RepositoryError::io("torn journal tail truncation failed", error))?;
    fsync_compatible(journal)
        .map_err(|error| RepositoryError::io("torn journal tail fsync failed", error))
}

fn read_bounded_record(
    reader: &mut impl BufRead,
    line: &mut Vec<u8>,
) -> Result<usize, RepositoryError> {
    loop {
        let available = reader
            .fill_buf()
            .map_err(|error| RepositoryError::io("journal replay read failed", error))?;
        if available.is_empty() {
            return Ok(line.len());
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let consumed = newline.map_or(available.len(), |position| position + 1);
        if line.len().saturating_add(consumed) > MAX_JOURNAL_RECORD_BYTES {
            return Err(StorageError::InvalidFormat(format!(
                "journal record exceeds {MAX_JOURNAL_RECORD_BYTES} bytes"
            ))
            .into());
        }
        line.extend_from_slice(&available[..consumed]);
        reader.consume(consumed);
        if newline.is_some() {
            return Ok(line.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::default_journal_path;

    #[test]
    fn default_journal_path_matches_python_suffix_behavior() {
        assert_eq!(
            default_journal_path(Path::new("broker-state.json")),
            Path::new("broker-state.json.journal")
        );
        assert_eq!(
            default_journal_path(Path::new("broker-state")),
            Path::new("broker-state.journal")
        );
    }
}
