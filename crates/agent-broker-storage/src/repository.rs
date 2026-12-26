use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use agent_broker_domain::results::StateChangeSet;
use agent_broker_domain::{
    AuthorityFenceCheckpoint, AuthorityFenceKey, BrokerCheckpoint, BrokerState,
    CommandSessionOwnerCheckpoint, Revision, Term,
};
use serde::de::IgnoredAny;

use crate::filesystem_durability::{
    append_synced, fsync_compatible, truncate_synced, write_snapshot_atomic,
};
use crate::journal_v1::{
    CommandSessionOwnerTransition, JournalRecord, OwnerTransitionJournalRecord,
    encode_command_session_owner_transition, encode_journal_mutation,
};
use crate::snapshot_v1::{invalid_format, invalid_value};
use crate::{
    RepositoryError, apply_journal_mutation, decode_journal_mutation, decode_snapshot,
    encode_snapshot,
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
    /// threshold below 4096 bytes.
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
    /// Construct a repository with its journal next to the snapshot.
    #[must_use]
    pub fn new(snapshot_path: impl Into<PathBuf>, policy: JournalCompactionPolicy) -> Self {
        let snapshot_path = snapshot_path.into();
        let journal_path = default_journal_path(&snapshot_path);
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

    fn next_commit_position(&self) -> Result<u64, RepositoryError> {
        self.commit_position
            .checked_add(1)
            .ok_or_else(|| invalid_format("standalone commit position is exhausted").into())
    }

    fn compact(
        &mut self,
        state: &BrokerState,
        owners: Vec<CommandSessionOwnerCheckpoint>,
        commit_position: u64,
    ) -> Result<(), RepositoryError> {
        let mut checkpoint = state.checkpoint();
        checkpoint.command_session_owners = owners;
        checkpoint.standalone_commit_position = commit_position;
        let payload = encode_snapshot(&checkpoint)?;
        write_snapshot_atomic(&self.snapshot_path, &payload)?;
        truncate_synced(&self.journal_path)?;
        self.commits_since_compaction = 0;
        self.journal_bytes = 0;
        Ok(())
    }

    /// Account for one durable journal append, then compact when the policy asks for it. The append
    /// is already committed, so a failed compaction is deferred instead of reported.
    fn finish_append(
        &mut self,
        state: &BrokerState,
        payload_bytes: usize,
    ) -> Result<(), RepositoryError> {
        self.journal_bytes = u64::try_from(payload_bytes)
            .ok()
            .and_then(|bytes| self.journal_bytes.checked_add(bytes))
            .ok_or_else(|| invalid_format("journal byte accounting overflowed"))?;
        self.commits_since_compaction = self
            .commits_since_compaction
            .checked_add(1)
            .ok_or_else(|| invalid_format("journal commit accounting overflowed"))?;
        if self.should_compact() {
            let owners = self.command_session_owners.clone();
            self.compaction_deferred = self.compact(state, owners, self.commit_position).is_err();
        }
        Ok(())
    }

    fn replay_journal(&self, checkpoint: &mut BrokerCheckpoint) -> Result<u64, RepositoryError> {
        let journal = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.journal_path)
            .map_err(|error| RepositoryError::io("journal open for replay failed", error))?;
        let size = journal
            .metadata()
            .map_err(|error| RepositoryError::io("journal metadata read failed", error))?
            .len();
        let mut reader = BufReader::new(&journal);
        let mut offset = 0_u64;
        let mut applied_records = 0_u64;
        let mut line = Vec::new();

        while offset < size {
            line.clear();
            let read = read_bounded_record(&mut reader, &mut line)?;
            if read == 0 {
                break;
            }
            let next_offset = u64::try_from(read)
                .ok()
                .and_then(|read| offset.checked_add(read))
                .ok_or_else(|| invalid_format("journal replay offset overflowed"))?;
            let is_final = next_offset == size;
            if !line.ends_with(b"\n") {
                if is_final {
                    truncate_torn_tail(&journal, offset)?;
                    return Ok(applied_records);
                }
                return Err(
                    invalid_format("journal contains a torn record before its tail").into(),
                );
            }
            let mutation = match decode_journal_mutation(&line) {
                Ok(mutation) => mutation,
                // Only a record that is not JSON at all can be a torn tail.
                Err(_) if serde_json::from_slice::<IgnoredAny>(&line).is_err() => {
                    if is_final {
                        truncate_torn_tail(&journal, offset)?;
                        return Ok(applied_records);
                    }
                    return Err(
                        invalid_format("journal contains invalid JSON before its tail").into(),
                    );
                }
                Err(error) => return Err(error.into()),
            };
            if apply_journal_mutation(checkpoint, mutation)? {
                applied_records = applied_records
                    .checked_add(1)
                    .ok_or_else(|| invalid_format("journal commit accounting overflowed"))?;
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
        let next_commit_position = self.next_commit_position()?;
        if self.compaction_deferred {
            let owners = self.command_session_owners.clone();
            self.compact(state, owners, next_commit_position)?;
            self.commit_position = next_commit_position;
            self.compaction_deferred = false;
            return Ok(());
        }

        let commit_position = if self.command_session_owners.is_empty() {
            if next_commit_position != state.revision().get() {
                return Err(invalid_format(
                    "legacy schema cannot preserve an advanced standalone commit position",
                )
                .into());
            }
            None
        } else {
            Some(next_commit_position)
        };
        let payload = encode_journal_mutation(state, changes, commit_position)?;
        append_synced(&self.journal_path, &payload)?;
        self.commit_position = next_commit_position;
        self.finish_append(state, payload.len())
    }

    fn commit_command_session_owner_transition(
        &mut self,
        state: &BrokerState,
        transition: &CommandSessionOwnerTransition,
    ) -> Result<(), RepositoryError> {
        let session_id = transition.next_owner.session_id.as_str();
        let key = AuthorityFenceKey::new(session_id).map_err(invalid_value("session owner key"))?;
        // An owner transition is checked only against the owners and this session's generic fence.
        let mut candidate = BrokerCheckpoint {
            term: state.term(),
            revision: state.revision(),
            standalone_commit_position: self.commit_position,
            authority_fences: state
                .authority_fence(&key)
                .map(|fence| AuthorityFenceCheckpoint {
                    key: key.clone(),
                    fence: fence.clone(),
                })
                .into_iter()
                .collect(),
            command_session_owners: self.command_session_owners.clone(),
            ..empty_checkpoint()
        };
        let next_commit_position = self.next_commit_position()?;
        let record = JournalRecord::CommandSessionOwner(OwnerTransitionJournalRecord {
            term: state.term(),
            revision: state.revision(),
            standalone_commit_position: next_commit_position,
            transition: transition.clone(),
        });
        if !apply_journal_mutation(&mut candidate, record)? {
            return Ok(());
        }
        if self.compaction_deferred {
            self.compact(
                state,
                candidate.command_session_owners.clone(),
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
        self.finish_append(state, payload.len())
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

fn truncate_torn_tail(journal: &File, offset: u64) -> Result<(), RepositoryError> {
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
            return Err(invalid_format(format!(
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
    fn default_journal_path_appends_journal_suffix() {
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
