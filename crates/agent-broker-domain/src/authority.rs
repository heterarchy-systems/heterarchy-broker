use std::collections::BTreeMap;

use crate::{AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision};

/// Default bound on retained authority fence records, including tombstones.
pub(crate) const DEFAULT_MAX_AUTHORITY_FENCES: usize = 4_096;

/// Broker-authoritative record for one generic authority fence key.
///
/// A fence is either a live [`AuthorityFence::Record`] binding `revision` to one
/// `authority_id`/`owner_instance_id`, or a [`AuthorityFence::Released`] tombstone that cleared the
/// owner but retains the last revision as a permanent floor for ABA protection.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum AuthorityFence {
    /// Live binding of one key to an authority incarnation.
    Record {
        /// The caller's exact monotonic record value.
        revision: AuthorityRevision,
        /// Authority identity that recorded the fence.
        authority_id: AuthorityId,
        /// Process/incarnation identity that owns the record.
        owner_instance_id: AuthorityOwnerId,
    },
    /// Tombstone left by `authority.release`; the retained revision is a floor, not a live record.
    Released {
        /// Retained floor revision; later records at or below it are rejected.
        revision: AuthorityRevision,
    },
}

impl AuthorityFence {
    /// Return the fence revision: the live record revision or the tombstone floor.
    #[must_use]
    pub const fn revision(&self) -> AuthorityRevision {
        match self {
            Self::Record { revision, .. } | Self::Released { revision } => *revision,
        }
    }
}

/// Deterministic rejection categories for authority fence transitions.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum AuthorityFenceError {
    /// Same authority re-recording the same key with a different revision or
    /// owner instance.
    ReplayConflict {
        key: AuthorityFenceKey,
        recorded: AuthorityRevision,
        requested: AuthorityRevision,
    },
    /// The key already carries a record/floor at or above the requested revision, or a release
    /// expected a revision other than the recorded one.
    Superseded {
        key: AuthorityFenceKey,
        recorded: AuthorityRevision,
        requested: AuthorityRevision,
    },
    /// Release was submitted by an instance that does not own the live record.
    NotOwner { key: AuthorityFenceKey },
    /// Release targeted a key that has no record or tombstone.
    NotFound(AuthorityFenceKey),
    /// A new key was admitted beyond the bounded map capacity.
    CapacityExceeded { max: usize },
}

/// Apply deterministic `authority.record` transition rules.
///
/// Inserts an absent key (subject to `max_fences`), returns `Ok(None)` on exact same-authority
/// replay, or supersedes with a strictly greater revision from a different authority or after a
/// tombstone.
///
/// # Errors
///
/// Returns [`AuthorityFenceError`] on replay conflict, stale/superseded revision, or capacity exhaustion.
pub(crate) fn record_authority_fence(
    fences: &BTreeMap<AuthorityFenceKey, AuthorityFence>,
    key: AuthorityFenceKey,
    revision: AuthorityRevision,
    authority_id: AuthorityId,
    owner_instance_id: AuthorityOwnerId,
    max_fences: usize,
) -> Result<Option<AuthorityFence>, AuthorityFenceError> {
    match fences.get(&key) {
        None => {
            if fences.len() >= max_fences {
                return Err(AuthorityFenceError::CapacityExceeded { max: max_fences });
            }
            Ok(Some(AuthorityFence::Record {
                revision,
                authority_id,
                owner_instance_id,
            }))
        }
        Some(AuthorityFence::Record {
            revision: recorded,
            authority_id: recorded_authority,
            owner_instance_id: recorded_owner,
        }) => {
            if *recorded_authority == authority_id {
                if *recorded == revision && *recorded_owner == owner_instance_id {
                    Ok(None)
                } else {
                    Err(AuthorityFenceError::ReplayConflict {
                        key,
                        recorded: *recorded,
                        requested: revision,
                    })
                }
            } else if revision > *recorded {
                Ok(Some(AuthorityFence::Record {
                    revision,
                    authority_id,
                    owner_instance_id,
                }))
            } else {
                Err(AuthorityFenceError::Superseded {
                    key,
                    recorded: *recorded,
                    requested: revision,
                })
            }
        }
        Some(AuthorityFence::Released { revision: floor }) => {
            if revision > *floor {
                Ok(Some(AuthorityFence::Record {
                    revision,
                    authority_id,
                    owner_instance_id,
                }))
            } else {
                Err(AuthorityFenceError::Superseded {
                    key,
                    recorded: *floor,
                    requested: revision,
                })
            }
        }
    }
}

/// Apply deterministic `authority.release`, tombstoning a live record at its exact revision and
/// owner or returning `Ok(None)` on idempotent tombstone replay.
///
/// # Errors
///
/// Returns [`AuthorityFenceError`] on missing key, non-owner release, or mismatched revision.
pub(crate) fn release_authority_fence(
    fences: &BTreeMap<AuthorityFenceKey, AuthorityFence>,
    key: AuthorityFenceKey,
    expected_revision: AuthorityRevision,
    owner_instance_id: &AuthorityOwnerId,
) -> Result<Option<AuthorityFence>, AuthorityFenceError> {
    match fences.get(&key) {
        None => Err(AuthorityFenceError::NotFound(key)),
        Some(AuthorityFence::Record {
            revision,
            owner_instance_id: recorded_owner,
            ..
        }) => {
            if recorded_owner != owner_instance_id {
                return Err(AuthorityFenceError::NotOwner { key });
            }
            if *revision != expected_revision {
                return Err(AuthorityFenceError::Superseded {
                    key,
                    recorded: *revision,
                    requested: expected_revision,
                });
            }
            Ok(Some(AuthorityFence::Released {
                revision: expected_revision,
            }))
        }
        Some(AuthorityFence::Released { revision: floor }) => {
            if *floor == expected_revision {
                Ok(None)
            } else {
                Err(AuthorityFenceError::Superseded {
                    key,
                    recorded: *floor,
                    requested: expected_revision,
                })
            }
        }
    }
}
