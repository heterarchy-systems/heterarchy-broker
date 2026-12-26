use crate::{SessionOwnerBinding, SessionOwnerEpoch, SessionOwnerInstanceId};

/// Committed owner identity of one command session at a linearizable read point.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct CommandSessionOwnerRecord {
    /// Broker-authoritative owner binding; `owner_epoch > 1` without an instance ID is
    /// unrepresentable.
    pub binding: SessionOwnerBinding,
}

impl CommandSessionOwnerRecord {
    #[must_use]
    pub const fn legacy_initial() -> Self {
        Self {
            binding: SessionOwnerBinding::LegacyInitial,
        }
    }

    #[must_use]
    pub const fn acquired(
        owner_epoch: SessionOwnerEpoch,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Self {
        Self {
            binding: SessionOwnerBinding::Acquired {
                owner_epoch,
                owner_instance_id,
            },
        }
    }

    #[must_use]
    pub const fn owner_epoch(&self) -> SessionOwnerEpoch {
        self.binding.owner_epoch()
    }

    #[must_use]
    pub const fn owner_instance_id(&self) -> Option<&SessionOwnerInstanceId> {
        self.binding.owner_instance_id()
    }
}

/// Read-only result of `owner.status`.
///
/// The value is evidence about committed state only. It never carries mutation authority and
/// producing it never changes the owner epoch or owner instance.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct CommandSessionOwnerStatus {
    /// Committed owner record, or `None` when the session has never been committed.
    pub owner: Option<CommandSessionOwnerRecord>,
    /// Replicated applied index, or the standalone durable commit position, at the confirmed read
    /// point. It is monotonic across every state-changing durable transition and can compare reads.
    pub applied_index: u64,
}
