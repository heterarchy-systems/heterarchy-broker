#![forbid(unsafe_code)]
//! Durable Broker snapshot and journal formats, replay, and the fsync-backed repository.
//!
//! The codecs serialize only the logical [`agent_broker_domain::BrokerCheckpoint`] contract.

mod error;
mod filesystem_durability;
mod journal_v1;
mod repository;
mod snapshot_v1;

pub use error::{RepositoryError, StorageError};
pub use journal_v1::{
    CommandSessionOwnerTransition, DomainJournalMutation, JournalRecord,
    OwnerTransitionJournalRecord, OwnerTransitionPrior, apply_journal_mutation,
    decode_journal_mutation,
};
pub use repository::{
    BrokerStateRepository, JournalCompactionPolicy, JournaledBrokerStateRepository,
};
pub use snapshot_v1::{decode_snapshot, encode_snapshot};
