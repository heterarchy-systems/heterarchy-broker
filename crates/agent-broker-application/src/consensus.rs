use agent_broker_domain::commands::BrokerCommand;
use agent_broker_domain::results::BrokerMutationResult;
use agent_broker_domain::{ConsumerGroupDirectory, Revision, Term};

use crate::{
    BrokerError, BrokerErrorCode, BrokerErrorDisposition, CommandIdentity, CommandSessionId,
    CommandSessionOwnerStatus, SessionOwnerEpoch, SessionOwnerInstanceId,
};

/// Provider-neutral proposal boundary between Broker application use cases and consensus/storage.
///
/// Standalone and Raft implementations expose identical committed command semantics through this
/// interface. Provider runtimes never implement this trait.
pub trait ConsensusAdapter {
    /// Return the current authoritative Broker term.
    fn term(&self) -> Term;

    /// Return the current committed Broker revision.
    fn revision(&self) -> Revision;

    /// Return one side-effect-free directory of current Consumer Groups.
    ///
    /// Replicated implementations must establish read authority before returning this data and
    /// must never expose a follower-local stale projection as authoritative state.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when this adapter cannot establish an authoritative read.
    fn group_directory(&mut self) -> Result<ConsumerGroupDirectory, BrokerError> {
        Err(BrokerError::new(
            BrokerErrorCode::InternalError,
            "Consumer Group directory reads are unavailable for this consensus adapter",
        ))
    }

    /// Return whether this adapter currently owns authority to initiate maintenance mutations.
    ///
    /// The standalone adapter is always authoritative. Replicated adapters must override this method
    /// and derive the answer from consensus leader state rather than local process liveness or an
    /// application-side lease.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when current maintenance authority cannot be determined.
    fn maintenance_authority(&mut self) -> Result<bool, BrokerError> {
        Ok(true)
    }

    /// Propose one deterministic Broker command and return only after it is authoritative for the
    /// adapter's durability/consensus contract.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when validation, persistence, consensus, or fencing rejects the
    /// proposal, or `COMMIT_OUTCOME_UNKNOWN` when a submitted proposal is unresolved at the
    /// adapter's deadline. An adapter must not acknowledge a mutation before its own authority
    /// contract is satisfied.
    fn propose(&mut self, command: BrokerCommand) -> Result<BrokerMutationResult, BrokerError>;

    /// Propose a mutation with a stable session/sequence identity that permits safe replay after an
    /// ambiguous transport or consensus response timeout.
    ///
    /// Implementations that cannot durably preserve committed response identity must reject this
    /// path rather than silently falling back to ordinary at-least-once mutation semantics.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when the adapter does not support durable identified proposals or
    /// when the implementation rejects/fails the consensus mutation.
    fn propose_identified(
        &mut self,
        _identity: CommandIdentity,
        _command: BrokerCommand,
    ) -> Result<BrokerMutationResult, BrokerError> {
        Err(BrokerError::new(
            BrokerErrorCode::InvalidRequest,
            "identified consensus proposals are not supported by this adapter",
        )
        .with_disposition(BrokerErrorDisposition::Rejected))
    }

    /// Acquire or bootstrap broker-authoritative ownership for a command session via CAS on
    /// `expected_owner_epoch` (retrying the same tuple after response loss is idempotent).
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] if unsupported, stale expected epoch, session capacity exhausted,
    /// consensus/persistence fails, or `COMMIT_OUTCOME_UNKNOWN` as for [`Self::propose`].
    fn acquire_command_session_owner(
        &mut self,
        _session_id: CommandSessionId,
        _expected_owner_epoch: SessionOwnerEpoch,
        _owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<SessionOwnerEpoch, BrokerError> {
        Err(BrokerError::new(
            BrokerErrorCode::InvalidRequest,
            "command-session owner acquisition is not supported by this adapter",
        ))
    }

    /// Return the committed owner record of one command session through a linearizable read.
    ///
    /// The read never proposes a log entry, never changes an owner epoch and never grants
    /// ownership. Replicated adapters must fail closed when read authority cannot be established.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when the adapter does not support the read or cannot establish
    /// authoritative read authority.
    fn command_session_owner_status(
        &mut self,
        _session_id: &CommandSessionId,
    ) -> Result<CommandSessionOwnerStatus, BrokerError> {
        Err(BrokerError::new(
            BrokerErrorCode::InvalidRequest,
            "command-session owner status is not supported by this adapter",
        ))
    }

    /// Stop and join whatever this adapter runs in the background. Called once, after the last
    /// other call. Adapters that own no thread or task need not override it.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when the background work failed to stop cleanly.
    fn stop(&mut self) -> Result<(), BrokerError> {
        Ok(())
    }
}
