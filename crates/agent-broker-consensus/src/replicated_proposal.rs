use agent_broker_application::{
    CommandIdentity, CommandSequence, CommandSessionId, SessionOwnerBinding, SessionOwnerEpoch,
    SessionOwnerInstanceId,
};
use agent_broker_domain::commands::BrokerCommand;
use serde::{Deserialize, Serialize};

use crate::{ReplicatedBrokerCommandV1, ReplicatedCommandError};

/// Versioned `OpenRaft` application-data envelope. Legacy proposals intentionally carry no identity.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplicatedBrokerProposalV1 {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    identity: Option<ReplicatedCommandIdentityV1>,
    command: ReplicatedBrokerCommandV1,
}

impl ReplicatedBrokerProposalV1 {
    #[must_use]
    pub const fn legacy(command: ReplicatedBrokerCommandV1) -> Self {
        Self {
            identity: None,
            command,
        }
    }

    #[must_use]
    pub fn identified(identity: &CommandIdentity, command: ReplicatedBrokerCommandV1) -> Self {
        Self {
            identity: Some(identity.into()),
            command,
        }
    }

    #[must_use]
    pub const fn identity(&self) -> Option<&ReplicatedCommandIdentityV1> {
        self.identity.as_ref()
    }

    #[must_use]
    pub const fn command(&self) -> &ReplicatedBrokerCommandV1 {
        &self.command
    }

    /// Recover validated application identity and the replicated Broker command.
    ///
    /// # Errors
    ///
    /// Returns [`ReplicatedCommandError`] when the serialized identity violates the stable
    /// command-session contract.
    pub fn into_parts(
        self,
    ) -> Result<(Option<CommandIdentity>, ReplicatedBrokerCommandV1), ReplicatedCommandError> {
        let identity = self.identity.map(CommandIdentity::try_from).transpose()?;
        Ok((identity, self.command))
    }
}

impl TryFrom<BrokerCommand> for ReplicatedBrokerProposalV1 {
    type Error = ReplicatedCommandError;

    fn try_from(command: BrokerCommand) -> Result<Self, Self::Error> {
        Ok(Self::legacy(ReplicatedBrokerCommandV1::try_from(command)?))
    }
}

/// Serializable representation of the provider-neutral command session/sequence identity.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplicatedCommandIdentityV1 {
    session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_instance_id: Option<String>,
    sequence: u64,
}

impl ReplicatedCommandIdentityV1 {
    #[must_use]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    #[must_use]
    pub fn owner_epoch(&self) -> u64 {
        self.owner_epoch.unwrap_or(SessionOwnerEpoch::INITIAL.get())
    }

    #[must_use]
    pub fn owner_instance_id(&self) -> Option<&str> {
        self.owner_instance_id.as_deref()
    }

    #[must_use]
    pub const fn sequence(&self) -> u64 {
        self.sequence
    }
}

impl From<&CommandIdentity> for ReplicatedCommandIdentityV1 {
    fn from(identity: &CommandIdentity) -> Self {
        Self {
            session_id: identity.session_id().as_str().to_owned(),
            owner_epoch: Some(identity.owner_epoch().get()),
            owner_instance_id: identity
                .owner_instance_id()
                .map(|owner_instance_id| owner_instance_id.as_str().to_owned()),
            sequence: identity.sequence().get(),
        }
    }
}

impl TryFrom<ReplicatedCommandIdentityV1> for CommandIdentity {
    type Error = ReplicatedCommandError;

    fn try_from(identity: ReplicatedCommandIdentityV1) -> Result<Self, Self::Error> {
        let session_id = CommandSessionId::new(identity.session_id).map_err(validation_error)?;
        let owner_instance_id = identity
            .owner_instance_id
            .map(SessionOwnerInstanceId::new)
            .transpose()
            .map_err(validation_error)?;
        let binding = match (identity.owner_epoch, owner_instance_id) {
            (None, None) => SessionOwnerBinding::LegacyInitial,
            (None, Some(_)) => {
                return Err(validation_error(
                    "owner_epoch is required when owner_instance_id is present",
                ));
            }
            (Some(epoch), owner_instance_id) => {
                let owner_epoch = SessionOwnerEpoch::new(epoch).map_err(validation_error)?;
                SessionOwnerBinding::from_parts(owner_epoch, owner_instance_id)
                    .map_err(validation_error)?
            }
        };
        let sequence = CommandSequence::new(identity.sequence).map_err(validation_error)?;
        Ok(Self::new_with_binding(session_id, binding, sequence))
    }
}

fn validation_error(error: impl std::fmt::Display) -> ReplicatedCommandError {
    ReplicatedCommandError::new(format!("invalid replicated command identity: {error}"))
}

#[cfg(test)]
mod tests {
    use agent_broker_application::{CommandIdentity, SessionOwnerBinding};

    use super::ReplicatedCommandIdentityV1;

    #[test]
    fn replicated_identity_rejects_mismatched_owner_binding_and_accepts_legacy()
    -> Result<(), Box<dyn std::error::Error>> {
        let missing_instance: ReplicatedCommandIdentityV1 =
            serde_json::from_value(serde_json::json!({
                "session_id": "s-1",
                "owner_epoch": 2,
                "sequence": 1,
            }))?;
        assert!(CommandIdentity::try_from(missing_instance).is_err());

        let missing_epoch: ReplicatedCommandIdentityV1 =
            serde_json::from_value(serde_json::json!({
                "session_id": "s-1",
                "owner_instance_id": "owner-a",
                "sequence": 1,
            }))?;
        assert!(CommandIdentity::try_from(missing_epoch).is_err());

        let legacy: ReplicatedCommandIdentityV1 = serde_json::from_value(serde_json::json!({
            "session_id": "s-1",
            "sequence": 1,
        }))?;
        let identity = CommandIdentity::try_from(legacy)?;
        assert_eq!(identity.binding(), &SessionOwnerBinding::LegacyInitial);
        Ok(())
    }
}
