use std::error::Error;

use agent_broker_application::{
    BrokerApplicationService, BrokerError, BrokerErrorCode, ConsensusAdapter,
};
use agent_broker_domain::commands::BrokerCommand;
use agent_broker_domain::results::BrokerMutationResult;
use agent_broker_domain::{
    BrokerCapacityPolicy, BrokerStateMachine, Capabilities, ConsumerGroupId, ConsumerId,
    Generation, NamespaceId, Revision, Term, TimestampMs,
};

#[derive(Debug, Default)]
struct MemoryConsensus {
    machine: BrokerStateMachine,
}

impl ConsensusAdapter for MemoryConsensus {
    fn term(&self) -> Term {
        self.machine.state().term()
    }

    fn revision(&self) -> Revision {
        self.machine.state().revision()
    }

    fn propose(&mut self, command: BrokerCommand) -> Result<BrokerMutationResult, BrokerError> {
        self.machine
            .apply(command)
            .map(|applied| applied.result)
            .map_err(BrokerError::from)
    }
}

#[test]
fn application_service_preserves_stable_stale_fence_code() -> Result<(), Box<dyn Error>> {
    let mut service =
        BrokerApplicationService::new(MemoryConsensus::default(), BrokerCapacityPolicy::default());
    let namespace_id = NamespaceId::new("project-a")?;
    let group_id = ConsumerGroupId::new("engineering")?;
    let member_id = ConsumerId::new("worker-a")?;
    service.ensure_namespace(None, namespace_id.clone())?;
    service.ensure_consumer_group(None, namespace_id, group_id.clone())?;
    let joined = service.join_consumer_group(
        None,
        group_id.clone(),
        member_id.clone(),
        Capabilities::new(["code"])?,
        TimestampMs::new(1_000),
    )?;

    let stale_generation = Generation::new(joined.generation.get().saturating_sub(1));
    let Err(error) = service.heartbeat(
        None,
        group_id,
        member_id,
        stale_generation,
        TimestampMs::new(2_000),
    ) else {
        return Err("stale generation must be rejected".into());
    };
    assert_eq!(error.code(), BrokerErrorCode::StaleFence);
    assert_eq!(error.code().as_str(), "STALE_FENCE");
    Ok(())
}

#[test]
fn application_service_capacity_policy_maps_to_stable_capacity_error() -> Result<(), Box<dyn Error>>
{
    let capacity = BrokerCapacityPolicy::new(1, 1, 1, 1)?;
    let mut service = BrokerApplicationService::new(MemoryConsensus::default(), capacity);
    service.ensure_namespace(None, NamespaceId::new("project-a")?)?;

    let Err(error) = service.ensure_namespace(None, NamespaceId::new("project-b")?) else {
        return Err("second namespace must exceed configured capacity".into());
    };
    assert_eq!(error.code(), BrokerErrorCode::CapacityExceeded);
    assert_eq!(error.code().as_str(), "CAPACITY_EXCEEDED");
    Ok(())
}
