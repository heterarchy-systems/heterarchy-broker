use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use agent_broker_application::{BrokerError, BrokerErrorCode, ConsensusAdapter};
use agent_broker_domain::{PruneTaskLimit, ReapMemberLimit, TimestampMs};
use agent_broker_protocol::BrokerRequestDispatcher;

use crate::clock::system_clock_ms;
use crate::{RuntimeError, StateOwnerHandle};

const DEFAULT_COMPLETED_TASK_RETENTION_MS: u64 = 24 * 60 * 60 * 1_000;
const DEFAULT_MEMBER_TIMEOUT_MS: u64 = 45_000;
const DEFAULT_INTERVAL_MS: u64 = 5_000;
const DEFAULT_PRUNE_BATCH: usize = 1_024;
const DEFAULT_MAX_PRUNE_BATCHES_PER_TICK: usize = 4;
const DEFAULT_REAP_BATCH: usize = 1_024;
const DEFAULT_MAX_REAP_BATCHES_PER_TICK: usize = 4;

/// Validated bounds for one periodic maintenance tick.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct MaintenancePolicy {
    completed_task_retention_ms: u64,
    member_timeout_ms: u64,
    interval_ms: u64,
    prune_batch: usize,
    max_prune_batches_per_tick: usize,
    reap_batch: usize,
    max_reap_batches_per_tick: usize,
}

impl Default for MaintenancePolicy {
    fn default() -> Self {
        Self {
            completed_task_retention_ms: DEFAULT_COMPLETED_TASK_RETENTION_MS,
            member_timeout_ms: DEFAULT_MEMBER_TIMEOUT_MS,
            interval_ms: DEFAULT_INTERVAL_MS,
            prune_batch: DEFAULT_PRUNE_BATCH,
            max_prune_batches_per_tick: DEFAULT_MAX_PRUNE_BATCHES_PER_TICK,
            reap_batch: DEFAULT_REAP_BATCH,
            max_reap_batches_per_tick: DEFAULT_MAX_REAP_BATCHES_PER_TICK,
        }
    }
}

impl MaintenancePolicy {
    /// Construct a validated maintenance policy using millisecond durations.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::InvalidConfiguration`] when an interval or batch bound is out of
    /// range.
    pub fn new(
        completed_task_retention_ms: u64,
        member_timeout_ms: u64,
        interval_ms: u64,
        prune_batch: usize,
        max_prune_batches_per_tick: usize,
        reap_batch: usize,
        max_reap_batches_per_tick: usize,
    ) -> Result<Self, RuntimeError> {
        if !(100..=3_600_000).contains(&interval_ms) {
            return Err(RuntimeError::InvalidConfiguration(
                "maintenance interval_ms must be between 100 and 3600000",
            ));
        }
        if !(1..=4_096).contains(&prune_batch) {
            return Err(RuntimeError::InvalidConfiguration(
                "maintenance prune_batch must be between 1 and 4096",
            ));
        }
        if !(1..=64).contains(&max_prune_batches_per_tick) {
            return Err(RuntimeError::InvalidConfiguration(
                "max_prune_batches_per_tick must be between 1 and 64",
            ));
        }
        if !(1..=4_096).contains(&reap_batch) {
            return Err(RuntimeError::InvalidConfiguration(
                "maintenance reap_batch must be between 1 and 4096",
            ));
        }
        if !(1..=64).contains(&max_reap_batches_per_tick) {
            return Err(RuntimeError::InvalidConfiguration(
                "max_reap_batches_per_tick must be between 1 and 64",
            ));
        }
        Ok(Self {
            completed_task_retention_ms,
            member_timeout_ms,
            interval_ms,
            prune_batch,
            max_prune_batches_per_tick,
            reap_batch,
            max_reap_batches_per_tick,
        })
    }
}

/// Counts of durable maintenance mutations accepted during one tick.
#[derive(Debug, Copy, Clone, Default, Eq, PartialEq)]
pub struct MaintenanceResult {
    pub pruned_completed_tasks: usize,
    pub reaped_stale_members: usize,
}

/// Outcome of one maintenance tick after checking consensus authority.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum MaintenanceOutcome {
    /// This node was not the active consensus leader when the tick began.
    SkippedNotLeader,
    /// This node was leader and submitted the bounded maintenance work through consensus.
    Applied(MaintenanceResult),
}

/// Maintenance submission failure from either runtime ownership or Broker consensus/application.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum MaintenanceRunError {
    Runtime(String),
    Broker(BrokerError),
}

impl fmt::Display for MaintenanceRunError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Runtime(message) => formatter.write_str(message),
            Self::Broker(error) => error.fmt(formatter),
        }
    }
}

impl Error for MaintenanceRunError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Broker(error) => Some(error),
            Self::Runtime(_) => None,
        }
    }
}

impl From<RuntimeError> for MaintenanceRunError {
    fn from(error: RuntimeError) -> Self {
        Self::Runtime(error.to_string())
    }
}

impl From<BrokerError> for MaintenanceRunError {
    fn from(error: BrokerError) -> Self {
        Self::Broker(error)
    }
}

/// Reap stale members and prune completed tasks, unless another node holds maintenance authority.
pub(crate) fn run_once<C>(
    dispatcher: &mut BrokerRequestDispatcher<C>,
    policy: MaintenancePolicy,
    now_ms: TimestampMs,
) -> Result<MaintenanceOutcome, BrokerError>
where
    C: ConsensusAdapter,
{
    let service = dispatcher.application_service_mut();
    if !service.maintenance_authority()? {
        return Ok(MaintenanceOutcome::SkippedNotLeader);
    }
    let reap_limit = ReapMemberLimit::new(policy.reap_batch)
        .map_err(|error| BrokerError::new(BrokerErrorCode::InternalError, error.to_string()))?;
    let prune_limit = PruneTaskLimit::new(policy.prune_batch)
        .map_err(|error| BrokerError::new(BrokerErrorCode::InternalError, error.to_string()))?;
    let before = |age_ms| TimestampMs::new(now_ms.get().saturating_sub(age_ms));

    let mut result = MaintenanceResult::default();
    for _ in 0..policy.max_reap_batches_per_tick {
        let reaped = service
            .reap_stale_members(before(policy.member_timeout_ms), reap_limit)?
            .reaped_count;
        result.reaped_stale_members += reaped;
        if reaped < policy.reap_batch {
            break;
        }
    }
    for _ in 0..policy.max_prune_batches_per_tick {
        let pruned = service
            .prune_completed_tasks(before(policy.completed_task_retention_ms), prune_limit)?
            .pruned_count;
        result.pruned_completed_tasks += pruned;
        if pruned < policy.prune_batch {
            break;
        }
    }
    Ok(MaintenanceOutcome::Applied(result))
}

/// Spawn the periodic maintenance timer. Every node may run one; only the node with maintenance
/// authority submits mutations.
///
/// To stop it, set `stop` and unpark the returned thread before joining.
///
/// # Errors
///
/// Returns [`RuntimeError`] if the maintenance thread cannot be created.
pub fn spawn_maintenance(
    state_owner: StateOwnerHandle,
    policy: MaintenancePolicy,
    stop: Arc<AtomicBool>,
) -> Result<thread::JoinHandle<()>, RuntimeError> {
    thread::Builder::new()
        .name("agent-broker-maintenance".to_owned())
        .spawn(move || {
            while !stop.load(Ordering::Acquire) {
                match system_clock_ms() {
                    Ok(now_ms) => {
                        if let Err(error) = state_owner.run_maintenance(policy, now_ms) {
                            eprintln!("agentbrokerd maintenance failed: {error}");
                        }
                    }
                    Err(error) => eprintln!("agentbrokerd maintenance clock failed: {error}"),
                }
                thread::park_timeout(Duration::from_millis(policy.interval_ms));
            }
        })
        .map_err(|error| RuntimeError::io("Broker maintenance thread spawn failed", error))
}
