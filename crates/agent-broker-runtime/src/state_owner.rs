use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};

use agent_broker_application::{BrokerError, ConsensusAdapter};
use agent_broker_domain::{ConsumerGroupDirectory, TimestampMs};
use agent_broker_protocol::{
    BrokerRequestDispatcher, BrokerRequestV3, BrokerResponse, BrokerWireRequest,
};

use crate::RuntimeError;
use crate::maintenance::{MaintenanceOutcome, MaintenancePolicy, MaintenanceRunError, run_once};

enum StateOwnerJob {
    Dispatch {
        request: BrokerWireRequest,
        observed_at_ms: TimestampMs,
        reply: SyncSender<BrokerResponse>,
    },
    Maintenance {
        policy: MaintenancePolicy,
        now_ms: TimestampMs,
        reply: SyncSender<Result<MaintenanceOutcome, BrokerError>>,
    },
    GroupDirectory {
        reply: SyncSender<Result<ConsumerGroupDirectory, BrokerError>>,
    },
}

/// Cloneable bounded submission handle to the single mutable Broker state owner.
#[derive(Clone)]
pub struct StateOwnerHandle {
    sender: SyncSender<StateOwnerJob>,
    load: Arc<StateOwnerLoadCounters>,
    capacity: usize,
}

#[derive(Debug, Default)]
struct StateOwnerLoadCounters {
    active_jobs: AtomicUsize,
    queued_jobs: AtomicUsize,
}

/// Read-only instantaneous load at the single mutable state-owner boundary.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct StateOwnerLoad {
    pub active_jobs: usize,
    pub queued_jobs: usize,
    pub capacity: usize,
}

impl StateOwnerHandle {
    /// Spawn one dedicated state-owner thread around a dispatcher. Once every clone of the returned
    /// handle is dropped, the thread stops the consensus adapter and returns that result.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::InvalidConfiguration`] when the in-flight queue bound is zero.
    pub fn spawn<C>(
        mut dispatcher: BrokerRequestDispatcher<C>,
        max_inflight_requests: usize,
    ) -> Result<(Self, JoinHandle<Result<(), BrokerError>>), RuntimeError>
    where
        C: ConsensusAdapter + Send + 'static,
    {
        if max_inflight_requests == 0 {
            return Err(RuntimeError::InvalidConfiguration(
                "max_inflight_requests must be positive",
            ));
        }
        let (sender, receiver) = mpsc::sync_channel::<StateOwnerJob>(max_inflight_requests);
        let load = Arc::new(StateOwnerLoadCounters::default());
        let owner_load = Arc::clone(&load);
        let thread = thread::Builder::new()
            .name("agent-broker-state-owner".to_owned())
            .spawn(move || {
                while let Ok(job) = receiver.recv() {
                    owner_load.queued_jobs.fetch_sub(1, Ordering::AcqRel);
                    owner_load.active_jobs.store(1, Ordering::Release);
                    // A dropped receiver only means the requester went away.
                    match job {
                        StateOwnerJob::Dispatch {
                            request,
                            observed_at_ms,
                            reply,
                        } => {
                            let _ = reply.send(respond(&mut dispatcher, request, observed_at_ms));
                        }
                        StateOwnerJob::Maintenance {
                            policy,
                            now_ms,
                            reply,
                        } => {
                            let _ = reply.send(run_once(&mut dispatcher, policy, now_ms));
                        }
                        StateOwnerJob::GroupDirectory { reply } => {
                            let _ =
                                reply.send(dispatcher.application_service_mut().group_directory());
                        }
                    }
                    owner_load.active_jobs.store(0, Ordering::Release);
                }
                dispatcher.application_service_mut().stop()
            })
            .map_err(|error| RuntimeError::io("Broker state-owner thread spawn failed", error))?;
        let handle = Self {
            sender,
            load,
            capacity: max_inflight_requests,
        };
        Ok((handle, thread))
    }

    /// Return instantaneous active/queued work counts for bounded overload and readiness checks.
    #[must_use]
    pub fn load(&self) -> StateOwnerLoad {
        StateOwnerLoad {
            active_jobs: self.load.active_jobs.load(Ordering::Acquire),
            queued_jobs: self.load.queued_jobs.load(Ordering::Acquire),
            capacity: self.capacity,
        }
    }

    /// Read the authoritative Consumer Group directory through the state-owner thread (preserving
    /// Broker read-authority errors in the inner [`Result`]).
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] when the state-owner queue is saturated or drops the reply.
    pub fn group_directory(
        &self,
    ) -> Result<Result<ConsumerGroupDirectory, BrokerError>, RuntimeError> {
        self.submit(|reply| StateOwnerJob::GroupDirectory { reply })
    }

    /// Dispatch one already-versioned wire request through the single state owner.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] when the state-owner thread is no longer available.
    pub fn dispatch_wire(
        &self,
        request: BrokerWireRequest,
        observed_at_ms: TimestampMs,
    ) -> Result<BrokerResponse, RuntimeError> {
        self.submit(|reply| StateOwnerJob::Dispatch {
            request,
            observed_at_ms,
            reply,
        })
    }

    /// Run one bounded maintenance tick when consensus reports this process as authoritative.
    ///
    /// # Errors
    ///
    /// Returns [`MaintenanceRunError`] when the state owner is unavailable, authority cannot be
    /// determined, or a maintenance proposal fails.
    pub fn run_maintenance(
        &self,
        policy: MaintenancePolicy,
        now_ms: TimestampMs,
    ) -> Result<MaintenanceOutcome, MaintenanceRunError> {
        self.submit(|reply| StateOwnerJob::Maintenance {
            policy,
            now_ms,
            reply,
        })?
        .map_err(MaintenanceRunError::from)
    }

    /// Queue one job without blocking on a full queue, then wait for its reply.
    fn submit<T>(
        &self,
        job: impl FnOnce(SyncSender<T>) -> StateOwnerJob,
    ) -> Result<T, RuntimeError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.load.queued_jobs.fetch_add(1, Ordering::AcqRel);
        if let Err(error) = self.sender.try_send(job(reply)) {
            self.load.queued_jobs.fetch_sub(1, Ordering::AcqRel);
            return Err(match error {
                TrySendError::Full(_) => RuntimeError::StateOwnerSaturated,
                TrySendError::Disconnected(_) => RuntimeError::StateOwnerStopped,
            });
        }
        receiver
            .recv()
            .map_err(|_| RuntimeError::StateOwnerReplyDropped)
    }
}

fn respond<C: ConsensusAdapter>(
    dispatcher: &mut BrokerRequestDispatcher<C>,
    request: BrokerWireRequest,
    observed_at_ms: TimestampMs,
) -> BrokerResponse {
    let request_id = request.request_id().clone();
    let result = match request {
        BrokerWireRequest::V1(request) => dispatcher.dispatch(request, observed_at_ms),
        BrokerWireRequest::V2(request) => {
            let (identity, request) = request.into_parts();
            dispatcher.dispatch_identified(identity, request, observed_at_ms)
        }
        BrokerWireRequest::V3(BrokerRequestV3::AcquireOwner(request)) => dispatcher
            .dispatch_owner_acquisition(
                request.session_id().clone(),
                request.expected_owner_epoch(),
                request.owner_instance_id().clone(),
            ),
        BrokerWireRequest::V3(BrokerRequestV3::OwnerStatus(request)) => {
            dispatcher.dispatch_owner_status(request.session_id())
        }
        BrokerWireRequest::V3(BrokerRequestV3::AuthorityRecord(request)) => dispatcher
            .dispatch_authority_record(
                request.key().clone(),
                request.revision(),
                request.authority_id().clone(),
                request.owner_instance_id().clone(),
            ),
        BrokerWireRequest::V3(BrokerRequestV3::AuthorityRelease(request)) => dispatcher
            .dispatch_authority_release(
                request.key().clone(),
                request.expected_revision(),
                request.owner_instance_id().clone(),
            ),
        BrokerWireRequest::V3(BrokerRequestV3::Mutation(request)) => {
            let (identity, request) = request.into_parts();
            dispatcher.dispatch_identified(identity, request, observed_at_ms)
        }
    };
    match result {
        Ok(result) => BrokerResponse::success(request_id, result),
        Err(error) => BrokerResponse::error(request_id, error),
    }
}
