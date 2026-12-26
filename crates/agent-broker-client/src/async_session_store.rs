use std::path::Path;
use std::sync::{Arc, Mutex};

use agent_broker_application::{CommandSessionId, SessionOwnerEpoch, SessionOwnerInstanceId};
use tokio::sync::Semaphore;

use crate::{
    ClientSessionStoreError, DurableClientSessionStore, DurableSessionOwner,
    PendingOwnerAcquisition, ReservedCommand,
};

/// Async facade over the crash-safe local command-session store.
///
/// Every store operation runs on Tokio's blocking pool. A one-permit gate keeps waiting callers off
/// that pool, and the permit is held until the operation finishes even if its caller is cancelled,
/// so later calls always see the final durable state.
#[derive(Clone)]
pub struct AsyncDurableClientSessionStore {
    inner: Arc<Mutex<DurableClientSessionStore>>,
    admission: Arc<Semaphore>,
}

impl AsyncDurableClientSessionStore {
    /// Open or create one durable session without blocking an async executor worker.
    ///
    /// # Errors
    /// Returns the same durable store errors as [`DurableClientSessionStore::open_or_create`].
    pub async fn open_or_create(
        path: impl AsRef<Path>,
        session_id: CommandSessionId,
    ) -> Result<Self, ClientSessionStoreError> {
        let path = path.as_ref().to_path_buf();
        let store = tokio::task::spawn_blocking(move || {
            DurableClientSessionStore::open_or_create(path, session_id)
        })
        .await
        .map_err(|error| join_error(&error))??;
        Ok(Self {
            inner: Arc::new(Mutex::new(store)),
            admission: Arc::new(Semaphore::new(1)),
        })
    }

    /// Read the current confirmed owner.
    ///
    /// # Errors
    /// Returns durable store errors or a blocking-task failure.
    pub async fn owner(&self) -> Result<Option<DurableSessionOwner>, ClientSessionStoreError> {
        self.with_store(|store| store.owner()).await
    }

    /// Read any pending owner acquisition.
    ///
    /// # Errors
    /// Returns durable store errors or a blocking-task failure.
    pub async fn pending_owner_acquisition(
        &self,
    ) -> Result<Option<PendingOwnerAcquisition>, ClientSessionStoreError> {
        self.with_store(|store| store.pending_owner_acquisition())
            .await
    }

    /// Durably reserve an owner acquisition before network submission.
    ///
    /// # Errors
    /// Returns durable store errors or a blocking-task failure.
    pub async fn begin_owner_acquisition(
        &self,
        owner_instance_id: SessionOwnerInstanceId,
    ) -> Result<PendingOwnerAcquisition, ClientSessionStoreError> {
        self.with_store(move |store| store.begin_owner_acquisition(owner_instance_id))
            .await
    }

    /// Durably reserve an owner acquisition expecting a Broker-observed epoch.
    ///
    /// # Errors
    /// Returns durable store errors or a blocking-task failure.
    pub async fn begin_owner_acquisition_at_observed_epoch(
        &self,
        owner_instance_id: SessionOwnerInstanceId,
        observed_owner_epoch: SessionOwnerEpoch,
    ) -> Result<PendingOwnerAcquisition, ClientSessionStoreError> {
        self.with_store(move |store| {
            store.begin_owner_acquisition_at_observed_epoch(owner_instance_id, observed_owner_epoch)
        })
        .await
    }

    /// Durably discard a definitively rejected pending owner acquisition.
    ///
    /// # Errors
    /// Returns durable store errors or a blocking-task failure.
    pub async fn release_rejected_owner_acquisition(
        &self,
        pending: PendingOwnerAcquisition,
    ) -> Result<(), ClientSessionStoreError> {
        self.with_store(move |store| store.release_rejected_owner_acquisition(&pending))
            .await
    }

    /// Durably confirm a Broker-returned owner epoch.
    ///
    /// # Errors
    /// Returns durable store errors or a blocking-task failure.
    pub async fn confirm_owner_acquisition(
        &self,
        owner_epoch: SessionOwnerEpoch,
    ) -> Result<DurableSessionOwner, ClientSessionStoreError> {
        self.with_store(move |store| store.confirm_owner_acquisition(owner_epoch))
            .await
    }

    /// Read the exact in-flight mutation, if any.
    ///
    /// # Errors
    /// Returns durable store errors or a blocking-task failure.
    pub async fn in_flight(&self) -> Result<Option<ReservedCommand>, ClientSessionStoreError> {
        self.with_store(|store| store.in_flight()).await
    }

    async fn with_store<T, F>(&self, operation: F) -> Result<T, ClientSessionStoreError>
    where
        T: Send + 'static,
        F: FnOnce(&mut DurableClientSessionStore) -> Result<T, ClientSessionStoreError>
            + Send
            + 'static,
    {
        let permit = Arc::clone(&self.admission)
            .acquire_owned()
            .await
            .map_err(|_| {
                ClientSessionStoreError::InvalidState(
                    "async durable client session admission gate closed unexpectedly".to_owned(),
                )
            })?;
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut store = inner.lock().map_err(|_| {
                ClientSessionStoreError::InvalidState(
                    "async durable client session store lock was poisoned".to_owned(),
                )
            })?;
            operation(&mut store)
        })
        .await
        .map_err(|error| join_error(&error))?
    }
}

fn join_error(error: &tokio::task::JoinError) -> ClientSessionStoreError {
    ClientSessionStoreError::InvalidState(format!(
        "async durable client session blocking task failed: {error}"
    ))
}
