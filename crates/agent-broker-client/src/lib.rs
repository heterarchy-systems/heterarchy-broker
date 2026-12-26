#![forbid(unsafe_code)]
//! Typed synchronous and asynchronous clients for Agent Broker protocol-v1/v3 TCP boundaries.

#[cfg(feature = "async")]
mod async_client;
#[cfg(feature = "async")]
mod async_router;
#[cfg(feature = "async")]
mod async_session_store;
mod client;
mod error;
mod exchange;
#[cfg(feature = "async")]
mod router;
mod session_store;

#[cfg(feature = "async")]
pub use async_client::AsyncBrokerClient;
#[cfg(feature = "async")]
pub use async_router::AsyncStaticClusterRouter;
#[cfg(feature = "async")]
pub use async_session_store::AsyncDurableClientSessionStore;
pub use client::{BrokerClient, BrokerClientConfig, ClaimInput, CompleteInput, RenewInput};
#[cfg(feature = "test-support")]
pub use client::{DurableExecutionError, DurableRetryPolicy};
pub use error::ClientError;
#[cfg(feature = "async")]
pub use router::{
    StaticClusterNode, StaticClusterRouterConfig, StaticClusterRoutingError,
    StaticClusterRoutingRetryPolicy,
};
pub use session_store::{
    ClientSessionStoreError, DurableClientSessionStore, DurableSessionOwner,
    PendingOwnerAcquisition, ReservedCommand,
};
