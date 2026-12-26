#![forbid(unsafe_code)]
//! Process/runtime composition for the Rust Agent Broker.

mod clock;
mod error;
mod maintenance;
mod operations;
mod state_owner;
mod state_process_lock;
mod tcp_server;

pub use error::RuntimeError;
pub use maintenance::{
    MaintenanceOutcome, MaintenancePolicy, MaintenanceResult, MaintenanceRunError,
    spawn_maintenance,
};
pub use operations::{OperationsObserver, OperationsServer, OperationsServerConfig};
pub use state_owner::{StateOwnerHandle, StateOwnerLoad};
pub use state_process_lock::BrokerStateProcessLock;
pub use tcp_server::{
    BrokerBindPolicy, BrokerServerConfig, BrokerServerLoad, BrokerServerObserver, TcpBrokerServer,
    join_until,
};
