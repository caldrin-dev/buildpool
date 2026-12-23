//! HTTP controller client and, with the engine feature, server.
#[cfg(feature = "engine")]
pub mod agent;
pub mod ci;
mod client;
mod logs;
pub use logs::{LogEntry, LogPage};
#[cfg(feature = "engine")]
mod async_database;
#[cfg(feature = "engine")]
pub(crate) use async_database::AsyncDatabase;
#[cfg(feature = "engine")]
mod database;
#[cfg(feature = "engine")]
mod engine_faults;
#[cfg(feature = "engine")]
mod fleet_replacement;
#[cfg(feature = "engine")]
mod fleet_runtime;
#[cfg(feature = "engine")]
pub(crate) use fleet_replacement::{Replacement, Retirement, RetirementAttempt};
mod protocol;
#[cfg(feature = "engine")]
pub mod pull;
#[cfg(feature = "engine")]
mod server;
#[cfg(feature = "engine")]
mod worker_state;

pub use client::Client;
#[cfg(feature = "engine")]
pub(crate) use database::{Admission, Database, Offer, SystemClock, is_locked};
#[cfg(feature = "engine")]
pub(crate) use protocol::StoredSubmission;
pub use protocol::{
    ControllerCapacity, ControllerConfig, ControllerMaintenance, EngineCooldown, EngineFault,
    JobAttemptTimings, JobEvent, JobTimings, JobView, StorageFormat, StorageJob, StorageOutput,
    StorageResult, StorageSource, StorageSubmission, Submission, WorkerDrainVerification,
    WorkerMaintenance, WorkerRuntimeObservation, WorkerRuntimeOutcome, WorkerRuntimePlan,
    WorkerRuntimeRollout,
};
#[cfg(feature = "engine")]
pub use server::{
    PullListener, ServeOptions, StartupPause, serve, serve_with_maintenance, serve_with_observer,
    serve_with_pull, serve_with_startup_pause,
};
