//! Schedule arbitrary commands on a configured pool of Dagger engines.
//!
//! Processes on the same submission host share a pool by using the same state
//! directory. Workers advertise a Linux platform and a fixed number of slots.
#[cfg(feature = "engine")]
mod aws;
#[cfg(feature = "engine")]
mod boot_clock;
mod config;
pub mod controller;
#[cfg(feature = "engine")]
mod dagger;
#[cfg(feature = "engine")]
mod egress;
#[cfg(feature = "egress-token")]
pub mod egress_token;
#[cfg(feature = "engine")]
mod ended;
#[cfg(feature = "engine")]
mod engine;
#[cfg(feature = "engine")]
mod engine_probe;
#[cfg(feature = "engine")]
mod fleet;
#[cfg(all(test, feature = "engine"))]
mod frozen_clock;
mod history;
#[cfg(any(feature = "engine", test))]
mod isolation;
mod job;
pub mod log;
#[cfg(feature = "engine")]
mod observer_telemetry;
#[cfg(feature = "engine")]
mod queue;
#[cfg(feature = "engine")]
mod slots;
#[cfg(feature = "engine")]
mod source_files;
#[cfg(feature = "engine")]
mod storage;
#[cfg(feature = "tls")]
pub mod upgrade;

pub use config::{
    AwsConfig, AwsFleet, AwsInstance, Config, Market, Provider, SlotResources, TransportKind,
    Worker,
};
#[cfg(feature = "engine")]
pub use engine::{Pool, Reconciliation};
pub use history::{Attempt, Outcome, Percentiles, Stats, Timing};
pub use job::{ContainerSource, Job, JobResult, Network, Networks, Output, RunOptions};

#[cfg(feature = "egress-token")]
fn digest_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(text, "{byte:02x}").expect("writing to a String cannot fail");
    }
    text
}
