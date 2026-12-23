//! The time since the machine booted, which nobody can set.
use crate::queue::milliseconds;
use anyhow::{Context, Result, ensure};
use std::time::Duration;

/// Milliseconds since the machine booted. Setting the wall clock does not
/// change it. macOS counts the time spent asleep. Linux leaves out time spent
/// suspended: a restarted controller then only holds a lease for longer, but an
/// agent must also check the wall clock, or its job could outlast the lease.
///
/// Controllers store these readings and compare them after a restart. A clock
/// that counts more would make a stored reading look older than it is, and the
/// controller could then free a lease while its job still runs.
pub(crate) fn since_boot_ms() -> Result<u64> {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `time` is a valid timespec that outlives the call.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, &mut time) };
    ensure!(
        status == 0,
        "reading the time since boot: {}",
        std::io::Error::last_os_error()
    );
    let seconds = u64::try_from(time.tv_sec).context("time since boot")?;
    let nanos = u32::try_from(time.tv_nsec).context("time since boot")?;
    Ok(milliseconds(Duration::new(seconds, nanos)))
}
