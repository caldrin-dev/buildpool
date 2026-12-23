//! The time since the machine booted, which nobody can set.
use crate::queue::milliseconds;
use anyhow::{Context, Result, ensure};
use std::time::Duration;

/// Milliseconds since the machine booted. Setting the wall clock does not
/// change it. macOS counts the time spent asleep. Linux leaves out time spent
/// suspended, which only makes a restarted controller hold a lease for longer.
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
