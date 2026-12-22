//! A paused Tokio clock that stands still while a test does real I/O.
use std::{sync::mpsc, time::Duration};

/// Real time after which the clock may move again, so that code parked on a
/// timer fails its test instead of hanging. It rescues nothing else: a loop
/// that yields or waits on I/O leaves the clock where it is, so a test with such
/// a wait needs its own real-time bound. A passing test never waits for this.
const HANG: Duration = Duration::from_secs(120);

/// Tokio advances a paused clock whenever the runtime is idle, even while a
/// child process or a socket has yet to answer, so a timeout would fire at
/// once. It does not while a blocking task runs, and this guard holds one.
/// Until the guard drops, no timer fires however slow the machine is.
pub(crate) struct FrozenClock {
    _release: mpsc::Sender<()>,
}

impl FrozenClock {
    /// Pauses and freezes the clock of a `#[tokio::test]`. Panics on a
    /// multi-thread runtime or a clock already paused, where the guard could
    /// not be relied on.
    pub(crate) fn new() -> Self {
        tokio::time::pause();
        let (release, released) = mpsc::channel();
        tokio::task::spawn_blocking(move || released.recv_timeout(HANG));
        Self { _release: release }
    }
}

#[tokio::test]
async fn timers_fire_only_once_the_guard_drops() {
    let limit = Duration::from_millis(1);
    let clock = FrozenClock::new();
    let started = tokio::time::Instant::now();
    let mut child = tokio::process::Command::new("sleep")
        .arg("0.05")
        .spawn()
        .unwrap();
    let ended = tokio::time::timeout(limit, child.wait()).await;
    assert!(ended.unwrap().unwrap().success());
    assert_eq!(started.elapsed(), Duration::ZERO);
    drop(clock);
    let ended = tokio::time::timeout(limit, std::future::pending::<()>()).await;
    assert!(ended.is_err());
}
