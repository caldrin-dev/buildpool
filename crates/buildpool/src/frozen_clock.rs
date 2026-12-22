//! A paused Tokio clock that stands still while a test does real I/O.
use std::{sync::mpsc, time::Duration};

/// Real time after which the clock may move again, so that code which waits
/// on it fails its test instead of hanging. A passing test never waits for it.
const HANG: Duration = Duration::from_secs(120);

/// Tokio advances a paused clock whenever the runtime is idle, even while a
/// child process or a socket has yet to answer, so a timeout would fire at
/// once. It does not while a blocking task runs, and this guard holds one.
/// Until the guard drops, no timer fires however slow the machine is.
pub(crate) struct FrozenClock {
    _release: mpsc::Sender<()>,
}

impl FrozenClock {
    /// Freezes the clock of a `#[tokio::test(start_paused = true)]`.
    pub(crate) fn new() -> Self {
        let (release, released) = mpsc::channel();
        tokio::task::spawn_blocking(move || released.recv_timeout(HANG));
        Self { _release: release }
    }
}

#[tokio::test(start_paused = true)]
async fn timers_fire_only_once_the_guard_drops() {
    let started = tokio::time::Instant::now();
    let limit = Duration::from_millis(1);
    let clock = FrozenClock::new();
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
