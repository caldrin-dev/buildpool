//! What the agent logs while its requests to the controller get no answer.
use super::{super::pull::unanswered, engine_gate::Sink};
use std::{
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::time::Instant;

/// How long an error that lasts stays quiet before it is logged again.
const REMINDER: Duration = Duration::from_secs(300);

struct Log {
    /// The failures logged within the last [`REMINDER`], and when. Two that
    /// alternate are each logged once in that time.
    logged: Vec<(String, Instant)>,
    sink: Sink,
}

pub(super) struct Outage(Mutex<Log>);

impl Outage {
    pub(super) fn new() -> Self {
        Self::with_sink(Box::new(|line| crate::log_line!("{line}")))
    }

    pub(super) fn with_sink(sink: Sink) -> Self {
        let logged = Vec::new();
        Self(Mutex::new(Log { logged, sink }))
    }

    fn log(&self) -> MutexGuard<'_, Log> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes what came of a request made for `what`, which is repeated if it
    /// got no answer. Any answer ends the outage, also a refusal.
    pub(super) fn note<T>(&self, what: &str, answer: &anyhow::Result<T>) {
        match answer {
            Err(error) if unanswered(error) => self.failed(what, error),
            _ => self.answered(),
        }
    }

    fn failed(&self, what: &str, error: &anyhow::Error) {
        let line = format!("buildpool: {what} failed, retrying: {error:#}");
        let mut log = self.log();
        log.logged.retain(|(_, at)| at.elapsed() < REMINDER);
        if log.logged.iter().any(|(logged, _)| *logged == line) {
            return;
        }
        (log.sink)(&line);
        log.logged.push((line, Instant::now()));
    }

    fn answered(&self) {
        let mut log = self.log();
        if !log.logged.is_empty() {
            (log.sink)("buildpool: the controller answers again");
            log.logged.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;
    use std::sync::Arc;

    #[tokio::test(start_paused = true)]
    async fn an_outage_is_logged_when_it_changes_and_every_few_minutes() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = lines.clone();
        let outage = Outage::with_sink(Box::new(move |line| {
            sink.lock().unwrap().push(line.to_owned());
        }));
        let poll = |error| outage.failed("polling for work", &error);
        let logged = || std::mem::take(&mut *lines.lock().unwrap());
        let failed = |error| format!("buildpool: polling for work failed, retrying: {error}");
        outage.answered();
        assert!(logged().is_empty());
        // One poll per second for eleven minutes, all with one error.
        for _ in 0..660 {
            poll(anyhow!("connection refused").context("polling"));
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        assert_eq!(logged(), vec![failed("polling: connection refused"); 3]);
        // Its text changes, and then two errors alternate.
        for _ in 0..100 {
            poll(anyhow!("invalid certificate"));
            poll(anyhow!("dns error"));
        }
        assert_eq!(
            logged(),
            [failed("invalid certificate"), failed("dns error")]
        );
        outage.answered();
        outage.answered();
        assert_eq!(logged(), ["buildpool: the controller answers again"]);
        // The next outage is a new one.
        poll(anyhow!("dns error"));
        assert_eq!(logged(), [failed("dns error")]);
    }
}
