//! What the agent logs while its polls for work get no answer.
use super::engine_gate::Sink;
use std::time::Duration;
use tokio::time::Instant;

/// How long an error that lasts stays quiet before it is logged again.
const REMINDER: Duration = Duration::from_secs(300);

pub(super) struct Outage {
    /// The errors logged within the last [`REMINDER`], and when. Two that
    /// alternate are each logged once in that time.
    logged: Vec<(String, Instant)>,
    log: Sink,
}

impl Outage {
    pub(super) fn new() -> Self {
        Self::with_sink(Box::new(|line| crate::log_line!("{line}")))
    }

    fn with_sink(log: Sink) -> Self {
        Self {
            logged: Vec::new(),
            log,
        }
    }

    pub(super) fn failed(&mut self, error: &anyhow::Error) {
        let error = format!("{error:#}");
        self.logged.retain(|(_, at)| at.elapsed() < REMINDER);
        if self.logged.iter().any(|(logged, _)| *logged == error) {
            return;
        }
        (self.log)(&format!(
            "buildpool: polling for work failed, retrying: {error}"
        ));
        self.logged.push((error, Instant::now()));
    }

    pub(super) fn answered(&mut self) {
        if !self.logged.is_empty() {
            (self.log)("buildpool: the controller answers again");
            self.logged.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;
    use std::sync::{Arc, Mutex};

    #[tokio::test(start_paused = true)]
    async fn an_outage_is_logged_when_it_changes_and_every_few_minutes() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = lines.clone();
        let mut outage = Outage::with_sink(Box::new(move |line| {
            sink.lock().unwrap().push(line.to_owned());
        }));
        let logged = || std::mem::take(&mut *lines.lock().unwrap());
        let failed = |error| format!("buildpool: polling for work failed, retrying: {error}");
        outage.answered();
        assert!(logged().is_empty());
        // One poll per second for eleven minutes, all with one error.
        for _ in 0..660 {
            outage.failed(&anyhow!("connection refused").context("polling"));
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        assert_eq!(logged(), vec![failed("polling: connection refused"); 3]);
        // Its text changes, and then two errors alternate.
        for _ in 0..100 {
            outage.failed(&anyhow!("invalid certificate"));
            outage.failed(&anyhow!("dns error"));
        }
        assert_eq!(
            logged(),
            [failed("invalid certificate"), failed("dns error")]
        );
        outage.answered();
        outage.answered();
        assert_eq!(logged(), ["buildpool: the controller answers again"]);
        // The next outage is a new one.
        outage.failed(&anyhow!("dns error"));
        assert_eq!(logged(), [failed("dns error")]);
    }
}
