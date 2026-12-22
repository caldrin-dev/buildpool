use super::*;

/// A failing loop on a clock the test moves.
struct Loop {
    failures: Failures,
    now: Instant,
    lines: Vec<String>,
}

impl Loop {
    fn new() -> Self {
        Self {
            failures: Failures::new("loop", "failed"),
            now: Instant::now(),
            lines: Vec::new(),
        }
    }

    /// Attempts every five seconds, as reconciliation does.
    fn run(&mut self, attempts: u32, outcome: impl Fn(u32) -> Result<(), String>) {
        for attempt in 0..attempts {
            self.lines
                .extend(self.failures.record(outcome(attempt), self.now));
            self.now += Duration::from_secs(5);
        }
    }

    fn taken(&mut self) -> Vec<String> {
        std::mem::take(&mut self.lines)
    }
}

fn fail(message: &str) -> Result<(), String> {
    Err(message.to_owned())
}

#[test]
fn a_lasting_failure_is_logged_at_its_start_each_hour_and_at_its_end() {
    let mut retry = Loop::new();
    retry.run(2 * 720 + 1, |_| fail("dispatch failure"));
    assert_eq!(
        retry.taken(),
        [
            "loop failed: dispatch failure",
            "loop failed: dispatch failure (failing for 1h0m; 720 attempts since the last report)",
            "loop failed: dispatch failure (failing for 2h0m; 720 attempts since the last report)",
        ]
    );
    retry.run(3, |_| Ok(()));
    assert_eq!(
        retry.taken(),
        ["loop recovered after 2h0m (1441 failed attempts)"]
    );
    // The next outage is new again.
    retry.run(2, |_| fail("dispatch failure"));
    assert_eq!(retry.taken(), ["loop failed: dispatch failure"]);
}

#[test]
fn success_without_an_outage_is_silent() {
    let mut retry = Loop::new();
    retry.run(5, |_| Ok(()));
    assert!(retry.taken().is_empty());
}

#[test]
fn a_changed_message_is_logged_once() {
    let mut retry = Loop::new();
    retry.run(3, |_| fail("timed out"));
    retry.run(3, |_| fail("refused"));
    // Going back and forth says nothing new within the hour.
    retry.run(20, |n| {
        fail(if n % 2 == 0 { "timed out" } else { "refused" })
    });
    assert_eq!(
        retry.taken(),
        [
            "loop failed: timed out",
            "loop failed: refused (failing for 15s; 3 attempts since the last report)",
        ]
    );
}

#[test]
fn a_request_id_does_not_make_a_message_new() {
    let mut retry = Loop::new();
    retry.run(100, |n| {
        fail(&format!(
            "denied (RequestId: 0a1b2c3d-4e5f-6789-abcd-{n:012x})."
        ))
    });
    assert_eq!(retry.taken().len(), 1);
    // Anything else that differs still does.
    assert_ne!(
        without_request_ids("instance i-0abc"),
        without_request_ids("instance i-0def")
    );
}

#[test]
fn a_message_that_always_differs_cannot_fill_the_log() {
    let mut retry = Loop::new();
    retry.run(720, |n| fail(&format!("attempt {n}")));
    assert_eq!(retry.taken().len(), DISTINCT);
    retry.run(1, |_| fail("still"));
    assert_eq!(
        retry.taken(),
        ["loop failed: still (failing for 1h0m; 713 attempts since the last report)"]
    );
}

#[test]
fn times_are_utc() {
    for (seconds, text) in [
        (0, "1970-01-01T00:00:00Z"),
        (951_827_696, "2000-02-29T12:34:56Z"),
        (1_709_251_199, "2024-02-29T23:59:59Z"),
        (1_798_761_600, "2027-01-01T00:00:00Z"),
        (4_107_542_400, "2100-03-01T00:00:00Z"),
    ] {
        assert_eq!(utc(UNIX_EPOCH + Duration::from_secs(seconds)), text);
    }
}

#[test]
fn spans_are_short() {
    for (seconds, text) in [(9, "9s"), (135, "2m15s"), (7_384, "2h3m")] {
        assert_eq!(span(Duration::from_secs(seconds)), text);
    }
}
