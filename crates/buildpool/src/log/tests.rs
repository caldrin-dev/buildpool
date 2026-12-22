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
    retry.run(100, |n| fail(&format!("attempt {n}")));
    assert_eq!(retry.taken().len(), VARIANTS);
    // A different failure does not wait for the hour to end.
    retry.run(1, |_| fail("still"));
    assert_eq!(
        retry.taken(),
        ["loop failed: still (failing for 8m20s; 93 attempts since the last report)"]
    );
}

#[test]
fn a_new_kind_of_failure_is_logged_while_a_varying_one_is_capped() {
    let mut retry = Loop::new();
    retry.run(20, |n| {
        fail(&format!(
            "read udp 10.0.0.1:{}->10.0.0.1:53: i/o timeout",
            40_000 + n
        ))
    });
    assert_eq!(retry.taken().len(), VARIANTS);
    retry.run(1, |_| fail("worker isolation probe refused the worker"));
    assert_eq!(
        retry.taken(),
        ["loop failed: worker isolation probe refused the worker \
             (failing for 1m40s; 13 attempts since the last report)"]
    );
}

#[test]
fn ids_of_any_spelling_leave_the_shape_alone() {
    assert_eq!(
        shape("describing instance i-0fc1ab: timed out after 30s"),
        shape("describing instance i-0da9cf: timed out after 5s")
    );
    assert_ne!(shape("timed out"), shape("refused"));
}

#[test]
fn messages_that_always_differ_in_words_cannot_fill_the_log() {
    // No digits, so every attempt has a shape of its own.
    let word = |n: u32| {
        [n / 676, n / 26, n]
            .iter()
            .map(|part| char::from(b"abcdefghijklmnopqrstuvwxyz"[(part % 26) as usize]))
            .collect::<String>()
    };
    let mut retry = Loop::new();
    retry.run(720, |n| fail(&format!("cannot open {}", word(n))));
    assert_eq!(retry.taken().len(), SHAPES);
    // An hour after they were logged, there is room again.
    retry.run(1, |_| fail("still"));
    assert_eq!(retry.taken().len(), 1);
}

#[cfg(feature = "engine")]
#[test]
fn an_outage_can_end_without_a_line() {
    let mut retry = Loop::new();
    retry.run(3, |_| fail("refused"));
    retry.taken();
    retry.failures.forget();
    retry.run(3, |_| Ok(()));
    assert!(retry.taken().is_empty());
    retry.run(1, |_| fail("refused"));
    assert_eq!(retry.taken(), ["loop failed: refused"]);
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
