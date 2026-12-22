//! Standard-error lines of the long-running processes.
//!
//! The controller and the pull agent retry their periodic work for as long as
//! it fails, so those loops report through [`Failures`] instead of printing on
//! every pass. A process that runs for long also turns on [`timestamps`];
//! commands a user or a script reads leave them off.
use std::{
    fmt,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

static TIMESTAMPS: AtomicBool = AtomicBool::new(false);

/// Prefix every later line of this process with the UTC time.
pub fn timestamps() {
    TIMESTAMPS.store(true, Ordering::Relaxed);
}

/// Print one line to standard error. Use [`crate::log_line!`].
pub fn line(message: fmt::Arguments<'_>) {
    if TIMESTAMPS.load(Ordering::Relaxed) {
        eprintln!("{} {message}", utc(SystemTime::now()));
    } else {
        eprintln!("{message}");
    }
}

/// `eprintln!`, with the UTC time in front in a process that asked for it.
#[macro_export]
macro_rules! log_line {
    ($($arg:tt)*) => {
        $crate::log::line(format_args!($($arg)*))
    };
}

/// How long a lasting failure stays quiet between two lines.
const REMINDER: Duration = Duration::from_secs(3600);
/// Different messages logged within one [`REMINDER`] before changes are only
/// counted, so an error text that differs on every attempt cannot fill the log.
const DISTINCT: usize = 8;

/// The log of one periodically retried operation. A failure is logged when it
/// starts, when its message changes, about once an hour while it lasts, and
/// once when the operation succeeds again.
pub struct Failures {
    subject: String,
    failed: &'static str,
    outage: Option<Outage>,
}

struct Outage {
    since: Instant,
    reported: Instant,
    total: u64,
    unreported: u64,
    /// Messages logged within the last [`REMINDER`], and when.
    logged: Vec<(String, Instant)>,
}

impl Failures {
    /// Lines read `{subject} {failed}: {error}` and `{subject} recovered ...`.
    pub fn new(subject: impl Into<String>, failed: &'static str) -> Self {
        Self {
            subject: subject.into(),
            failed,
            outage: None,
        }
    }

    /// Record one attempt, and log it if it says something new. The error is
    /// formatted with its causes, as `{:#}` does.
    pub fn report<T, E: fmt::Display>(&mut self, outcome: &Result<T, E>) {
        let outcome = outcome
            .as_ref()
            .map(drop)
            .map_err(|error| format!("{error:#}"));
        if let Some(text) = self.record(outcome, Instant::now()) {
            crate::log_line!("{text}");
        }
    }

    fn record(&mut self, outcome: Result<(), String>, now: Instant) -> Option<String> {
        let Self {
            subject,
            failed,
            outage,
        } = self;
        let Err(message) = outcome else {
            let ended = outage.take()?;
            return Some(format!(
                "{subject} recovered after {} ({} failed attempts)",
                span(now.saturating_duration_since(ended.since)),
                ended.total
            ));
        };
        let key = without_request_ids(&message);
        let Some(outage) = outage else {
            *outage = Some(Outage {
                since: now,
                reported: now,
                total: 1,
                unreported: 0,
                logged: vec![(key, now)],
            });
            return Some(format!("{subject} {failed}: {message}"));
        };
        outage.total += 1;
        outage.unreported += 1;
        outage
            .logged
            .retain(|(_, at)| now.saturating_duration_since(*at) < REMINDER);
        let known = outage.logged.iter().any(|(logged, _)| *logged == key);
        let changed = !known && outage.logged.len() < DISTINCT;
        if !changed && now.saturating_duration_since(outage.reported) < REMINDER {
            return None;
        }
        outage.logged.retain(|(logged, _)| *logged != key);
        outage.logged.push((key, now));
        outage.reported = now;
        Some(format!(
            "{subject} {failed}: {message} (failing for {}; {} attempts since the last report)",
            span(now.saturating_duration_since(outage.since)),
            std::mem::take(&mut outage.unreported)
        ))
    }
}

/// `message` with each UUID replaced, because AWS stamps a new request id on
/// every call and that alone does not make the failure a different one.
fn without_request_ids(message: &str) -> String {
    let separates = |c: char| !(c.is_ascii_alphanumeric() || c == '-');
    let is_uuid = |word: &str| {
        word.len() == 36
            && word.bytes().enumerate().all(|(at, byte)| match at {
                8 | 13 | 18 | 23 => byte == b'-',
                _ => byte.is_ascii_hexdigit(),
            })
    };
    message
        .split_inclusive(separates)
        .map(|piece| {
            let word = piece.trim_end_matches(separates);
            if is_uuid(word) {
                piece.replacen(word, "<id>", 1)
            } else {
                piece.to_owned()
            }
        })
        .collect()
}

fn span(duration: Duration) -> String {
    let seconds = duration.as_secs();
    match (seconds / 3600, seconds / 60 % 60) {
        (0, 0) => format!("{seconds}s"),
        (0, minutes) => format!("{minutes}m{}s", seconds % 60),
        (hours, minutes) => format!("{hours}h{minutes}m"),
    }
}

/// `time` as RFC 3339 in UTC, to the second.
fn utc(time: SystemTime) -> String {
    let seconds = time
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    let (days, second) = (seconds / 86_400, seconds % 86_400);
    // Gregorian date from the day count, in years that begin in March so that
    // the leap day comes last (Howard Hinnant's `civil_from_days`).
    let days = days + 719_468;
    let day_of_era = days % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + days / 146_097 * 400 + u64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        second / 3600,
        second / 60 % 60,
        second % 60
    )
}

#[cfg(test)]
mod tests;
