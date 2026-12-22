//! How a failed execution ended, carried inside its error so callers can
//! classify it without reading the message.
use crate::{Outcome, Timing, controller::EngineFault};
use std::{error::Error, fmt};

/// An execution error tagged with the outcome and timing recorded for its
/// attempt. It prints exactly as the wrapped error does.
#[derive(Debug)]
pub(crate) struct Ended {
    outcome: Outcome,
    timing: Timing,
    error: anyhow::Error,
}

impl fmt::Display for Ended {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, f)
    }
}

impl Error for Ended {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.error.chain().nth(1)
    }
}

/// Added to the error of an execution on a leased engine whose session did not
/// close, so the job's work may still run there.
#[derive(Debug)]
pub(crate) struct Unclosed;

impl fmt::Display for Unclosed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the job's session on the leased engine did not close")
    }
}

/// Added to the error of an execution whose source did not reach the engine,
/// so none of the job's own code ran.
#[derive(Debug)]
pub(crate) struct NotStarted;

impl fmt::Display for NotStarted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("syncing the job's source to the engine")
    }
}

/// The engine of a leased slot did not answer before the job's command started.
#[derive(Debug)]
pub(crate) struct EngineSilent {
    pub fault: EngineFault,
    pub detail: String,
}

impl fmt::Display for EngineSilent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.detail)
    }
}

impl Error for EngineSilent {}

/// How the leased engine failed the job of a tagged execution error, if it did.
pub(crate) fn engine_fault_of(error: &anyhow::Error) -> Option<EngineFault> {
    let ended = error.downcast_ref::<Ended>()?;
    ended
        .error
        .downcast_ref::<EngineSilent>()
        .map(|silent| silent.fault)
}

/// Tag `error` with the way its attempt ended and the timing observed for it.
pub(crate) fn ended(error: anyhow::Error, outcome: Outcome, timing: Timing) -> anyhow::Error {
    anyhow::Error::new(Ended {
        outcome,
        timing,
        error,
    })
}

/// The timing an execution error was tagged with, if any.
pub(crate) fn timing_of(error: &anyhow::Error) -> Option<&Timing> {
    error.downcast_ref::<Ended>().map(|ended| &ended.timing)
}

/// The outcome an execution error was tagged with, if any.
pub(crate) fn outcome_of(error: &anyhow::Error) -> Option<Outcome> {
    error.downcast_ref::<Ended>().map(|ended| ended.outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;

    #[test]
    fn the_tag_survives_added_context_and_keeps_the_message() {
        let plain = anyhow::anyhow!("boom").context("while running");
        let tagged = ended(
            anyhow::anyhow!("boom").context("while running"),
            Outcome::Timeout,
            Timing {
                connection_ms: Some(7),
                ..Timing::default()
            },
        )
        .context("outer");
        assert_eq!(outcome_of(&tagged), Some(Outcome::Timeout));
        assert_eq!(timing_of(&tagged).unwrap().connection_ms, Some(7));
        assert_eq!(format!("{tagged:#}"), format!("outer: {plain:#}"));
        assert_eq!(outcome_of(&plain), None);
        let cancelled = ended(anyhow::anyhow!("x"), Outcome::Cancelled, Timing::default());
        let wrapped = Err::<(), _>(cancelled).context("y").unwrap_err();
        assert_eq!(outcome_of(&wrapped), Some(Outcome::Cancelled));
    }
}
