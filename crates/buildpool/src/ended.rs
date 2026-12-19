//! How a failed execution ended, carried inside its error so callers can
//! classify it without reading the message.
use crate::Outcome;
use std::{error::Error, fmt};

/// An execution error tagged with the outcome recorded for its attempt. It
/// prints exactly as the wrapped error does.
#[derive(Debug)]
pub(crate) struct Ended {
    outcome: Outcome,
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

/// Tag `error` with the way its attempt ended.
pub(crate) fn ended(error: anyhow::Error, outcome: Outcome) -> anyhow::Error {
    anyhow::Error::new(Ended { outcome, error })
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
        )
        .context("outer");
        assert_eq!(outcome_of(&tagged), Some(Outcome::Timeout));
        assert_eq!(format!("{tagged:#}"), format!("outer: {plain:#}"));
        assert_eq!(outcome_of(&plain), None);
        let wrapped = Err::<(), _>(ended(anyhow::anyhow!("x"), Outcome::Cancelled))
            .context("y")
            .unwrap_err();
        assert_eq!(outcome_of(&wrapped), Some(Outcome::Cancelled));
    }
}
