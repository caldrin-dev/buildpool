use super::*;

fn report(outcome: PullOutcome, exit_code: Option<u8>, error: Option<&str>) -> PullReport {
    PullReport {
        id: 7,
        status: buildpool::controller::agent::PullStatus::Failed,
        exit_code,
        outcome,
        error: error.map(Into::into),
        worker: None,
        attempt: None,
        timing: None,
    }
}

#[test]
fn the_exit_code_follows_the_plain_watch_rules() {
    let code = |outcome, exit, error| exit_code(&report(outcome, exit, error));
    assert_eq!(code(PullOutcome::Succeeded, Some(0), None).unwrap(), 0);
    assert_eq!(code(PullOutcome::Failed, Some(3), None).unwrap(), 3);
    assert_eq!(code(PullOutcome::Cancelled, None, None).unwrap(), 130);
    for outcome in [
        PullOutcome::Timeout,
        PullOutcome::QueueDeadline,
        PullOutcome::Interrupted,
        PullOutcome::Infrastructure,
    ] {
        let error = code(outcome, None, Some("it ended")).unwrap_err();
        assert_eq!(error.to_string(), "job 7: it ended", "{outcome:?}");
    }
}
