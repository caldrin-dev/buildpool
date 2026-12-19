use super::*;
use crate::controller::agent::{submit_durable, tests::controller};
use anyhow::Result;
use std::{fs, path::Path};

fn command(dir: &Path, exit_code: u8) -> Result<()> {
    let result = JobResult {
        worker: "pull:studio".into(),
        slot: 1,
        exit_code,
        stdout: "output\n".into(),
        stderr: String::new(),
        attempts: 2,
        wall_ms: 5,
        timing: crate::Timing::default(),
    };
    spool::result(dir, &Ok(result))?;
    spool::acknowledge(dir, Some(exit_code))
}

fn failed(dir: &Path, error: anyhow::Error) -> Result<()> {
    spool::result(dir, &Err(error))?;
    spool::acknowledge(dir, None)
}

async fn end(status: &'static str, record: impl FnOnce(&Path) -> Result<()>) -> Result<PullReport> {
    let c = controller(status).await?;
    let client = c.client('f')?;
    let job = submit_durable(&client, &c.pool, &c.root, c.submission(), None, true).await?;
    record(&job.dir)?;
    Ok(job.report(&client).await)
}

#[tokio::test]
async fn a_command_that_exits_zero_succeeded() -> Result<()> {
    let report = end("succeeded", |dir| {
        fs::write(dir.join("artifact"), "built")?;
        command(dir, 0)
    })
    .await?;
    assert_eq!(
        serde_json::to_value(&report)?,
        serde_json::json!({
            "id": 21, "status": "succeeded", "exit_code": 0, "outcome": "succeeded",
            "error": null, "worker": "pull:studio", "attempt": 2,
        })
    );
    Ok(())
}

#[tokio::test]
async fn a_nonzero_exit_is_a_failed_command() -> Result<()> {
    let report = end("failed", |dir| command(dir, 3)).await?;
    assert_eq!(
        serde_json::to_value(&report)?,
        serde_json::json!({
            "id": 21, "status": "failed", "exit_code": 3, "outcome": "failed",
            "error": null, "worker": "pull:studio", "attempt": 2,
        })
    );
    Ok(())
}

#[tokio::test]
async fn execution_failures_keep_the_outcome_the_attempt_recorded() -> Result<()> {
    let cases = [
        (Outcome::Timeout, "timeout", "failed"),
        (Outcome::QueueDeadline, "queue_deadline", "failed"),
        (Outcome::Interrupted, "interrupted", "interrupted"),
        (Outcome::Cancelled, "cancelled", "cancelled"),
        (Outcome::InfrastructureError, "infrastructure", "failed"),
    ];
    for (tag, outcome, status) in cases {
        let report = end("failed", |dir| {
            failed(dir, crate::ended::ended(anyhow::anyhow!("it ended"), tag))
        })
        .await?;
        assert_eq!(
            serde_json::to_value(&report)?,
            serde_json::json!({
                "id": 21, "status": status, "exit_code": null, "outcome": outcome,
                "error": "it ended", "worker": null, "attempt": null,
            }),
            "{outcome}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn an_untagged_or_legacy_failure_is_an_infrastructure_failure() -> Result<()> {
    let untagged = end("failed", |dir| failed(dir, anyhow::anyhow!("no engine"))).await?;
    assert_eq!(untagged.outcome, PullOutcome::Infrastructure);
    assert_eq!(untagged.error.as_deref(), Some("no engine"));
    // An agent that predates the outcome tag wrote only the result.
    let legacy = end("failed", |dir| {
        failed(
            dir,
            crate::ended::ended(anyhow::anyhow!("old"), Outcome::Timeout),
        )?;
        Ok(fs::remove_file(dir.join("outcome"))?)
    })
    .await?;
    assert_eq!(legacy.outcome, PullOutcome::Infrastructure);
    Ok(())
}

#[tokio::test]
async fn a_cancelled_job_has_no_exit_code() -> Result<()> {
    let report = end("cancelled", |_| Ok(())).await?;
    assert_eq!(
        serde_json::to_value(&report)?,
        serde_json::json!({
            "id": 21, "status": "cancelled", "exit_code": null, "outcome": "cancelled",
            "error": null, "worker": null, "attempt": null,
        })
    );
    Ok(())
}

#[tokio::test]
async fn an_interrupted_controller_state_is_restartable() -> Result<()> {
    let report = end("interrupted", |_| Ok(())).await?;
    assert_eq!(report.outcome, PullOutcome::Interrupted);
    assert_eq!(report.status, "interrupted");
    assert_eq!(report.error.as_deref(), Some("local job interrupted"));
    Ok(())
}

#[tokio::test]
async fn an_unreadable_end_is_infrastructure_with_an_unknown_status() -> Result<()> {
    let report = end("surprising", |_| Ok(())).await?;
    assert_eq!(report.outcome, PullOutcome::Infrastructure);
    assert_eq!(report.status, "unknown");
    assert_eq!(report.exit_code, None);
    assert_eq!(report.error.as_deref(), Some("unknown job status"));
    Ok(())
}

#[test]
fn every_attempt_outcome_maps_to_a_pull_outcome() {
    use Outcome::*;
    let all = [
        (Passed, PullOutcome::Succeeded),
        (ExitNonzero, PullOutcome::Failed),
        (Interrupted, PullOutcome::Interrupted),
        (Cancelled, PullOutcome::Cancelled),
        (Timeout, PullOutcome::Timeout),
        (QueueDeadline, PullOutcome::QueueDeadline),
        (InfrastructureError, PullOutcome::Infrastructure),
    ];
    for (outcome, expected) in all {
        assert_eq!(PullOutcome::from(outcome), expected);
    }
}
