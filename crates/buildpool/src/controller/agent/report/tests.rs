use super::*;
use crate::{
    Timing,
    controller::agent::{Link, submit_durable, tests::controller_replying},
};
use anyhow::Result;
use std::{fs, path::Path};

fn ran(exit_code: u8) -> JobResult {
    JobResult {
        worker: "pull:studio".into(),
        slot: 1,
        exit_code,
        stdout: "output\n".into(),
        stderr: String::new(),
        attempts: 2,
        wall_ms: 5,
        timing: crate::Timing::default(),
    }
}

fn command(dir: &Path, exit_code: u8) -> Result<()> {
    spool::result(dir, &Ok(ran(exit_code)))?;
    spool::acknowledge(dir, Some(exit_code))
}

fn failed(dir: &Path, error: anyhow::Error) -> Result<()> {
    spool::result(dir, &Err(error))?;
    spool::acknowledge(dir, None)
}

/// A controller from before outcome details answers with the bare status.
fn legacy(status: &str) -> serde_json::Value {
    serde_json::json!(status)
}

fn detail(status: &str, outcome: &str) -> serde_json::Value {
    serde_json::json!({"status": status, "outcome": outcome, "error": "local execution failed"})
}

async fn end(status: &'static str, record: impl FnOnce(&Path) -> Result<()>) -> Result<PullReport> {
    end_with(legacy(status), record).await
}

async fn end_with(
    reply: serde_json::Value,
    record: impl FnOnce(&Path) -> Result<()>,
) -> Result<PullReport> {
    let c = controller_replying(reply).await?;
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
            "error": null, "worker": "pull:studio", "attempt": 2, "timing": null,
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
            "error": null, "worker": "pull:studio", "attempt": 2, "timing": null,
        })
    );
    Ok(())
}

#[tokio::test]
async fn execution_failures_keep_the_outcome_the_attempt_recorded() -> Result<()> {
    let cases = [
        (Outcome::Timeout, "timeout", "it ended"),
        (Outcome::QueueDeadline, "queue_deadline", "it ended"),
        (Outcome::Interrupted, "interrupted", "it ended"),
        // The controller did not cancel the job, or it would report it
        // cancelled: the worker fenced its own attempt, which is restartable.
        (
            Outcome::Cancelled,
            "interrupted",
            "the worker fenced the attempt: it ended",
        ),
        (Outcome::InfrastructureError, "infrastructure", "it ended"),
    ];
    for (tag, outcome, error) in cases {
        for reply in [legacy("failed"), detail("failed", "infrastructure-error")] {
            let report = end_with(reply, |dir| {
                let error = anyhow::anyhow!("it ended");
                failed(dir, crate::ended::ended(error, tag, Timing::default()))
            })
            .await?;
            // The status is the controller's state, whatever the outcome.
            assert_eq!(
                serde_json::to_value(&report)?,
                serde_json::json!({
                    "id": 21, "status": "failed", "exit_code": null, "outcome": outcome,
                    "error": error, "worker": null, "attempt": null, "timing": null,
                }),
                "{outcome}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_self_fenced_attempt_without_a_receipt_is_interrupted() -> Result<()> {
    // The agent fenced the attempt (failed renewal, clock jump, shutdown), so
    // it reported no exit status and never acknowledged the completion.
    let fenced = |dir: &Path| {
        spool::result(
            dir,
            &Err(crate::ended::ended(
                anyhow::anyhow!("job cancelled"),
                Outcome::Cancelled,
                Timing::default(),
            )),
        )
    };
    let report = end_with(detail("failed", "infrastructure-error"), fenced).await?;
    assert_eq!(report.status, PullStatus::Failed);
    assert_eq!(report.outcome, PullOutcome::Interrupted);
    // The same attempt fenced after its command exited still withholds it.
    let report = end_with(detail("failed", "infrastructure-error"), |dir| {
        spool::result(dir, &Ok(ran(0)))
    })
    .await?;
    assert_eq!(report.outcome, PullOutcome::Interrupted);
    assert_eq!(report.exit_code, None);
    Ok(())
}

#[tokio::test]
async fn a_controller_side_end_reports_its_own_outcome_at_once() -> Result<()> {
    // No worker ran the job, so there is no local result or receipt. The
    // clock stands still: a report that waits for either never comes.
    let _clock = crate::frozen_clock::FrozenClock::new();
    let started = tokio::time::Instant::now();
    let report = end_with(
        serde_json::json!({
            "status": "failed", "outcome": "queue-deadline",
            "error": "job exceeded its queue deadline",
        }),
        |_| Ok(()),
    )
    .await?;
    assert_eq!(
        serde_json::to_value(&report)?,
        serde_json::json!({
            "id": 21, "status": "failed", "exit_code": null, "outcome": "queue_deadline",
            "error": "job exceeded its queue deadline", "worker": null, "attempt": null, "timing": null,
        })
    );
    let report = end_with(
        serde_json::json!({
            "status": "failed", "outcome": "infrastructure-error",
            "error": "could not sign egress",
        }),
        |_| Ok(()),
    )
    .await?;
    assert_eq!(report.outcome, PullOutcome::Infrastructure);
    assert_eq!(report.error.as_deref(), Some("could not sign egress"));
    // Neither waited for a completion receipt that cannot come.
    assert_eq!(started.elapsed(), std::time::Duration::ZERO);
    Ok(())
}

#[tokio::test]
async fn an_older_controller_without_an_outcome_reads_as_infrastructure() -> Result<()> {
    let report = end("failed", |_| Ok(())).await?;
    assert_eq!(report.status, PullStatus::Failed);
    assert_eq!(report.outcome, PullOutcome::Infrastructure);
    // An outcome this client does not know also reads as none.
    let report = end_with(
        serde_json::json!({"status": "failed", "outcome": "struck-by-lightning"}),
        |_| Ok(()),
    )
    .await?;
    assert_eq!(report.outcome, PullOutcome::Infrastructure);
    Ok(())
}

#[tokio::test]
async fn a_command_that_ran_but_was_not_collected_is_infrastructure() -> Result<()> {
    // The controller accepted the exit status, but this machine never
    // recorded the receipt, so the result is withheld.
    let report = end_with(detail("succeeded", "passed"), |dir| {
        spool::result(dir, &Ok(ran(0)))
    })
    .await?;
    assert_eq!(report.status, PullStatus::Succeeded);
    assert_eq!(report.outcome, PullOutcome::Infrastructure);
    assert_eq!(report.exit_code, None);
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
            crate::ended::ended(anyhow::anyhow!("old"), Outcome::Timeout, Timing::default()),
        )?;
        Ok(fs::remove_file(dir.join("outcome"))?)
    })
    .await?;
    assert_eq!(legacy.outcome, PullOutcome::Infrastructure);
    Ok(())
}

#[tokio::test]
async fn the_report_carries_the_timing_the_controller_recorded() -> Result<()> {
    let cases = [
        (
            serde_json::json!({"queue_ms": 4200, "source_sync_ms": 310}),
            serde_json::json!({"queue_ms": 4200, "source_sync_ms": 310}),
        ),
        (
            serde_json::json!({"queue_ms": 90000, "source_sync_ms": null}),
            serde_json::json!({"queue_ms": 90000, "source_sync_ms": null}),
        ),
        // Nothing observed reads as no timing at all.
        (
            serde_json::json!({"queue_ms": null, "source_sync_ms": null}),
            serde_json::Value::Null,
        ),
        (serde_json::Value::Null, serde_json::Value::Null),
    ];
    for (recorded, expected) in cases {
        let reply = serde_json::json!({
            "status": "failed", "outcome": "queue-deadline",
            "error": "job exceeded its queue deadline", "timing": recorded,
        });
        let report = end_with(reply, |_| Ok(())).await?;
        assert_eq!(serde_json::to_value(&report)?["timing"], expected);
    }
    Ok(())
}

#[tokio::test]
async fn a_completed_job_reports_the_timing_of_its_terminal_reply() -> Result<()> {
    let reply = serde_json::json!({
        "status": "succeeded", "outcome": "passed", "error": null,
        "timing": {"queue_ms": 4200, "source_sync_ms": 310},
    });
    let report = end_with(reply, |dir| {
        fs::write(dir.join("artifact"), "built")?;
        command(dir, 0)
    })
    .await?;
    assert_eq!(
        serde_json::to_value(&report)?,
        serde_json::json!({
            "id": 21, "status": "succeeded", "exit_code": 0, "outcome": "succeeded",
            "error": null, "worker": "pull:studio", "attempt": 2,
            "timing": {"queue_ms": 4200, "source_sync_ms": 310},
        })
    );
    Ok(())
}

#[tokio::test]
async fn an_unreadable_status_leaves_the_timing_null() -> Result<()> {
    let reply = serde_json::json!({
        "status": "surprising", "outcome": null, "error": null,
        "timing": {"queue_ms": 4200, "source_sync_ms": 310},
    });
    let report = end_with(reply, |_| Ok(())).await?;
    assert_eq!(
        serde_json::to_value(&report)?,
        serde_json::json!({
            "id": 21, "status": "unknown", "exit_code": null, "outcome": "infrastructure",
            "error": "unknown job status", "worker": null, "attempt": null, "timing": null,
        })
    );
    Ok(())
}

#[tokio::test]
async fn a_cancelled_job_has_no_exit_code() -> Result<()> {
    let report = end("cancelled", |_| Ok(())).await?;
    assert_eq!(
        serde_json::to_value(&report)?,
        serde_json::json!({
            "id": 21, "status": "cancelled", "exit_code": null, "outcome": "cancelled",
            "error": null, "worker": null, "attempt": null, "timing": null,
        })
    );
    Ok(())
}

#[tokio::test]
async fn an_interrupted_controller_state_is_restartable() -> Result<()> {
    let report = end("interrupted", |_| Ok(())).await?;
    assert_eq!(report.outcome, PullOutcome::Interrupted);
    assert_eq!(report.status, PullStatus::Interrupted);
    assert_eq!(report.error.as_deref(), Some("local job interrupted"));
    // A controller that reports its reason passes it on.
    let report = end_with(
        serde_json::json!({"status": "interrupted", "error": "worker lease expired"}),
        |_| Ok(()),
    )
    .await?;
    assert_eq!(
        report.error.as_deref(),
        Some("local job interrupted: worker lease expired")
    );
    Ok(())
}

#[tokio::test]
async fn a_reader_of_the_log_and_a_watcher_are_told_the_reason_in_the_report() -> Result<()> {
    let ended = |tag| crate::ended::ended(anyhow::anyhow!("it ended"), tag, Timing::default());
    let fenced = "the worker fenced the attempt: it ended";
    let lost = "local job interrupted: worker lease expired";
    let away = PullClient::new("http://127.0.0.1:9", &"f".repeat(64))?;
    for (status, tag, told, watched) in [
        // The agent stopped the attempt, whoever asked for that.
        ("interrupted", Outcome::Cancelled, lost, Some(lost)),
        ("failed", Outcome::Cancelled, fenced, Some(fenced)),
        ("cancelled", Outcome::Cancelled, "it ended", None),
        ("failed", Outcome::Timeout, "it ended", Some("it ended")),
    ] {
        let reply = serde_json::json!({
            "status": status, "outcome": "infrastructure-error", "error": "worker lease expired",
        });
        let c = controller_replying(reply).await?;
        let client = c.client('f')?;
        let job = submit_durable(&client, &c.pool, &c.root, c.submission(), None, true).await?;
        spool::result(&job.dir, &Err(ended(tag)))?;
        let logged = job.error(&client, status).await?;
        assert_eq!(logged.as_deref(), Some(told), "{status} {tag:?}");
        assert_eq!(job.report(&client).await.error.as_deref(), watched);
        let error = job.wait(&Link::new(&client)).await.err();
        let error = error.map(|error| format!("{error:#}"));
        assert_eq!(error.as_deref(), watched, "{status} {tag:?}");
        // Without an answer only the reason of the controller is missing.
        let logged = job.error(&away, status).await?;
        let told = if told == lost {
            "local job interrupted"
        } else {
            told
        };
        assert_eq!(logged.as_deref(), Some(told), "{status} {tag:?}");
    }
    Ok(())
}

/// No agent recorded an error here, so only the controller can say why.
#[tokio::test]
async fn a_reader_of_the_log_is_told_why_the_controller_ended_a_job_without_a_run() -> Result<()> {
    let away = PullClient::new("http://127.0.0.1:9", &"f".repeat(64))?;
    let withheld = "the worker fenced the attempt after its command ran, so its result is withheld";
    for (outcome, error, exit, told) in [
        ("queue-deadline", Some("too late"), None, Some("too late")),
        (
            "infrastructure-error",
            Some("no signer"),
            None,
            Some("no signer"),
        ),
        (
            "infrastructure-error",
            None,
            None,
            Some("the job ended without a result"),
        ),
        ("infrastructure-error", None, Some(0), Some(withheld)),
        // The command's own exit status is no error of the job.
        ("exit-nonzero", None, Some(3), None),
    ] {
        let reply = serde_json::json!({"status": "failed", "outcome": outcome, "error": error});
        let c = controller_replying(reply).await?;
        let client = c.client('f')?;
        let job = submit_durable(&client, &c.pool, &c.root, c.submission(), None, true).await?;
        if let Some(exit) = exit {
            command(&job.dir, exit)?;
        }
        let logged = job.error(&client, "failed").await?;
        assert_eq!(logged.as_deref(), told, "{outcome}");
        assert_eq!(job.report(&client).await.error.as_deref(), told);
        assert_eq!(job.error(&away, "failed").await?, None, "{outcome}");
    }
    // An older controller does not say how the job ended.
    let c = controller_replying(legacy("failed")).await?;
    let client = c.client('f')?;
    let job = submit_durable(&client, &c.pool, &c.root, c.submission(), None, true).await?;
    assert_eq!(job.error(&client, "failed").await?, None);
    Ok(())
}

#[tokio::test]
async fn an_unreadable_end_is_infrastructure_with_an_unknown_status() -> Result<()> {
    let report = end("surprising", |_| Ok(())).await?;
    assert_eq!(report.outcome, PullOutcome::Infrastructure);
    assert_eq!(report.status, PullStatus::Unknown);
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
