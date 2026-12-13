use anyhow::Result;
use buildpool::{JobResult, controller::JobTimings};
use std::io::{self, Write};

pub(super) fn print_json(value: &impl serde::Serialize) -> Result<()> {
    serde_json::to_writer_pretty(io::stdout().lock(), value)?;
    println!();
    Ok(())
}

fn print_duration(label: &str, duration_ms: Option<u64>) {
    if let Some(ms) = duration_ms {
        if ms < 1_000 {
            println!("{label:<32} {ms} ms");
        } else {
            println!("{label:<32} {}.{:03} s", ms / 1_000, ms % 1_000);
        }
    }
}

pub(super) fn print_job_timings(report: &JobTimings) {
    let job = &report.job;
    println!("Job {}  {}", job.id, job.status);
    let elapsed_label = if job.is_terminal() {
        "Elapsed"
    } else {
        "Elapsed so far"
    };
    print_duration(elapsed_label, report.elapsed_ms);
    print_duration("Time to first start", report.first_start_wait_ms);
    print_duration("  Controller queue", report.controller_queue_ms);
    print_duration("  Worker admission", report.admission_ms);
    print_duration("After first start", report.after_first_start_ms);

    for record in &report.attempts {
        let attempt = &record.attempt;
        let timing = &attempt.timing;
        println!(
            "\nAttempt {}  {:?}  {}",
            attempt.attempt,
            attempt.outcome,
            attempt.worker.as_deref().unwrap_or("worker unrecorded")
        );
        print_duration("Attempt elapsed", Some(timing.total_ms));
        print_duration("Attempt wait and admission", Some(timing.queue_ms));
        print_duration("  Before selected connection", record.before_connection_ms);
        print_duration("  Connection and checks", timing.connection_ms);
        print_duration("    Dagger session", timing.dagger_session_ms);
        print_duration("    Network and proxy checks", timing.network_checks_ms);
        print_duration(
            "  EC2 wake to ready (overlaps)",
            timing.aws_start_to_ready_ms,
        );
        print_duration("Source sync", timing.source_sync_ms);
        print_duration("Environment setup", timing.environment_ms);
        print_duration("Command request", timing.execution_request_ms);
        print_duration("Export", timing.export_ms);
        print_duration("Unattributed attempt time", record.unattributed_ms);
    }
}

pub(super) fn print_result(result: JobResult, timings: bool) -> Result<u8> {
    io::stdout().lock().write_all(result.stdout.as_bytes())?;
    io::stderr().lock().write_all(result.stderr.as_bytes())?;
    if timings {
        eprintln!(
            "buildpool: {} in {} ms across {} attempt(s), final attempt {}",
            result.worker,
            result.wall_ms,
            result.attempts,
            serde_json::to_string(&result.timing)?
        );
    }
    Ok(result.exit_code)
}
