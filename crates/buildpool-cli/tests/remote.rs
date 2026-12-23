//! Jobs that the controller runs itself, while it is away.
use std::{
    io::{BufRead, BufReader},
    process::{Command, Stdio},
    sync::mpsc,
};

mod common;
#[path = "common/controller.rs"]
mod controller;
use controller::{Answer, controller, interrupt, read_until, reply};

const AWAY: &str = "does not answer, retrying";
const BACK: &str = "buildpool: the controller answers again";
const WAITING: &str = "still waiting for the job to end; interrupt again to leave at once";
const RUNNING: &str = r#"{"id":5,"status":"running","config_version":1,"submitted_ms":1}"#;
const LOST: &str = r#"{"id":5,"status":"failed","config_version":1,"submitted_ms":1,
    "error":"the worker was lost"}"#;
const CANCELLED: &str = r#"{"id":5,"status":"cancelled","config_version":1,"submitted_ms":1}"#;

fn buildpool(server: &str, options: &[&str]) -> Command {
    let mut command = common::buildpool();
    command
        .env("BUILDPOOL_API_TOKEN", "token")
        .args(["--server", server])
        .args(options)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

/// Each way to lose an answer, in the middle of the log and at its end. The
/// next request has the cursor of the last line printed.
#[test]
fn followed_logs_go_on_after_each_outage_and_repeat_nothing() {
    for json in [false, true] {
        let (back, away) = mpsc::channel();
        drop(back);
        let server = controller(vec![
            Answer::At(
                "GET /v1/jobs/5/logs?after=0",
                r#"{"entries":[{"cursor":3,"attempt":1,"stream":"stdout","text":"one\n"},
                    {"cursor":8,"attempt":1,"stream":"stdout","text":"two\n"}],
                    "status":"running","complete":false}"#,
            ),
            Answer::Broken,
            Answer::Lost,
            Answer::Away(away),
            Answer::At(
                "GET /v1/jobs/5/logs?after=8",
                r#"{"entries":[{"cursor":9,"attempt":1,"stream":"stdout","text":"three\n"}],
                    "status":"running","complete":false}"#,
            ),
            Answer::Broken,
            Answer::At(
                "GET /v1/jobs/5/logs?after=9",
                r#"{"entries":[],"status":"failed","complete":true}"#,
            ),
            Answer::Lost,
            Answer::At("GET /v1/jobs/5", LOST),
        ]);
        let mut follow = buildpool(&server, &["logs", "--follow", "5"]);
        if json {
            follow.arg("--json");
        }
        let output = follow.output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let printed: Vec<_> = output.stdout.lines().map(Result::unwrap).collect();
        let expected = if json {
            [(3, "one"), (8, "two"), (9, "three")].map(|(cursor, text)| {
                format!(r#"{{"cursor":{cursor},"attempt":1,"stream":"stdout","text":"{text}\n"}}"#)
            })
        } else {
            ["one", "two", "three"].map(str::to_owned)
        };
        assert_eq!(printed, expected);
        let told: Vec<_> = output.stderr.lines().map(Result::unwrap).collect();
        assert_eq!(told.len(), 7, "{told:?}");
        for outage in told[..6].chunks(2) {
            assert!(outage[0].contains(AWAY), "{told:?}");
            assert_eq!(outage[1], BACK);
        }
        assert_eq!(told[6], "the worker was lost");
    }
}

/// What the controller did answer is no outage, whether it refuses the request
/// or its reply makes no sense.
#[test]
fn an_answer_ends_followed_logs_at_once() {
    for (answer, expected) in [
        (Answer::Refused("404 Not Found"), "404 Not Found"),
        (Answer::Json("{}"), "reading the reply"),
    ] {
        let server = controller(vec![answer]);
        let output = buildpool(&server, &["logs", "--follow", "5"]).output();
        let output = output.unwrap();
        assert_eq!(output.status.code(), Some(125), "{output:?}");
        let told = String::from_utf8_lossy(&output.stderr);
        assert!(told.contains(expected) && !told.contains(AWAY), "{told}");
    }
}

/// The lines read before an error are from the middle of the log. `--failed`
/// does not show them as the last ones of the job.
#[test]
fn logs_of_a_failed_job_that_break_off_show_no_last_lines() {
    let entry = r#"{"cursor":N,"attempt":1,"stream":"stdout","text":"a line\n"}"#;
    // A full page, after which also a reader that does not follow goes on.
    let entries: Vec<_> = (1..=64)
        .map(|cursor| entry.replace('N', &cursor.to_string()))
        .collect();
    let page = format!(
        r#"{{"entries":[{}],"status":"failed","complete":false}}"#,
        entries.join(",")
    );
    let page: &str = page.leak();
    for options in [
        &["logs", "--failed", "5"][..],
        &["logs", "--failed", "--follow", "5"],
    ] {
        let server = controller(vec![
            Answer::At("GET /v1/jobs/5/logs?after=0", page),
            Answer::Refused("404 Not Found"),
        ]);
        let output = buildpool(&server, options).output().unwrap();
        assert_eq!(output.status.code(), Some(125), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
    }
}

/// The controller may have stored the job before its answer was lost. Only the
/// same key, which the scripted controller checks, finds that job again.
#[test]
fn a_submission_without_an_answer_is_repeated_with_its_key() {
    for (options, first) in [
        (&[][..], Some(Answer::At("GET /v1/submissions", "true"))),
        (&["--idempotency-key", "build-1"], None),
    ] {
        let mut answers: Vec<_> = first.into_iter().collect();
        answers.extend([
            Answer::Lost,
            Answer::Broken,
            Answer::At("POST /v1/submissions/workspace", RUNNING),
        ]);
        let mut run = buildpool(&controller(answers), &["run", "--detach"]);
        run.args(options);
        let output = run.args(["--image", "alpine:3.22", "--", "true"]).output();
        let output = output.unwrap();
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        assert_eq!(output.stdout, b"5\n");
        let told: Vec<_> = output.stderr.lines().map(Result::unwrap).collect();
        assert_eq!(told.len(), 2, "{told:?}");
        assert!(told[0].contains(AWAY), "{told:?}");
        assert_eq!(told[1], BACK);
    }
}

/// Starts job 5, which runs until the controller gives these further answers.
fn run(answers: Vec<Answer>) -> Command {
    let mut all = vec![
        Answer::At("GET /v1/submissions", "true"),
        Answer::At("POST /v1/submissions/workspace", RUNNING),
        Answer::At("GET /v1/jobs/5", RUNNING),
    ];
    all.extend(answers);
    buildpool(
        &controller(all),
        &["run", "--image", "alpine:3.22", "--", "true"],
    )
}

#[test]
fn a_second_interruption_leaves_a_controller_that_is_away() {
    let mut run = run(Vec::new()).spawn().unwrap();
    let mut lines = BufReader::new(run.stderr.take().unwrap()).lines();
    let mut seen = Vec::new();
    for expected in [AWAY, WAITING] {
        read_until(&mut lines, expected, &mut seen);
        interrupt(&run);
    }
    seen.extend(lines.map(Result::unwrap));
    assert_eq!(run.wait().unwrap().code(), Some(130), "{seen:?}");
    let told = seen.iter().filter(|line| line.contains(AWAY));
    assert_eq!(told.count(), 1, "{seen:?}");
    let last = "left before the end of the job was confirmed; job 5 may still run";
    assert!(seen.last().unwrap().ends_with(last), "{seen:?}");
}

/// The cancellation is repeated until the controller is back. If it refuses
/// the request then, the exit code is not the one of a cancelled job.
#[test]
fn an_interruption_during_an_outage_cancels_the_job_after_it() {
    for (answer, code) in [
        (Answer::At("DELETE /v1/jobs/5", CANCELLED), 130),
        (Answer::Refused("403 Forbidden"), 125),
    ] {
        let (back, away) = mpsc::channel();
        let mut run = run(vec![Answer::Away(away), Answer::Broken, answer]);
        let mut run = run.spawn().unwrap();
        let mut lines = BufReader::new(run.stderr.take().unwrap()).lines();
        let mut seen = Vec::new();
        read_until(&mut lines, AWAY, &mut seen);
        interrupt(&run);
        // From here on only the cancellation is asked for.
        read_until(&mut lines, WAITING, &mut seen);
        drop(back);
        seen.extend(lines.map(Result::unwrap));
        assert_eq!(run.wait().unwrap().code(), Some(code), "{seen:?}");
        assert!(seen.iter().any(|line| line == BACK), "{seen:?}");
        let named = "job 5 was not cancelled and may still run";
        let warned = seen.last().unwrap().contains(named);
        assert_eq!(warned, code == 125, "{seen:?}");
    }
}

const REPLAYS: Answer = Answer::At("GET /v1/submissions", "true");
const WITHDRAWN: Answer = Answer::At("DELETE /v1/submissions/job/{key}", "null");
const CHOSEN: &[&str] = &["--idempotency-key", "build-1"];
const LOOKUP: &str = "GET /v1/submissions/job/build-1";

/// Submits a job with these options.
fn submit(server: &str, options: &[&str]) -> Command {
    let mut run = buildpool(server, &["run"]);
    run.args(options);
    run.args(["--image", "alpine:3.22", "--", "true"]);
    run
}

/// The controller may have the job although its answer has not arrived. The job
/// is then cancelled by its key. A key that the user chose may name another
/// job, so that is found out first. Nothing is told: there was no outage.
#[test]
fn an_interruption_before_the_job_number_arrives_cancels_the_job() {
    let replay = || Answer::At("POST /v1/submissions/workspace", RUNNING);
    let cancelled = || Answer::At("DELETE /v1/jobs/5", CANCELLED);
    for (options, rest) in [
        (&[][..], vec![WITHDRAWN]),
        (&["--detach"], vec![WITHDRAWN]),
        (CHOSEN, vec![Answer::At(LOOKUP, "null"), WITHDRAWN]),
        (
            CHOSEN,
            vec![Answer::At(LOOKUP, RUNNING), replay(), cancelled()],
        ),
    ] {
        let (open, arrived) = mpsc::channel();
        let mut answers = Vec::new();
        if options != CHOSEN {
            answers.push(REPLAYS);
        }
        answers.push(Answer::Open(open));
        answers.extend(rest);
        answers.push(Answer::At("GET /v1/jobs/5", CANCELLED));
        let server = controller(answers);
        let run = submit(&server, options).spawn().unwrap();
        let _open = arrived.recv().unwrap();
        interrupt(&run);
        let output = run.wait_with_output().unwrap();
        assert_eq!(output.status.code(), Some(130), "{options:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        // The controller answers this only after each request before it.
        let shown = buildpool(&server, &["jobs", "show", "5"]).output();
        assert!(shown.unwrap().status.success(), "{options:?}");
    }
}

/// A key that the user chose may name a job that was handed over long ago. An
/// interrupted `--detach` leaves it alone and says so.
#[test]
fn an_interrupted_detached_submission_names_the_key_its_user_chose() {
    let (open, arrived) = mpsc::channel();
    let options = ["--detach", "--idempotency-key", "build-1"];
    let run = submit(&controller(vec![Answer::Open(open)]), &options)
        .spawn()
        .unwrap();
    let _open = arrived.recv().unwrap();
    interrupt(&run);
    let output = run.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(130), "{output:?}");
    let told = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        told.trim_end(),
        "buildpool: the job with key build-1 may still run"
    );
}

/// The outage began with the submission. The cancellation is repeated until the
/// controller is back, and the job is named if it could not be cancelled.
#[test]
fn an_interrupted_submission_is_cancelled_after_an_outage() {
    for (answer, code) in [(WITHDRAWN, 130), (Answer::Refused("404 Not Found"), 125)] {
        let (back, away) = mpsc::channel();
        let answers = vec![REPLAYS, Answer::Away(away), Answer::Broken, answer];
        let mut run = submit(&controller(answers), &[]).spawn().unwrap();
        let mut lines = BufReader::new(run.stderr.take().unwrap()).lines();
        let mut seen = Vec::new();
        read_until(&mut lines, AWAY, &mut seen);
        interrupt(&run);
        read_until(&mut lines, WAITING, &mut seen);
        drop(back);
        seen.extend(lines.map(Result::unwrap));
        assert_eq!(run.wait().unwrap().code(), Some(code), "{seen:?}");
        assert_eq!(seen[2], BACK, "{seen:?}");
        let named = seen.last().unwrap();
        let warned = named.contains("the job with key ")
            && named.contains(" was not cancelled and may still run");
        assert_eq!(warned, code == 125, "{seen:?}");
    }
}

#[test]
fn a_second_interruption_of_a_submission_names_the_key() {
    let mut run = submit(&controller(Vec::new()), CHOSEN).spawn().unwrap();
    let mut lines = BufReader::new(run.stderr.take().unwrap()).lines();
    let mut seen = Vec::new();
    for expected in [AWAY, WAITING] {
        read_until(&mut lines, expected, &mut seen);
        interrupt(&run);
    }
    seen.extend(lines.map(Result::unwrap));
    assert_eq!(run.wait().unwrap().code(), Some(130), "{seen:?}");
    let last = "the end of the job was confirmed; the job with key build-1 may still run";
    assert!(seen.last().unwrap().ends_with(last), "{seen:?}");
}

/// A controller too old for keys knows the job by its number only, so the
/// interruption waits for that. Nobody else learns the number of a detached job.
#[test]
fn an_interrupted_submission_without_a_key_is_cancelled_by_its_number() {
    for options in [&[][..], &["--detach"]] {
        let (open, arrived) = mpsc::channel();
        let server = controller(vec![
            Answer::Refused("404 Not Found"),
            Answer::Open(open),
            Answer::At("DELETE /v1/jobs/5", CANCELLED),
            Answer::At("GET /v1/jobs/5", CANCELLED),
        ]);
        let mut run = submit(&server, options).spawn().unwrap();
        let submission = arrived.recv().unwrap();
        interrupt(&run);
        let mut lines = BufReader::new(run.stderr.take().unwrap()).lines();
        let mut seen = Vec::new();
        read_until(&mut lines, WAITING, &mut seen);
        reply(submission, "202 Accepted", RUNNING);
        seen.extend(lines.map(Result::unwrap));
        let output = run.wait_with_output().unwrap();
        assert_eq!(output.status.code(), Some(130), "{options:?}: {seen:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        assert_eq!(seen.len(), 1, "{seen:?}");
        // The controller answers this only after the cancellation.
        let shown = buildpool(&server, &["jobs", "show", "5"]).output();
        assert!(shown.unwrap().status.success(), "{options:?}");
    }
}

/// Without a number the interrupted job cannot be cancelled. Only a refusal
/// shows that there is none.
#[test]
fn an_interrupted_submission_without_a_key_that_fails_says_what_became_of_the_job() {
    const MAY_RUN: &str = "buildpool: the job may still run: ";
    for (answer, may_run) in [
        (None, true),
        (Some(("500 Internal Server Error", "")), true),
        // Accepted, but without a number.
        (Some(("202 Accepted", "{}")), true),
        (Some(("422 Unprocessable Entity", "")), false),
    ] {
        let (open, arrived) = mpsc::channel();
        let answers = vec![Answer::Refused("404 Not Found"), Answer::Open(open)];
        let mut run = submit(&controller(answers), &["--detach"]).spawn().unwrap();
        let submission = arrived.recv().unwrap();
        interrupt(&run);
        let mut lines = BufReader::new(run.stderr.take().unwrap()).lines();
        let mut seen = Vec::new();
        read_until(&mut lines, WAITING, &mut seen);
        match answer {
            Some((status, body)) => reply(submission, status, body),
            None => drop(submission),
        }
        seen.extend(lines.map(Result::unwrap));
        assert_eq!(run.wait().unwrap().code(), Some(125), "{seen:?}");
        assert_eq!(seen[1].starts_with(MAY_RUN), may_run, "{seen:?}");
    }
}

/// The key belongs to a job with other content, which the interruption must
/// not cancel.
#[test]
fn an_interrupted_submission_leaves_another_job_with_its_key_alone() {
    let (open, arrived) = mpsc::channel();
    let server = controller(vec![
        Answer::Open(open),
        Answer::At(LOOKUP, RUNNING),
        Answer::Refused("409 Conflict"),
        Answer::At("GET /v1/jobs/5", RUNNING),
    ]);
    let run = submit(&server, CHOSEN).spawn().unwrap();
    let _open = arrived.recv().unwrap();
    interrupt(&run);
    let output = run.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(125), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let told = String::from_utf8_lossy(&output.stderr);
    assert!(told.starts_with("buildpool: 409 Conflict"), "{told}");
    // The controller answers this only if it is the next request.
    let shown = buildpool(&server, &["jobs", "show", "5"]).output();
    assert!(shown.unwrap().status.success());
}

/// A refused cancellation leaves the job running, unless there is no such job.
#[test]
fn a_cancellation_is_repeated_through_an_outage() {
    for (answer, code, refused) in [
        (Answer::At("DELETE /v1/jobs/5", CANCELLED), 0, ""),
        (
            Answer::Refused("403 Forbidden"),
            125,
            "buildpool: job 5 was not cancelled and may still run: 403 Forbidden",
        ),
        (
            Answer::Refused("404 Not Found"),
            125,
            "buildpool: job 5 was not cancelled: 404 Not Found",
        ),
    ] {
        let server = controller(vec![Answer::Lost, Answer::Broken, answer]);
        let output = buildpool(&server, &["jobs", "cancel", "5"]).output();
        let output = output.unwrap();
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        let told: Vec<_> = output.stderr.lines().map(Result::unwrap).collect();
        assert!(told[0].contains(AWAY), "{told:?}");
        assert_eq!(told[1], BACK);
        if code == 0 {
            let job: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(job["status"], "cancelled");
            assert_eq!(told.len(), 2, "{told:?}");
        } else {
            assert!(output.stdout.is_empty(), "{output:?}");
            assert!(told[2].starts_with(refused), "{told:?}");
        }
    }
}
