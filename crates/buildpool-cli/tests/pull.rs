use std::{
    fs::{self, OpenOptions, Permissions},
    io::{BufRead, BufReader, Write},
    ops::Range,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::mpsc,
};

mod common;
#[path = "common/controller.rs"]
mod controller;
use controller::{Answer, controller, interrupt, read_until, reply};

/// The discard port, where nothing listens.
const AWAY: &str = "http://127.0.0.1:9";

/// A state directory whose agent accepts keyed jobs, a source and a pool.
fn scene(name: &str) -> PathBuf {
    let root =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("pull-{name}-{}", std::process::id()));
    // The source is a repository of its own: this directory can be inside a
    // checkout, and a part of a repository cannot be submitted.
    for name in ["state/local-jobs", "source/.git"] {
        fs::create_dir_all(root.join(name)).unwrap();
    }
    for private in ["state", "state/local-jobs"] {
        fs::set_permissions(root.join(private), Permissions::from_mode(0o700)).unwrap();
    }
    fs::write(root.join("state/local-jobs/durable-v1"), "").unwrap();
    fs::write(
        root.join("buildpool.toml"),
        "default_platform = 'linux/arm64'\n[[workers]]\nname = 'studio'\nprovider = 'mac'\n\
         platform = 'linux/arm64'\nengine = 'unix:///nonexistent/engine.sock'\nslots = 1\n",
    )
    .unwrap();
    root
}

fn buildpool(root: &Path, server: &str) -> Command {
    let mut command = common::buildpool();
    command
        .env("BUILDPOOL_SUBMIT_TOKEN", "f".repeat(64))
        .arg("--config")
        .arg(root.join("buildpool.toml"))
        .arg("--state-dir")
        .arg(root.join("state"))
        .args(["--server", server])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn submitter(root: &Path, server: &str, options: &[&str]) -> Command {
    let mut command = buildpool(root, server);
    command
        .args(["run", "--pull", "--image"])
        .arg(format!("alpine@sha256:{}", "0".repeat(64)))
        .arg("--source")
        .arg(root.join("source"))
        .args(options)
        .args(["--", "true"]);
    command
}

/// The jobs left in the spool, foreground and durable.
fn spooled(root: &Path) -> usize {
    ["state/local-jobs", "state/local-jobs/durable"]
        .iter()
        .filter_map(|dir| fs::read_dir(root.join(dir)).ok())
        .flatten()
        .filter(|entry| entry.as_ref().unwrap().file_name().len() == 64)
        .count()
}

/// A user who interrupts `run --pull` while no controller answers is told that
/// the command still waits, and can leave at once. The last line names a job
/// that may go on without the command.
#[test]
fn a_second_interruption_leaves_without_the_controller() {
    const KEYED: &[&str] = &["--idempotency-key", "build-1"];
    let left = "left before the end of the job was confirmed";
    let by_key = format!("{left}; the job with key build-1 may still run");
    let by_number = format!("{left}; job 7 may still run");
    let numbering = controller(vec![Answer::Json("7")]);
    for (name, server, options, last) in [
        ("foreground", AWAY, &[][..], left),
        ("unnumbered", AWAY, KEYED, &by_key),
        ("numbered", &numbering, KEYED, &by_number),
    ] {
        let root = scene(name);
        let mut submitter = submitter(&root, server, options).spawn().unwrap();
        let mut lines = BufReader::new(submitter.stderr.take().unwrap()).lines();
        let mut seen = Vec::new();
        for expected in [
            "the controller does not answer, retrying",
            "still waiting for the job to end; interrupt again to leave at once",
        ] {
            read_until(&mut lines, expected, &mut seen);
            interrupt(&submitter);
        }
        seen.extend(lines.map(Result::unwrap));
        let output = submitter.wait_with_output().unwrap();
        assert_eq!(output.status.code(), Some(130), "{name}: {seen:?}");
        assert!(output.stdout.is_empty());
        let told = seen.iter().filter(|line| line.contains("does not answer"));
        assert_eq!(told.count(), 1, "{name}: {seen:?}");
        assert!(seen.last().unwrap().ends_with(last), "{name}: {seen:?}");
        // The foreground job's private copy of the source is gone, so no agent
        // can start it. A keyed job stays for whoever repeats its key.
        let kept = usize::from(!options.is_empty());
        assert_eq!(spooled(&root), kept, "{name}");
        fs::remove_dir_all(&root).unwrap();
    }
}

/// The submission is still open and nothing has failed, so nothing is told
/// about an outage.
#[test]
fn an_interruption_before_the_job_number_arrives_cancels_a_keyed_job() {
    let root = scene("open");
    let (submitted, submission) = mpsc::channel();
    let (withdrawn, cancellation) = mpsc::channel();
    let server = controller(vec![Answer::Open(submitted), Answer::Open(withdrawn)]);
    let options = ["--idempotency-key", "build-1"];
    let run = submitter(&root, &server, &options).spawn().unwrap();
    let _open = submission.recv().unwrap();
    interrupt(&run);
    reply(cancellation.recv().unwrap(), "200 OK", "true");
    let output = run.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(130), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    fs::remove_dir_all(&root).unwrap();
}

/// Submits job 7 to a controller with these `answers`, and cancels it.
fn cancelled(root: &Path, answers: Vec<Answer>) -> Output {
    let server = controller(answers);
    let mut submitter = submitter(root, &server, &["--detach"]);
    let detached = submitter.output().unwrap();
    assert_eq!(detached.stdout, b"7\n", "{detached:?}");
    let mut cancel = buildpool(root, &server);
    cancel.args(["jobs", "cancel", "--pull", "7"]);
    cancel.output().unwrap()
}

#[test]
fn a_cancellation_is_reported_although_an_answer_was_lost() {
    let root = scene("cancelled");
    let answers = vec![
        Answer::Json("7"),
        Answer::Json("true"),
        Answer::Lost,
        Answer::Json("\"cancelling\""),
    ];
    let output = cancelled(&root, answers);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let told: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let expected = serde_json::json!({"id": 7, "accepted": true, "status": "cancelling"});
    assert_eq!(told, expected);
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn an_accepted_cancellation_is_told_although_the_state_is_unknown() {
    let root = scene("cancelled-unknown");
    let answers = vec![
        Answer::Json("7"),
        Answer::Json("true"),
        Answer::Refused("404 Not Found"),
    ];
    let output = cancelled(&root, answers);
    assert_eq!(output.status.code(), Some(125), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let told = String::from_utf8_lossy(&output.stderr);
    let expected = "the controller accepted the cancellation of job 7, but its state is unknown";
    assert!(told.contains(expected), "{told}");
    fs::remove_dir_all(&root).unwrap();
}

/// A refused cancellation leaves the job running, unless there is no such job.
#[test]
fn a_refused_cancellation_says_whether_the_job_may_still_run() {
    for (name, status, expected) in [
        (
            "forbidden",
            "403 Forbidden",
            "buildpool: job 7 was not cancelled and may still run: ",
        ),
        (
            "unknown",
            "404 Not Found",
            "buildpool: job 7 was not cancelled: the controller does not know this job",
        ),
    ] {
        let root = scene(&format!("refused-{name}"));
        let output = cancelled(&root, vec![Answer::Json("7"), Answer::Refused(status)]);
        assert_eq!(output.status.code(), Some(125), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        let told = String::from_utf8_lossy(&output.stderr);
        assert!(told.starts_with(expected), "{told}");
        fs::remove_dir_all(&root).unwrap();
    }
}

/// The agent recorded that it cancelled the run, and the controller why.
#[test]
fn an_interrupted_job_reads_the_same_in_its_log_and_for_its_watchers() {
    const ENDED: &str = r#"{"status":"interrupted","outcome":"interrupted","error":"lost"}"#;
    let root = scene("interrupted");
    let server = controller(vec![
        Answer::Json("7"),
        Answer::Json("\"interrupted\""),
        Answer::Json(ENDED),
        Answer::Json(ENDED),
        Answer::Json(ENDED),
    ]);
    let mut submitter = submitter(&root, &server, &["--detach"]);
    assert_eq!(submitter.output().unwrap().stdout, b"7\n");
    let entries = fs::read_dir(root.join("state/local-jobs/durable")).unwrap();
    let mut entries = entries.map(|entry| entry.unwrap().path());
    let entry = entries.find(|path| path.join("job").is_file()).unwrap();
    fs::write(entry.join("result"), r#"{"Err":"job cancelled"}"#).unwrap();
    fs::write(entry.join("outcome"), r#""cancelled""#).unwrap();
    for (argv, told) in [
        (&["logs", "--pull", "7"][..], "local job interrupted: lost"),
        (
            &["jobs", "watch", "--pull", "7"],
            "buildpool: job 7: local job interrupted: lost",
        ),
        (
            &["jobs", "watch", "--pull", "--json", "7"],
            "buildpool: job 7: local job interrupted: lost",
        ),
    ] {
        let output = buildpool(&root, &server).args(argv).output().unwrap();
        assert_eq!(output.status.code(), Some(125), "{output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(stderr.trim_end(), told, "{argv:?}");
    }
    fs::remove_dir_all(&root).unwrap();
}

/// Nothing ran, so the controller alone knows why the job ended.
#[test]
fn a_job_that_never_ran_reads_the_same_in_its_log_and_for_its_watchers() {
    const LATE: &str = r#"{"status":"failed","outcome":"queue-deadline","error":"too late"}"#;
    const GONE: &str = r#"{"status":"cancelled","outcome":"cancelled"}"#;
    for (name, status, ended, logs, watch) in [
        (
            "late",
            "\"failed\"",
            LATE,
            (1, "too late\n"),
            (125, "buildpool: job 7: too late\n"),
        ),
        // The exit code says all there is to say.
        ("gone", "\"cancelled\"", GONE, (130, ""), (130, "")),
    ] {
        let root = scene(&format!("unstarted-{name}"));
        let mut answers = vec![Answer::Json("7"), Answer::Json(status)];
        if name == "late" {
            answers.push(Answer::Json(ended));
        }
        answers.push(Answer::Json(ended));
        let server = controller(answers);
        detached(&root, &server);
        for (argv, (code, told)) in [
            (&["logs", "--pull", "7"][..], logs),
            (&["jobs", "watch", "--pull", "7"], watch),
        ] {
            let output = buildpool(&root, &server).args(argv).output().unwrap();
            assert_eq!(output.status.code(), Some(code), "{output:?}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(stderr, told, "{argv:?}");
        }
        fs::remove_dir_all(&root).unwrap();
    }
}

/// Submits job 7, which nothing runs, and returns the file its output goes to.
fn detached(root: &Path, server: &str) -> PathBuf {
    let output = submitter(root, server, &["--detach"]).output().unwrap();
    assert_eq!(output.stdout, b"7\n", "{output:?}");
    let mut jobs = fs::read_dir(root.join("state/local-jobs/durable"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.file_name().unwrap().len() == 64);
    let job = jobs.next().unwrap();
    assert!(jobs.next().is_none());
    job.join("logs")
}

/// Writes numbered lines the way the agent that runs the job does.
fn write_output(logs: &Path, lines: Range<usize>) {
    let rows: String = lines
        .map(|n| format!("{{\"attempt\":1,\"stream\":\"stdout\",\"text\":\"line {n}\\n\"}}\n"))
        .collect();
    let mut file = OpenOptions::new().create(true).append(true).open(logs);
    file.as_mut().unwrap().write_all(rows.as_bytes()).unwrap();
}

/// The text of each line that `logs` printed.
fn texts(printed: &[String], json: bool) -> Vec<String> {
    let text = |line: &String| {
        if !json {
            return line.clone();
        }
        let entry: serde_json::Value = serde_json::from_str(line).unwrap();
        entry["text"].as_str().unwrap().trim_end().to_owned()
    };
    printed.iter().map(text).collect()
}

fn numbered(lines: Range<usize>) -> Vec<String> {
    lines.map(|n| format!("line {n}")).collect()
}

/// The output is on this machine, so a controller that is away holds back none
/// of it, and none is printed again once the controller is back.
#[test]
fn followed_output_is_printed_during_an_outage_and_only_once() {
    for json in [false, true] {
        let root = scene(&format!("follow-{json}"));
        let (back, away) = mpsc::channel();
        let server = controller(vec![
            Answer::At("POST /v1/local/submit", "7"),
            Answer::At("POST /v1/local/status", "\"running\""),
            Answer::Away(away),
            Answer::At("POST /v1/local/status", "\"running\""),
            Answer::Broken,
            Answer::At("POST /v1/local/status", "\"succeeded\""),
        ]);
        let logs = detached(&root, &server);
        write_output(&logs, 0..3);
        let mut follow = buildpool(&root, &server);
        follow.args(["logs", "--pull", "--follow", "7"]);
        if json {
            follow.arg("--json");
        }
        let mut follow = follow.spawn().unwrap();
        let mut told = BufReader::new(follow.stderr.take().unwrap()).lines();
        let mut printed = BufReader::new(follow.stdout.take().unwrap()).lines();
        let (mut seen, mut lines) = (Vec::new(), Vec::new());
        read_until(&mut told, "does not answer, retrying", &mut seen);
        // More than one page, and then some more, while no request succeeds.
        write_output(&logs, 3..150);
        read_until(&mut printed, "line 149", &mut lines);
        write_output(&logs, 150..152);
        read_until(&mut printed, "line 151", &mut lines);
        drop(back);
        lines.extend(printed.map(Result::unwrap));
        seen.extend(told.map(Result::unwrap));
        assert_eq!(follow.wait().unwrap().code(), Some(0), "{seen:?}");
        assert_eq!(texts(&lines, json), numbered(0..152));
        // The request that failed is a second outage.
        assert_eq!(seen.len(), 4, "{seen:?}");
        assert!(seen[1].ends_with("the controller answers again"));
        fs::remove_dir_all(&root).unwrap();
    }
}

/// `logs --follow` that ends without the end of the job leaves out nothing.
#[test]
fn followed_output_is_printed_before_the_command_gives_up() {
    for (name, options, expected) in [
        ("plain", &[][..], 0..150),
        ("json", &["--json"], 0..150),
        // Only the last lines, which the end of the job would have shown.
        ("failed", &["--failed"], 110..150),
    ] {
        let root = scene(&format!("give-up-{name}"));
        let server = controller(vec![Answer::Json("7"), Answer::Refused("404 Not Found")]);
        write_output(&detached(&root, &server), 0..150);
        let mut follow = buildpool(&root, &server);
        follow.args(["logs", "--pull", "--follow", "7"]);
        let output = follow.args(options).output().unwrap();
        assert_eq!(output.status.code(), Some(125), "{output:?}");
        let printed: Vec<_> = output.stdout.lines().map(Result::unwrap).collect();
        let lines = texts(&printed, name == "json");
        assert_eq!(lines, numbered(expected), "{name}");
        let told = String::from_utf8_lossy(&output.stderr);
        assert!(told.contains("does not know this job"), "{told}");
        fs::remove_dir_all(&root).unwrap();
    }
}

/// `logs --failed` that does not follow reads page by page. If it fails between
/// two of them, the last lines it read are not the last lines of the job.
#[test]
fn a_partly_read_log_has_no_last_lines() {
    let root = scene("partly-read");
    let server = controller(vec![
        Answer::Json("7"),
        Answer::Json("\"failed\""),
        Answer::Refused("404 Not Found"),
    ]);
    write_output(&detached(&root, &server), 0..150);
    let mut logs = buildpool(&root, &server);
    let output = logs.args(["logs", "--pull", "--failed", "7"]).output();
    let output = output.unwrap();
    assert_eq!(output.status.code(), Some(125), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    fs::remove_dir_all(&root).unwrap();
}

/// If the output cannot be read either, the error still begins with why the
/// command gave up. A read error alone is told once.
#[test]
fn an_unreadable_output_does_not_hide_the_answer_of_the_controller() {
    const UNREADABLE: &str = "Is a directory";
    for (name, answer, expected) in [
        (
            "refused",
            Answer::Refused("404 Not Found"),
            "buildpool: the controller does not know this job",
        ),
        (
            "answered",
            Answer::Json("\"running\""),
            "buildpool: Is a directory",
        ),
    ] {
        let root = scene(&format!("unreadable-{name}"));
        let server = controller(vec![Answer::Json("7"), answer]);
        fs::create_dir(detached(&root, &server)).unwrap();
        let mut follow = buildpool(&root, &server);
        follow.args(["logs", "--pull", "--follow", "7"]);
        let output = follow.output().unwrap();
        assert_eq!(output.status.code(), Some(125), "{output:?}");
        let told = String::from_utf8_lossy(&output.stderr);
        assert!(told.starts_with(expected), "{told}");
        assert_eq!(told.matches(UNREADABLE).count(), 1, "{told}");
        fs::remove_dir_all(&root).unwrap();
    }
}

/// A pull command that cannot reach its job fails with the CLI's own exit
/// code, not one a job could have returned.
#[test]
fn pull_commands_report_a_missing_job_with_exit_code_125() {
    let state = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("pull-missing-{}", std::process::id()));
    std::fs::create_dir_all(&state).unwrap();
    for argv in [
        &["jobs", "watch", "--pull", "7"][..],
        &["jobs", "watch", "--pull", "--json", "7"],
        &["jobs", "cancel", "--pull", "7"],
        &["logs", "--pull", "7"],
    ] {
        let output = common::buildpool()
            .arg("--state-dir")
            .arg(&state)
            .args(["--server", "http://127.0.0.1:9"])
            .args(argv)
            .env("BUILDPOOL_SUBMIT_TOKEN", "f".repeat(64))
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(125), "{argv:?}");
        assert!(output.stdout.is_empty(), "{argv:?}: no job, no JSON");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("no detached pull job 7"),
            "{argv:?}: {stderr}"
        );
    }
    std::fs::remove_dir_all(&state).unwrap();
}
