use std::{
    fs::{self, Permissions},
    io::{BufRead, BufReader, Lines, Read, Write},
    net::TcpListener,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Child, ChildStderr, Command, Output, Stdio},
    thread,
};

mod common;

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

fn read_until(lines: &mut Lines<BufReader<ChildStderr>>, expected: &str, seen: &mut Vec<String>) {
    while !seen.last().is_some_and(|line| line.contains(expected)) {
        let line = lines.next();
        let line = line.unwrap_or_else(|| panic!("no {expected:?} in {seen:?}"));
        seen.push(line.unwrap());
    }
}

fn interrupt(child: &Child) {
    let sent = Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
}

/// How a controller treats one request.
enum Answer {
    Json(&'static str),
    Unknown,
    Lost,
}

/// A controller that gives one answer per connection, and then is gone.
fn controller(answers: Vec<Answer>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        for answer in answers {
            let (stream, _) = listener.accept().unwrap();
            let mut request = BufReader::new(&stream);
            let mut length = 0;
            loop {
                let mut line = String::new();
                request.read_line(&mut line).unwrap();
                let line = line.trim().to_ascii_lowercase();
                if let Some(value) = line.strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
                if line.is_empty() {
                    break;
                }
            }
            request.read_exact(&mut vec![0; length]).unwrap();
            let (status, body) = match answer {
                Answer::Json(body) => ("200 OK", body),
                Answer::Unknown => ("404 Not Found", ""),
                Answer::Lost => continue,
            };
            let size = body.len();
            let reply = format!(
                "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: application/json\r\n\
                 Content-Length: {size}\r\n\r\n{body}"
            );
            (&stream).write_all(reply.as_bytes()).unwrap();
        }
    });
    url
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
    // The wait for a numbered job and its cancellation each tell of the outage.
    for (name, server, options, outages, last) in [
        ("foreground", AWAY, &[][..], 1, left),
        ("unnumbered", AWAY, KEYED, 1, &by_key),
        ("numbered", &numbering, KEYED, 2, &by_number),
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
        assert_eq!(told.count(), outages, "{name}: {seen:?}");
        assert!(seen.last().unwrap().ends_with(last), "{name}: {seen:?}");
        // The foreground job's private copy of the source is gone, so no agent
        // can start it. A keyed job stays for whoever repeats its key.
        let kept = usize::from(!options.is_empty());
        assert_eq!(spooled(&root), kept, "{name}");
        fs::remove_dir_all(&root).unwrap();
    }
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
    let answers = vec![Answer::Json("7"), Answer::Json("true"), Answer::Unknown];
    let output = cancelled(&root, answers);
    assert_eq!(output.status.code(), Some(125), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let told = String::from_utf8_lossy(&output.stderr);
    let expected = "the controller accepted the cancellation of job 7, but its state is unknown";
    assert!(told.contains(expected), "{told}");
    fs::remove_dir_all(&root).unwrap();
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
