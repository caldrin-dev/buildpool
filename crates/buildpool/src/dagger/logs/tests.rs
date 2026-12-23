use super::{
    BATCH_LIMIT, BATCH_WINDOW, Capture, LogTarget, RETRY_LIMIT,
    limit::{END, LIMIT, RECORDS},
    retry_pause,
};
use crate::{
    controller::{Database, pull::LocalTicket},
    dagger::ExecResult,
    egress::JobEgress,
};
use anyhow::{Result, anyhow};
use axum::body::Bytes;
use http_body::Frame;
use serde_json::json;
use std::{
    convert::Infallible,
    future::pending,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    sync::mpsc,
    time::{sleep, timeout},
};

mod locked;

const TRACE: &str = "trace";
const OPEN: JobEgress = JobEgress {
    run: None,
    build: None,
};
/// Long enough on the paused clock for all other tasks to run.
const MOMENT: Duration = Duration::from_millis(10);
/// Makes every log write fail until the trigger is dropped.
const REFUSE: &str = "CREATE TRIGGER refuse BEFORE INSERT ON job_logs
    BEGIN SELECT RAISE(ABORT,'no space left'); END;";

/// A database with one job, whose log a [`Capture`] writes.
struct Fixture {
    db: Database,
    id: i64,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(
            &dir.path().join("db"),
            r#"default_platform="linux/amd64"
[[workers]]
name="engine"
platform="linux/amd64"
provider="mac"
slots=1"#,
        )
        .unwrap();
        let ticket = LocalTicket {
            handle: "test".into(),
            digest: "digest".into(),
            platform: "linux/amd64".into(),
            wait_ms: 60000,
            egress: None,
        };
        let id = db.submit_local("pull:test", &ticket, None).unwrap();
        Self { db, id, _dir: dir }
    }

    fn capture(&self) -> Capture<'_> {
        let target = LogTarget::Database(&self.db, self.id, 1);
        Capture::new(target, &OPEN, TRACE.into())
    }

    /// Every saved row in cursor order.
    fn saved(&self) -> Vec<(String, String)> {
        let job = self.db.job(self.id).unwrap().unwrap();
        let (mut saved, mut cursor) = (Vec::new(), 0);
        loop {
            let page = self.db.logs(&job, cursor).unwrap();
            let Some(last) = page.entries.last() else {
                assert_eq!(page.complete, job.is_terminal());
                return saved;
            };
            assert!(last.cursor > cursor);
            cursor = last.cursor;
            saved.extend(page.entries.into_iter().map(|row| (row.stream, row.text)));
        }
    }

    fn execute_batch(&self, sql: &str) {
        let run = |conn: &rusqlite::Connection| Ok(conn.execute_batch(sql)?);
        self.db.read(run).unwrap();
    }
}

fn stdout(texts: impl IntoIterator<Item = impl Into<String>>) -> Vec<(String, String)> {
    let texts = texts.into_iter();
    texts.map(|text| ("stdout".into(), text.into())).collect()
}

/// The engine's side of a live log stream, without a socket, so that a paused
/// clock moves only once everything sent is read.
struct Engine(mpsc::UnboundedSender<Bytes>);

struct Chunks(mpsc::UnboundedReceiver<Bytes>);

impl http_body::Body for Chunks {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let chunk = self.0.poll_recv(cx);
        chunk.map(|chunk| chunk.map(|bytes| Ok(Frame::data(bytes))))
    }
}

impl Engine {
    fn new() -> (Self, reqwest::Response) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let body = reqwest::Body::wrap(Chunks(receiver));
        (Self(sender), http::Response::new(body).into())
    }

    fn prints(&self, text: &str) {
        let event = json!({"resourceLogs": [{"scopeLogs": [{
            "scope": {"name": "dagger.io/engine.buildkit"},
            "logRecords": [{
                "traceId": TRACE,
                "attributes": [{"key": "stdio.stream", "value": {"intValue": "1"}}],
                "body": {"stringValue": text},
            }],
        }]}]});
        self.0.send(format!("data: {event}\n\n").into()).unwrap();
    }
}

fn exited(stdout: &str) -> ExecResult {
    ExecResult {
        id: String::new(),
        exit_code: 0,
        stdout: stdout.into(),
        stderr: String::new(),
    }
}

#[tokio::test(start_paused = true)]
async fn many_quick_events_share_few_commits_and_keep_their_order() {
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    let lines: Vec<_> = (0..100).map(|n| format!("line {n}\n")).collect();
    // The command prints a line every 10 ms, and each commit shows as a new
    // number of saved rows before the next line.
    let mut commits = Vec::new();
    let execution = async {
        for line in &lines {
            engine.prints(line);
            sleep(MOMENT).await;
            commits.push(fixture.saved().len());
        }
        Ok(exited(&lines.concat()))
    };
    let result = fixture.capture().follow(Some(response), execution).await;
    assert!(result.is_ok());
    commits.push(fixture.saved().len());
    commits.dedup();
    commits.retain(|rows| *rows > 0);
    assert!(
        (4..=5).contains(&commits.len()),
        "one second of output took these commits: {commits:?}"
    );
    assert_eq!(fixture.saved(), stdout(&lines));
}

#[tokio::test(start_paused = true)]
async fn a_single_line_is_saved_within_the_window_while_the_command_runs() {
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    let observe = async {
        for (line, saved) in [("one\n", 1), ("two\n", 2)] {
            // A quiet spell does not make the next line wait less or longer.
            sleep(BATCH_WINDOW * 3).await;
            engine.prints(line);
            sleep(BATCH_WINDOW - MOMENT).await;
            assert_eq!(fixture.saved().len(), saved - 1);
            sleep(MOMENT * 2).await;
            assert_eq!(fixture.saved().len(), saved);
        }
    };
    tokio::select! {
        _ = fixture.capture().follow(Some(response), pending()) => panic!("the command ended"),
        () = observe => {}
    }
    assert_eq!(fixture.saved(), stdout(["one\n", "two\n"]));
}

#[tokio::test(start_paused = true)]
async fn a_large_batch_does_not_wait() {
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    let half = "x".repeat(BATCH_LIMIT / 2);
    let observe = async {
        engine.prints(&half);
        sleep(MOMENT).await;
        assert_eq!(fixture.saved(), []);
        engine.prints(&half);
        sleep(MOMENT).await;
        assert_eq!(fixture.saved(), stdout([&half, &half]));
    };
    tokio::select! {
        _ = fixture.capture().follow(Some(response), pending()) => panic!("the command ended"),
        () = observe => {}
    }
}

#[tokio::test(start_paused = true)]
async fn the_spool_of_a_pull_job_is_written_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("logs");
    let (engine, response) = Engine::new();
    let capture = Capture::new(LogTarget::Spool(&spool, 1), &OPEN, TRACE.into());
    let observe = async {
        engine.prints("one\n");
        sleep(MOMENT).await;
        let written = std::fs::read_to_string(&spool).unwrap();
        assert!(written.contains("one"), "{written}");
    };
    tokio::select! {
        _ = capture.follow(Some(response), pending()) => panic!("the command ended"),
        () = observe => {}
    }
}

/// Runs a command that prints a line and ends as `execution` and `stopped`
/// say, before the line's window is over. Then the job becomes terminal.
async fn end(
    execution: impl Future<Output = Result<ExecResult>>,
    stopped: impl Future<Output = ()>,
    shutdown: bool,
) -> (String, Vec<(String, String)>) {
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    engine.prints("last\n");
    // As the engine does: a stop drops the attempt, and only then the job ends.
    tokio::select! {
        biased;
        () = stopped => {}
        _ = fixture.capture().follow(Some(response), execution) => {}
    }
    let error = Err(anyhow!("no result"));
    fixture.db.finish(fixture.id, &error, shutdown).unwrap();
    let job = fixture.db.job(fixture.id).unwrap().unwrap();
    assert!(job.is_terminal());
    (job.status, fixture.saved())
}

#[tokio::test(start_paused = true)]
async fn a_stopped_attempt_saves_its_last_batch_before_the_job_ends() {
    // Cancellation, a graceful stop and the execution timeout all drop it.
    for (shutdown, status) in [(false, "failed"), (true, "interrupted")] {
        let ended = end(pending(), sleep(MOMENT), shutdown).await;
        assert_eq!(ended, (status.into(), stdout(["last\n"])));
    }
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    engine.prints("last\n");
    let attempt = fixture.capture().follow(Some(response), pending());
    assert!(timeout(MOMENT, attempt).await.is_err());
    assert_eq!(fixture.saved(), stdout(["last\n"]));
}

#[tokio::test(start_paused = true)]
async fn a_lost_session_saves_its_last_batch_before_the_job_ends() {
    let lost = async {
        sleep(MOMENT).await;
        Err(anyhow!("connection reset"))
    };
    let ended = end(lost, pending(), false).await;
    assert_eq!(ended, ("failed".into(), stdout(["last\n"])));
}

#[tokio::test(start_paused = true)]
async fn a_finished_command_saves_its_batch_and_the_missing_rest_once() {
    let finished = async {
        sleep(MOMENT).await;
        Ok(exited("last\nunseen\n"))
    };
    let (_, saved) = end(finished, pending(), false).await;
    assert_eq!(saved, stdout(["last\n", "unseen\n"]));
}

#[tokio::test(start_paused = true)]
async fn a_failed_write_is_repeated_with_the_last_one() {
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    fixture.execute_batch(REFUSE);
    let execution = async {
        engine.prints("one\n");
        sleep(BATCH_WINDOW * 2).await;
        assert_eq!(fixture.saved(), []);
        fixture.execute_batch("DROP TRIGGER refuse;");
        Ok(exited("one\ntwo\n"))
    };
    let result = fixture.capture().follow(Some(response), execution).await;
    assert!(result.is_ok());
    assert_eq!(fixture.saved(), stdout(["one\n", "two\n"]));
}

#[tokio::test(start_paused = true)]
async fn live_output_goes_on_after_a_failed_write() {
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    fixture.execute_batch(REFUSE);
    let execution = async {
        engine.prints("one\n");
        sleep(BATCH_WINDOW + MOMENT).await;
        engine.prints("two\n");
        fixture.execute_batch("DROP TRIGGER refuse;");
        sleep(BATCH_WINDOW).await;
        assert_eq!(fixture.saved(), stdout(["one\n", "two\n"]));
        engine.prints("three\n");
        sleep(BATCH_WINDOW + MOMENT).await;
        assert_eq!(fixture.saved(), stdout(["one\n", "two\n", "three\n"]));
        Ok(exited("one\ntwo\nthree\n"))
    };
    let result = fixture.capture().follow(Some(response), execution).await;
    assert!(result.is_ok());
    assert_eq!(fixture.saved(), stdout(["one\n", "two\n", "three\n"]));
}

#[tokio::test(start_paused = true)]
async fn output_held_back_by_failed_writes_stops_at_the_limit_and_says_so() {
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    fixture.execute_batch(REFUSE);
    let quarter = "x".repeat(LIMIT / 4);
    let observe = async {
        for _ in 0..4 {
            engine.prints(&quarter);
            sleep(BATCH_WINDOW * 2).await;
        }
        assert_eq!(fixture.saved(), []);
        // The engine is not left to fill a stream that nothing reads.
        assert!(engine.0.is_closed(), "the response is still open");
        fixture.execute_batch("DROP TRIGGER refuse;");
        // Reception is over, but what it held back is still saved live.
        sleep(RETRY_LIMIT).await;
        let mut saved = fixture.saved();
        let (stream, text) = saved.pop().unwrap();
        assert_eq!(stream, "notice");
        assert!(text.starts_with("Live log limit reached."), "{text}");
        // The last one is cut, to leave room for the end of the output.
        let cut = &quarter[END..];
        assert!(saved == stdout([&quarter, &quarter, &quarter, cut]));
    };
    tokio::select! {
        _ = fixture.capture().follow(Some(response), pending()) => panic!("the command ended"),
        () = observe => {}
    }
}

#[tokio::test(start_paused = true)]
async fn new_output_does_not_hurry_a_failed_write() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("logs");
    // Nothing can be written here until the directory is gone.
    std::fs::create_dir(&spool).unwrap();
    let (engine, response) = Engine::new();
    let capture = Capture::new(LogTarget::Spool(&spool, 1), &OPEN, TRACE.into());
    let observe = async {
        engine.prints("line 0\n");
        // The pauses have grown to the longest by now.
        sleep(RETRY_LIMIT * 3).await;
        std::fs::remove_dir(&spool).unwrap();
        let mut waited = Duration::ZERO;
        let mut lines = 1;
        while !spool.exists() && waited <= RETRY_LIMIT {
            engine.prints(&format!("line {lines}\n"));
            lines += 1;
            sleep(BATCH_WINDOW).await;
            waited += BATCH_WINDOW;
        }
        assert!(waited > BATCH_WINDOW * 2, "written after {waited:?}");
        assert!(waited <= RETRY_LIMIT, "written after {waited:?}");
        let written = std::fs::read_to_string(&spool).unwrap();
        assert_eq!(written.lines().count(), lines);
        for (n, line) in written.lines().enumerate() {
            assert!(line.contains(&format!("line {n}\\n")), "{line}");
        }
    };
    tokio::select! {
        _ = capture.follow(Some(response), pending()) => panic!("the command ended"),
        () = observe => {}
    }
}

#[test]
fn the_pause_after_a_failed_write_grows_with_the_failures_and_the_try() {
    let quick = Duration::from_millis(1);
    let mut pause = None;
    for millis in [250, 500, 1000, 2000, 4000, 8000, 16000, 30000, 30000] {
        pause = Some(retry_pause(pause, quick));
        assert_eq!(pause, Some(Duration::from_millis(millis)));
    }
    let second = Duration::from_secs(1);
    assert_eq!(retry_pause(None, second), second * 8);
    assert_eq!(retry_pause(Some(BATCH_WINDOW), second), second * 8);
    assert_eq!(retry_pause(Some(second * 8), quick), second * 16);
    // A try that waited its full time for a locked database.
    assert_eq!(retry_pause(None, second * 4), RETRY_LIMIT);
    assert_eq!(retry_pause(None, Duration::MAX), RETRY_LIMIT);
}

#[tokio::test(start_paused = true)]
async fn the_record_limit_counts_batched_rows() {
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    for _ in 0..8200 {
        engine.prints("x");
    }
    let execution = async {
        sleep(BATCH_WINDOW * 2).await;
        Ok(exited(&"x".repeat(8200)))
    };
    let result = fixture.capture().follow(Some(response), execution).await;
    assert!(result.is_ok());
    let mut saved = fixture.saved();
    // Four records are left for the end, which here needs one.
    assert_eq!(saved.pop(), Some(("stdout".into(), "x".repeat(12))));
    let (stream, text) = saved.pop().unwrap();
    assert_eq!(stream, "notice");
    assert!(text.starts_with("Live log limit reached."), "{text}");
    assert_eq!(saved.len(), RECORDS - 4);
    assert!(saved == stdout(vec!["x"; RECORDS - 4]));
}

/// The numbered lines of a command that prints more than the limit.
fn numbered(lines: usize) -> String {
    (0..lines).map(|n| format!("{n:07} {:056}\n", 0)).collect()
}

/// Prints `text` at once, in a few pieces that each fit into one event.
fn burst(engine: &Engine, mut text: &str) {
    while !text.is_empty() {
        let (piece, rest) = text.split_at(text.floor_char_boundary(1_300_000));
        engine.prints(piece);
        text = rest;
    }
}

/// What the log holds of a failed command that printed `text` in a burst,
/// with `stderr` only in the result. It ends once the live output is saved.
async fn printed(text: &str, stderr: &str) -> Vec<(String, String)> {
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    burst(&engine, text);
    let execution = async {
        sleep(BATCH_WINDOW * 2).await;
        let mut result = exited(text);
        result.exit_code = 17;
        result.stderr = stderr.into();
        Ok(result)
    };
    let result = fixture.capture().follow(Some(response), execution).await;
    assert!(result.is_ok());
    fixture.saved()
}

/// Checks a log that holds the start of `text`, one live notice, one notice
/// of the gap and the end of `text`, and that fills the limit but for `spare`.
fn assert_start_and_end(saved: &[(String, String)], text: &str, spare: usize) {
    let live = saved
        .iter()
        .position(|(_, text)| text.starts_with("Live log limit reached."))
        .expect("no live notice");
    let start: String = saved[..live].iter().map(|(_, text)| &**text).collect();
    let [(stream, _), (gap, missing), (last, end)] = &saved[live..] else {
        panic!("{} rows after the start", saved.len() - live);
    };
    assert_eq!([stream, gap, last], ["notice", "notice", "stdout"]);
    assert!(text.starts_with(&start) && text.ends_with(end.as_str()));
    let kept = start.len() + end.len();
    assert!(kept <= LIMIT && kept + spare >= LIMIT, "{kept} bytes kept");
    let bytes = format!(" {} bytes of stdout are missing here.", text.len() - kept);
    assert!(missing.contains(&bytes), "{missing}");
}

#[tokio::test(start_paused = true)]
async fn a_burst_is_kept_up_to_the_limit_with_its_last_lines() {
    let text = numbered(80_000) + "FINAL ERROR\n";
    // One line is 65 bytes, and there are two cuts.
    let saved = printed(&text, "").await;
    assert_start_and_end(&saved, &text, 2 * 65);
    let cut = &saved[1].1;
    assert!(cut.ends_with('\n'), "the live output ends inside a line");
    let (_, end) = saved.last().unwrap();
    assert!(end.ends_with("0\nFINAL ERROR\n"));
    assert!(end.lines().count() > 900 && end.as_bytes()[7] == b' ');
}

#[tokio::test(start_paused = true)]
async fn one_huge_line_is_cut_between_characters() {
    // The odd start puts both cuts inside a three-byte character.
    for start in ["", "a", "ab"] {
        let text = format!("{start}{}", "€".repeat(LIMIT / 2));
        let saved = printed(&text, "").await;
        assert_start_and_end(&saved, &text, 4);
    }
}

#[tokio::test(start_paused = true)]
async fn a_burst_that_the_live_stream_missed_is_cut_the_same_way() {
    let fixture = Fixture::new();
    let text = numbered(80_000);
    let execution = async { Ok(exited(&text)) };
    let result = fixture.capture().follow(None, execution).await;
    assert!(result.is_ok());
    let saved = fixture.saved();
    let [(_, start), (stream, _), (_, end)] = &saved[..] else {
        panic!("{} rows", saved.len());
    };
    assert_eq!(stream, "notice");
    assert!(text.starts_with(start.as_str()) && text.ends_with(end.as_str()));
    let kept = start.len() + end.len();
    assert!(kept <= LIMIT && kept + 2 * 65 >= LIMIT, "{kept} bytes kept");
}

#[tokio::test(start_paused = true)]
async fn an_error_on_stderr_follows_oversized_stdout() {
    let text = numbered(80_000);
    let saved = printed(&text, "error: failed\n").await;
    let (error, rest) = saved.split_last().unwrap();
    assert_eq!(*error, ("stderr".into(), "error: failed\n".into()));
    assert_start_and_end(rest, &text, 14 + 2 * 65);
}

#[tokio::test(start_paused = true)]
async fn output_just_within_the_limit_is_complete() {
    let text = numbered(LIMIT / 65);
    let mut saved = printed(&text, "").await;
    saved.retain(|(stream, _)| stream != "notice");
    let kept: String = saved.iter().map(|(_, text)| &**text).collect();
    assert!(kept == text, "{} of {} bytes kept", kept.len(), text.len());
}

/// What the log holds of a command that printed `text`, if the live stream
/// carried only `live`.
async fn printed_with_gaps(live: &[&str], text: &str) -> Vec<(String, String)> {
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    for piece in live {
        burst(&engine, piece);
    }
    let execution = async {
        sleep(BATCH_WINDOW * 2).await;
        Ok(exited(text))
    };
    let result = fixture.capture().follow(Some(response), execution).await;
    assert!(result.is_ok());
    fixture.saved()
}

#[tokio::test(start_paused = true)]
async fn a_character_split_over_two_lost_records_does_not_hide_the_end() {
    // The engine cannot encode half a character, so it drops both records.
    let text = "one\nprix : 5 €\nthree\nFINAL ERROR\n";
    let mut saved = printed_with_gaps(&["one\n", "three\n"], text).await;
    let end = "prix : 5 €\nthree\nFINAL ERROR\n";
    assert_eq!(saved.pop(), Some(("stdout".into(), end.into())));
    let (stream, notice) = saved.pop().unwrap();
    assert_eq!(stream, "notice");
    assert!(notice.contains("may repeat lines"), "{notice}");
    assert_eq!(saved, stdout(["one\n", "three\n"]));
}

#[tokio::test(start_paused = true)]
async fn a_full_live_log_with_a_gap_still_gets_the_end_of_the_result() {
    let text = numbered(80_000) + "FINAL ERROR\n";
    let saved = printed_with_gaps(&[&text[..650], &text[1300..]], &text).await;
    let [.., (live, full), (gap, differs), (stream, end)] = &saved[..] else {
        panic!("{} rows", saved.len());
    };
    assert_eq!([live, gap, stream], ["notice", "notice", "stdout"]);
    assert!(full.starts_with("Live log limit reached."), "{full}");
    assert!(differs.contains("live stdout differs"), "{differs}");
    assert!(text.ends_with(end.as_str()) && end.ends_with("0\nFINAL ERROR\n"));
    assert!(end.len() <= END && end.len() + 65 > END, "{}", end.len());
    let output = saved.iter().filter(|(stream, _)| stream != "notice");
    let kept: usize = output.map(|(_, text)| text.len()).sum();
    assert!(kept <= LIMIT, "{kept} bytes kept");
}

#[tokio::test(start_paused = true)]
async fn a_stopped_attempt_keeps_the_start_of_a_burst_and_one_notice() {
    let fixture = Fixture::new();
    let (engine, response) = Engine::new();
    let text = numbered(80_000);
    burst(&engine, &text);
    let attempt = fixture.capture().follow(Some(response), pending());
    assert!(timeout(BATCH_WINDOW * 2, attempt).await.is_err());
    let saved = fixture.saved();
    let ((stream, notice), kept) = saved.split_last().unwrap();
    assert_eq!(stream, "notice");
    assert!(kept.iter().all(|(stream, _)| stream == "stdout"));
    let start: String = kept.iter().map(|(_, text)| &**text).collect();
    assert!(text.starts_with(&start) && start.len() + 65 > LIMIT - END);
    assert!(notice.starts_with("Live log limit reached."), "{notice}");
}
