use super::*;
use crate::controller::pull::{LocalTicket, Refused};
use reqwest::StatusCode;
use std::{collections::VecDeque, future::pending, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::Instant,
};

const SECOND: Duration = Duration::from_secs(1);
const RENEWAL: Duration = TERMS.renewal;
const RETRY: Duration = TERMS.retry;
const LEASE: Duration = TERMS.lease;
const LIMIT: Duration = TERMS.limit();

/// One scripted reply to a renewal or completion, given `after` it was sent.
#[derive(Clone, Copy)]
enum Reply {
    Held { after: Duration },
    Withdrawn,
    Status(StatusCode),
    Silence,
}

const HELD: Reply = Reply::Held {
    after: Duration::ZERO,
};
const DOWN: Reply = Reply::Status(StatusCode::SERVICE_UNAVAILABLE);

/// A controller that replies as scripted, and with `last` from then on.
struct Script {
    replies: Mutex<VecDeque<Reply>>,
    last: Reply,
    started: Instant,
    /// When each request was sent, counted from the start.
    sent: Mutex<Vec<Duration>>,
    /// The reply to every renewal while the end of a job is reported. These
    /// renewals are in `renewed` and not in `sent`.
    renewals: Option<Reply>,
    renewed: Mutex<Vec<Duration>>,
    /// Added to the wall clock from this request on, once it is in flight.
    jump: Option<(usize, i64)>,
    /// How long the machine slept when the wall clock jumped. The jump is the
    /// net change of the wall clock, and Tokio's clock misses the sleep.
    slept: Duration,
    /// How long the submitter waits for its job.
    patience: Duration,
    outage: Outage,
    /// What the outage logged.
    lines: Arc<Mutex<Vec<String>>>,
}

impl Script {
    async fn reply(&self) -> Result<bool> {
        self.sent.lock().unwrap().push(self.started.elapsed());
        let reply = self.replies.lock().unwrap().pop_front();
        Self::answer(reply.unwrap_or(self.last)).await
    }

    async fn answer(reply: Reply) -> Result<bool> {
        match reply {
            Reply::Held { after } => {
                sleep(after).await;
                Ok(true)
            }
            Reply::Withdrawn => Ok(false),
            Reply::Status(status) => Err(Refused(status).into()),
            Reply::Silence => pending().await,
        }
    }
}

impl Holder for &Script {
    async fn renew(&self) -> Result<bool> {
        if let Some(reply) = self.renewals {
            self.renewed.lock().unwrap().push(self.started.elapsed());
            return Script::answer(reply).await;
        }
        self.reply().await
    }

    async fn complete(&self, _: &Completion) -> Result<bool> {
        self.reply().await
    }

    fn wanted(&self) -> bool {
        self.started.elapsed() < self.patience
    }

    fn now(&self) -> Moment {
        Script::now(self)
    }
}

impl Script {
    fn now(&self) -> Moment {
        let elapsed = i64::try_from(self.started.elapsed().as_millis()).unwrap();
        let (jump, slept) = match self.jump {
            Some((renewal, by)) if self.sent.lock().unwrap().len() >= renewal => {
                (by, i64::try_from(self.slept.as_millis()).unwrap())
            }
            _ => (0, 0),
        };
        Moment {
            boot_ms: Some(u64::try_from(500_000 + elapsed + slept).unwrap()),
            wall_ms: u64::try_from(1_000_000 + elapsed + jump).unwrap(),
        }
    }
}

fn script(replies: &[Reply], last: Reply) -> Script {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = lines.clone();
    let log = move |line: &str| sink.lock().unwrap().push(line.to_owned());
    Script {
        outage: Outage::with_sink(Box::new(log)),
        lines,
        replies: Mutex::new(replies.iter().copied().collect()),
        last,
        started: Instant::now(),
        sent: Mutex::default(),
        renewals: None,
        renewed: Mutex::default(),
        jump: None,
        slept: Duration::ZERO,
        patience: Duration::MAX,
    }
}

/// Runs a job under a lease claimed now. Returns when it had to stop, or None
/// if it still ran after ten minutes.
async fn stopped(script: &Script) -> Option<Duration> {
    let hold = Hold::new(script, TERMS, script.now(), &script.outage);
    let kept = timeout(Duration::from_secs(600), hold.keep()).await;
    assert!(kept.is_ok() || hold.valid());
    kept.ok().map(|()| script.started.elapsed())
}

#[tokio::test(start_paused = true)]
async fn a_job_survives_renewals_that_got_no_answer() {
    assert_eq!(stopped(&script(&[], HELD)).await, None);
    assert_eq!(stopped(&script(&[DOWN], HELD)).await, None);
    // Thirteen failures from second 5 to 17, and an answer at second 18.
    let outage = script(&[DOWN; 13], HELD);
    assert_eq!(stopped(&outage).await, None);
    let sent = outage.sent.lock().unwrap();
    assert_eq!(sent[..2], [5 * SECOND, 6 * SECOND]);
    assert_eq!(sent[13..15], [18 * SECOND, 23 * SECOND]);
}

#[tokio::test(start_paused = true)]
async fn a_lasting_outage_stops_the_job_before_the_lease_expires() {
    for last in [DOWN, Reply::Silence] {
        // The lease was claimed at second 0 and never renewed.
        assert_eq!(stopped(&script(&[], last)).await, Some(LIMIT));
        // It was last renewed at second 10.
        let after = stopped(&script(&[HELD, HELD], last)).await;
        assert_eq!(after, Some(10 * SECOND + LIMIT));
    }
    assert!(LIMIT + 2 * SESSION_STOP <= LEASE);
}

#[tokio::test(start_paused = true)]
async fn a_slow_answer_does_not_extend_the_lease() {
    // Sent at second 5 and answered at second 9.
    let slow = Reply::Held { after: 4 * SECOND };
    let after = stopped(&script(&[slow], DOWN)).await;
    assert_eq!(after, Some(5 * SECOND + LIMIT));
    // An answer after the deadline does not revive the lease.
    let late = Reply::Held { after: LIMIT };
    assert_eq!(stopped(&script(&[late], HELD)).await, Some(LIMIT));
}

#[tokio::test(start_paused = true)]
async fn a_definite_answer_stops_the_job_at_once() {
    let refused = [
        StatusCode::BAD_REQUEST,
        StatusCode::UNAUTHORIZED,
        StatusCode::NOT_FOUND,
    ];
    for lost in refused
        .map(Reply::Status)
        .into_iter()
        .chain([Reply::Withdrawn])
    {
        assert_eq!(stopped(&script(&[], lost)).await, Some(RENEWAL));
        // Also while it recovers from an outage.
        let after = stopped(&script(&[DOWN, DOWN], lost)).await;
        assert_eq!(after, Some(RENEWAL + 2 * RETRY));
    }
}

#[tokio::test(start_paused = true)]
async fn a_wall_clock_jump_stops_the_job() {
    let limit = i64::try_from(LIMIT.as_millis()).unwrap();
    for by in [limit, -60_000] {
        for reply in [HELD, DOWN] {
            let mut jumping = script(&[HELD, reply], HELD);
            jumping.jump = Some((2, by));
            let after = stopped(&jumping).await.unwrap();
            assert!(after <= 2 * RENEWAL + RETRY, "{by}: {after:?}");
            assert_eq!(jumping.sent.lock().unwrap().len(), 2);
        }
    }
}

/// The machine sleeps for a minute and its wall clock is then set back, so that
/// clock moved by ten seconds only, less than the job may run without a renewal.
#[tokio::test(start_paused = true)]
async fn a_wall_clock_set_back_does_not_hide_that_the_machine_slept() {
    let mut script = script(&[], HELD);
    let claimed = script.now();
    script.slept = 60 * SECOND;
    script.jump = Some((0, 10_000));
    let stop = CancellationToken::new();
    let hold = Hold::new(&script, TERMS, claimed, &script.outage);
    assert!(hold.guard(&stop, async { stop.is_cancelled() }).await);
}

#[test]
fn no_lease_is_held_by_a_clock_that_cannot_be_read() {
    let read = Moment {
        boot_ms: Some(1),
        wall_ms: 1,
    };
    let unread = Moment {
        boot_ms: None,
        ..read
    };
    assert_eq!(read.left(LIMIT, read), Some(LIMIT));
    for (then, now) in [(read, unread), (unread, read), (unread, unread)] {
        assert_eq!(then.left(LIMIT, now), None);
    }
}

#[tokio::test(start_paused = true)]
async fn an_outage_does_not_hide_that_the_submitter_left() {
    let mut abandoned = script(&[], DOWN);
    abandoned.patience = 7 * SECOND;
    assert_eq!(stopped(&abandoned).await, Some(7 * SECOND));
}

#[tokio::test(start_paused = true)]
async fn a_wall_clock_jump_stops_the_job_before_the_next_renewal() {
    let limit = i64::try_from(LIMIT.as_millis()).unwrap();
    for (by, stops) in [(0, false), (limit, true), (-60_000, true)] {
        let mut script = script(&[], HELD);
        let claimed = script.now();
        script.jump = Some((0, by));
        let stop = CancellationToken::new();
        let hold = Hold::new(&script, TERMS, claimed, &script.outage);
        // The job is first polled long before the first renewal is due.
        let stopped = hold.guard(&stop, async { stop.is_cancelled() }).await;
        assert_eq!(stopped, stops, "{by}");
        assert!(script.sent.lock().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_job_that_must_stop_is_awaited_until_it_ended() {
    let script = script(&[], Reply::Withdrawn);
    let hold = Hold::new(&script, TERMS, script.now(), &script.outage);
    let stop = CancellationToken::new();
    let job = async {
        stop.cancelled().await;
        assert_eq!(script.started.elapsed(), RENEWAL);
        sleep(SESSION_STOP).await;
        "closed"
    };
    assert_eq!(hold.guard(&stop, job).await, "closed");
    assert_eq!(script.started.elapsed(), RENEWAL + SESSION_STOP);
}

/// Reports the end of a job whose lease was claimed `age` ago, to a controller
/// that is down for renewals. Returns what came of it, and when each report was
/// sent.
async fn reported(
    mut script: Script,
    age: Duration,
    stopping: &CancellationToken,
) -> (Result<bool>, Vec<Duration>) {
    script.renewals = Some(DOWN);
    report(&mut script, age, stopping).await
}

async fn report(
    script: &mut Script,
    age: Duration,
    stopping: &CancellationToken,
) -> (Result<bool>, Vec<Duration>) {
    let claimed = script.now();
    sleep(age).await;
    script.started = Instant::now();
    let age = u64::try_from(age.as_millis()).unwrap();
    let claimed = Moment {
        boot_ms: claimed.boot_ms.map(|boot| boot - age),
        wall_ms: claimed.wall_ms - age,
    };
    let completion = Completion {
        lease: lease(),
        exit_code: Some(0),
        timing: Default::default(),
        engine: None,
        cut: None,
    };
    let script = &*script;
    let hold = Hold::new(script, TERMS, claimed, &script.outage);
    let accepted = hold.complete(&completion, stopping).await;
    let sent = script.sent.lock().unwrap().clone();
    (accepted, sent)
}

#[tokio::test(start_paused = true)]
async fn a_controller_that_cannot_save_the_end_yet_keeps_the_lease() {
    let serving = CancellationToken::new();
    // Its database is locked for much longer than a lease.
    let mut locked = script(&[DOWN; 100], HELD);
    locked.renewals = Some(HELD);
    let (accepted, sent) = report(&mut locked, Duration::ZERO, &serving).await;
    assert!(accepted.unwrap());
    assert_eq!(sent.len(), 101);
    let every_renewal: Vec<_> = (1..=19).map(|n| n * RENEWAL).collect();
    assert_eq!(*locked.renewed.lock().unwrap(), every_renewal);
    // The report failed and was then repeated, which is one outage.
    assert_eq!(locked.lines.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn no_other_failure_to_report_keeps_the_lease() {
    let serving = CancellationToken::new();
    let stopping = CancellationToken::new();
    stopping.cancel();
    let failed = Reply::Status(StatusCode::INTERNAL_SERVER_ERROR);
    for (last, renewals, stop, reports, renewed) in [
        // The controller can renew the lease but never save the end.
        (failed, HELD, &serving, 31, 0),
        // The lease is lost, or the job was cancelled.
        (DOWN, Reply::Withdrawn, &serving, 31, 26),
        // The agent stops.
        (DOWN, HELD, &stopping, 2, 0),
    ] {
        let mut script = script(&[], last);
        script.renewals = Some(renewals);
        let (accepted, sent) = report(&mut script, Duration::ZERO, stop).await;
        assert!(!accepted.unwrap());
        assert_eq!(sent.len(), reports);
        assert_eq!(script.renewed.lock().unwrap().len(), renewed);
    }
}

#[tokio::test(start_paused = true)]
async fn an_agent_that_stops_does_not_wait_for_a_renewal() {
    let stopping = CancellationToken::new();
    let mut script = script(&[], DOWN);
    script.renewals = Some(Reply::Silence);
    let stop = async {
        sleep(RENEWAL + SECOND).await;
        stopping.cancel();
    };
    let ((accepted, sent), ()) = tokio::join!(report(&mut script, Duration::ZERO, &stopping), stop);
    assert!(!accepted.unwrap());
    // Seconds 0 to 5. The renewal of second 5 was still open at the stop.
    assert_eq!(sent.len(), 6);
}

#[tokio::test(start_paused = true)]
async fn a_finished_job_is_reported_until_its_lease_expires() {
    let serving = CancellationToken::new();
    let every_second = |count| (0..count).map(|n| n * SECOND).collect::<Vec<_>>();
    // The controller is back at second 9.
    let outage = script(&[DOWN; 9], HELD);
    let (accepted, sent) = reported(outage, Duration::ZERO, &serving).await;
    assert!(accepted.unwrap());
    assert_eq!(sent, every_second(10));
    // It does not come back while the lease lasts.
    let age = 12 * SECOND;
    let (accepted, sent) = reported(script(&[], DOWN), age, &serving).await;
    assert!(!accepted.unwrap());
    assert_eq!(sent, every_second(19));
    assert_eq!(age + *sent.last().unwrap(), LEASE);
    // A clock set back does not extend that time.
    let mut set_back = script(&[], DOWN);
    set_back.jump = Some((1, -600_000));
    let (accepted, sent) = reported(set_back, Duration::ZERO, &serving).await;
    assert!(!accepted.unwrap());
    assert_eq!(sent, every_second(31));
}

#[tokio::test(start_paused = true)]
async fn a_report_is_repeated_once_when_there_is_no_time_left() {
    let serving = CancellationToken::new();
    let stopping = CancellationToken::new();
    stopping.cancel();
    for (age, stopping) in [(LEASE, &serving), (Duration::ZERO, &stopping)] {
        // The first request may have been accepted and its answer lost.
        let (accepted, sent) = reported(script(&[DOWN], HELD), age, stopping).await;
        assert!(accepted.unwrap());
        assert_eq!(sent, [Duration::ZERO; 2]);
        let (accepted, sent) = reported(script(&[], DOWN), age, stopping).await;
        assert!(!accepted.unwrap());
        assert_eq!(sent, [Duration::ZERO; 2]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_definite_answer_to_a_report_is_final() {
    let serving = CancellationToken::new();
    for (reply, goes_on) in [
        (Reply::Withdrawn, true),
        (Reply::Status(StatusCode::BAD_REQUEST), true),
        (Reply::Status(StatusCode::UNAUTHORIZED), false),
        (Reply::Status(StatusCode::FORBIDDEN), false),
    ] {
        let (accepted, sent) = reported(script(&[], reply), Duration::ZERO, &serving).await;
        assert_eq!(accepted.ok(), goes_on.then_some(false));
        assert_eq!(sent.len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn an_outage_is_told_once_across_requests_and_so_is_its_end() {
    let completion = Completion {
        lease: lease(),
        exit_code: None,
        timing: Default::default(),
        engine: None,
        cut: None,
    };
    let serving = CancellationToken::new();
    let error = Refused(StatusCode::SERVICE_UNAVAILABLE);
    let renewing = format!("buildpool: renewing a lease failed, retrying: {error}");
    let reporting = format!("buildpool: reporting the end of job 13 failed, retrying: {error}");
    let back = "buildpool: the controller answers again".to_owned();
    let refused = Reply::Status(StatusCode::BAD_REQUEST);
    // Any answer ends the outage, also one that the lease is over.
    for answer in [HELD, Reply::Withdrawn, refused] {
        // The outage begins with a renewal, and only the report is answered.
        let script = script(&[], DOWN);
        let hold = Hold::new(&script, TERMS, script.now(), &script.outage);
        assert!(!hold.renew().await);
        script.replies.lock().unwrap().extend([DOWN, DOWN, answer]);
        let _: bool = hold.complete(&completion, &serving).await.unwrap();
        let expected = [&renewing, &reporting, &back].map(Clone::clone);
        assert_eq!(*script.lines.lock().unwrap(), expected);
        // A renewal ends one too, and begins the next.
        script.lines.lock().unwrap().clear();
        script.replies.lock().unwrap().extend([DOWN, answer]);
        let hold = Hold::new(&script, TERMS, script.now(), &script.outage);
        hold.renew().await;
        assert_eq!(
            *script.lines.lock().unwrap(),
            [&renewing, &back].map(Clone::clone)
        );
    }
}

#[tokio::test]
async fn a_lease_counts_from_before_the_poll_that_got_it() {
    use axum::{Json, Router, routing::post};
    for failures in [0, 1] {
        let arrived = std::sync::Arc::new(Mutex::new(Vec::new()));
        let seen = arrived.clone();
        let app = Router::new().route(
            "/v1/worker/poll",
            post(async move || {
                let polls = {
                    let mut seen = seen.lock().unwrap();
                    seen.push(since_boot_ms().unwrap());
                    seen.len()
                };
                if polls > failures {
                    Ok(Json(lease()))
                } else {
                    Err(StatusCode::SERVICE_UNAVAILABLE)
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let client = PullClient::new(&url, &"f".repeat(64)).unwrap();
        let poll = poll();
        let claimed = tokio::select! {
            claimed = claim(&client, &poll, Moment::read) => claimed.unwrap(),
            _ = axum::serve(listener, app) => None,
        };
        let (_, claimed) = claimed.unwrap();
        let arrived = arrived.lock().unwrap();
        assert_eq!(arrived.len(), failures + 1);
        // It counts from the poll that got it, not from one that failed.
        let claimed = claimed.boot_ms.unwrap();
        assert!(claimed <= arrived[failures]);
        assert!(arrived[..failures].iter().all(|at| claimed >= *at));
    }
}

#[tokio::test]
async fn an_agent_that_cannot_read_its_clock_does_not_ask_for_a_job() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let client = PullClient::new(&url, &"f".repeat(64)).unwrap();
    let poll = poll();
    let unreadable = || Err(anyhow::anyhow!("no clock"));
    let error = tokio::select! {
        claimed = claim(&client, &poll, unreadable) => claimed.err().unwrap(),
        _ = listener.accept() => panic!("the agent asked for a job"),
    };
    assert_eq!(error.to_string(), "no clock");
    // The agent repeats only a request without an answer, so it ends here.
    assert!(!unanswered(&error));
}

fn poll() -> Poll {
    let lease = lease();
    Poll {
        session: lease.session,
        nonce: "e".repeat(64),
        slot: lease.slot,
        platform: lease.ticket.platform,
        remote: false,
    }
}

/// Serves one connection: reads the request, then replies with `bytes`.
async fn failure(bytes: &'static [u8]) -> anyhow::Error {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0_u8; 8192];
        assert!(stream.read(&mut request).await.unwrap() > 0);
        stream.write_all(bytes).await.unwrap();
    };
    let (reply, ()) = tokio::join!(renewal(&url), serve);
    reply.unwrap_err()
}

fn lease() -> Lease {
    Lease {
        job_id: 13,
        token: "a".repeat(64),
        session: "b".repeat(64),
        slot: 1,
        ticket: LocalTicket {
            handle: "c".repeat(64),
            digest: "d".repeat(64),
            platform: "linux/arm64".into(),
            wait_ms: 60_000,
            egress: None,
        },
        remote: None,
        egress: None,
    }
}

async fn renewal(url: &str) -> Result<bool> {
    let client = PullClient::new(url, &"f".repeat(64))?;
    client.renew(&lease()).await
}

#[tokio::test]
async fn only_failures_to_answer_are_retried() {
    for reply in [
        // The v0.13.0 controller's reply to any failed database operation.
        &b"HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\n\r\n"[..],
        b"HTTP/1.1 502 Bad Gateway\r\ncontent-length: 0\r\n\r\n",
        // The connection closes before or inside the reply.
        b"",
        b"HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\ntr",
    ] {
        let error = failure(reply).await;
        assert!(unanswered(&error), "{error:#}");
    }
    for reply in [
        &b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n"[..],
        b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\n\r\n",
        b"HTTP/1.1 307 Temporary Redirect\r\nlocation: /\r\ncontent-length: 0\r\n\r\n",
        b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}",
    ] {
        let error = failure(reply).await;
        assert!(!unanswered(&error), "{error:#}");
    }
    // The client end of an open connection refuses connections, and keeps its
    // port from everyone else.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let open = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let url = format!("http://{}", open.local_addr().unwrap());
    let error = renewal(&url).await.unwrap_err();
    assert!(error.downcast_ref::<reqwest::Error>().unwrap().is_connect());
    assert!(unanswered(&error));
}

#[tokio::test(start_paused = true)]
async fn a_request_that_times_out_is_retried() {
    // Connections wait in the backlog and get no reply.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let error = renewal(&url).await.unwrap_err();
    assert!(error.downcast_ref::<reqwest::Error>().unwrap().is_timeout());
    assert!(unanswered(&error));
}
