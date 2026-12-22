use super::*;
use crate::controller::pull::{LocalTicket, Refused};
use reqwest::StatusCode;
use std::{collections::VecDeque, future::pending};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

const SECOND: Duration = Duration::from_secs(1);

/// One scripted reply to a renewal, given `after` it was sent.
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
    /// When each renewal was sent, counted from the start.
    sent: Mutex<Vec<Duration>>,
    /// Added to the wall clock from this renewal on, once it is in flight.
    jump: Option<(usize, i64)>,
    /// How long the submitter waits for its job.
    patience: Duration,
}

impl Holder for &Script {
    async fn renew(&self) -> Result<bool> {
        self.sent.lock().unwrap().push(self.started.elapsed());
        let reply = self.replies.lock().unwrap().pop_front();
        match reply.unwrap_or(self.last) {
            Reply::Held { after } => {
                sleep(after).await;
                Ok(true)
            }
            Reply::Withdrawn => Ok(false),
            Reply::Status(status) => Err(Refused(status).into()),
            Reply::Silence => pending().await,
        }
    }

    fn wanted(&self) -> bool {
        self.started.elapsed() < self.patience
    }

    fn now(&self) -> Moment {
        let elapsed = i64::try_from(self.started.elapsed().as_millis()).unwrap();
        let jump = match self.jump {
            Some((renewal, by)) if self.sent.lock().unwrap().len() >= renewal => by,
            _ => 0,
        };
        Moment {
            monotonic: Instant::now(),
            wall_ms: u64::try_from(1_000_000 + elapsed + jump).unwrap(),
        }
    }
}

fn script(replies: &[Reply], last: Reply) -> Script {
    Script {
        replies: Mutex::new(replies.iter().copied().collect()),
        last,
        started: Instant::now(),
        sent: Mutex::default(),
        jump: None,
        patience: Duration::MAX,
    }
}

/// Runs a job under a lease claimed now. Returns when it had to stop, or None
/// if it still ran after ten minutes.
async fn stopped(script: &Script) -> Option<Duration> {
    let hold = Hold::new(script, script.now());
    let kept = timeout(Duration::from_secs(600), hold.keep(RENEWAL)).await;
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

#[tokio::test(start_paused = true)]
async fn an_outage_does_not_hide_that_the_submitter_left() {
    let mut abandoned = script(&[], DOWN);
    abandoned.patience = 7 * SECOND;
    assert_eq!(stopped(&abandoned).await, Some(7 * SECOND));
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

async fn renewal(url: &str) -> Result<bool> {
    let lease = Lease {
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
    };
    let client = PullClient::new(url, &"f".repeat(64))?;
    client.renew(&lease).await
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
    // Nothing listens on a port that was just released.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    assert!(unanswered(&renewal(&url).await.unwrap_err()));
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
