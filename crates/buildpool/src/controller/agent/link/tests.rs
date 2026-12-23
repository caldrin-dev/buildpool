use super::super::super::pull::Refused;
use super::*;
use reqwest::StatusCode;
use std::sync::{
    Arc,
    atomic::{AtomicU32, Ordering},
};

type Lines = Arc<Mutex<Vec<String>>>;

fn client() -> PullClient {
    PullClient::new("http://127.0.0.1:9", &"f".repeat(64)).unwrap()
}

fn recorded<C>(client: &C) -> (Link<'_, C>, Lines) {
    let lines = Lines::default();
    let sink = lines.clone();
    let log = Box::new(move |line: &str| sink.lock().unwrap().push(line.into()));
    (Link::with_sink(client, log), lines)
}

async fn reply(status: StatusCode) -> Result<()> {
    if status.is_success() {
        Ok(())
    } else {
        Err(Refused(status).into())
    }
}

/// Asks a controller that accepts connections and never replies, first until
/// `link` gives up, and then once more.
async fn hang<C, T: std::fmt::Debug>(link: &Link<'_, C>, request: impl AsyncFn() -> Result<T>) {
    let started = Instant::now();
    let error = request().await.unwrap_err();
    assert_eq!(started.elapsed().as_secs(), OUTAGE_LIMIT.as_secs());
    assert!(unanswered(&error), "{error:#}");
    assert!(link.left().is_zero());
    let again = Instant::now();
    let error = request().await.unwrap_err();
    assert_eq!(again.elapsed().as_secs(), REQUEST_LIMIT.as_secs());
    assert!(unanswered(&error), "{error:#}");
}

/// The time that a request waits in vain counts, for each client with its own
/// limit for one request.
#[tokio::test(start_paused = true)]
async fn a_controller_that_never_replies_gets_no_longer_than_the_limit() {
    let (_listener, url) = frozen();
    let client = Client::new(&url, "token".into()).unwrap();
    let (link, lines) = recorded(&client);
    hang(&link, async || link.job(5).await).await;
    assert_eq!(lines.lock().unwrap().len(), 1);

    let client = PullClient::new(&url, &"f".repeat(64)).unwrap();
    let (link, lines) = recorded(&client);
    let ticket = ticket();
    hang(&link, async || link.status(&ticket).await).await;
    assert_eq!(lines.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_request_made_late_in_an_outage_has_time_for_its_answer() {
    let client = client();
    let (link, _) = recorded(&client);
    let began = Instant::now();
    sleep(OUTAGE_LIMIT - Duration::from_millis(100)).await;
    link.failed(began, &anyhow::anyhow!("away"));
    let slow = || async {
        sleep(Duration::from_secs(1)).await;
        reply(StatusCode::OK).await
    };
    link.ask(slow).await.unwrap();
    assert_eq!(link.left(), OUTAGE_LIMIT);
}

#[tokio::test(start_paused = true)]
async fn an_outage_is_waited_out_and_told_once() {
    let client = client();
    let (link, lines) = recorded(&client);
    let asked = AtomicU32::new(0);
    let started = Instant::now();
    // Two outages, each of six requests.
    for _ in 0..2 {
        asked.store(0, Ordering::SeqCst);
        link.ask(|| {
            let away = asked.fetch_add(1, Ordering::SeqCst) < 6;
            reply(if away {
                StatusCode::BAD_GATEWAY
            } else {
                StatusCode::OK
            })
        })
        .await
        .unwrap();
        link.ask(|| reply(StatusCode::OK)).await.unwrap();
    }
    // 250 and 500 ms, and then a second between requests.
    assert_eq!(started.elapsed().as_millis() / 100, 2 * 47 + 1);
    let away = "buildpool: the controller does not answer, retrying: \
                pull request failed (502 Bad Gateway)";
    let back = "buildpool: the controller answers again";
    assert_eq!(*lines.lock().unwrap(), [away, back, away, back]);
}

#[tokio::test(start_paused = true)]
async fn a_refusal_ends_the_request_at_once_and_an_outage_with_it() {
    let client = client();
    let (link, lines) = recorded(&client);
    let asked = AtomicU32::new(0);
    let error = link
        .ask(|| {
            asked.fetch_add(1, Ordering::SeqCst);
            reply(StatusCode::CONFLICT)
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("409"), "{error:#}");
    assert_eq!(asked.swap(0, Ordering::SeqCst), 1);
    assert!(lines.lock().unwrap().is_empty());

    let error = link
        .ask(|| {
            reply(match asked.fetch_add(1, Ordering::SeqCst) {
                0 => StatusCode::SERVICE_UNAVAILABLE,
                _ => StatusCode::UNAUTHORIZED,
            })
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("401"), "{error:#}");
    assert_eq!(asked.load(Ordering::SeqCst), 2);
    assert_eq!(lines.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn an_outage_has_one_limit_for_all_requests() {
    let client = client();
    let (link, lines) = recorded(&client);
    let asked = AtomicU32::new(0);
    let away = || {
        asked.fetch_add(1, Ordering::SeqCst);
        reply(StatusCode::INTERNAL_SERVER_ERROR)
    };
    let started = Instant::now();
    let error = link.ask(away).await.unwrap_err();
    assert_eq!(started.elapsed().as_secs(), OUTAGE_LIMIT.as_secs());
    assert!(unanswered(&error));
    let error = format!("{error:#}");
    assert!(
        error.starts_with("the controller did not answer for 60 seconds: "),
        "{error}"
    );
    // The cancellation that follows is tried, and does not wait again.
    asked.store(0, Ordering::SeqCst);
    link.ask(away).await.unwrap_err();
    assert_eq!(asked.load(Ordering::SeqCst), 1);
    assert_eq!(started.elapsed().as_secs(), OUTAGE_LIMIT.as_secs());
    assert_eq!(lines.lock().unwrap().len(), 1);
    // An answer ends the outage, and the next one gets the whole limit.
    link.ask(|| reply(StatusCode::OK)).await.unwrap();
    let again = Instant::now();
    link.ask(away).await.unwrap_err();
    assert_eq!(again.elapsed().as_secs(), OUTAGE_LIMIT.as_secs());
}

/// A controller that accepts connections and never replies. It lives as long as
/// the listener.
fn frozen() -> (std::net::TcpListener, String) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (listener, url)
}

fn ticket() -> LocalTicket {
    LocalTicket {
        handle: "a".repeat(64),
        digest: "b".repeat(64),
        platform: "linux/arm64".into(),
        wait_ms: 1,
        egress: None,
    }
}

fn submission() -> Submission {
    let job = r#"{"job":{"source":"source","container":{"kind":"image","value":"alpine"},
        "argv":["true"],"env":{},"exclude":[],"caches":{},"output":null,"fresh":false,
        "network":{"run":{"kind":"none"},"build":{"kind":"none"}}}}"#;
    serde_json::from_str(job).unwrap()
}

/// Nobody saw the first request fail: an interruption dropped it while it was
/// open. The 60 seconds count from its start all the same.
#[tokio::test(start_paused = true)]
async fn a_request_dropped_while_open_counts_from_its_start() {
    let (_listener, url) = frozen();
    let client = Client::new(&url, "token".into()).unwrap();
    let (link, lines) = recorded(&client);
    let started = Instant::now();
    let job = submission();
    let submitted = timeout(Duration::from_secs(15), link.submit_with_key(&job, "key-1"));
    assert!(submitted.await.is_err());
    let error = link.withdraw("key-1").await.unwrap_err();
    assert_eq!(started.elapsed().as_secs(), 60);
    let told = "the job with key key-1 was not cancelled and may still run: \
                the controller did not answer for 60 seconds";
    assert!(format!("{error:#}").starts_with(told), "{error:#}");
    assert_eq!(lines.lock().unwrap().len(), 1);

    let client = PullClient::new(&url, &"f".repeat(64)).unwrap();
    let (link, lines) = recorded(&client);
    let started = Instant::now();
    let ticket = ticket();
    let asked = timeout(Duration::from_secs(4), link.status(&ticket)).await;
    assert!(asked.is_err());
    link.cancel(&ticket).await.unwrap_err();
    assert_eq!(started.elapsed().as_secs(), 60);
    assert_eq!(lines.lock().unwrap().len(), 1);
}

/// The request was dropped, but the controller answers the next one: there was
/// no outage to tell about, and a later one gets the whole limit.
#[tokio::test(start_paused = true)]
async fn a_healthy_request_dropped_while_open_is_no_outage() {
    let client = client();
    let (link, lines) = recorded(&client);
    let open = link.ask(std::future::pending::<Result<()>>);
    assert!(timeout(Duration::from_secs(4), open).await.is_err());
    link.ask(|| reply(StatusCode::OK)).await.unwrap();
    assert!(lines.lock().unwrap().is_empty());
    assert_eq!(link.left(), OUTAGE_LIMIT);
}

/// The status that a keyed submission asks for once is not repeated, but the
/// outage it shows began with it.
#[tokio::test(start_paused = true)]
async fn a_request_made_once_counts_towards_the_limit() {
    let (_listener, url) = frozen();
    let client = PullClient::new(&url, &"f".repeat(64)).unwrap();
    let (link, lines) = recorded(&client);
    let started = Instant::now();
    let ticket = ticket();
    link.status_now(&ticket).await.unwrap_err();
    assert_eq!(started.elapsed().as_secs(), REQUEST_LIMIT.as_secs());
    // Nothing is retried yet, so nothing is told.
    assert!(lines.lock().unwrap().is_empty());
    link.status(&ticket).await.unwrap_err();
    assert_eq!(started.elapsed().as_secs(), 60);
    assert_eq!(lines.lock().unwrap().len(), 1);
}
