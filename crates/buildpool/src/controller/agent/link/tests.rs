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

fn recorded(client: &PullClient) -> (Link<'_>, Lines) {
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

/// The interruption may overtake the submission: the controller does not know
/// the job at first, and stores it a moment later.
#[tokio::test]
async fn a_job_the_controller_does_not_know_yet_is_cancelled_a_second_time() {
    use axum::{Json, Router, routing::post};
    let asked = Arc::new(AtomicU32::new(0));
    let count = asked.clone();
    let cancel = post(move || async move {
        match count.fetch_add(1, Ordering::SeqCst) {
            0 => Err(StatusCode::NOT_FOUND),
            _ => Ok(Json(true)),
        }
    });
    let app = Router::new().route("/v1/local/cancel", cancel);
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    let client = PullClient::new(&url, &"f".repeat(64)).unwrap();
    let (link, lines) = recorded(&client);
    let ticket = LocalTicket {
        handle: "a".repeat(64),
        digest: "b".repeat(64),
        platform: "linux/arm64".into(),
        wait_ms: 60_000,
        egress: None,
    };
    tokio::select! {
        stopped = axum::serve(socket, app) => panic!("the controller stopped: {stopped:?}"),
        withdrawn = link.withdraw(&ticket, || Ok(None)) => withdrawn.unwrap(),
    }
    assert_eq!(asked.load(Ordering::SeqCst), 2);
    assert!(lines.lock().unwrap().is_empty());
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
