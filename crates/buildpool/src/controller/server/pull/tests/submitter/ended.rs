//! What the controller records when one of the two sides goes away.
use super::*;
use crate::Outcome;

pub(super) type Recorded = (String, Outcome, Option<String>);

const STOPPED: &str = "the agent stopped the job: it was shutting down or could not keep the lease";

/// What the controller recorded once its one job has ended.
pub(super) async fn recorded(controller: &Controller) -> Recorded {
    let job = loop {
        let job = controller.database().job(1).unwrap().unwrap();
        if job.is_terminal() {
            break job;
        }
        sleep(Duration::from_millis(1)).await;
    };
    let attempts = controller.database().attempts(1).unwrap();
    (job.status, attempts[0].outcome, job.error)
}

pub(super) fn interrupted() -> Recorded {
    let reason = Some(STOPPED.into());
    ("interrupted".into(), Outcome::Interrupted, reason)
}

/// Runs an agent that is told to stop once the job runs.
async fn stopping(scene: &Scene) {
    let stop = CancellationToken::new();
    let running = async {
        scene.running.cancelled().await;
        stop.cancel();
    };
    tokio::join!(scene.serve(&stop), running);
}

#[tokio::test]
async fn a_job_whose_submitter_vanished_is_cancelled() {
    let scene = Scene::new().await;
    let controller = scene.start().await;
    let stop = CancellationToken::new();
    let drive = async {
        // This ends the submitter at once, as a second interruption or a kill.
        tokio::select! {
            result = scene.submit(pending()) => panic!("the job ended: {result:?}"),
            () = scene.running.cancelled() => {}
        }
        let recorded = recorded(&controller).await;
        stop.cancel();
        recorded
    };
    let both = async { tokio::join!(drive, scene.serve(&stop)) };
    let (recorded, ()) = timeout(HANG, both).await.unwrap();
    let reason = Some("the submitter left before the job ended".into());
    assert_eq!(recorded, ("cancelled".into(), Outcome::Cancelled, reason));
}

#[tokio::test]
async fn a_foreground_job_whose_agent_stops_is_interrupted() {
    let scene = Scene::new().await;
    let controller = scene.start().await;
    let both = async { tokio::join!(scene.submit(pending()), stopping(&scene)) };
    let (submitted, ()) = timeout(HANG, both).await.unwrap();
    let told = format!("local job interrupted: {STOPPED}");
    assert_eq!(submitted.unwrap_err().to_string(), told);
    assert_eq!(recorded(&controller).await, interrupted());
}

#[tokio::test]
async fn a_detached_job_whose_agent_stops_is_interrupted_in_every_command() {
    let scene = Scene::new().await;
    // An agent that ran once accepts detached jobs.
    let stopped = CancellationToken::new();
    stopped.cancel();
    scene.serve(&stopped).await;
    let controller = scene.start().await;
    let (client, state) = (&scene.submitter, scene.state());
    let job =
        agent::submit_durable(client, &scene.pool, &state, scene.submission(), None, true).await;
    let job = job.unwrap();
    timeout(HANG, stopping(&scene)).await.unwrap();
    assert_eq!(recorded(&controller).await, interrupted());
    let told = format!("local job interrupted: {STOPPED}");
    let report = job.report(client).await;
    assert_eq!(report.status, PullStatus::Interrupted);
    assert_eq!(report.outcome, PullOutcome::Interrupted);
    assert_eq!(report.exit_code, None);
    assert_eq!(report.error.as_ref(), Some(&told));
    assert_eq!(
        job.wait(&Link::new(client)).await.unwrap_err().to_string(),
        told
    );
    let page = job.logs(client, 0).await.unwrap();
    assert!(page.complete);
    let logged = job.error(client, &page.status).await.unwrap();
    assert_eq!(logged, Some(told));
}
