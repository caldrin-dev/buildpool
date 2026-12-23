//! What the controller records when one of the two sides goes away.
use super::*;
use crate::Outcome;

/// Runs a job with an agent until `leave` is over. That also ends the
/// submitter at once, as a second interruption or a kill does. Returns what
/// the controller recorded once the job has ended.
async fn left(leave: impl AsyncFnOnce(&Scene)) -> (String, Outcome, Option<String>) {
    let scene = Scene::new().await;
    let controller = scene.start().await;
    let stop = CancellationToken::new();
    let drive = async {
        tokio::select! {
            result = scene.submit(pending()) => panic!("the job ended: {result:?}"),
            () = leave(&scene) => {}
        }
        let job = loop {
            let job = controller.database().job(1).unwrap().unwrap();
            if job.is_terminal() {
                break job;
            }
            sleep(Duration::from_millis(1)).await;
        };
        stop.cancel();
        let attempts = controller.database().attempts(1).unwrap();
        (job.status, attempts[0].outcome, job.error)
    };
    let both = async { tokio::join!(drive, scene.serve(&stop)) };
    timeout(HANG, both).await.unwrap().0
}

fn abandoned() -> (String, Outcome, Option<String>) {
    let reason = "the submitter left before the job ended";
    ("cancelled".into(), Outcome::Cancelled, Some(reason.into()))
}

#[tokio::test]
async fn a_job_whose_submitter_vanished_is_cancelled() {
    let recorded = left(async |scene| scene.running.cancelled().await).await;
    assert_eq!(recorded, abandoned());
}
