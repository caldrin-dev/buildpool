//! Detached and keyed jobs: late job numbers, refusals and logs.
use super::*;
use crate::controller::agent::{PullJob, append_log};

impl Scene {
    /// Lets an agent run once, so that it accepts detached and keyed jobs.
    async fn ready(&self) {
        let stopped = CancellationToken::new();
        stopped.cancel();
        self.serve(&stopped).await;
    }

    async fn detach(&self, key: Option<&str>) -> Result<PullJob> {
        let (client, state) = (&self.submitter, self.state());
        agent::submit_durable(client, &self.pool, &state, self.submission(), key, true).await
    }

    /// A submitter that is killed before it learns the number of its job, and
    /// the controller that keeps the job.
    async fn killed(&self, key: &str) -> Controller {
        self.ready().await;
        let first = self.start().await;
        *self.front.lose_submission.lock().unwrap() = true;
        tokio::select! {
            _ = self.detach(Some(key)) => panic!("the submission was answered"),
            () = self.front.fails("/v1/local/submit", 1) => {}
        }
        self.stop(first).await;
        let next = self.start().await;
        assert_eq!(next.jobs(), [(1, "queued".into())]);
        next
    }
}

async fn until(reached: impl Fn() -> bool) {
    let wait = async {
        while !reached() {
            sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(HANG, wait).await.unwrap();
}

#[tokio::test]
async fn an_agent_waits_for_a_late_job_number_and_the_key_keeps_the_job() {
    let scene = Scene::new().await;
    let controller = scene.killed("key-1").await;
    scene.finish.cancel();
    let stop = CancellationToken::new();
    let late = async {
        until(|| controller.jobs() != [(1, "queued".into())]).await;
        sleep(Duration::from_millis(500)).await;
        let job = scene.detach(Some("key-1")).await.unwrap();
        assert_eq!(job.id(), 1);
        let report = job.report(&scene.submitter).await;
        assert_eq!(report.exit_code, Some(17), "{report:?}");
        stop.cancel();
    };
    timeout(HANG, async { tokio::join!(late, scene.serve(&stop)) })
        .await
        .unwrap();
    assert_eq!(controller.jobs(), [(1, "failed".into())]);
}

#[tokio::test]
async fn a_key_is_free_again_if_its_job_ended_unstarted_before_anyone_knew_its_number() {
    let scene = Scene::new().await;
    let controller = scene.killed("key-1").await;
    let stop = CancellationToken::new();
    let hasty = agent::Terms {
        binding: Duration::from_millis(1),
        ..PATIENT
    };
    let ended = async {
        until(|| controller.jobs() == [(1, "failed".into())]).await;
        stop.cancel();
    };
    tokio::join!(ended, scene.serve_on(hasty, &stop));
    assert!(!scene.running.is_cancelled());
    let job = scene.detach(Some("key-1")).await.unwrap();
    assert_eq!(job.id(), 2);
    // From here on the key keeps its job, also once that has ended.
    assert!(job.cancel(&scene.submitter).await.unwrap());
    assert_eq!(scene.detach(Some("key-1")).await.unwrap().id(), 2);
}

#[tokio::test]
async fn a_refused_credential_and_an_unknown_job_end_a_submitter_at_once() {
    let scene = Scene::new().await;
    scene.ready().await;
    let first = scene.start().await;
    let (pool, state) = (&scene.pool, scene.state());
    // The agent's credential may not submit.
    let refused = agent::submit(&scene.worker, pool, &state, scene.submission(), pending());
    let error = format!("{:#}", refused.await.err().unwrap());
    assert!(error.contains("401"), "{error}");
    assert_eq!(scene.spooled(), 0);

    let job = scene.detach(None).await.unwrap();
    scene.stop(first).await;
    let database = scene.tmp.path().join("controller");
    fs::remove_dir_all(&database).unwrap();
    fs::create_dir(&database).unwrap();
    let _other = scene.start().await;
    let unknown = "the controller does not know this job";
    let report = job.report(&scene.submitter).await;
    assert!(report.error.unwrap().starts_with(unknown));
    let error = job.cancel(&scene.submitter).await.unwrap_err();
    assert!(format!("{error:#}").contains(unknown), "{error:#}");
}

#[tokio::test]
async fn a_log_reader_misses_and_repeats_nothing_across_a_restart() {
    let scene = Scene::new().await;
    scene.ready().await;
    let first = scene.start().await;
    let job = scene.detach(None).await.unwrap();
    let client = &scene.submitter;
    let durable = scene.state().join("local-jobs/durable");
    let entry = fs::read_dir(durable).unwrap().map(|entry| entry.unwrap());
    let entry = entry.map(|entry| entry.path());
    let logs = entry
        .filter(|path| path.join("ticket").is_file())
        .map(|path| path.join("logs"))
        .next()
        .unwrap();
    let texts = |page: &crate::controller::LogPage| -> Vec<String> {
        page.entries
            .iter()
            .map(|entry| entry.text.clone())
            .collect()
    };
    append_log(&logs, 1, &[("stdout", "before\n".into())]).unwrap();
    let page = job.follow(client, 0).await.unwrap();
    assert_eq!(texts(&page), ["before\n"]);
    let cursor = page.entries[0].cursor;
    scene.stop(first).await;
    let drive = async {
        scene.front.fails("/v1/local/status", 2).await;
        append_log(&logs, 1, &[("stdout", "during\n".into())]).unwrap();
        scene.start().await
    };
    let both = async { tokio::join!(job.follow(client, cursor), drive) };
    let (page, _next) = timeout(HANG, both).await.unwrap();
    assert_eq!(texts(&page.unwrap()), ["during\n"]);
}
