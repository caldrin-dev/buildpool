//! Detached and keyed jobs: late job numbers, refusals and logs.
use super::{
    ended::{interrupted, recorded},
    *,
};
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
    assert!(job.cancel(&Link::new(&scene.submitter)).await.unwrap());
    assert_eq!(scene.detach(Some("key-1")).await.unwrap().id(), 2);
}

#[tokio::test]
async fn an_agent_told_to_stop_does_not_wait_for_a_job_number() {
    let scene = Scene::new().await;
    let controller = scene.killed("key-1").await;
    let stop = CancellationToken::new();
    // Only the stop can end the wait before the test gives up.
    let endless = agent::Terms {
        binding: 2 * HANG,
        ..PATIENT
    };
    let told = async {
        until(|| controller.jobs() != [(1, "queued".into())]).await;
        // By then the agent has confirmed its lease and waits for the number.
        sleep(Duration::from_millis(500)).await;
        stop.cancel();
    };
    let both = async { tokio::join!(told, scene.serve_on(endless, &stop)) };
    timeout(HANG, both).await.unwrap();
    assert_eq!(recorded(&controller).await, interrupted());
    assert!(!scene.running.is_cancelled());
    // The key does not stay with a job that nobody knew and that never ran.
    assert_eq!(scene.detach(Some("key-1")).await.unwrap().id(), 2);
}

/// The time for a job number runs out while one submitter still asks for it, in
/// an outage or on a Mac that slept, and another one gives the key to a new job.
#[tokio::test]
async fn a_number_that_arrives_after_its_key_moved_on_is_not_bound() {
    let scene = Scene::new().await;
    scene.ready().await;
    scene.finish.cancel();
    let root = scene.state().join("local-jobs/durable");
    let second = async {
        scene.front.fails("/v1/local/submit", 1).await;
        let names = fs::read_dir(&root).unwrap();
        let handle = names
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .find(|name| identifier(name))
            .unwrap();
        let expired = root.join(&handle);
        let path = expired.join("durable");
        let mut record: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        record["bind_by_ms"] = 0.into();
        fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
        let moved = async {
            // While the key moves there is no record for a moment.
            until(|| {
                let record = only_record(&root);
                record.is_some_and(|record| !record.contains(&handle))
            })
            .await;
            scene.start().await
        };
        let (job, controller) = tokio::join!(scene.detach(Some("key-1")), moved);
        (job.unwrap(), controller, expired)
    };
    let both = async { tokio::join!(scene.detach(Some("key-1")), second) };
    let (first, (job, controller, expired)) = timeout(HANG, both).await.unwrap();
    // Both submitters have the job that the key names now.
    assert_eq!(first.unwrap().id(), job.id());

    let stop = CancellationToken::new();
    let ended = async {
        assert_eq!(job.report(&scene.submitter).await.exit_code, Some(17));
        let done = |jobs: Vec<(i64, String)>| jobs.iter().all(|(_, status)| status == "failed");
        until(|| done(controller.jobs())).await;
        stop.cancel();
    };
    timeout(HANG, async { tokio::join!(ended, scene.serve(&stop)) })
        .await
        .unwrap();
    assert_eq!(controller.jobs().len(), 2);
    for never in ["job", "result"] {
        assert!(!expired.join(never).exists(), "{never}");
    }
}

/// The record of the one key, if there is one.
fn only_record(root: &Path) -> Option<String> {
    let mut records = fs::read_dir(root.join("keys")).unwrap();
    let path = records.next()?.unwrap().path();
    fs::read_to_string(path).ok()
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
    let error = job.cancel(&Link::new(&scene.submitter)).await.unwrap_err();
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
