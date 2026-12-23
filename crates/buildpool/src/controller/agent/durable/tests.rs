use super::*;
use crate::controller::agent::{append_log, tests::controller};
use crate::slots::FileLock;
use std::sync::atomic::Ordering;

const KEY: Option<&str> = Some("damwick:check-1");

fn finished(dir: &Path, artifact: &str) -> Result<()> {
    fs::write(dir.join("artifact"), artifact)?;
    let result = JobResult {
        worker: "pull:studio".into(),
        slot: 1,
        exit_code: 0,
        stdout: "hello\n".into(),
        stderr: String::new(),
        attempts: 1,
        wall_ms: 5,
        timing: crate::Timing::default(),
    };
    spool::result(dir, &Ok(result))?;
    spool::acknowledge(dir, Some(0))
}

/// Rewrite one field of an entry's durable record.
fn set_durable(dir: &Path, field: &str, value: u64) -> Result<()> {
    let path = dir.join("durable");
    let mut record: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
    record[field] = value.into();
    fs::remove_file(&path)?;
    fs::write(path, serde_json::to_vec(&record)?)?;
    Ok(())
}

#[tokio::test]
async fn a_key_replays_the_same_job_without_resubmitting() -> Result<()> {
    let c = controller("running").await?;
    let client = c.client('f')?;
    let job = submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, true).await?;
    let again = submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, false).await?;
    assert_eq!((job.id(), again.id()), (21, 21));
    assert_eq!(c.submits.load(Ordering::SeqCst), 1);
    // The first submission decides whether the job was handed over.
    assert!(again.detached());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_undelivered_cancellation_names_a_keyed_job_that_may_run() -> Result<()> {
    let c = controller("running").await?;
    let away = PullClient::new("http://127.0.0.1:9", &"f".repeat(64))?;
    let root = spool::durable_root(&c.root)?;
    let before = now_ms();
    // Another submitter with the same key learns the number in the outage.
    let interrupted = async {
        let dir = loop {
            let staged = spool::entries(&root).expect("the spool is readable").pop();
            match staged.filter(|dir| dir.join("durable").is_file()) {
                Some(dir) => break dir,
                None => sleep(Duration::from_millis(1)).await,
            }
        };
        sleep(Duration::from_secs(5)).await;
        // One whole outage and the requests at both of its ends fit in.
        let bytes = fs::read(dir.join("durable")).expect("a durable entry");
        let record: serde_json::Value = serde_json::from_slice(&bytes).expect("a record");
        let wait = spool::ticket(&dir).expect("a ticket").wait_ms;
        assert!(record["bind_by_ms"].as_u64() >= Some(before + wait + 70_000));
        spool::bind(&dir, wait, 7).expect("the entry had no number");
    };
    let key = "damwick:check-1";
    let link = Link::new(&away);
    let submitted = submit_keyed(&link, &c.pool, &c.root, c.submission(), key, interrupted);
    let told = "job 7 was not cancelled and may still run: \
                the controller did not answer for 60 seconds";
    let error = submitted.await.err().context("cancelled")?;
    assert!(format!("{error:#}").starts_with(told), "{error:#}");
    let job = PullJob::open(&away, &c.root, 7)?;
    let error = job
        .cancel(&Link::new(&away))
        .await
        .err()
        .context("cancelled")?;
    assert!(format!("{error:#}").starts_with(told), "{error:#}");
    Ok(())
}

/// The cancellation gets what is left of the outage in which the wait ended.
#[tokio::test]
async fn a_wait_and_its_cancellation_share_the_limit_of_an_outage() -> Result<()> {
    let c = controller("running").await?;
    let client = c.client('f')?;
    let job = submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, false).await?;
    let away = PullClient::new("http://127.0.0.1:9", &"f".repeat(64))?;
    let link = Link::new(&away);
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let waited = tokio::time::timeout(Duration::from_secs(40), job.wait(&link)).await;
    assert!(waited.is_err(), "the wait ended by itself");
    let error = job.cancel(&link).await.err().context("cancelled")?;
    assert_eq!(started.elapsed().as_secs(), 60, "{error:#}");
    Ok(())
}

#[tokio::test]
async fn a_job_that_lost_its_key_is_never_started() -> Result<()> {
    let c = controller("failed").await?;
    let client = c.client('f')?;
    let root = spool::durable_root(&c.root)?;
    // The controller ends the first job before anyone here learned its number.
    let job = submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, true).await?;
    assert_eq!(job.id(), 22);
    let mut entries = spool::entries(&root)?;
    entries.retain(|dir| *dir != job.dir);
    let [lost] = &entries[..] else {
        bail!("expected one other entry: {entries:?}");
    };
    // A controller restored from a backup leases that job again, and a
    // v0.13.0 submitter binds its number whoever has the key.
    let ticket = spool::ticket(lost)?;
    spool::bind(lost, ticket.wait_ms, 21)?;
    assert!(spool::alive(lost));
    assert!(spool::consume(lost, &ticket, 21).is_err());
    // A job that an agent took keeps its key, however it ended.
    spool::consume(&job.dir, &spool::ticket(&job.dir)?, 22)?;
    let again = submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, true).await?;
    assert_eq!((again.id(), c.submits.load(Ordering::SeqCst)), (22, 2));
    Ok(())
}

#[tokio::test]
async fn a_key_whose_release_was_cut_short_is_released_by_the_next_submitter() -> Result<()> {
    let c = controller("running").await?;
    let client = c.client('f')?;
    let first = submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, true).await?;
    // The submitter was killed after the first of its two steps.
    fs::remove_file(first.dir.join("job"))?;
    spool::forbid(&first.dir)?;
    let second = submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, true).await?;
    assert_eq!(second.id(), 22);
    assert_eq!(spool::bound(&first.dir)?, None);
    Ok(())
}

#[tokio::test]
async fn an_interruption_ends_the_wait_for_another_process_with_the_lock() -> Result<()> {
    let c = controller("running").await?;
    let client = c.client('f')?;
    let root = spool::durable_root(&c.root)?;
    let _other = KeysLock::acquire(&root)?.context("locked")?;
    let shutdown = tokio::task::yield_now();
    let link = Link::new(&client);
    let submitted = submit_keyed(&link, &c.pool, &c.root, c.submission(), "key-1", shutdown);
    assert!(submitted.await?.is_none());
    assert_eq!(c.submits.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn an_interruption_while_the_source_is_copied_ends_the_submission() -> Result<()> {
    // The copy cannot end before the interruption: another task holds the only
    // thread it may run on.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?;
    runtime.block_on(async {
        let c = controller("running").await?;
        let client = c.client('f')?;
        let (thread, held) = std::sync::mpsc::channel::<()>();
        let holder = spawn_blocking(move || held.recv());
        let submission = c.submission();
        let shutdown = tokio::task::yield_now();
        let link = Link::new(&client);
        let submitted = submit_keyed(&link, &c.pool, &c.root, submission, "key-1", shutdown);
        // The bound only turns a hang into a failure.
        let submitted = tokio::time::timeout(Duration::from_secs(120), submitted).await;
        assert!(submitted.context("waited for the copy")??.is_none());
        drop(thread);
        assert!(holder.await?.is_err());
        // The thread is free again once the copy has ended.
        spawn_blocking(|| ()).await?;
        assert_eq!(c.submits.load(Ordering::SeqCst), 0);
        assert!(spool::entries(&spool::durable_root(&c.root)?)?.is_empty());
        Ok(())
    })
}

#[tokio::test]
async fn a_key_conflict_is_a_typed_error() -> Result<()> {
    let c = controller("running").await?;
    let client = c.client('f')?;
    submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, true).await?;
    let mut changed = c.submission();
    changed.job.argv = vec!["other".into()];
    let error = submit_durable(&client, &c.pool, &c.root, changed, KEY, true)
        .await
        .err()
        .context("conflicting key accepted")?;
    assert!(error.downcast_ref::<KeyConflict>().is_some());
    assert!(
        submit_durable(
            &client,
            &c.pool,
            &c.root,
            c.submission(),
            Some("bad key"),
            true
        )
        .await
        .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn a_key_is_fingerprinted_after_paths_are_resolved() -> Result<()> {
    let c = controller("running").await?;
    let client = c.client('f')?;
    submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, true).await?;
    let mut spelled = c.submission();
    spelled.job.source = c.root.join("context/../worktree");
    let again = submit_durable(&client, &c.pool, &c.root, spelled, KEY, true).await?;
    assert_eq!(again.id(), 21);
    // The same key from another checkout names a different submission.
    let mut elsewhere = c.submission();
    elsewhere.job.source = c.root.join("context");
    let error = submit_durable(&client, &c.pool, &c.root, elsewhere, KEY, true)
        .await
        .err()
        .context("a key replayed another checkout's job")?;
    assert!(error.downcast_ref::<KeyConflict>().is_some());
    Ok(())
}

#[tokio::test]
async fn a_relative_destination_is_stored_absolute() -> Result<()> {
    let c = controller("running").await?;
    let client = c.client('f')?;
    let mut relative = c.submission();
    relative.job.output.as_mut().context("output")?.destination = "bp-0jo-11-out.tar".into();
    let job = submit_durable(&client, &c.pool, &c.root, relative, None, true).await?;
    let stored = spool::durable(&job.dir).context("durable")?.destination;
    assert_eq!(
        stored,
        Some(std::env::current_dir()?.join("bp-0jo-11-out.tar"))
    );
    Ok(())
}

#[tokio::test]
async fn submission_requires_an_agent_that_keeps_durable_entries() -> Result<()> {
    let c = controller("running").await?;
    fs::remove_file(spool::root(&c.root)?.join("durable-v1"))?;
    let refused = submit_durable(&c.client('f')?, &c.pool, &c.root, c.submission(), KEY, true)
        .await
        .err()
        .context("submitted without a durable-capable agent")?;
    assert!(format!("{refused:#}").contains("upgrade"));
    assert_eq!(c.submits.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn keys_and_numbers_are_scoped_to_the_controller_credential() -> Result<()> {
    let c = controller("running").await?;
    let (mine, theirs) = (c.client('f')?, c.client('e')?);
    submit_durable(&mine, &c.pool, &c.root, c.submission(), KEY, true).await?;
    let other = submit_durable(&theirs, &c.pool, &c.root, c.submission(), KEY, true).await?;
    assert_eq!(other.id(), 22);
    assert_eq!(PullJob::open(&mine, &c.root, 21)?.id(), 21);
    assert!(PullJob::open(&theirs, &c.root, 21).is_err());
    assert!(PullJob::open(&mine, &c.root, 99).is_err());
    Ok(())
}

#[tokio::test]
async fn open_explains_foreground_and_expired_entries() -> Result<()> {
    let c = controller("running").await?;
    let client = c.client('f')?;
    let root = spool::root(&c.root)?;
    let foreground = spool::Pending::stage(
        &root,
        c.submission(),
        "linux/arm64".into(),
        60_000,
        false,
        &CancellationToken::new(),
    )?;
    foreground.bind(5)?;
    let error = PullJob::open(&client, &c.root, 5).err().context("opened")?;
    assert!(format!("{error:#}").contains("foreground"));
    let job = submit_durable(&client, &c.pool, &c.root, c.submission(), None, true).await?;
    set_durable(&job.dir, "keep_until_ms", 0)?;
    let error = PullJob::open(&client, &c.root, 21)
        .err()
        .context("opened")?;
    assert!(format!("{error:#}").contains("retention"));
    Ok(())
}

#[tokio::test]
async fn an_expired_key_submits_anew_and_its_record_is_reaped() -> Result<()> {
    let c = controller("running").await?;
    let client = c.client('f')?;
    let first = submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, true).await?;
    set_durable(&first.dir, "keep_until_ms", 0)?;
    let second = submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, true).await?;
    assert_eq!(second.id(), 22);
    let root = spool::durable_root(&c.root)?;
    let old = std::time::SystemTime::UNIX_EPOCH;
    File::open(&first.dir)?.set_modified(old)?;
    for record in fs::read_dir(root.join("keys"))? {
        File::open(record?.path())?.set_modified(old)?;
    }
    reap(&root)?;
    assert!(!first.dir.exists() && second.dir.exists());
    assert_eq!(fs::read_dir(root.join("keys"))?.count(), 1);
    // The reaper does not wait for a submitter that releases a key, and does
    // not remove a record that it may be about to replace.
    fs::remove_dir_all(&second.dir)?;
    let releasing = KeysLock::acquire(&root)?.context("locked")?;
    reap(&root)?;
    assert_eq!(fs::read_dir(root.join("keys"))?.count(), 1);
    drop(releasing);
    reap(&root)?;
    assert_eq!(fs::read_dir(root.join("keys"))?.count(), 0);
    Ok(())
}

#[tokio::test]
async fn concurrent_claims_of_one_key_share_one_job() -> Result<()> {
    let c = controller("running").await?;
    let (a, b) = (c.client('f')?, c.client('f')?);
    let (x, y) = tokio::join!(
        submit_durable(&a, &c.pool, &c.root, c.submission(), KEY, true),
        submit_durable(&b, &c.pool, &c.root, c.submission(), KEY, true),
    );
    assert_eq!(x?.id(), y?.id());
    assert_eq!(spool::entries(&spool::durable_root(&c.root)?)?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn retained_entries_survive_their_submitter_but_unbound_ones_are_reaped() -> Result<()> {
    let c = controller("running").await?;
    let client = c.client('f')?;
    let root = spool::durable_root(&c.root)?;
    let job = submit_durable(&client, &c.pool, &c.root, c.submission(), None, true).await?;
    File::open(&job.dir)?.set_modified(std::time::SystemTime::UNIX_EPOCH)?;
    assert!(spool::alive(&job.dir));
    reap(&root)?;
    assert!(job.dir.exists());
    // Staged, persisted, but never numbered: the submitter died first.
    fs::remove_file(job.dir.join("job"))?;
    assert!(spool::retained(&job.dir));
    set_durable(&job.dir, "bind_by_ms", 0)?;
    File::open(&job.dir)?.set_modified(std::time::SystemTime::UNIX_EPOCH)?;
    reap(&root)?;
    assert!(!job.dir.exists());
    Ok(())
}

/// The v0.11.0 reaper: every handle-named directory directly under
/// `local-jobs` whose submitter and executor locks are free is deleted.
fn reap_as_v0_11_0(root: &Path) -> Result<()> {
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let named = entry
            .file_name()
            .to_str()
            .is_some_and(crate::controller::pull::identifier);
        let dir = entry.path();
        if !named || !dir.symlink_metadata()?.is_dir() {
            continue;
        }
        let (Ok(owner), Ok(active)) = (
            File::open(dir.join("alive")),
            File::open(dir.join("executing")),
        ) else {
            continue;
        };
        if let (Ok(_owner), Ok(_active)) = (FileLock::acquire(owner), FileLock::acquire(active)) {
            fs::remove_dir_all(dir)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_older_agent_neither_reaps_nor_runs_durable_entries() -> Result<()> {
    let c = controller("running").await?;
    let client = c.client('f')?;
    let job = submit_durable(&client, &c.pool, &c.root, c.submission(), KEY, true).await?;
    let old = std::time::SystemTime::UNIX_EPOCH;
    let durable = spool::durable_root(&c.root)?;
    for dir in [&job.dir, &durable, &durable.join("keys")] {
        File::open(dir)?.set_modified(old)?;
    }
    let root = spool::root(&c.root)?;
    reap_as_v0_11_0(&root)?;
    assert!(job.dir.join("manifest").is_file());
    assert_eq!(fs::read_dir(durable.join("keys"))?.count(), 1);
    // An older agent looks for the leased handle directly under the spool,
    // finds nothing to lock and fails the lease.
    let handle = job.dir.file_name().context("handle")?;
    assert!(File::open(root.join(handle).join("executing")).is_err());
    // This version's agent finds it.
    let handle = handle.to_str().context("handle")?;
    assert_eq!(spool::locate(&root, &durable, handle), job.dir);
    assert_eq!(PullJob::open(&client, &c.root, job.id())?.id(), 21);
    Ok(())
}

#[tokio::test]
async fn concurrent_watchers_publish_the_output_once() -> Result<()> {
    let c = controller("succeeded").await?;
    let client = c.client('f')?;
    let job = submit_durable(&client, &c.pool, &c.root, c.submission(), None, true).await?;
    finished(&job.dir, "built")?;
    let links = (Link::new(&client), Link::new(&client));
    let (x, y) = tokio::join!(job.wait(&links.0), job.wait(&links.1));
    assert_eq!(x?.context("cancelled")?.stdout, "hello\n");
    assert_eq!(y?.context("cancelled")?.stdout, "hello\n");
    assert_eq!(fs::read_to_string(c.root.join("published"))?, "built");
    assert!(!job.dir.join("source").exists());
    Ok(())
}

#[tokio::test]
async fn an_interrupted_publication_completes_but_a_foreign_file_is_kept() -> Result<()> {
    let c = controller("succeeded").await?;
    let client = c.client('f')?;
    let job = submit_durable(&client, &c.pool, &c.root, c.submission(), None, true).await?;
    finished(&job.dir, "built")?;
    // The previous collector published, then stopped before recording it.
    fs::write(c.root.join("published"), "built")?;
    assert!(job.wait(&Link::new(&client)).await?.is_some());
    fs::remove_file(c.root.join("published"))?;
    let other = submit_durable(&client, &c.pool, &c.root, c.submission(), None, true).await?;
    finished(&other.dir, "built")?;
    fs::write(c.root.join("published"), "someone else's")?;
    assert!(other.wait(&Link::new(&client)).await.is_err());
    assert_eq!(
        fs::read_to_string(c.root.join("published"))?,
        "someone else's"
    );
    Ok(())
}

#[tokio::test]
async fn logs_complete_only_after_the_executor_releases_the_entry() -> Result<()> {
    let c = controller("cancelled").await?;
    let client = c.client('f')?;
    let job = submit_durable(&client, &c.pool, &c.root, c.submission(), None, true).await?;
    let logs = job.dir.join("logs");
    append_log(&logs, 1, &[("stdout", "start\n".into())])?;
    let executor = FileLock::acquire(File::open(job.dir.join("executing"))?)?;
    assert!(!job.logs(&client, 0).await?.complete);
    // A torn write is repaired by the next append and never shown.
    fs::OpenOptions::new()
        .append(true)
        .open(&logs)?
        .write_all(b"{\"attempt\":1")?;
    append_log(&logs, 1, &[("stderr", "stopped\n".into())])?;
    fs::OpenOptions::new()
        .append(true)
        .open(&logs)?
        .write_all(b"{\"attempt\":1")?;
    drop(executor);
    let page = job.logs(&client, 0).await?;
    let texts: Vec<_> = page.entries.iter().map(|e| e.text.as_str()).collect();
    assert_eq!(texts, ["start\n", "stopped\n"]);
    assert!(page.complete);
    Ok(())
}

use std::{
    io::{BufRead as _, Write as _},
    net::{TcpListener, TcpStream},
};

/// Accepts a request and reads all of it. Closing a connection with unread
/// input would reset it, and the client could lose the reply.
fn accept(listener: &TcpListener) -> io::Result<TcpStream> {
    let (stream, _) = listener.accept()?;
    let mut request = io::BufReader::new(&stream);
    let mut size = 0;
    loop {
        let mut line = String::new();
        request.read_line(&mut line)?;
        let line = line.trim().to_ascii_lowercase();
        if line.is_empty() {
            break;
        }
        if let Some(value) = line.strip_prefix("content-length:") {
            size = value.trim().parse().map_err(io::Error::other)?;
        }
    }
    io::copy(&mut request.take(size), &mut io::sink())?;
    Ok(stream)
}

/// Accepts a submission and gives its job this one-digit number.
fn number(listener: &TcpListener, id: u8) -> io::Result<()> {
    let mut stream = accept(listener)?;
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 1\r\n\r\n{id}"
    )
}

/// The first entry lost its key while the controller did not tell its status.
/// Nothing is asked while the second one is staged, however long that takes, so
/// its submission gets the whole limit.
#[tokio::test]
async fn a_second_entry_is_submitted_with_a_fresh_limit() -> Result<()> {
    let c = controller("running").await?;
    let keys = spool::durable_root(&c.root)?.join("keys");
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let url = format!("http://{}", listener.local_addr()?);
    let (asked, status) = tokio::sync::oneshot::channel();
    let stand_in = std::thread::spawn(move || -> io::Result<()> {
        number(&listener, 7)?;
        let open = accept(&listener)?;
        for key in fs::read_dir(keys)? {
            fs::remove_file(key?.path())?;
        }
        asked.send(()).expect("the submitter waits");
        // The first try to submit the second entry fails.
        drop(accept(&listener)?);
        number(&listener, 8)?;
        drop(open);
        Ok(())
    });
    let client = PullClient::new(&url, &"f".repeat(64))?;
    let link = Link::new(&client);
    let never = std::future::pending();
    let submitted = submit_keyed(&link, &c.pool, &c.root, c.submission(), "key-1", never);
    let late = async {
        status.await.expect("the status was asked for");
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::time::resume();
    };
    let (job, ()) = tokio::join!(submitted, late);
    assert_eq!(job?.context("interrupted")?.id(), 8);
    stand_in.join().expect("the stand-in answered")?;
    Ok(())
}

/// The controller gave the job its number and then went away. The caller waits
/// for the job on the same link, so the outage counts from the request for its
/// status.
#[tokio::test]
async fn an_outage_right_after_the_job_number_counts_for_the_wait() -> Result<()> {
    let c = controller("running").await?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let url = format!("http://{}", listener.local_addr()?);
    let numbered = std::thread::spawn(move || number(&listener, 7));
    let client = PullClient::new(&url, &"f".repeat(64))?;
    let link = Link::new(&client);
    let never = std::future::pending();
    let submitted = submit_keyed(&link, &c.pool, &c.root, c.submission(), "key-1", never);
    let job = submitted.await?.context("interrupted")?;
    assert_eq!(job.id(), 7);
    assert!(link.left() < Duration::from_secs(60));
    numbered.join().expect("the stand-in answered")?;
    Ok(())
}
