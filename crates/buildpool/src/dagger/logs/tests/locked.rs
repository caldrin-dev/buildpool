//! The last output of an attempt that ends while another process has the controller database
//! locked.
use super::*;
use crate::{Attempt, Outcome, Timing, controller::is_locked};
use rusqlite::Connection;

impl Fixture {
    /// Locks the database as another process would, until this is dropped. Writes do not wait
    /// for the lock.
    fn lock(&self) -> Connection {
        let set = |conn: &Connection| Ok(conn.busy_timeout(Duration::ZERO)?);
        self.db.read(set).unwrap();
        self.lock_and_wait()
    }

    /// Like [`Self::lock`], but the first write waits for the lock as it does in production.
    fn lock_and_wait(&self) -> Connection {
        let other = Connection::open(self._dir.path().join("db")).unwrap();
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        other
    }

    /// Runs an attempt that prints a line, and ends it as `execution` and `stopped` say.
    async fn attempt(
        &self,
        number: u16,
        execution: impl Future<Output = Result<ExecResult>>,
        stopped: impl Future<Output = ()>,
    ) {
        let (engine, response) = Engine::new();
        engine.prints("last\n");
        let target = LogTarget::Database(&self.db, self.id, number);
        let capture = Capture::new(target, &OPEN, TRACE.into());
        tokio::select! {
            biased;
            () = stopped => {}
            _ = capture.follow(Some(response), execution) => {}
        }
    }

    fn finish(&self) -> Result<()> {
        self.db.finish(self.id, &Err(anyhow!("no result")), false)
    }

    /// The end of the job is refused during the lock, and has saved the log once the lock is gone.
    fn ends_after(&self, lock: Connection, log: &[(String, String)]) {
        for _ in 0..2 {
            assert!(is_locked(&self.finish().unwrap_err()));
        }
        assert_eq!(self.saved(), []);
        drop(lock);
        self.finish().unwrap();
        assert!(self.db.job(self.id).unwrap().unwrap().is_terminal());
        assert_eq!(self.saved(), log);
    }
}

fn attempt(fixture: &Fixture, number: u16) -> Attempt {
    Attempt {
        job: fixture.id.to_string(),
        attempt: number,
        submitted_ms: 0,
        finished_ms: 0,
        platform: "linux/amd64".into(),
        worker: None,
        provider: None,
        market: None,
        outcome: Outcome::Interrupted,
        timing: Timing::default(),
    }
}

#[tokio::test(start_paused = true)]
async fn a_finished_command_keeps_its_last_output() {
    let fixture = Fixture::new();
    let lock = fixture.lock();
    let finished = async {
        // The write of the first line has failed by then.
        sleep(BATCH_WINDOW * 2).await;
        Ok(exited("last\nFINAL ERROR\n"))
    };
    fixture.attempt(1, finished, pending()).await;
    fixture.ends_after(lock, &stdout(["last\n", "FINAL ERROR\n"]));
}

#[tokio::test(start_paused = true)]
async fn a_stopped_or_lost_attempt_keeps_its_last_output() {
    // A cancellation, a stop and the execution timeout all drop the attempt.
    let fixture = Fixture::new();
    let lock = fixture.lock();
    fixture.attempt(1, pending(), sleep(MOMENT)).await;
    fixture.ends_after(lock, &stdout(["last\n"]));

    let fixture = Fixture::new();
    let lock = fixture.lock();
    let lost = async {
        sleep(MOMENT).await;
        Err(anyhow!("connection reset"))
    };
    fixture.attempt(1, lost, pending()).await;
    fixture.ends_after(lock, &stdout(["last\n"]));
}

/// On the real clock, because the first refused write blocks the thread that reads the output.
/// It starts after [`BATCH_WINDOW`] and is over before the command prints again.
#[tokio::test]
async fn output_is_read_soon_after_the_start_of_a_lock() {
    let fixture = Fixture::new();
    let lock = fixture.lock_and_wait();
    let (engine, response) = Engine::new();
    engine.prints("before the wait\n");
    // Like output from a socket, this arrives only while the thread is not blocked.
    let command = tokio::spawn(async move {
        sleep(Duration::from_secs(2)).await;
        engine.prints("after it\n");
        engine
    });
    let capture = fixture.capture();
    {
        let follow = capture.follow(Some(response), pending());
        tokio::pin!(follow);
        tokio::select! {
            biased;
            () = sleep(Duration::from_secs(3)) => {}
            _ = &mut follow => {}
        }
        // Before the stop, so that a late command still prints and only the log lacks its line.
        command.await.unwrap();
    }
    fixture.ends_after(lock, &stdout(["before the wait\n", "after it\n"]));
}

#[test]
fn a_macos_job_keeps_its_output() {
    let fixture = Fixture::new();
    let lock = fixture.lock();
    let target = LogTarget::Database(&fixture.db, fixture.id, 1);
    target.record_finished("built\n", "FINAL ERROR\n").unwrap();
    let error = ("stderr".into(), "FINAL ERROR\n".into());
    fixture.ends_after(lock, &[("stdout".into(), "built\n".into()), error]);
}

#[tokio::test(start_paused = true)]
async fn a_lost_attempt_is_logged_before_the_next_one() {
    let fixture = Fixture::new();
    let lock = fixture.lock();
    fixture.attempt(1, pending(), sleep(MOMENT)).await;
    let first = attempt(&fixture, 1);
    let refused = fixture.db.record(fixture.id, &first);
    assert!(is_locked(&refused.unwrap_err()));
    drop(lock);
    // The job starts its next attempt only after this.
    fixture.db.record(fixture.id, &first).unwrap();
    assert_eq!(fixture.saved(), stdout(["last\n"]));

    let next = async {
        sleep(MOMENT).await;
        Ok(exited("last\nof two\n"))
    };
    fixture.attempt(2, next, pending()).await;
    fixture.finish().unwrap();
    let job = fixture.db.job(fixture.id).unwrap().unwrap();
    let log = fixture.db.logs(&job, 0).unwrap().entries;
    let log: Vec<_> = log.iter().map(|row| (row.attempt, &*row.text)).collect();
    assert_eq!(log, [(1, "last\n"), (2, "last\n"), (2, "of two\n")]);
}

#[tokio::test(start_paused = true)]
async fn output_that_can_never_be_written_does_not_keep_the_job_from_ending() {
    let fixture = Fixture::new();
    let lock = fixture.lock();
    fixture.attempt(1, pending(), sleep(MOMENT)).await;
    drop(lock);
    fixture.execute_batch(REFUSE);
    fixture.ends_after(fixture.lock(), &[]);
}
