//! What the agent tells its controller about a dead engine.
use super::*;
use crate::controller::EngineFault;

/// The exit code and engine fault that the agent reports for a job on `engine`,
/// which gets one probe of this length to answer. No session ever opens.
async fn reported(engine: &str, probe: Duration) -> Result<(Option<u8>, Option<EngineFault>)> {
    let mut scene = Scene::new(engine, |_| PathBuf::from("/usr/bin/false"))?;
    scene.pool.probe_leased_engines_once(probe);
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let reported = Arc::new(Mutex::new(None));
    let received = reported.clone();
    let served = scene.serve(&stop, move |call, _| match call {
        Call::Poll | Call::Renew => Ok(true),
        Call::Complete(completion) => {
            *received.lock().unwrap() = Some((completion.exit_code, completion.engine));
            signal.cancel();
            Ok(true)
        }
    });
    served.await?;
    let reported = reported.lock().unwrap().take();
    reported.context("no completion")
}

#[tokio::test]
async fn the_agent_reports_an_engine_that_did_not_answer_during_the_setup_wait() -> Result<()> {
    let (refusing, _) = fake::engine(usize::MAX).await;
    let refused = reported(&refusing, Duration::from_secs(60)).await?;
    assert_eq!(refused, (None, Some(EngineFault::Refused)));
    // Connecting succeeds and nothing ever answers, however long it takes.
    let held = TcpListener::bind("127.0.0.1:0").await?;
    let silent = held.local_addr()?.to_string();
    let unanswered = reported(&silent, Duration::from_millis(50)).await?;
    assert_eq!(unanswered, (None, Some(EngineFault::Unanswered)));
    Ok(())
}

#[tokio::test]
async fn an_engine_that_answered_is_not_reported_even_if_it_is_gone_later() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            crate::engine_probe::answer(stream).await;
        }
    });
    let report = reported(&address, Duration::from_secs(60)).await?;
    assert_eq!(report, (None, None));
    Ok(())
}
