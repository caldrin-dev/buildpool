//! What the agent tells its controller about an engine that died.
use super::*;
use crate::controller::EngineFault;

#[tokio::test]
async fn the_agent_reports_an_engine_that_died_before_the_command() -> Result<()> {
    // It answers the probe before the session, and is gone after that.
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            crate::engine_probe::answer(stream).await;
        }
    });
    let scene = Scene::new(&address, |_| PathBuf::from("/usr/bin/false"))?;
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
    assert_eq!(
        *reported.lock().unwrap(),
        Some((None, Some(EngineFault::Refused)))
    );
    Ok(())
}
