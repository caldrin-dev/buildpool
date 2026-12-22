//! Stand-ins for a Dagger engine and the `dagger` command that connects to it.
use crate::engine_probe::answer;
use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

/// An engine behind a forward that accepts every connection. It drops the
/// first `refusals` and answers later ones. Returns its URL and the number of
/// connections so far.
pub(crate) async fn engine(refusals: usize) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("tcp://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let seen = connections.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            if seen.fetch_add(1, Ordering::SeqCst) >= refusals {
                tokio::spawn(answer(stream));
            }
        }
    });
    (url, connections)
}

/// A Dagger session API whose isolation probe finds every route rejected. It
/// fails to import a job's source, so a job on it ends by itself. With
/// `importing` it cancels that token instead and never answers, so the job
/// runs until it is stopped.
pub(crate) async fn session_api(importing: Option<CancellationToken>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let reply = move |Json(body): Json<Value>| {
        let importing = importing.clone();
        async move {
            let query = body["query"].as_str().unwrap();
            let data = if query == "{ defaultPlatform }" {
                json!({"defaultPlatform": "linux/amd64"})
            } else if query.contains("BUILDPOOL_ISOLATION_PROBE") {
                let stdout = "internet=rejected\nengine=rejected\nssh=rejected\n\
                              metadata=rejected\ndns=rejected\n";
                let exec = json!({"id": "x", "exitCode": 0, "stdout": stdout, "stderr": ""});
                json!({"container": {"from": {"withEnvVariable": {"withExec": exec}}}})
            } else {
                if let Some(importing) = importing {
                    importing.cancel();
                    std::future::pending::<()>().await;
                }
                Value::Null
            };
            Json(json!({ "data": data }))
        }
    };
    let app = Router::new().route("/query", post(reply));
    tokio::spawn(async move { axum::serve(listener, app).await });
    port
}

/// A `dagger` in `dir` that connects its sessions to the API at `port` and
/// records in `dir/opened` that it ran. Once a session is asked to close it
/// runs the shell command `closing`.
pub(crate) fn dagger(dir: &Path, port: u16, closing: &str) -> PathBuf {
    let dagger = dir.join("dagger");
    let opened = dir.join("opened");
    std::fs::write(
        &dagger,
        format!(
            "#!/bin/sh\n: >'{}'\necho '{{\"port\":{port},\"session_token\":\"t\"}}'\n\
             read -r _\n{closing}\n",
            opened.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&dagger, std::fs::Permissions::from_mode(0o700)).unwrap();
    dagger
}
