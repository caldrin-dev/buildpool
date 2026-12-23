//! Stand-ins for a Dagger engine and the `dagger` command that connects to it.
use crate::engine_probe::answer;
use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub(crate) mod leased;
mod spot;
pub(crate) use spot::{
    SPOT_CONFIG, aws_worker, current_inventory, departing_ec2, ec2, reclaimed_spot_worker,
    silent_ec2, spot_worker,
};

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

/// How a job on a stand-in engine goes.
#[derive(Clone)]
pub(crate) enum Run {
    /// Importing its source fails, so it ends without a command result.
    Fails,
    /// It cancels the token and then runs until it is stopped.
    Endless(CancellationToken),
    /// Its command ends with this exit code. An exported output is empty.
    Exits(u8),
    /// It cancels `running` and ends with `exit` once `finish` is cancelled.
    Held {
        running: CancellationToken,
        finish: CancellationToken,
        exit: u8,
    },
}

/// What an engine answers to `query` for a job whose command ends with `exit`:
/// one value for every selected field, nested as the query nests them.
fn answered(query: &str, exit: u8) -> Value {
    // Only the names are left without the strings and the arguments.
    let unquoted: String = query.split('"').step_by(2).collect();
    let mut depth = 0;
    let names: String = unquoted
        .chars()
        .filter(|character| {
            depth += i32::from(*character == '(');
            let argument = depth > 0;
            depth -= i32::from(*character == ')');
            !argument
        })
        .collect();
    let mut levels: Vec<&str> = names.split('{').skip(1).map(str::trim).collect();
    let leaf = levels.pop().unwrap().split('}').next().unwrap();
    let leaves: serde_json::Map<_, _> = leaf
        .split_whitespace()
        .map(|field| {
            let value = match field {
                "exitCode" => json!(exit),
                "exists" => json!(true),
                "export" => {
                    let (_, path) = query.split_once("export(path: \"").unwrap();
                    std::fs::write(path.split('"').next().unwrap(), "").unwrap();
                    json!("exported")
                }
                _ => json!("x"),
            };
            (field.to_owned(), value)
        })
        .collect();
    levels.into_iter().rfold(
        Value::Object(leaves),
        |inner, level| json!({ (level): inner }),
    )
}

/// A Dagger session API whose isolation probe finds every route rejected, whose
/// egress proxy trusts the test signing key, and on which a job goes as `run` says.
pub(crate) async fn session_api(run: Run) -> u16 {
    slot_api(1, run, |_| Sessions::Listed(1)).await.0
}

/// The query that asks an engine for its sessions.
pub(crate) const CLIENTS: &str = "{ engine { clients } }";

/// What a [`slot_api`] does when it is asked for its sessions.
#[derive(Clone, Copy)]
pub(crate) enum Sessions {
    /// Lists this many.
    Listed(usize),
    /// Fails the query.
    Fails,
    /// Never answers.
    Silent,
}

/// A [`session_api`] on the own engine of slot `number`, which has 2 CPUs and
/// 4096 MiB. `sessions` gets how often the engine was asked for its sessions
/// before, and returns what it does this time. Also returns every query so far.
pub(crate) async fn slot_api(
    number: u16,
    run: Run,
    sessions: impl Fn(usize) -> Sessions + Clone + Send + Sync + 'static,
) -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let queries = Arc::new(Mutex::new(Vec::new()));
    let seen = queries.clone();
    let reply = move |Json(body): Json<Value>| {
        let run = run.clone();
        let sessions = sessions.clone();
        let seen = seen.clone();
        async move {
            let query = body["query"].as_str().unwrap();
            let asked = {
                let mut seen = seen.lock().unwrap();
                let asked = seen.iter().filter(|query| *query == CLIENTS).count();
                seen.push(query.to_owned());
                asked
            };
            if query == CLIENTS {
                return Json(match sessions(asked) {
                    Sessions::Listed(count) => {
                        let clients: Vec<_> = (0..count).map(|n| format!("client-{n}")).collect();
                        json!({"data": {"engine": {"clients": clients}}})
                    }
                    Sessions::Fails => json!({"errors": [{"message": "engine error"}]}),
                    Sessions::Silent => std::future::pending().await,
                });
            }
            let data = if query == "{ defaultPlatform }" {
                json!({"defaultPlatform": "linux/amd64"})
            } else if query == "{ engine { name } }" {
                json!({"engine": {"name": format!("buildpool-slot-{number}-c2-m4096")}})
            } else if query.contains("BUILDPOOL_ISOLATION_PROBE") {
                let stdout = if query.contains("/attest") {
                    crate::egress::tests::fingerprint()
                } else {
                    "internet=rejected\nengine=rejected\nssh=rejected\n\
                     metadata=rejected\ndns=rejected\n"
                        .into()
                };
                let exec = json!({"id": "x", "exitCode": 0, "stdout": stdout, "stderr": ""});
                json!({"container": {"from": {"withEnvVariable": {"withExec": exec}}}})
            } else {
                match run {
                    Run::Fails => Value::Null,
                    Run::Endless(running) => {
                        running.cancel();
                        std::future::pending().await
                    }
                    Run::Exits(exit) => answered(query, exit),
                    Run::Held {
                        running,
                        finish,
                        exit,
                    } => {
                        running.cancel();
                        finish.cancelled().await;
                        answered(query, exit)
                    }
                }
            };
            Json(json!({ "data": data }))
        }
    };
    let app = Router::new().route("/query", post(reply));
    tokio::spawn(async move { axum::serve(listener, app).await });
    (port, queries)
}

/// A `dagger` in `dir` that connects its sessions to the API at `port` and
/// records in `dir/opened` that it ran. Once a session is asked to close it
/// records that in `dir/closed` and runs the shell command `closing`.
pub(crate) fn dagger(dir: &Path, port: u16, closing: &str) -> PathBuf {
    let dagger = dir.join("dagger");
    let opened = dir.join("opened");
    let closed = dir.join("closed");
    script(
        &dagger,
        &format!(
            ": >'{}'\necho '{{\"port\":{port},\"session_token\":\"t\"}}'\nread -r _\n: >'{}'\n\
             {closing}",
            opened.display(),
            closed.display()
        ),
    );
    dagger
}

/// Writes an executable shell script. Another process writes the file: a child
/// that another test starts in the meantime could inherit an open file of this
/// one, and running the script would then fail with "Text file busy".
pub(crate) fn script(path: &Path, commands: &str) {
    let written = std::process::Command::new("/bin/sh")
        .args([
            "-c",
            r#"printf '#!/bin/sh\n%s\n' "$2" >"$1" && chmod 700 "$1""#,
        ])
        .arg("sh")
        .arg(path)
        .arg(commands)
        .status()
        .unwrap();
    assert!(written.success(), "writing {}", path.display());
}
