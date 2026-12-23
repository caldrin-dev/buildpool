use super::*;
use axum::{Json, Router, response::IntoResponse, routing::post};
use reqwest::{
    StatusCode,
    header::{HeaderMap, LOCATION},
};

const OUTER_SESSION: [&str; 3] = [
    "DAGGER_SESSION_PORT",
    "DAGGER_SESSION_TOKEN",
    "DAGGER_SESSION_CLIENT_ID",
];

/// Run by the next test in a process of its own, with a session's variables.
#[tokio::test]
async fn child_opens_a_session_inside_another_one() {
    use crate::engine::fake::{self, Run};
    if std::env::var_os("TEST_OUTER_SESSION").is_none() {
        return;
    }
    for name in OUTER_SESSION {
        assert!(std::env::var_os(name).is_some(), "{name}");
    }
    let dir = tempfile::tempdir().unwrap();
    let seen = dir.path().join("environment");
    let api = fake::session_api(Run::Exits(0)).await;
    let dagger = fake::dagger(dir.path(), api, &format!("env >'{}'", seen.display()));
    let worker = Worker {
        name: "engine".into(),
        provider: crate::Provider::Mac,
        platform: "linux/amd64".into(),
        slots: 1.try_into().unwrap(),
        engine: None,
    };
    let egress = JobEgress::default();
    let session = Session::open(&dagger, &worker, dir.path(), "7", 1, egress, None)
        .await
        .unwrap();
    session.shutdown().await.unwrap();
    let environment = std::fs::read_to_string(seen).unwrap();
    assert!(environment.contains("DAGGER_NO_NAG=1"), "{environment}");
    assert!(!environment.contains("DAGGER_SESSION_"), "{environment}");
}

#[test]
fn a_session_is_not_part_of_the_one_that_buildpool_runs_in() {
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child.args([
        "--exact",
        "dagger::tests::child_opens_a_session_inside_another_one",
    ]);
    child.env("TEST_OUTER_SESSION", "1");
    child.envs(OUTER_SESSION.map(|name| (name, "1")));
    let output = child.output().unwrap();
    let report = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && report.contains("1 passed"),
        "{report}"
    );
}

#[tokio::test]
async fn session_http_matches_dagger_wire_format_and_keeps_errors() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = NonZeroU16::new(listener.local_addr().unwrap().port()).unwrap();
    let app = Router::new().route(
        "/query",
        post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(headers[AUTHORIZATION], "Basic dGVzdC10b2tlbjo=");
            assert_eq!(body.get("variables"), Some(&Value::Null));
            match body["query"].as_str().unwrap() {
                "{ result }" => Json(json!({"data": {"result": "ok"}})).into_response(),
                "{ failed }" => Json(json!({"data": {"failed": null}, "errors": [
                    {"message": "engine error"}
                ]}))
                .into_response(),
                "{ killed }" => Json(json!({"errors": [{
                    "message": "exit code: 137",
                    "path": ["container", "withExec", "stdout"],
                    "extensions": {"_type": "EXEC_ERROR", "exitCode": 137, "stdout": "", "stderr": "oom"}
                }]}))
                .into_response(),
                "{ redirect }" => {
                    (StatusCode::TEMPORARY_REDIRECT, [(LOCATION, "/other")]).into_response()
                }
                _ => panic!("unexpected query"),
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = SessionClient::new(&ConnectParams {
        port,
        session_token: "test-token".into(),
    })
    .unwrap();
    let result: String = client
        .query("{ result }", "/result", &Value::Null)
        .await
        .unwrap();
    assert_eq!(result, "ok");
    let graphql = client
        .query::<Value>("{ failed }", "/failed", &Value::Null)
        .await
        .unwrap_err();
    assert_eq!(graphql.to_string(), "Dagger query failed: engine error");
    let killed = client
        .query::<Value>("{ killed }", "/container/withExec", &Value::Null)
        .await
        .unwrap_err();
    let failure = killed.downcast_ref::<QueryError>().unwrap();
    let result = failure.command_failure("/container/withExec").unwrap();
    assert_eq!(result.exit_code, 137);
    assert_eq!(result.stderr, "oom");
    assert!(
        failure
            .command_failure("/container/from/withExec")
            .is_none()
    );
    let redirect = client
        .query::<Value>("{ redirect }", "/redirect", &Value::Null)
        .await
        .unwrap_err();
    assert!(redirect.to_string().contains("unexpected redirect"));
    server.abort();
}

#[tokio::test]
async fn job_logs_redact_across_chunks_and_recover_exec_failure_after_broken_stream() {
    // Live logs are dropped when the stream takes 2 s to open, which a busy
    // machine can take even on loopback.
    let _clock = crate::frozen_clock::FrozenClock::new();
    use crate::{
        Network, Networks,
        controller::{Database, pull::LocalTicket},
    };
    use base64::engine::general_purpose::STANDARD;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(
        &dir.path().join("db"),
        r#"default_platform="linux/amd64"
[[workers]]
name="engine"
platform="linux/amd64"
provider="mac"
slots=1"#,
    )
    .unwrap();
    let id = db
        .submit_local(
            "pull:test",
            &LocalTicket {
                handle: "test".into(),
                digest: "digest".into(),
                platform: "linux/amd64".into(),
                wait_ms: 60000,
                egress: None,
            },
            None,
        )
        .unwrap();
    let signer = crate::egress::Egress::load(crate::egress::tests::fixture(dir.path())).unwrap();
    let authorization = signer
        .issue(
            &Networks {
                run: Network::Allow {
                    hosts: vec!["example.com".into()],
                },
                build: Network::None {},
            },
            "job",
            1,
            Duration::from_secs(60),
        )
        .unwrap();
    let secret = authorization.run.as_ref().unwrap().url().to_owned();
    let stdout = format!("{secret}\nend\n");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = NonZeroU16::new(listener.local_addr().unwrap().port()).unwrap();
    let observed = db.clone();
    let app = Router::new().route("/v1/logs", axum::routing::get(move |headers: HeaderMap| async move {
        let hex = &headers["traceparent"].to_str().unwrap()[3..35];
        let trace = STANDARD.encode((0..32).step_by(2).map(|i| u8::from_str_radix(&hex[i..i+2],16).unwrap()).collect::<Vec<_>>());
        let event = |scope:&str, trace:&str, text:&str| {
            let batch=json!({"resourceLogs":[{"scopeLogs":[{"scope":{"name":scope},"logRecords":[{
                "traceId":trace, "attributes":[{"key":"stdio.stream","value":{"intValue":"1"}}],
                "body":{"stringValue":text}
            }]}]}]});
            format!("data: {batch}\n\n")
        };
        let (a,b)=secret.split_at(secret.len()/2);
        let scope="dagger.io/engine.buildkit";
        event("core",&trace,"duplicate\n")+&event(scope,"other","foreign\n")
            +&event(scope,&trace,a)+&event(scope,&trace,&format!("{b}\n"))+"data: {\n\n"
    })).route("/query", post(move || async move {
        let job = observed.job(id).unwrap().unwrap();
        // Bounded in real time: no timer fires while the clock is frozen, and
        // yielding keeps the runtime too busy to move it afterwards.
        let start = std::time::Instant::now();
        while observed.logs(&job, 0).unwrap().entries.is_empty() {
            assert!(start.elapsed() < Duration::from_secs(60), "no log row was written");
            tokio::task::yield_now().await;
        }
        Json(json!({"errors":[{"message":"exit","path":["exec","stdout"],
            "extensions":{"_type":"EXEC_ERROR","exitCode":17,"stdout":stdout,"stderr":"error"}}]}))
    }));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut process = Command::new("true").spawn().unwrap();
    process.wait().await.unwrap();
    let session = Session {
        client: SessionClient::new(&ConnectParams {
            port,
            session_token: "test".into(),
        })
        .unwrap(),
        process: Process::new(process),
        authorization,
    };
    let result = session
        .execute_logged(
            "{exec}",
            "/exec",
            Some(super::LogTarget::Database(&db, id, 1)),
        )
        .await
        .unwrap();
    assert_eq!(result.exit_code, 17);
    let page = db.logs(&db.job(id).unwrap().unwrap(), 0).unwrap();
    let rows = page
        .entries
        .iter()
        .map(|e| (e.stream.as_str(), e.text.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        [
            ("stdout", "[redacted]\n"),
            ("stdout", "end\n"),
            ("stderr", "error")
        ]
    );
    server.abort();
}
