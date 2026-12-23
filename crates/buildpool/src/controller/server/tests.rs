use super::{scheduler::claim_with_capacity, *};
mod idempotency;
mod observer;
mod refresh;
pub(super) mod restart;
mod shutdown;
pub(super) mod stall;
mod storage;

const CONFIG: &str = r#"default_platform = "linux/amd64"
[[workers]]
name = "engine"
provider = "mac"
platform = "linux/amd64"
slots = 1"#;
const TOKEN: &str = "test-token-with-enough-characters";

pub(super) fn test_state(root: &FsPath) -> App {
    test_state_with_config(root, CONFIG)
}

pub(super) fn test_state_with_config(root: &FsPath, config: &str) -> App {
    test_state_with_observer(root, config, None)
}

fn test_state_with_observer(root: &FsPath, config: &str, token: Option<String>) -> App {
    let root = root.canonicalize().unwrap();
    let database = Database::open(&root.join("controller.sqlite"), config).unwrap();
    let pool = Pool::managed(config, database.clone(), PathBuf::from("dagger"), &root).unwrap();
    let max_in_flight = database
        .max_in_flight()
        .unwrap()
        .unwrap_or(NonZeroUsize::MIN);
    let observer = token.map(|token| super::observer::Access::new(token, &database).unwrap());
    Arc::new(StateData {
        database: AsyncDatabase::new(database),
        root,
        dagger: PathBuf::from("dagger"),
        pool: Arc::new(RwLock::new(Arc::new(pool))),
        max_in_flight: Arc::new(Mutex::new(max_in_flight)),
        token: TOKEN.into(),
        maintenance_token: Some(MAINTENANCE_TOKEN.into()),
        observer,
        pull_workers: Vec::new(),
        aws_identities: pull::AwsIdentities::default(),
        shutdown: CancellationToken::new(),
        active: Mutex::new(HashMap::new()),
    })
}

const MAINTENANCE_TOKEN: &str = "maintenance-test-token-with-enough-characters";

mod maintenance;

async fn send(method: reqwest::Method, path: &str, body: &str) -> (StatusCode, String) {
    let dir = tempfile::tempdir().unwrap();
    send_to(test_state(dir.path()), method, path, body).await
}

async fn send_to(
    state: App,
    method: reqwest::Method,
    path: &str,
    body: &str,
) -> (StatusCode, String) {
    send_with_token(state, method, path, body, TOKEN).await
}

async fn send_with_token(
    state: App,
    method: reqwest::Method,
    path: &str,
    body: &str,
    token: &str,
) -> (StatusCode, String) {
    send_request(state, method, path, body, token, None).await
}

async fn send_request(
    state: App,
    method: reqwest::Method,
    path: &str,
    body: &str,
    token: &str,
    key: Option<&str>,
) -> (StatusCode, String) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });
    let request = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .request(method, format!("http://{address}{path}"))
        .bearer_auth(token)
        .header("content-type", "application/json")
        .body(body.to_owned());
    let request = if let Some(key) = key {
        request.header("idempotency-key", key)
    } else {
        request
    };
    let response = request.send().await.unwrap();
    let status = StatusCode::from_u16(response.status().as_u16()).unwrap();
    let text = response.text().await.unwrap();
    server.abort();
    let _ = server.await;
    (status, text)
}

fn reason(text: &str) -> String {
    let value: serde_json::Value = serde_json::from_str(text).unwrap();
    value["error"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn a_malformed_submission_gets_a_json_400_with_the_reason() {
    let body = r#"{"job":{"source":"/","container":{"kind":"image","value":"alpine"},"env":{},"exclude":[],"caches":{},"output":null,"fresh":false}}"#;
    let (status, text) = send(reqwest::Method::POST, "/v1/jobs", body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(reason(&text).contains("argv"), "{text}");
}

#[tokio::test]
async fn a_malformed_config_gets_a_json_400_with_the_reason() {
    let (status, text) = send(reqwest::Method::PUT, "/v1/config", r#"{"version":1}"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(reason(&text).contains("toml"), "{text}");
}

#[tokio::test]
async fn capacity_changes_immediately_without_interrupting_claimed_jobs() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let submission = serde_json::json!({
        "job": {
            "source": dir.path().join("source"),
            "container": {"kind":"image", "value":"alpine"},
            "argv": ["true"], "env": {}, "exclude": [], "caches": {},
            "output": null, "fresh": false,
            "network": {"run":{"kind":"none"}, "build":{"kind":"none"}}
        }
    })
    .to_string();
    std::fs::create_dir(dir.path().join("source")).unwrap();
    let mut ids = Vec::new();
    for _ in 0..3 {
        let (status, body) = send_to(
            state.clone(),
            reqwest::Method::POST,
            "/v1/jobs",
            &submission,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        ids.push(serde_json::from_str::<JobView>(&body).unwrap().id);
    }
    assert_eq!(
        claim_with_capacity(&state, state.database.direct())
            .unwrap()
            .unwrap()
            .id,
        ids[0]
    );
    assert!(
        claim_with_capacity(&state, state.database.direct())
            .unwrap()
            .is_none()
    );

    let (status, _) = send_to(
        state.clone(),
        reqwest::Method::PUT,
        "/v1/capacity",
        r#"{"max_in_flight":2}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        claim_with_capacity(&state, state.database.direct())
            .unwrap()
            .unwrap()
            .id,
        ids[1]
    );
    assert!(
        claim_with_capacity(&state, state.database.direct())
            .unwrap()
            .is_none()
    );

    let (status, _) = send_to(
        state.clone(),
        reqwest::Method::PUT,
        "/v1/capacity",
        r#"{"max_in_flight":1}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        claim_with_capacity(&state, state.database.direct())
            .unwrap()
            .is_none()
    );
    assert_eq!(
        state.database.direct().job(ids[0]).unwrap().unwrap().status,
        "scheduling"
    );
    assert_eq!(
        state.database.direct().job(ids[1]).unwrap().unwrap().status,
        "scheduling"
    );
    assert_eq!(
        state.database.direct().job(ids[2]).unwrap().unwrap().status,
        "queued"
    );
    assert_eq!(state.database.direct().config().unwrap().version, 1);
}

#[tokio::test]
async fn capacity_is_saved_and_zero_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let endpoint = "/v1/capacity";
    let (status, _) = send_to(
        state.clone(),
        reqwest::Method::PUT,
        endpoint,
        r#"{"max_in_flight":7}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send_to(
        state.clone(),
        reqwest::Method::PUT,
        endpoint,
        r#"{"max_in_flight":0}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    drop(state);

    let (status, body) = send_to(test_state(dir.path()), reqwest::Method::GET, endpoint, "").await;
    assert_eq!(status, StatusCode::OK);
    let capacity: ControllerCapacity = serde_json::from_str(&body).unwrap();
    assert_eq!(capacity.max_in_flight.get(), 7);
}
