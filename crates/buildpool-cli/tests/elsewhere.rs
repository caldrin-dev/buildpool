//! A real controller, agent and submitter that share credentials, but not the
//! state directory: the agent gets jobs that it cannot find.
mod common;

use serde_json::json;
use std::{
    fs::{self, File, Permissions},
    io::{Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener},
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

/// The SHA-256 hashes of 64 times `a` and 64 times `b`.
const WORKER: &str = "ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb";
const SUBMITTER: &str = "a0fab1377f49a759b57f63318262ebe89fabfc990e8e93ceac2984561482b9d4";

/// An HTTP/2 client's preface with its empty SETTINGS frame, as the agent sends
/// it to its engine, and the server's own SETTINGS frame.
const PREFACE: usize = 33;
const SETTINGS: [u8; 9] = [0, 0, 0, 4, 0, 0, 0, 0, 0];

/// A process that ends with the test.
struct Running(Child);

impl Running {
    /// Its messages go to `log`.
    fn start(command: &mut Command, log: &Path) -> Self {
        let log = File::create(log).unwrap();
        let command = command.stdin(Stdio::null()).stdout(Stdio::null());
        Self(command.stderr(log).spawn().unwrap())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // This only fails for a process that has ended already.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// An engine that is ready whenever an agent asks.
fn engine(socket: &Path) {
    let listener = UnixListener::bind(socket).unwrap();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            if stream.read_exact(&mut [0; PREFACE]).is_ok() {
                // The agent may have given up on this answer.
                let _ = stream.write_all(&SETTINGS);
            }
        }
    });
}

/// Starts the controller of the scene in `root` and returns it with the address
/// of its pull listener. The controller does not tell which port that listener
/// got, so this chooses one. Another process may take the port first. The
/// controller then ends, and this chooses again.
fn serve(root: &Path) -> (Running, SocketAddr) {
    let log = root.join("controller.log");
    for _ in 0..5 {
        let free = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = free.local_addr().unwrap();
        drop(free);
        let policy = json!({"listen": address, "workers": [{
            "name": "studio", "platform": "linux/arm64", "slots": 1,
            "worker_sha256": WORKER, "submit_sha256": SUBMITTER,
        }]});
        fs::write(root.join("policy.json"), policy.to_string()).unwrap();
        let mut serve = buildpool(root, "controller");
        serve
            .env("BUILDPOOL_API_TOKEN", "c".repeat(64))
            .args(["serve", "--listen", "127.0.0.1:0", "--workspace-root"])
            .arg(root.join("source"))
            .arg("--pull-policy")
            .arg(root.join("policy.json"));
        let mut controller = Running::start(&mut serve, &log);
        let started = Instant::now();
        loop {
            // Ask first: a controller that has ended has written all it will.
            let ended = controller.0.try_wait().unwrap().is_some();
            let told = fs::read_to_string(&log).unwrap();
            // It says this once both of its listeners are bound.
            if told.contains("controller listening on") {
                return (controller, address);
            }
            if ended {
                assert!(told.contains("Address already in use"), "{told}");
                break;
            }
            assert!(started.elapsed() < Duration::from_secs(30), "{told}");
            thread::sleep(Duration::from_millis(10));
        }
    }
    panic!("each port chosen for the pull listener was taken");
}

/// `buildpool` as one of the three, with its own state directory.
fn buildpool(root: &Path, state: &str) -> Command {
    let mut command = common::buildpool();
    command
        .arg("--config")
        .arg(root.join("buildpool.toml"))
        .arg("--state-dir")
        .arg(root.join(state));
    command
}

#[test]
fn a_submitter_is_told_that_an_agent_with_another_state_directory_took_its_job() {
    let scene = tempfile::tempdir().unwrap();
    let root = scene.path();
    let states = ["controller", "agent", "submitter", "submitter/local-jobs"];
    for name in states {
        fs::create_dir(root.join(name)).unwrap();
        fs::set_permissions(root.join(name), Permissions::from_mode(0o700)).unwrap();
    }
    // An agent also ran with the submitter's state, so it accepts keyed jobs.
    fs::write(root.join("submitter/local-jobs/durable-v1"), "").unwrap();
    fs::create_dir_all(root.join("source/.git")).unwrap();
    let socket = root.join("engine.sock");
    engine(&socket);
    let config = format!(
        "default_platform = 'linux/arm64'\n[[workers]]\nname = 'studio'\nprovider = 'mac'\n\
         platform = 'linux/arm64'\nengine = 'unix://{}'\nslots = 1\n",
        socket.display()
    );
    fs::write(root.join("buildpool.toml"), config).unwrap();

    let (_controller, address) = serve(root);
    let server = format!("http://{address}");
    let mut worker = buildpool(root, "agent");
    worker
        .env("BUILDPOOL_WORKER_TOKEN", "a".repeat(64))
        .args(["--server", &server, "worker", "--slot", "1"]);
    let _agent = Running::start(&mut worker, &root.join("agent.log"));

    let ended = [&[][..], &["--idempotency-key", "build-1"]].map(|options| {
        let output = buildpool(root, "submitter")
            .env("BUILDPOOL_SUBMIT_TOKEN", "b".repeat(64))
            .args(["--server", &server, "run", "--pull", "--image"])
            .arg(format!("alpine@sha256:{}", "0".repeat(64)))
            .arg("--source")
            .arg(root.join("source"))
            .args(options)
            .args(["--", "true"])
            .output()
            .unwrap();
        let told = String::from_utf8_lossy(&output.stderr);
        let failed = told.contains("local execution failed");
        (output.status.code(), failed, told.into_owned())
    });
    let logs = ["controller.log", "agent.log"].map(|log| fs::read_to_string(root.join(log)));
    let told = ended.each_ref().map(|(code, failed, _)| (*code, *failed));
    assert_eq!(told, [(Some(125), true); 2], "{ended:?}\n{logs:?}");
}
