//! Integration tests link the library as shipped, where AWS works. These tests
//! show that the environment they run it in keeps AWS out of reach.
mod common;

use std::{
    io::{BufRead, BufReader, ErrorKind, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::Output,
    time::{Duration, Instant},
};

const CONFIG: &str = "default_platform = 'linux/amd64'
[aws]
region = 'us-east-2'
[[aws.instances]]
name = 'builder'
instance_id = 'i-00000000000000001'
platform = 'linux/amd64'
slots = 1
";

/// Run one reconciliation, which asks AWS for the instance's state, with AWS
/// calls going to `endpoint`.
fn reconcile(name: &str, config: &str, endpoint: &str) -> Output {
    let directory =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("aws-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("buildpool.toml");
    std::fs::write(&path, config).unwrap();
    let output = common::buildpool()
        .env("AWS_ENDPOINT_URL", endpoint)
        .arg("--config")
        .arg(&path)
        .args(["manage", "--once"])
        .output()
        .unwrap();
    std::fs::remove_dir_all(&directory).unwrap();
    output
}

/// Answer one request with an error the SDK does not retry, and return the
/// request's headers.
fn refuse(mut socket: TcpStream) -> String {
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut input = BufReader::new(socket.try_clone().unwrap());
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        assert!(input.read_line(&mut headers).unwrap() > 0, "{headers}");
    }
    let length = headers
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .map_or(0, |(_, value)| value.trim().parse().unwrap());
    input.read_exact(&mut vec![0; length]).unwrap();
    socket
        .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        .unwrap();
    headers
}

#[test]
fn aws_calls_carry_a_fake_key_to_a_local_endpoint() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let with_profile = CONFIG.replace("[aws]\n", "[aws]\nprofile = 'developer'\n");
    for (name, config) in [("default", CONFIG), ("profile", &with_profile)] {
        let server = std::thread::spawn({
            let listener = listener.try_clone().unwrap();
            move || refuse(accept(&listener))
        });
        let output = reconcile(name, config, &endpoint);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{name}: {stderr}");
        let headers = server.join().unwrap();
        assert!(
            headers.contains(&format!("Credential={}/", common::ACCESS_KEY)),
            "{name}: {headers}"
        );
    }
}

fn accept(listener: &TcpListener) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match listener.accept() {
            Ok((socket, _)) => return socket,
            Err(error) if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("the binary sent no AWS call to the local endpoint: {error}"),
        }
    }
}

fn sources(directory: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, found);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            found.push(path);
        }
    }
}

/// The Rust files of a package outside `src`: its tests, examples, benches and
/// any other directory a target's `path` names.
fn outside_src(package: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(package).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            if !path.ends_with("src") {
                sources(&path, found);
            }
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            found.push(path);
        }
    }
}

/// How `source` starts the binary or names the library, if it does. The
/// patterns are split, so that this file does not match itself.
fn direct_use(source: &str) -> Option<&'static str> {
    let source = source.split_whitespace().collect::<Vec<_>>().join(" ");
    [
        concat!("CARGO_BIN_EXE", "_buildpool\""),
        concat!("buildpool", "::"),
        concat!("use ", "buildpool as "),
        concat!("use ", "buildpool;"),
        concat!("extern crate ", "buildpool"),
    ]
    .into_iter()
    .find(|pattern| source.contains(pattern))
}

/// Code outside the library's unit tests that started the binary itself, or
/// called the library in its own process, would run with the developer's AWS
/// access. This text search is a tripwire for the usual ways to write that, not
/// a proof that no code does it.
#[test]
fn integration_tests_start_buildpool_only_through_common() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    for package in std::fs::read_dir(crates).unwrap() {
        let package = package.unwrap().path();
        if package.is_dir() {
            outside_src(&package, &mut files);
        }
    }
    let common = crates.join("buildpool-cli/tests/common/mod.rs");
    assert!(files.contains(&common), "{files:?}");
    for file in files.iter().filter(|file| **file != common) {
        if let Some(name) = direct_use(&std::fs::read_to_string(file).unwrap()) {
            panic!(
                "{} contains `{name}`, which could reach AWS with the developer's credentials: \
                 start the binary with common::buildpool()",
                file.display()
            );
        }
    }
    // The text search cannot see doctests, so the library has none.
    let manifest = std::fs::read_to_string(crates.join("buildpool/Cargo.toml")).unwrap();
    let library = manifest
        .split("\n[")
        .find(|table| table.starts_with("lib]"));
    assert!(
        library.is_some_and(|table| table.lines().any(|line| line == "doctest = false")),
        "crates/buildpool/Cargo.toml must keep `doctest = false` under `[lib]`"
    );
}

#[test]
fn the_search_finds_each_way_to_name_the_library() {
    for (source, found) in [
        (concat!("buildpool", "::Config::load(path)"), true),
        (concat!("use ", "buildpool as pool;"), true),
        (concat!("use\n    ", "buildpool  as pool;"), true),
        (concat!("use ", "buildpool;"), true),
        (concat!("extern crate ", "buildpool;"), true),
        (concat!("env!(\"CARGO_BIN_EXE", "_buildpool\")"), true),
        ("common::buildpool().arg(\"status\")", false),
        ("// use buildpool to run this", false),
    ] {
        assert_eq!(direct_use(source).is_some(), found, "{source}");
    }
}

#[test]
fn the_search_covers_every_target_directory_but_src() {
    let package =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("layout-{}", std::process::id()));
    let outside = ["tests", "examples", "benches", "checks"];
    for directory in outside.iter().chain(&["src"]) {
        std::fs::create_dir_all(package.join(directory)).unwrap();
        std::fs::write(package.join(directory).join("target.rs"), "").unwrap();
    }
    let mut found = Vec::new();
    outside_src(&package, &mut found);
    std::fs::remove_dir_all(&package).unwrap();
    found.sort();
    let mut expected = outside.map(|directory| package.join(directory).join("target.rs"));
    expected.sort();
    assert_eq!(found, expected);
}
