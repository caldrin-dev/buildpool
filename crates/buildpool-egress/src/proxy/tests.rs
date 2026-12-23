use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use ed25519_dalek::SigningKey;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore};
use sha2::{Digest, Sha256};

use super::*;
use crate::{sign, unix_now};

const GLOBAL: IpAddr = IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1));

struct FakeResolver {
    answers: HashMap<&'static str, IpAddr>,
    lookups: Arc<AtomicUsize>,
}

impl Resolve for FakeResolver {
    async fn resolve(&self, host: &str) -> io::Result<Vec<IpAddr>> {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        Ok(vec![self.answers.get(host).copied().unwrap_or(GLOBAL)])
    }
}

/// Records the address it is asked for and connects to the loopback echo server instead.
struct FakeConnect {
    upstream: SocketAddr,
    dialed: Arc<Mutex<Vec<SocketAddr>>>,
}

impl Connect for FakeConnect {
    async fn connect(&self, addr: SocketAddr) -> io::Result<TcpStream> {
        self.dialed.lock().unwrap().push(addr);
        TcpStream::connect(self.upstream).await
    }
}

struct Harness {
    proxy: SocketAddr,
    key: SigningKey,
    lookups: Arc<AtomicUsize>,
    dialed: Arc<Mutex<Vec<SocketAddr>>>,
}

impl Harness {
    fn token(&self, hosts: &[&str]) -> String {
        self.token_expiring(hosts, unix_now().unwrap().as_secs() + 3600)
    }

    fn token_expiring(&self, hosts: &[&str], expires_at: u64) -> String {
        self.token_for(hosts, expires_at, None)
    }

    /// A token for example.com that only the proxy of `worker` may honour.
    fn token_bound_to(&self, worker: &str) -> String {
        let expires_at = unix_now().unwrap().as_secs() + 3600;
        self.token_for(&["example.com"], expires_at, Some(worker))
    }

    fn token_for(&self, hosts: &[&str], expires_at: u64, worker: Option<&str>) -> String {
        let claims = Claims {
            job: "job".into(),
            attempt: 1,
            hosts: hosts.iter().map(|host| (*host).to_owned()).collect(),
            expires_at,
            worker: worker.map(str::to_owned),
        };
        sign(&claims, &self.key)
    }

    fn nothing_dialed(&self) -> bool {
        self.dialed.lock().unwrap().is_empty()
    }

    /// Sends `request` and returns the answer, read to the close.
    async fn answer_to(&self, request: &[u8]) -> String {
        let mut stream = TcpStream::connect(self.proxy).await.unwrap();
        stream.write_all(request).await.unwrap();
        let mut answer = Vec::new();
        stream.read_to_end(&mut answer).await.unwrap();
        String::from_utf8(answer).unwrap()
    }

    /// The status of the answer to `request`.
    async fn status_of(&self, request: &[u8]) -> u16 {
        let answer = self.answer_to(request).await;
        answer.split(' ').nth(1).unwrap().parse().unwrap()
    }

    /// Opens a tunnel to `host` and returns the stream after the proxy's 200.
    async fn tunnel(&self, host: &str, token: &str) -> TcpStream {
        let mut stream = TcpStream::connect(self.proxy).await.unwrap();
        let head = connect_head(&format!("{host}:443"), Some(&basic(token)));
        stream.write_all(head.as_bytes()).await.unwrap();
        let mut answer = vec![0; CONNECT_OK.len()];
        stream.read_exact(&mut answer).await.unwrap();
        assert_eq!(answer, CONNECT_OK);
        stream
    }
}

async fn start(answers: &[(&'static str, IpAddr)]) -> Harness {
    start_with(answers, Limits::default(), unix_now).await
}

async fn start_with(answers: &[(&'static str, IpAddr)], limits: Limits, clock: Clock) -> Harness {
    start_on(Some("i-0123456789abcdef0"), answers, limits, clock).await
}

/// Starts the proxy of `worker`, or one that does not know its worker.
async fn start_on(
    worker: Option<&str>,
    answers: &[(&'static str, IpAddr)],
    limits: Limits,
    clock: Clock,
) -> Harness {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = upstream.accept().await {
            tokio::spawn(async move {
                let (mut read, mut write) = stream.into_split();
                tokio::io::copy(&mut read, &mut write).await.ok();
            });
        }
    });
    let key = SigningKey::from_bytes(&[9; 32]);
    let lookups = Arc::new(AtomicUsize::new(0));
    let dialed = Arc::new(Mutex::new(Vec::new()));
    let resolver = FakeResolver {
        answers: answers.iter().copied().collect(),
        lookups: Arc::clone(&lookups),
    };
    let connector = FakeConnect {
        upstream: upstream_addr,
        dialed: Arc::clone(&dialed),
    };
    let worker = worker.map(str::to_owned);
    let proxy = Proxy::new(
        key.verifying_key(),
        worker,
        resolver,
        connector,
        limits,
        clock,
    );
    let proxy = Arc::new(proxy.unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        proxy.serve(listener).await;
    });
    Harness {
        proxy: address,
        key,
        lookups,
        dialed,
    }
}

fn basic(token: &str) -> String {
    format!("Basic {}", STANDARD.encode(format!("{PROXY_USER}:{token}")))
}

fn connect_head(target: &str, authorization: Option<&str>) -> String {
    let auth = authorization.map_or_else(String::new, |value| {
        format!("Proxy-Authorization: {value}\r\n")
    });
    format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n{auth}\r\n")
}

/// The bytes a real TLS client sends first, for server name `sni`.
fn client_hello(sni: &str) -> Vec<u8> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(RootCertStore::empty())
        .with_no_client_auth();
    let name = ServerName::try_from(sni.to_owned()).unwrap();
    let mut connection = ClientConnection::new(Arc::new(config), name).unwrap();
    let mut bytes = Vec::new();
    connection.write_tls(&mut bytes).unwrap();
    bytes
}

#[tokio::test]
async fn a_valid_token_reaches_its_host() {
    let harness = start(&[]).await;
    let token = harness.token(&["example.com"]);
    let mut stream = harness.tunnel("example.com", &token).await;
    let hello = client_hello("example.com");
    stream.write_all(&hello).await.unwrap();
    let mut echoed = vec![0; hello.len()];
    stream.read_exact(&mut echoed).await.unwrap();
    assert_eq!(echoed, hello, "the upstream saw the hello unchanged");
}

#[tokio::test]
async fn the_proxy_connects_to_the_vetted_address_without_a_second_lookup() {
    let harness = start(&[]).await;
    let token = harness.token(&["example.com"]);
    let mut stream = harness.tunnel("example.com", &token).await;
    stream
        .write_all(&client_hello("example.com"))
        .await
        .unwrap();
    stream.read_u8().await.unwrap();
    assert_eq!(harness.lookups.load(Ordering::SeqCst), 1);
    assert_eq!(
        *harness.dialed.lock().unwrap(),
        vec![SocketAddr::new(GLOBAL, 443)]
    );
}

#[tokio::test]
async fn a_bound_token_works_only_on_its_own_worker() {
    let harness = start(&[]).await;
    let own = harness.token_bound_to("i-0123456789abcdef0");
    harness.tunnel("example.com", &own).await;
    let other = harness.token_bound_to("i-0fedcba9876543210");
    let head = connect_head("example.com:443", Some(&basic(&other)));
    let answer = harness.answer_to(head.as_bytes()).await;
    assert!(
        answer.starts_with("HTTP/1.1 403 Token Is For Another Worker\r\n"),
        "{answer}"
    );
    assert_eq!(harness.lookups.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_proxy_that_does_not_know_its_worker_refuses_bound_tokens_only() {
    let harness = start_on(None, &[], Limits::default(), unix_now).await;
    let bound = harness.token_bound_to("i-0123456789abcdef0");
    let head = connect_head("example.com:443", Some(&basic(&bound)));
    let answer = harness.answer_to(head.as_bytes()).await;
    assert!(
        answer.starts_with("HTTP/1.1 403 ") && answer.contains("Does Not Know Its Own"),
        "{answer}"
    );
    assert!(harness.nothing_dialed());
    // A token of an older controller, or of a job a controller runs itself.
    let unbound = harness.token(&["example.com"]);
    harness.tunnel("example.com", &unbound).await;
}

#[tokio::test]
async fn a_host_not_in_the_token_is_refused() {
    let harness = start(&[]).await;
    let token = harness.token(&["example.com"]);
    let head = connect_head("other.example.com:443", Some(&basic(&token)));
    assert_eq!(harness.status_of(head.as_bytes()).await, 403);
    assert!(harness.nothing_dialed());
}

#[tokio::test]
async fn an_expired_token_is_refused() {
    let harness = start(&[]).await;
    let token = harness.token_expiring(&["example.com"], 1);
    let head = connect_head("example.com:443", Some(&basic(&token)));
    assert_eq!(harness.status_of(head.as_bytes()).await, 407);
    assert!(harness.nothing_dialed());
}

#[tokio::test]
async fn a_tampered_token_is_refused() {
    let harness = start(&[]).await;
    let allowed = harness.token(&["example.com"]);
    let wider = harness.token(&["example.com", "evil.example.com"]);
    // The claims of one token under the signature of another.
    let forged = format!(
        "{}.{}",
        wider.split_once('.').unwrap().0,
        allowed.split_once('.').unwrap().1
    );
    let head = connect_head("evil.example.com:443", Some(&basic(&forged)));
    assert_eq!(harness.status_of(head.as_bytes()).await, 407);
    assert!(harness.nothing_dialed());
}

#[tokio::test]
async fn a_proxy_authorization_other_than_basic_buildpool_is_refused() {
    let harness = start(&[]).await;
    let token = harness.token(&["example.com"]);
    let other_user = format!("Basic {}", STANDARD.encode(format!("someone:{token}")));
    let cases = [
        connect_head("example.com:443", None),
        connect_head("example.com:443", Some(&format!("Bearer {token}"))),
        connect_head("example.com:443", Some(&other_user)),
        connect_head("example.com:443", Some("Basic !!not-base64!!")),
    ];
    for head in cases {
        assert_eq!(harness.status_of(head.as_bytes()).await, 407, "{head}");
    }
    assert!(harness.nothing_dialed());
}

#[tokio::test]
async fn a_port_other_than_443_is_refused() {
    let harness = start(&[]).await;
    let token = harness.token(&["example.com"]);
    let head = connect_head("example.com:8443", Some(&basic(&token)));
    assert_eq!(harness.status_of(head.as_bytes()).await, 403);
    assert!(harness.nothing_dialed());
}

#[tokio::test]
async fn a_host_resolving_to_a_private_or_metadata_address_is_refused() {
    let metadata = IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254));
    let private = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5));
    let harness = start(&[
        ("metadata.example", metadata),
        ("internal.example", private),
    ])
    .await;
    let token = harness.token(&["metadata.example", "internal.example"]);
    for host in ["metadata.example", "internal.example"] {
        let head = connect_head(&format!("{host}:443"), Some(&basic(&token)));
        assert_eq!(harness.status_of(head.as_bytes()).await, 403, "{host}");
    }
    assert!(harness.nothing_dialed());
}

#[tokio::test]
async fn an_sni_other_than_the_host_is_refused() {
    let harness = start(&[]).await;
    let token = harness.token(&["example.com"]);
    let mut stream = harness.tunnel("example.com", &token).await;
    stream
        .write_all(&client_hello("other.example.com"))
        .await
        .unwrap();
    let mut rest = Vec::new();
    stream.read_to_end(&mut rest).await.unwrap();
    assert!(rest.is_empty(), "the proxy closes without forwarding");
    assert!(harness.nothing_dialed());
}

#[tokio::test]
async fn a_request_other_than_connect_or_attest_is_refused() {
    let harness = start(&[]).await;
    for request in [
        "GET /other HTTP/1.1\r\n\r\n",
        "POST /attest HTTP/1.1\r\n\r\n",
        "GET http://example.com/ HTTP/1.1\r\n\r\n",
    ] {
        assert_eq!(
            harness.status_of(request.as_bytes()).await,
            405,
            "{request}"
        );
    }
    assert!(harness.nothing_dialed());
}

#[tokio::test]
async fn an_oversized_request_head_is_refused() {
    let harness = start(&[]).await;
    let prefix = b"CONNECT example.com:443 HTTP/1.1\r\nX-Pad: ";
    let mut request = prefix.to_vec();
    request.resize(HEAD_LIMIT, b'a');
    assert_eq!(harness.status_of(&request).await, 431);
    assert!(harness.nothing_dialed());
}

#[tokio::test]
async fn a_token_for_32_hosts_of_2_kib_fits_the_request_head() {
    let hosts: Vec<String> = (0..32)
        .map(|i| format!("{}{i:02}.example.com", "x".repeat(50)))
        .collect();
    assert_eq!(hosts.iter().map(String::len).sum::<usize>(), 2048);
    let harness = start(&[]).await;
    let names: Vec<&str> = hosts.iter().map(String::as_str).collect();
    let token = harness.token(&names);
    let last = names.last().unwrap();
    let head = connect_head(&format!("{last}:443"), Some(&basic(&token)));
    assert!(
        head.len() > 4000 && head.len() < HEAD_LIMIT,
        "head is {} bytes",
        head.len()
    );
    let mut stream = harness.tunnel(last, &token).await;
    let hello = client_hello(last);
    stream.write_all(&hello).await.unwrap();
    let mut echoed = vec![0; hello.len()];
    stream.read_exact(&mut echoed).await.unwrap();
    assert_eq!(echoed, hello);
}

/// A test must fail, not hang, when the proxy never closes.
const WAIT: Duration = Duration::from_secs(5);

/// 1000.95 s after the epoch: a token expiring at 1001 has 50 ms left.
fn clock_50_ms_before_1001() -> Option<Duration> {
    Some(Duration::from_millis(1_000_950))
}

fn unreadable_clock() -> Option<Duration> {
    None
}

#[tokio::test]
async fn a_pipelined_connect_and_client_hello_tunnel_intact() {
    let harness = start(&[]).await;
    let token = harness.token(&["example.com"]);
    let hello = client_hello("example.com");
    let mut request = connect_head("example.com:443", Some(&basic(&token))).into_bytes();
    request.extend_from_slice(&hello);
    let mut stream = TcpStream::connect(harness.proxy).await.unwrap();
    stream.write_all(&request).await.unwrap();
    let mut answer = vec![0; CONNECT_OK.len()];
    stream.read_exact(&mut answer).await.unwrap();
    assert_eq!(answer, CONNECT_OK);
    let mut echoed = vec![0; hello.len()];
    stream.read_exact(&mut echoed).await.unwrap();
    assert_eq!(echoed, hello, "the hello sent with the head arrived intact");
}

#[tokio::test]
async fn a_silent_client_is_closed_at_the_read_timeout() {
    let limits = Limits {
        read_timeout: Duration::from_millis(50),
        ..Limits::default()
    };
    let harness = start_with(&[], limits, unix_now).await;
    let mut stream = TcpStream::connect(harness.proxy).await.unwrap();
    let mut answer = Vec::new();
    timeout(WAIT, stream.read_to_end(&mut answer))
        .await
        .expect("the proxy closed the connection")
        .unwrap();
    assert!(harness.nothing_dialed());
}

#[tokio::test]
async fn a_peer_over_its_connection_cap_is_refused() {
    let limits = Limits {
        max_per_peer: 1,
        ..Limits::default()
    };
    let harness = start_with(&[], limits, unix_now).await;
    // Accepted in order: the first holds the peer's only place by staying silent.
    let _first = TcpStream::connect(harness.proxy).await.unwrap();
    let mut second = TcpStream::connect(harness.proxy).await.unwrap();
    let mut answer = Vec::new();
    timeout(WAIT, second.read_to_end(&mut answer))
        .await
        .expect("the proxy closed the second connection")
        .unwrap();
    assert!(answer.is_empty(), "closed unanswered");
}

#[tokio::test]
async fn a_connection_over_the_total_cap_is_refused() {
    let limits = Limits {
        max_connections: 1,
        ..Limits::default()
    };
    let harness = start_with(&[], limits, unix_now).await;
    let _first = TcpStream::connect(harness.proxy).await.unwrap();
    let mut second = TcpStream::connect(harness.proxy).await.unwrap();
    let mut answer = Vec::new();
    timeout(WAIT, second.read_to_end(&mut answer))
        .await
        .expect("the proxy closed the second connection")
        .unwrap();
    assert!(answer.is_empty(), "closed unanswered");
}

#[tokio::test]
async fn a_slot_is_reusable_after_its_tunnel_closes() {
    let limits = Limits {
        max_connections: 1,
        ..Limits::default()
    };
    let harness = start_with(&[], limits, unix_now).await;
    let token = harness.token(&["example.com"]);
    drop(harness.tunnel("example.com", &token).await);
    // The proxy frees the slot when it sees the close, so retry until it has: a refused
    // connection is closed unanswered.
    let head = connect_head("example.com:443", Some(&basic(&token)));
    let admitted = timeout(WAIT, async {
        loop {
            let mut stream = TcpStream::connect(harness.proxy).await.unwrap();
            // A refused connection may already be reset: a failed write is a retry too.
            if stream.write_all(head.as_bytes()).await.is_ok() {
                let mut answer = vec![0; CONNECT_OK.len()];
                if stream.read_exact(&mut answer).await.is_ok() {
                    return answer;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the freed slot admitted a new tunnel");
    assert_eq!(admitted, CONNECT_OK);
}

#[tokio::test]
async fn a_tunnel_closes_when_its_token_expires() {
    let harness = start_with(&[], Limits::default(), clock_50_ms_before_1001).await;
    let token = harness.token_expiring(&["example.com"], 1001);
    let mut stream = harness.tunnel("example.com", &token).await;
    let hello = client_hello("example.com");
    stream.write_all(&hello).await.unwrap();
    let mut echoed = vec![0; hello.len()];
    stream.read_exact(&mut echoed).await.unwrap();
    let mut rest = Vec::new();
    timeout(WAIT, stream.read_to_end(&mut rest))
        .await
        .expect("the proxy closed the tunnel at the deadline")
        .unwrap();
    assert!(rest.is_empty());
}

#[tokio::test]
async fn an_unreadable_clock_refuses_every_token() {
    let harness = start_with(&[], Limits::default(), unreadable_clock).await;
    let token = harness.token(&["example.com"]);
    let head = connect_head("example.com:443", Some(&basic(&token)));
    assert_eq!(harness.status_of(head.as_bytes()).await, 407);
    assert!(harness.nothing_dialed());
}

#[tokio::test]
async fn attest_returns_the_key_fingerprint() {
    let harness = start(&[]).await;
    let mut stream = TcpStream::connect(harness.proxy).await.unwrap();
    stream
        .write_all(b"GET /attest HTTP/1.1\r\nHost: proxy\r\n\r\n")
        .await
        .unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.unwrap();
    let text = String::from_utf8(answer).unwrap();
    assert!(text.starts_with("HTTP/1.1 200 "), "{text}");
    // The SPKI DER of an Ed25519 key, built by hand: the fixed 12-byte header, then the key.
    let mut der = vec![
        0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
    ];
    der.extend_from_slice(harness.key.verifying_key().as_bytes());
    let expected: String = Sha256::digest(&der)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(text.rsplit("\r\n\r\n").next().unwrap(), expected);
}
