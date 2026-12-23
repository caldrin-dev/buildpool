//! The CONNECT-only egress proxy.
//!
//! Everything a client sends is untrusted: reads are bounded in size and time, a refusal says why
//! in a fixed string, and neither the token nor the key reaches a log or an error text.

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ed25519_dalek::VerifyingKey;
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};

use crate::caps::{PeerCounts, RefusalLog, enable_keepalive, peer_key};
use crate::hello::read_client_hello;
use crate::{Claims, fingerprint, is_global, verify};

/// The largest request head the proxy reads.
const HEAD_LIMIT: usize = 8 * 1024;
const MAX_HEADERS: usize = 64;
/// Addresses tried per tunnel, in the resolver's order.
const MAX_ADDRESSES: usize = 4;
/// The only user name a `Proxy-Authorization` may carry; the password is the token.
const PROXY_USER: &str = "buildpool";
/// What the proxy answers once a tunnel is allowed.
pub const CONNECT_OK: &[u8] = b"HTTP/1.1 200 Connection Established\r\n\r\n";

/// Bounds on what one client and the whole proxy may use.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Time to read the request head, and separately the ClientHello.
    pub read_timeout: Duration,
    /// Time to resolve the host, and separately to connect to each address.
    pub upstream_timeout: Duration,
    /// Connections served at once; the next one is closed unanswered.
    pub max_connections: usize,
    /// Connections served at once for one peer address; the next one is closed unanswered.
    pub max_per_peer: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            read_timeout: Duration::from_secs(10),
            upstream_timeout: Duration::from_secs(10),
            max_connections: 256,
            max_per_peer: 64,
        }
    }
}

/// Reads the time since the Unix epoch, or `None` when it cannot be read. Injected so tests can
/// fix it.
pub type Clock = fn() -> Option<Duration>;

/// Turns a host name into addresses. A trait so tests need no DNS.
pub trait Resolve: Send + Sync + 'static {
    fn resolve(&self, host: &str) -> impl Future<Output = io::Result<Vec<IpAddr>>> + Send;
}

/// Opens the upstream connection to an address the proxy has already vetted.
pub trait Connect: Send + Sync + 'static {
    fn connect(&self, addr: SocketAddr) -> impl Future<Output = io::Result<TcpStream>> + Send;
}

/// The system resolver.
pub struct SystemResolver;

impl Resolve for SystemResolver {
    async fn resolve(&self, host: &str) -> io::Result<Vec<IpAddr>> {
        let found = tokio::net::lookup_host((host, 443)).await?;
        Ok(found.map(|addr| addr.ip()).collect())
    }
}

/// Plain TCP, with keepalive on the upstream socket.
pub struct TcpConnector;

impl Connect for TcpConnector {
    async fn connect(&self, addr: SocketAddr) -> io::Result<TcpStream> {
        let stream = TcpStream::connect(addr).await?;
        enable_keepalive(&stream);
        Ok(stream)
    }
}

/// A refusal answered with an HTTP status. The reason is a fixed string, never client input.
#[derive(Debug, Clone, Copy)]
struct Reject {
    status: u16,
    reason: &'static str,
}

const BAD_REQUEST: Reject = Reject {
    status: 400,
    reason: "Bad Request",
};
const PROXY_AUTH_REQUIRED: Reject = Reject {
    status: 407,
    reason: "Proxy Authentication Required",
};
const FORBIDDEN: Reject = Reject {
    status: 403,
    reason: "Forbidden",
};
const OTHER_WORKER: Reject = Reject {
    status: 403,
    reason: "Token Is For Another Worker",
};
const UNKNOWN_WORKER: Reject = Reject {
    status: 403,
    reason: "Token Is For One Worker And This Proxy Does Not Know Its Own",
};
const METHOD_NOT_ALLOWED: Reject = Reject {
    status: 405,
    reason: "Method Not Allowed",
};
const HEAD_TOO_LARGE: Reject = Reject {
    status: 431,
    reason: "Request Header Fields Too Large",
};
const BAD_GATEWAY: Reject = Reject {
    status: 502,
    reason: "Bad Gateway",
};

/// The parts of a request head the proxy looks at.
struct Head {
    len: usize,
    method: String,
    target: String,
    proxy_authorization: Vec<String>,
}

/// What the request head asked for, once the proxy has agreed to it.
enum Admitted {
    Attested,
    Tunnel {
        host: String,
        addrs: Vec<SocketAddr>,
        early: Vec<u8>,
        /// The token's `expires_at`: the tunnel ends then.
        expires_at: u64,
    },
}

/// The proxy: a verifying key, a resolver, a connector and a clock.
pub struct Proxy<R, C> {
    key: VerifyingKey,
    /// The key's fingerprint, computed once at startup: what `GET /attest` answers.
    attest: String,
    /// The EC2 instance ID of the worker this proxy runs on, when it knows it.
    worker: Option<String>,
    resolver: R,
    connector: C,
    limits: Limits,
    clock: Clock,
}

impl<R: Resolve, C: Connect> Proxy<R, C> {
    /// Without a `worker`, its own EC2 instance ID, the proxy refuses every token bound to one.
    ///
    /// # Errors
    ///
    /// The SPKI error when the key's fingerprint cannot be computed, so the proxy refuses to
    /// start instead of failing on a request.
    pub fn new(
        key: VerifyingKey,
        worker: Option<String>,
        resolver: R,
        connector: C,
        limits: Limits,
        clock: Clock,
    ) -> Result<Self, ed25519_dalek::pkcs8::spki::Error> {
        let attest = fingerprint(&key)?;
        Ok(Self {
            key,
            attest,
            worker,
            resolver,
            connector,
            limits,
            clock,
        })
    }

    /// Accepts connections for good, each on its own task, at most `max_connections` at once and
    /// `max_per_peer` for one peer address. A connection over either cap is closed at once.
    pub async fn serve(self: Arc<Self>, listener: TcpListener) -> Infallible {
        let permits = Arc::new(Semaphore::new(self.limits.max_connections));
        let peers = Arc::new(PeerCounts::default());
        let peer_log = RefusalLog::new();
        let total_log = RefusalLog::new();
        let accept_log = RefusalLog::new();
        loop {
            let (stream, peer) = match listener.accept().await {
                Ok(accepted) => accepted,
                Err(error) => {
                    // Usually out of file descriptors: back off instead of spinning.
                    if accept_log.due() {
                        eprintln!("buildpool-egress: accept failed: {}", error.kind());
                    }
                    sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            let key = peer_key(peer.ip());
            let Some(peer_guard) = peers.enter(key, self.limits.max_per_peer) else {
                if peer_log.due() {
                    eprintln!(
                        "buildpool-egress: refused a connection: {key} has {} open",
                        self.limits.max_per_peer
                    );
                }
                continue;
            };
            let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                if total_log.due() {
                    eprintln!(
                        "buildpool-egress: refused a connection: {} open in all",
                        self.limits.max_connections
                    );
                }
                continue;
            };
            enable_keepalive(&stream);
            let proxy = Arc::clone(&self);
            tokio::spawn(async move {
                proxy.handle(stream).await;
                drop(permit);
                drop(peer_guard);
            });
        }
    }

    /// The expiry of a token as a time left from now; `None` when the clock cannot be read.
    fn remaining(&self, expires_at: u64) -> Option<Duration> {
        let now = (self.clock)()?;
        Some(Duration::from_secs(expires_at).saturating_sub(now))
    }

    async fn handle(&self, mut client: TcpStream) {
        match self.admit(&mut client).await {
            Ok(Admitted::Attested) => {}
            Ok(Admitted::Tunnel {
                host,
                addrs,
                early,
                expires_at,
            }) => {
                if let Err(reason) = self.tunnel(client, &host, &addrs, early, expires_at).await {
                    eprintln!("buildpool-egress: tunnel closed: {reason}");
                }
            }
            Err(reject) => {
                eprintln!(
                    "buildpool-egress: refused {} {}",
                    reject.status, reject.reason
                );
                respond(&mut client, reject.status, reject.reason, "").await;
            }
        }
    }

    /// Reads the request head and decides: answer `/attest`, open a tunnel, or refuse.
    async fn admit(&self, client: &mut TcpStream) -> Result<Admitted, Reject> {
        let (buf, head) = timeout(self.limits.read_timeout, read_head(client))
            .await
            .map_err(|_| BAD_REQUEST)??;
        match (head.method.as_str(), head.target.as_str()) {
            ("GET", "/attest") => {
                respond(client, 200, "OK", &self.attest).await;
                Ok(Admitted::Attested)
            }
            ("CONNECT", target) => {
                let claims = self.authenticate(&head)?;
                let (host, port) = target.rsplit_once(':').ok_or(BAD_REQUEST)?;
                if port != "443" || !claims.allows(host) {
                    return Err(FORBIDDEN);
                }
                let addrs = self.vet(host).await?;
                client
                    .write_all(CONNECT_OK)
                    .await
                    .map_err(|_| BAD_GATEWAY)?;
                let early = buf.get(head.len..).unwrap_or_default().to_vec();
                Ok(Admitted::Tunnel {
                    host: host.to_owned(),
                    addrs,
                    early,
                    expires_at: claims.expires_at,
                })
            }
            _ => Err(METHOD_NOT_ALLOWED),
        }
    }

    /// `Proxy-Authorization: Basic base64("buildpool:<token>")` with a token that verifies and is
    /// not bound to another worker.
    fn authenticate(&self, head: &Head) -> Result<Claims, Reject> {
        let [value] = head.proxy_authorization.as_slice() else {
            return Err(PROXY_AUTH_REQUIRED);
        };
        let (scheme, encoded) = value.split_once(' ').ok_or(PROXY_AUTH_REQUIRED)?;
        if !scheme.eq_ignore_ascii_case("basic") {
            return Err(PROXY_AUTH_REQUIRED);
        }
        let decoded = STANDARD
            .decode(encoded.trim())
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .ok_or(PROXY_AUTH_REQUIRED)?;
        let (user, token) = decoded.split_once(':').ok_or(PROXY_AUTH_REQUIRED)?;
        if user != PROXY_USER {
            return Err(PROXY_AUTH_REQUIRED);
        }
        // An unreadable clock refuses every token: fail closed.
        let now = (self.clock)().ok_or(PROXY_AUTH_REQUIRED)?;
        let claims = verify(token, &self.key, now.as_secs()).map_err(|_| PROXY_AUTH_REQUIRED)?;
        // Controllers that predate the claim, and jobs a controller runs itself, name no worker.
        match (&claims.worker, &self.worker) {
            (None, _) => Ok(claims),
            (Some(bound), Some(own)) if bound == own => Ok(claims),
            (Some(_), Some(_)) => Err(OTHER_WORKER),
            (Some(_), None) => Err(UNKNOWN_WORKER),
        }
    }

    /// Resolves `host` and returns its addresses at port 443, or refuses if any is not global.
    async fn vet(&self, host: &str) -> Result<Vec<SocketAddr>, Reject> {
        let ips = timeout(self.limits.upstream_timeout, self.resolver.resolve(host))
            .await
            .map_err(|_| BAD_GATEWAY)?
            .map_err(|_| BAD_GATEWAY)?;
        if ips.is_empty() {
            return Err(BAD_GATEWAY);
        }
        if !ips.iter().all(|ip| is_global(*ip)) {
            return Err(FORBIDDEN);
        }
        Ok(ips
            .into_iter()
            .take(MAX_ADDRESSES)
            .map(|ip| SocketAddr::new(ip, 443))
            .collect())
    }

    /// After the 200: check the ClientHello names the host, connect to a vetted address and copy
    /// until either side closes or the token expires, whichever is first.
    async fn tunnel(
        &self,
        mut client: TcpStream,
        host: &str,
        addrs: &[SocketAddr],
        early: Vec<u8>,
        expires_at: u64,
    ) -> Result<(), &'static str> {
        let (hello, sni) = timeout(
            self.limits.read_timeout,
            read_client_hello(&mut client, early),
        )
        .await
        .map_err(|_| "no client hello in time")??;
        if sni.as_deref() != Some(host) {
            return Err("server name does not match the host");
        }
        let mut upstream = self.dial(addrs).await.ok_or("no address connected")?;
        upstream
            .write_all(&hello)
            .await
            .map_err(|_| "upstream write failed")?;
        let lifetime = self.remaining(expires_at).ok_or("clock unreadable")?;
        // The tunnel ends when either side closes or at the deadline, which drops both sockets.
        // How it ends is not an error worth a log line.
        timeout(lifetime, copy_bidirectional(&mut client, &mut upstream))
            .await
            .ok();
        Ok(())
    }

    async fn dial(&self, addrs: &[SocketAddr]) -> Option<TcpStream> {
        for addr in addrs {
            let attempt = timeout(self.limits.upstream_timeout, self.connector.connect(*addr));
            if let Ok(Ok(stream)) = attempt.await {
                return Some(stream);
            }
        }
        None
    }
}

/// Reads until the head is complete: at most [`HEAD_LIMIT`] bytes, never more.
async fn read_head(client: &mut TcpStream) -> Result<(Vec<u8>, Head), Reject> {
    let mut buf: Vec<u8> = Vec::with_capacity(HEAD_LIMIT);
    loop {
        if let Some(head) = parse_head(&buf)? {
            return Ok((buf, head));
        }
        let room = HEAD_LIMIT.saturating_sub(buf.len());
        if room == 0 {
            return Err(HEAD_TOO_LARGE);
        }
        let room = u64::try_from(room).unwrap_or(0);
        let read = (&mut *client).take(room).read_buf(&mut buf).await;
        if read.map_err(|_| BAD_REQUEST)? == 0 {
            return Err(BAD_REQUEST);
        }
    }
}

fn parse_head(buf: &[u8]) -> Result<Option<Head>, Reject> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut request = httparse::Request::new(&mut headers);
    match request.parse(buf) {
        Ok(httparse::Status::Complete(len)) => {
            let (Some(method), Some(target)) = (request.method, request.path) else {
                return Err(BAD_REQUEST);
            };
            let proxy_authorization = request
                .headers
                .iter()
                .filter(|header| header.name.eq_ignore_ascii_case("proxy-authorization"))
                .map(|header| std::str::from_utf8(header.value).map(str::to_owned))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| BAD_REQUEST)?;
            Ok(Some(Head {
                len,
                method: method.to_owned(),
                target: target.to_owned(),
                proxy_authorization,
            }))
        }
        Ok(httparse::Status::Partial) => Ok(None),
        Err(httparse::Error::TooManyHeaders) => Err(HEAD_TOO_LARGE),
        Err(_) => Err(BAD_REQUEST),
    }
}

/// Writes a complete response and closes. A failed write only means the client is gone.
async fn respond(client: &mut TcpStream, status: u16, reason: &str, body: &str) {
    let challenge = if status == 407 {
        "Proxy-Authenticate: Basic realm=\"buildpool\"\r\n"
    } else {
        ""
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nConnection: close\r\n{challenge}Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    client.write_all(response.as_bytes()).await.ok();
    client.shutdown().await.ok();
}

#[cfg(test)]
mod tests;
