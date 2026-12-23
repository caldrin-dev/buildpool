//! A scripted controller, and what a user of a command sees and does meanwhile.
use socket2::{Domain, Socket, Type};
use std::{
    io::{BufRead, BufReader, Lines, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    process::{Child, Command},
    sync::mpsc::{Receiver, Sender, TryRecvError},
    thread,
};

/// How a controller treats one request.
pub enum Answer {
    Json(&'static str),
    /// JSON for this request, such as `GET /v1/jobs/5`, which must be the next
    /// one. `{key}` is the key of the last submission.
    At(&'static str, &'static str),
    /// A 4xx status.
    Refused(&'static str),
    Broken,
    Lost,
    /// Loses every request until the test drops the sender. The request that
    /// arrives next gets the next answer.
    Away(Receiver<()>),
    /// Hands the request, once it has arrived, to the test, which answers it
    /// with [`reply`] or leaves it open.
    Open(Sender<TcpStream>),
}

#[derive(Debug, Default, PartialEq)]
struct Request {
    /// The method and the path.
    line: String,
    idempotency_key: Option<String>,
    body: Vec<u8>,
}

fn read_request(stream: &TcpStream) -> Request {
    let mut stream = BufReader::new(stream);
    let mut first = String::new();
    stream.read_line(&mut first).unwrap();
    let (line, _version) = first.rsplit_once(' ').unwrap();
    let mut request = Request {
        line: line.to_owned(),
        ..Request::default()
    };
    loop {
        let mut line = String::new();
        stream.read_line(&mut line).unwrap();
        let line = line.trim().to_ascii_lowercase();
        if let Some(value) = line.strip_prefix("content-length:") {
            request.body.resize(value.trim().parse().unwrap(), 0);
        }
        if let Some(value) = line.strip_prefix("idempotency-key:") {
            request.idempotency_key = Some(value.trim().to_owned());
        }
        if line.is_empty() {
            break;
        }
    }
    stream.read_exact(&mut request.body).unwrap();
    request
}

/// Accepts the next request. One like the request before it repeats that one,
/// so it has the same key and content. A submission has a key.
fn accept(listener: &TcpListener, last: &mut Request) -> TcpStream {
    let (stream, _) = listener.accept().unwrap();
    let request = read_request(&stream);
    if request.line == last.line {
        assert_eq!(request, *last);
    }
    let keyed = request.line.starts_with("POST /v1/submissions/");
    assert_eq!(request.idempotency_key.is_some(), keyed, "{request:?}");
    *last = request;
    stream
}

/// A listener on a port that stays its own. The second socket never listens, so
/// connections are refused once the listener is dropped, but as long as it is
/// open the system gives the port to nobody else.
fn listen() -> (TcpListener, Socket) {
    let bind = |address: SocketAddr| {
        let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        // Two sockets share a port only if both ask for that.
        socket.set_reuse_port(true).unwrap();
        socket.bind(&address.into()).unwrap();
        socket
    };
    let port = bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
    let listener = bind(port.local_addr().unwrap().as_socket().unwrap());
    listener.listen(128).unwrap();
    (listener.into(), port)
}

/// A controller that gives one answer per connection, and then is gone. Its
/// port is not used again before the test process ends: a client that still
/// asks for this controller would reach the one of another test.
pub fn controller(answers: Vec<Answer>) -> String {
    let (listener, port) = listen();
    std::mem::forget(port);
    let url = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        let mut kept = None;
        let mut request = Request::default();
        let mut key = String::new();
        for answer in answers {
            let kept_stream = kept.take();
            let mut stream = kept_stream.unwrap_or_else(|| accept(&listener, &mut request));
            if let Some(sent) = &request.idempotency_key {
                key.clone_from(sent);
            }
            let (status, body) = match answer {
                Answer::Json(body) => ("200 OK", body),
                Answer::At(expected, body) => {
                    assert_eq!(request.line, expected.replace("{key}", &key));
                    ("200 OK", body)
                }
                Answer::Refused(status) => (status, ""),
                Answer::Broken => ("500 Internal Server Error", ""),
                Answer::Lost => continue,
                Answer::Away(back) => {
                    while back.try_recv() == Err(TryRecvError::Empty) {
                        drop(stream);
                        stream = accept(&listener, &mut request);
                    }
                    kept = Some(stream);
                    continue;
                }
                Answer::Open(arrived) => {
                    arrived.send(stream).unwrap();
                    continue;
                }
            };
            reply(stream, status, body);
        }
    });
    url
}

pub fn reply(mut stream: TcpStream, status: &str, body: &str) {
    let size = body.len();
    let reply = format!(
        "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: application/json\r\n\
         Content-Length: {size}\r\n\r\n{body}"
    );
    stream.write_all(reply.as_bytes()).unwrap();
}

/// Reads lines into `seen` until one contains `expected`.
pub fn read_until(lines: &mut Lines<BufReader<impl Read>>, expected: &str, seen: &mut Vec<String>) {
    while !seen.last().is_some_and(|line| line.contains(expected)) {
        let line = lines.next();
        let line = line.unwrap_or_else(|| panic!("no {expected:?} in {seen:?}"));
        seen.push(line.unwrap());
    }
}

pub fn interrupt(child: &Child) {
    let sent = Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
}
