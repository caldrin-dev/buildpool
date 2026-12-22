//! A scripted controller, and what a user of a command sees and does meanwhile.
use std::{
    io::{BufRead, BufReader, Lines, Read, Write},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    sync::mpsc::{Receiver, TryRecvError},
    thread,
};

/// How a controller treats one request.
pub enum Answer {
    Json(&'static str),
    /// JSON for a request with this path, which must be the next one.
    At(&'static str, &'static str),
    Unknown,
    Broken,
    Lost,
    /// Loses every request until the test drops the sender. The request that
    /// arrives next gets the next answer.
    Away(Receiver<()>),
}

/// Reads one request and returns its path.
fn read_request(stream: &TcpStream) -> String {
    let mut request = BufReader::new(stream);
    let mut first = String::new();
    request.read_line(&mut first).unwrap();
    let mut length = 0;
    loop {
        let mut line = String::new();
        request.read_line(&mut line).unwrap();
        let line = line.trim().to_ascii_lowercase();
        if let Some(value) = line.strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
        if line.is_empty() {
            break;
        }
    }
    request.read_exact(&mut vec![0; length]).unwrap();
    first.split(' ').nth(1).unwrap_or_default().to_owned()
}

/// A controller that gives one answer per connection, and then is gone.
pub fn controller(answers: Vec<Answer>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        let mut kept = None;
        for answer in answers {
            let (stream, path) = kept.take().unwrap_or_else(|| {
                let (stream, _) = listener.accept().unwrap();
                let path = read_request(&stream);
                (stream, path)
            });
            let (status, body) = match answer {
                Answer::Json(body) => ("200 OK", body),
                Answer::At(expected, body) => {
                    assert_eq!(path, expected);
                    ("200 OK", body)
                }
                Answer::Unknown => ("404 Not Found", ""),
                Answer::Broken => ("500 Internal Server Error", ""),
                Answer::Lost => continue,
                Answer::Away(back) => {
                    let mut request = (stream, path);
                    while back.try_recv() == Err(TryRecvError::Empty) {
                        drop(request);
                        let (stream, _) = listener.accept().unwrap();
                        let path = read_request(&stream);
                        request = (stream, path);
                    }
                    kept = Some(request);
                    continue;
                }
            };
            let size = body.len();
            let reply = format!(
                "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: application/json\r\n\
                 Content-Length: {size}\r\n\r\n{body}"
            );
            (&stream).write_all(reply.as_bytes()).unwrap();
        }
    });
    url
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
