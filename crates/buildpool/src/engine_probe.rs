//! Asks whether a Dagger engine is serving, without opening a session.
//!
//! A successful connect proves little. An SSH forward and a Tailscale TCP
//! forward accept every connection and close it only once the far end refuses,
//! and a hung guest leaves it open and silent. The probe therefore speaks the
//! engine's own protocol. The engine serves gRPC over cleartext HTTP/2, so the
//! probe sends the client preface with an empty SETTINGS frame and accepts the
//! engine only when the server's SETTINGS frame comes back in time.
use std::{
    fmt,
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::timeout,
};

/// The HTTP/2 client connection preface followed by an empty SETTINGS frame.
const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";
const SETTINGS: u8 = 0x04;
const ACK: u8 = 0x01;

/// Why no engine is serving.
#[derive(Debug)]
pub(crate) struct Silence {
    /// The far end itself turned the connection away. Otherwise nothing came
    /// back, which a fault on this side of the network can cause as well.
    pub(crate) refused: bool,
    why: String,
}

impl fmt::Display for Silence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.why)
    }
}

/// Opens one HTTP/2 connection and closes it once the server's first frame
/// shows that an engine is serving. The error says why it is not. `limit`
/// covers the connect and the answer.
pub(crate) async fn probe<S: AsyncRead + AsyncWrite + Unpin>(
    connect: impl Future<Output = io::Result<S>>,
    limit: Duration,
) -> Result<(), Silence> {
    let exchange = async {
        let mut stream = connect.await?;
        stream.write_all(PREFACE).await?;
        let mut header = [0_u8; 9];
        stream.read_exact(&mut header).await?;
        Ok::<_, io::Error>(header)
    };
    let silence = |refused, why| Err(Silence { refused, why });
    let header = match timeout(limit, exchange).await {
        Ok(Ok(header)) => header,
        Ok(Err(error)) => {
            return match error.kind() {
                ErrorKind::UnexpectedEof => {
                    silence(true, "closed the connection without answering".into())
                }
                ErrorKind::ConnectionRefused
                | ErrorKind::ConnectionReset
                | ErrorKind::BrokenPipe => silence(true, error.to_string()),
                _ => silence(false, error.to_string()),
            };
        }
        Err(_) => return silence(false, format!("no answer within {limit:?}")),
    };
    // A server opens with its own SETTINGS frame: type 4, no ACK, stream 0.
    let opens = header[3] == SETTINGS && header[4] & ACK == 0 && header[5..] == [0; 4];
    if opens {
        Ok(())
    } else {
        silence(true, "answered, but not as an HTTP/2 server".into())
    }
}

/// The engine's side of one probe, for engine stand-ins.
#[cfg(test)]
pub(crate) async fn answer(mut stream: impl AsyncRead + AsyncWrite + Unpin) {
    let mut preface = [0_u8; PREFACE.len()];
    if stream.read_exact(&mut preface).await.is_ok() {
        let _ = stream.write_all(&[0, 0, 0, SETTINGS, 0, 0, 0, 0, 0]).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{DuplexStream, duplex};

    /// Whether the far end counts as having turned the probe away, or `None` if
    /// an engine answered.
    async fn refused(connect: io::Result<DuplexStream>) -> Option<bool> {
        let probed = probe(async { connect }, Duration::from_secs(5)).await;
        probed.err().map(|silence| silence.refused)
    }

    #[tokio::test]
    async fn only_an_error_that_the_far_end_causes_counts_as_a_refusal() {
        for (kind, expected) in [
            (ErrorKind::ConnectionRefused, true),
            (ErrorKind::ConnectionReset, true),
            (ErrorKind::BrokenPipe, true),
            (ErrorKind::HostUnreachable, false),
            (ErrorKind::NetworkUnreachable, false),
            (ErrorKind::TimedOut, false),
            (ErrorKind::Other, false),
        ] {
            assert_eq!(refused(Err(kind.into())).await, Some(expected), "{kind:?}");
        }
    }

    // The clock advances only once nothing else can happen.
    #[tokio::test(start_paused = true)]
    async fn a_connection_that_closes_or_answers_wrongly_is_a_refusal_and_silence_is_not() {
        let (near, far) = duplex(64);
        drop(far);
        assert_eq!(refused(Ok(near)).await, Some(true));

        let (near, mut far) = duplex(64);
        let closing = async move {
            far.read_exact(&mut [0; PREFACE.len()]).await.unwrap();
        };
        assert_eq!(tokio::join!(refused(Ok(near)), closing).0, Some(true));

        let (near, mut far) = duplex(64);
        far.write_all(b"HTTP/1.1 400 Bad Request").await.unwrap();
        assert_eq!(refused(Ok(near)).await, Some(true));

        let (near, _held) = duplex(64);
        assert_eq!(refused(Ok(near)).await, Some(false));

        let (near, far) = duplex(64);
        assert_eq!(tokio::join!(refused(Ok(near)), answer(far)).0, None);
    }
}
