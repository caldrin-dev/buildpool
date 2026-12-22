//! Asks whether a Dagger engine is serving, without opening a session.
//!
//! A successful connect proves little. An SSH forward and a Tailscale TCP
//! forward accept every connection and close it only once the far end refuses,
//! and a hung guest leaves it open and silent. The probe therefore speaks the
//! engine's own protocol. The engine serves gRPC over cleartext HTTP/2, so the
//! probe sends the client preface with an empty SETTINGS frame and accepts the
//! engine only when the server's SETTINGS frame comes back in time.
use std::{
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

/// Opens one HTTP/2 connection and closes it once the server's first frame
/// shows that an engine is serving. The error says why it is not. `limit`
/// covers the connect and the answer.
pub(crate) async fn probe<S: AsyncRead + AsyncWrite + Unpin>(
    connect: impl Future<Output = io::Result<S>>,
    limit: Duration,
) -> Result<(), String> {
    let exchange = async {
        let mut stream = connect.await?;
        stream.write_all(PREFACE).await?;
        let mut header = [0_u8; 9];
        stream.read_exact(&mut header).await?;
        Ok::<_, io::Error>(header)
    };
    let header = match timeout(limit, exchange).await {
        Ok(Ok(header)) => header,
        Ok(Err(error)) if error.kind() == ErrorKind::UnexpectedEof => {
            return Err("closed the connection without answering".into());
        }
        Ok(Err(error)) => return Err(error.to_string()),
        Err(_) => return Err(format!("no answer within {limit:?}")),
    };
    // A server opens with its own SETTINGS frame: type 4, no ACK, stream 0.
    let opens = header[3] == SETTINGS && header[4] & ACK == 0 && header[5..] == [0; 4];
    if opens {
        Ok(())
    } else {
        Err("answered, but not as an HTTP/2 server".into())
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
