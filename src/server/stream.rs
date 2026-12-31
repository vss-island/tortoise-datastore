//! What all protocols do with a connection.

use std::future::Future;
use std::io;
use std::time::{Duration, Instant};

use bytes::{BufMut, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, Interest};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::timeout;
use tokio_openssl::SslStream;

use super::LAST_ANSWER_TIMEOUT;

/// How often to look whether a client has left while it also has more commands waiting.
const LEFT_INTERVAL: Duration = Duration::from_millis(100);

pub trait ClientStream: AsyncRead + AsyncWrite + Unpin + Sync {
    /// Ends once the client won't send any more, without reading what it has sent so far.
    fn left(&self) -> impl Future<Output = ()> + Send;
}

#[cfg(any(test, fuzzing))]
impl ClientStream for tokio::io::DuplexStream {
    async fn left(&self) {
        std::future::pending().await
    }
}

impl ClientStream for TcpStream {
    async fn left(&self) {
        // Commands that are waiting make the stream ready too, so this can't just wait for that.
        while let Ok(ready) = self.ready(Interest::READABLE).await {
            if ready.is_read_closed() {
                return;
            }
            tokio::time::sleep(LEFT_INTERVAL).await;
        }
    }
}

impl ClientStream for SslStream<TcpStream> {
    async fn left(&self) {
        self.get_ref().left().await;
    }
}

/// Waits until this turns true, or nobody is left who could do that.
pub async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stop| *stop).await;
}

pub async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at.into()).await,
        None => std::future::pending().await,
    }
}

/// Adds up to `most` bytes to the input. Returns 0 once the client won't send any more.
pub async fn read(
    stream: &mut impl ClientStream,
    input: &mut BytesMut,
    most: usize,
) -> io::Result<usize> {
    input.reserve(most);
    stream.read_buf(&mut input.limit(most)).await
}

/// Fails if the client doesn't take any of it for too long.
pub async fn send_all(
    stream: &mut impl ClientStream,
    mut unsent: &[u8],
    wait: Duration,
) -> io::Result<()> {
    while !unsent.is_empty() {
        match timeout(wait, stream.write(unsent)).await?? {
            0 => return Err(io::ErrorKind::WriteZero.into()),
            sent => unsent = &unsent[sent..],
        }
    }
    timeout(wait, stream.flush()).await?
}

/// Ends a connection after the last answer. `unread` tells whether the client may have sent more
/// than was read.
pub async fn close(mut stream: impl ClientStream, unread: bool) -> io::Result<()> {
    stream.shutdown().await?;
    if unread {
        // Closing a connection with unread data can destroy an answer on its way.
        let _ = timeout(LAST_ANSWER_TIMEOUT, async {
            let mut input = [0; 1024];
            while stream.read(&mut input).await? > 0 {}
            io::Result::Ok(())
        })
        .await;
    }
    Ok(())
}
