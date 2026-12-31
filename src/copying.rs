//! The connection between a server and one that follows it, to be a copy of it.
//!
//! The copy connects like any client and sends `COPY.FOLLOW 1`. After the answer, both sides stop
//! to speak the protocol for clients. The copy sends a frame with what it has already, and then
//! the leader sends frames:
//!
//! ```text
//! frame : kind u8, length u64, crc32 u32, payload
//! ```
//!
//! Numbers are little-endian. The payload of a data file is its stamp, and the file itself follows
//! after the frame, because it has checksums of its own. The copy sends how many batches of
//! changes it has saved, as a u64, after each of them and at least every `SIGN_OF_LIFE`. Whoever
//! hears nothing for `SILENCE` closes the connection.

use std::collections::VecDeque;
use std::fmt;
use std::io::{self, ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{split, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tracing::{error, info, warn};

use crate::auth::TokenFeed;
use crate::client::{Address, Client, Stream};
use crate::error::DatastoreError;
use crate::metrics::InProgress;
use crate::server::{stopped, ServerMetrics};
use crate::{AccessControl, Feed, FileStamp, Follower, Held, LsmEngine, Part, Result};

/// Goes up when servers can't understand each other any more.
pub const PROTOCOL: u64 = 1;
/// How much a copy may fall behind, in changes that are kept in memory for it.
pub const MAX_QUEUED: u64 = 128 * 1024 * 1024;

const SIGN_OF_LIFE: Duration = Duration::from_secs(5);
const SILENCE: Duration = Duration::from_secs(30);
/// How often a server that stops looks whether its copies have everything.
const STOP_INTERVAL: Duration = Duration::from_millis(20);
/// How long to wait until the next try to connect, at first and at most.
const RETRY: Duration = Duration::from_millis(500);
const MAX_RETRY: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How much of a data file is read at once.
const PIECE: usize = 1024 * 1024;
/// The length of what comes is only believed up to this before it is there.
const MAX_RESERVED: u64 = 16 * 1024 * 1024;
const HEADER_LEN: usize = 13;

mod kind {
    pub const HELD: u8 = b'h';
    pub const HISTORY: u8 = b'H';
    pub const TOKENS: u8 = b'T';
    pub const FILE: u8 = b'F';
    pub const STATE: u8 = b'S';
    pub const COMPLETE: u8 = b'C';
    /// The number of the batch that follows.
    pub const NUMBER: u8 = b'N';
    pub const BATCH: u8 = b'B';
    pub const PING: u8 = b'P';
    /// Why the leader refuses.
    pub const REFUSED: u8 = b'E';
}

fn header(kind: u8, payload: &[u8]) -> [u8; HEADER_LEN] {
    let mut header = [0; HEADER_LEN];
    header[0] = kind;
    header[1..9].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    header[9..].copy_from_slice(&crc32fast::hash(payload).to_le_bytes());
    header
}

/// Checks a header, and returns its kind, length and checksum.
fn parse_header(header: [u8; HEADER_LEN]) -> (u8, u64, u32) {
    let mut len = [0; 8];
    len.copy_from_slice(&header[1..9]);
    let mut crc = [0; 4];
    crc.copy_from_slice(&header[9..]);
    (header[0], u64::from_le_bytes(len), u32::from_le_bytes(crc))
}

fn garbled() -> DatastoreError {
    DatastoreError::Corrupt("something was damaged on its way between the servers".to_string())
}

/// How far one copy is, as its leader sees it.
pub struct Progress {
    started: Instant,
    state: Mutex<ProgressState>,
}

#[derive(Default)]
struct ProgressState {
    /// Whether the copy was sent everything that was there when it connected.
    is_complete: bool,
    /// When the batch was saved that is being sent, or whose data files are.
    sending: Option<Instant>,
    /// The same for each batch that was sent, but that the copy has not saved yet.
    sent: VecDeque<Instant>,
    /// How many batches the copy has saved.
    saved: u64,
}

impl Progress {
    pub fn new() -> Progress {
        Progress {
            started: Instant::now(),
            state: Mutex::default(),
        }
    }

    /// The age of the oldest change that the copy lacks.
    pub fn behind(&self) -> Duration {
        let state = self.state.lock().unwrap();
        let since = match state.is_complete {
            true => state.sent.front().or(state.sending.as_ref()),
            false => Some(&self.started),
        };
        since.map_or(Duration::ZERO, Instant::elapsed)
    }

    fn complete(&self) {
        self.state.lock().unwrap().is_complete = true;
    }

    fn sending(&self, batch: Option<Instant>) {
        self.state.lock().unwrap().sending = batch;
    }

    /// Call it before the batch is sent, because the answer can come at once.
    fn sent(&self, batch: Instant) {
        let mut state = self.state.lock().unwrap();
        state.sending = None;
        state.sent.push_back(batch);
    }

    fn saved(&self, count: u64) {
        let mut state = self.state.lock().unwrap();
        let new = count.saturating_sub(state.saved);
        let new = state.sent.len().min(new as usize);
        state.sent.drain(..new);
        state.saved = count;
    }

    fn has_all(&self) -> bool {
        self.state.lock().unwrap().sent.is_empty()
    }
}

/// Sends the store until the connection breaks or the server stops. When it stops, `is_last` says
/// whether nobody else is connected any more. Then this only ends once the copy has everything.
pub async fn send(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    engine: &LsmEngine,
    tokens: TokenFeed,
    stop: watch::Receiver<bool>,
    progress: &Progress,
    is_last: impl Fn() -> bool,
) -> Result<()> {
    let (mut from, mut to) = split(stream);
    let held = timeout(SILENCE, read_held(&mut from)).await;
    let held = held.map_err(|_| silent())??;
    let feed = match engine.feed(held, MAX_QUEUED).await {
        Ok(feed) => feed,
        Err(e) => {
            write(&mut to, kind::REFUSED, e.to_string().as_bytes()).await?;
            return Err(e);
        }
    };
    let hear = async {
        loop {
            let mut count = [0; 8];
            timeout(SILENCE, from.read_exact(&mut count))
                .await
                .map_err(|_| silent())??;
            progress.saved(u64::from_le_bytes(count));
        }
    };
    let send = send_parts(&mut to, feed, tokens, stop, progress, is_last);
    let ended = tokio::select! {
        ended = send => ended,
        ended = hear => ended,
    };
    let _ = timeout(CONNECT_TIMEOUT, to.shutdown()).await;
    ended
}

async fn read_held(from: &mut (impl AsyncRead + Unpin)) -> Result<Held> {
    let mut header = [0; HEADER_LEN];
    from.read_exact(&mut header).await?;
    let (kind, len, crc) = parse_header(header);
    let mut payload = Vec::new();
    from.take(len).read_to_end(&mut payload).await?;
    if kind != kind::HELD || payload.len() as u64 != len || crc32fast::hash(&payload) != crc {
        return Err(garbled());
    }
    Ok(serde_json::from_slice(&payload)?)
}

async fn send_parts(
    to: &mut (impl AsyncWrite + Unpin),
    mut feed: Feed,
    mut tokens: TokenFeed,
    stop: watch::Receiver<bool>,
    progress: &Progress,
    is_last: impl Fn() -> bool,
) -> Result<()> {
    write(to, kind::HISTORY, feed.history().as_bytes()).await?;
    loop {
        // Always before the next batch. Else a branch could be there again under the same name
        // while the tokens of the one before still work.
        if let Some(tokens) = tokens.changed()? {
            write(to, kind::TOKENS, &tokens).await?;
        }
        let part = {
            // Not started again after each tick, because the first part can take longer.
            let mut next = pin!(feed.next());
            let mut done = false;
            loop {
                let stopping = is_stopping(&stop);
                let tick = if stopping {
                    STOP_INTERVAL
                } else {
                    SIGN_OF_LIFE
                };
                let mut stop = stop.clone();
                tokio::select! {
                    biased;
                    part = &mut next => break Some(part?),
                    () = tokens.wait() => break None,
                    () = stopped(&mut stop), if !stopping => {}
                    () = sleep(tick) => {
                        // Whoever left had an answer only after the change was in the feed. So if
                        // there is still nothing in it by the next tick, that was all.
                        if done && progress.has_all() {
                            return Ok(());
                        }
                        done = stopping && is_last();
                        write(to, kind::PING, &[]).await?;
                    }
                }
            }
        };
        match part {
            None => continue,
            Some(None) => {
                let reason = "the copy is too slow and has to start over";
                return Err(io::Error::new(ErrorKind::TimedOut, reason).into());
            }
            Some(Some(Part::File(file))) => {
                progress.sending(feed.current());
                write(to, kind::FILE, &serde_json::to_vec(&file.stamp())?).await?;
                let mut reader = file.open()?;
                loop {
                    let piece;
                    (reader, piece) = tokio::task::spawn_blocking(move || {
                        let mut piece = Vec::with_capacity(PIECE);
                        let read = (&mut reader).take(PIECE as u64).read_to_end(&mut piece);
                        read.map(|_| (reader, piece))
                    })
                    .await??;
                    if piece.is_empty() {
                        break;
                    }
                    to.write_all(&piece).await?;
                }
                to.flush().await?;
            }
            Some(Some(Part::State(lines))) => write(to, kind::STATE, &lines).await?,
            Some(Some(Part::Complete(next_batch))) => {
                write(to, kind::COMPLETE, &next_batch.to_le_bytes()).await?;
                progress.complete();
            }
            Some(Some(Part::Batch(batch))) => {
                // It may be about to revoke tokens.
                if let Some(tokens) = tokens.changed()? {
                    write(to, kind::TOKENS, &tokens).await?;
                }
                progress.sent(batch.at);
                write(to, kind::NUMBER, &batch.number.to_le_bytes()).await?;
                write(to, kind::BATCH, &batch.lines).await?;
            }
        }
    }
}

async fn write(to: &mut (impl AsyncWrite + Unpin), kind: u8, payload: &[u8]) -> Result<()> {
    to.write_all(&header(kind, payload)).await?;
    to.write_all(payload).await?;
    Ok(to.flush().await?)
}

fn is_stopping(stop: &watch::Receiver<bool>) -> bool {
    *stop.borrow() || stop.has_changed().is_err()
}

fn silent() -> io::Error {
    io::Error::new(
        ErrorKind::TimedOut,
        "the other server has been silent for too long",
    )
}

/// The server to follow.
#[derive(Clone)]
pub struct Leader {
    address: Address,
    ca: Option<PathBuf>,
    token: Option<String>,
}

impl fmt::Display for Leader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.address.fmt(f)
    }
}

impl Leader {
    /// With `tortoises://`, the server needs a certificate for its name from an authority that
    /// the system trusts, or from the one in the file `ca`.
    pub fn new(address: &str, ca: Option<&Path>, token: Option<String>) -> anyhow::Result<Leader> {
        let address: Address = address.parse()?;
        anyhow::ensure!(
            address.branch().is_empty(),
            "a copy has all branches, so the address can't name one"
        );
        // Finds out now if the file can't be used.
        address.connector(ca)?;
        Ok(Leader {
            address,
            // The server changes to another folder before it reads the file again.
            ca: ca.map(std::path::absolute).transpose()?,
            token,
        })
    }

    /// Whether somebody on the network could read the token.
    pub fn exposes_token(&self) -> bool {
        self.token.is_some() && self.address.is_exposed()
    }

    async fn connect(&self, held: &Held) -> Result<Stream> {
        let token = self.token.as_deref();
        let mut client = Client::connect(&self.address, self.ca.as_deref(), token).await?;
        let protocol = PROTOCOL.to_string();
        client.call(&["COPY.FOLLOW", &protocol]).await?;
        let mut stream = client.into_stream();
        write(&mut stream, kind::HELD, &serde_json::to_vec(held)?).await?;
        Ok(stream)
    }
}

/// Keeps the store a copy of the leader's until `stop` turns true. Connects again whenever the
/// connection breaks.
pub async fn follow(
    mut follower: Follower,
    access: AccessControl,
    leader: Leader,
    metrics: Arc<ServerMetrics>,
    mut stop: watch::Receiver<bool>,
) {
    metrics.heard_leader();
    let mut wait = RETRY;
    // An error that repeats is only logged once.
    let mut last_error = String::new();
    while !is_stopping(&stop) {
        let (held, back) = tokio::task::spawn_blocking(move || {
            let held = follower.reconnect();
            (held, follower)
        })
        .await
        .expect("listing files doesn't panic");
        follower = back;
        let connected = tokio::select! {
            connected = timeout(CONNECT_TIMEOUT, leader.connect(&held)) => connected,
            () = stopped(&mut stop) => return,
        };
        let connected = connected.unwrap_or_else(|_| Err(silent().into()));
        let mut was_complete = false;
        let ended = match connected {
            Err(e) => Err(e),
            Ok(stream) => {
                let ended;
                let (access, metrics) = (access.clone(), metrics.clone());
                (follower, was_complete, ended) =
                    receive(follower, access, metrics, &leader, stream, stop.clone()).await;
                ended
            }
        };
        if is_stopping(&stop) {
            return;
        }
        if was_complete {
            wait = RETRY;
            last_error.clear();
        }
        if let Err(e) = ended {
            let e = match e {
                DatastoreError::IO(e) if e.kind() == ErrorKind::UnexpectedEof => {
                    io::Error::new(e.kind(), "it closed the connection").into()
                }
                e => e,
            };
            let message = e.to_string();
            if message != last_error {
                if is_lasting(&e) {
                    error!("Can't follow {}: {}", leader, e);
                } else {
                    warn!("Lost {}, trying again: {}", leader, e);
                }
                last_error = message;
            }
        }
        if !follower.engine().is_writable() {
            error!("Stopped following {}, because nothing can be saved", leader);
            return;
        }
        tokio::select! {
            () = sleep(wait) => {}
            () = stopped(&mut stop) => return,
        }
        wait = (wait * 2).min(MAX_RETRY);
    }
}

/// Whether trying again won't help before somebody does something.
fn is_lasting(e: &DatastoreError) -> bool {
    !matches!(e, DatastoreError::IO(e) if e.kind() != ErrorKind::Other)
}

/// Takes in what the leader sends, until that ends. Also returns whether the copy was complete.
async fn receive(
    follower: Follower,
    access: AccessControl,
    metrics: Arc<ServerMetrics>,
    leader: &Leader,
    stream: Stream,
    stop: watch::Receiver<bool>,
) -> (Follower, bool, Result<()>) {
    // What was read after the last answer is still in the buffer, so this keeps it.
    let (from, mut to) = split(stream);
    let (saved, mut news) = watch::channel(0u64);
    let tell = async {
        loop {
            let count = *news.borrow_and_update();
            to.write_all(&count.to_le_bytes()).await?;
            to.flush().await?;
            let _ = timeout(SIGN_OF_LIFE, news.changed()).await;
        }
    };
    let name = leader.to_string();
    let handle = Handle::current();
    let mut work = pin!(tokio::task::spawn_blocking(move || {
        let mut receiver = Receiver {
            follower,
            access,
            leader: name,
            saved,
            complete: None,
            metrics: metrics.clone(),
            from: std::io::BufReader::with_capacity(
                PIECE,
                Input {
                    from,
                    handle,
                    stop,
                    metrics,
                },
            ),
        };
        let ended = receiver.run();
        (receiver.follower, receiver.complete.is_some(), ended)
    }));
    let ended = tokio::select! {
        ended = &mut work => ended,
        // Reading fails soon, too.
        told = tell => {
            let _: io::Result<()> = told;
            work.await
        }
    };
    ended.expect("the work on a copy doesn't panic")
}

/// Runs on a thread for blocking work.
struct Receiver<R> {
    follower: Follower,
    access: AccessControl,
    leader: String,
    saved: watch::Sender<u64>,
    /// Counts this server as a complete copy, once it is.
    complete: Option<InProgress>,
    metrics: Arc<ServerMetrics>,
    from: std::io::BufReader<Input<R>>,
}

/// Reads from the connection, and gives up when the leader is silent or this server stops.
struct Input<R> {
    from: R,
    handle: Handle,
    stop: watch::Receiver<bool>,
    metrics: Arc<ServerMetrics>,
}

impl<R: AsyncRead + Unpin> Read for Input<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let (from, mut stop) = (&mut self.from, self.stop.clone());
        let read = self.handle.block_on(async {
            tokio::select! {
                biased;
                () = stopped(&mut stop) => {
                    Err(io::Error::new(ErrorKind::ConnectionAborted, "this server stops"))
                }
                read = timeout(SILENCE, from.read(buf)) => read.map_err(|_| silent())?,
            }
        })?;
        self.metrics.heard_leader();
        Ok(read)
    }
}

impl<R: AsyncRead + Unpin> Receiver<R> {
    fn run(&mut self) -> Result<()> {
        let mut number = 0;
        loop {
            let mut header = [0; HEADER_LEN];
            self.from.read_exact(&mut header)?;
            let (kind, len, crc) = parse_header(header);
            let mut payload = Vec::with_capacity(len.min(MAX_RESERVED) as usize);
            (&mut self.from).take(len).read_to_end(&mut payload)?;
            if payload.len() as u64 != len {
                return Err(io::Error::from(ErrorKind::UnexpectedEof).into());
            }
            if crc32fast::hash(&payload) != crc {
                return Err(garbled());
            }
            match kind {
                kind::HISTORY => {
                    let history = std::str::from_utf8(&payload).map_err(|_| garbled())?;
                    self.follower.begin(history)?;
                }
                kind::TOKENS => {
                    let replaced = self.access.replace_tokens(&payload);
                    self.from.get_ref().handle.block_on(replaced)?;
                }
                kind::FILE => {
                    let stamp: FileStamp = serde_json::from_slice(&payload)?;
                    self.follower.receive_file(stamp, &mut self.from)?;
                }
                kind::STATE => self.follower.receive_state(&payload)?,
                kind::COMPLETE => {
                    let next_batch = payload[..].try_into().map_err(|_| garbled())?;
                    self.follower.complete(u64::from_le_bytes(next_batch))?;
                    self.complete = Some(InProgress::new(&self.metrics.following));
                    info!("Now a copy of {}, and following it", self.leader);
                }
                kind::NUMBER => {
                    let sent = payload[..].try_into().map_err(|_| garbled())?;
                    number = u64::from_le_bytes(sent);
                }
                kind::BATCH => {
                    let saved = self.saved.clone();
                    let count = move || saved.send_modify(|count| *count += 1);
                    self.follower.apply(number, payload, count)?;
                }
                kind::PING => self.follower.check()?,
                kind::REFUSED => {
                    let reason = String::from_utf8_lossy(&payload);
                    return Err(io::Error::other(format!("it refuses: {reason}")).into());
                }
                _ => return Err(garbled()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn knows_how_far_a_copy_is_behind() {
        let ago = |seconds| Instant::now() - Duration::from_secs(seconds);
        let progress = Progress {
            started: ago(100),
            state: Mutex::default(),
        };
        let behind = || progress.behind().as_secs();
        assert_eq!(behind(), 100);
        progress.complete();
        assert_eq!(behind(), 0);

        // It counts from when the change was saved, also while its files are on their way.
        progress.sending(Some(ago(50)));
        assert_eq!(behind(), 50);
        progress.sent(ago(50));
        progress.sending(Some(ago(20)));
        progress.saved(0);
        assert_eq!(behind(), 50);
        progress.saved(1);
        assert_eq!(behind(), 20);
        progress.sent(ago(20));
        assert!(!progress.has_all());
        // The count comes from the other server, and may be anything.
        progress.saved(u64::MAX);
        progress.saved(1);
        assert!(progress.has_all());
        assert_eq!(behind(), 0);
    }

    #[test]
    fn refuses_addresses_that_can_not_be_followed() {
        let ca = Some(Path::new("missing.pem"));
        assert!(Leader::new("tortoise://a", None, None).is_ok());
        assert!(Leader::new("tortoise://a/try-1", None, None).is_err());
        assert!(Leader::new("tortoise://a", ca, None).is_err());
        assert!(Leader::new("tortoises://a", ca, None).is_err());
    }
}
