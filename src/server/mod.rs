//! Accepts clients, and answers each in the protocol that it speaks.

mod metrics;
mod stream;

use std::future::poll_fn;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use openssl::ssl::{Ssl, SslAcceptor};
use socket2::{SockRef, TcpKeepalive};
use tokio::net::{lookup_host, TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tokio_openssl::SslStream;
use tracing::{debug, error, warn};

use crate::commands::{
    Shared, Turns, MAX_ARRIVING_BYTES, MAX_TRANSACTION_BYTES, MAX_UNREAD_BYTES, MAX_WAIT,
};
use crate::limits::TOKEN_TIMEOUT;
use crate::metrics::InProgress;
use crate::{native, resp, AccessControl, BackupFolder, Limits, LsmEngine};
pub use metrics::ServerMetrics;
pub use stream::{close, read, send_all, stopped, until, ClientStream};

const TLS_TIMEOUT: Duration = Duration::from_secs(10);
/// A client that has been silent for this long is asked whether it is still there, so that the
/// connections of machines that vanished don't stay open.
const KEEPALIVE: Duration = Duration::from_secs(300);
/// How long to wait if a connection can't be accepted, for example because of too many open files.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);
/// How long a client gets to read the last answer before the connection is closed.
const LAST_ANSWER_TIMEOUT: Duration = Duration::from_secs(1);

/// What clients get access to.
pub struct Store {
    pub engine: LsmEngine,
    pub access: AccessControl,
    pub limits: Limits,
    pub metrics: Arc<ServerMetrics>,
    /// Without it, there are no backups.
    pub backups: Option<BackupFolder>,
}

pub struct Server {
    listeners: Vec<TcpListener>,
    tls: Option<SslAcceptor>,
    connections: Arc<Semaphore>,
}

impl Server {
    /// Starts to listen, but doesn't answer anyone before `run`.
    pub async fn bind(
        addr: &str,
        tls: Option<SslAcceptor>,
        max_connections: usize,
    ) -> io::Result<Server> {
        let mut listeners = Vec::new();
        // A name like localhost can have several addresses.
        for addr in lookup_host(addr).await? {
            listeners.push(TcpListener::bind(addr).await?);
        }
        if listeners.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "the name has no address",
            ));
        }
        Ok(Server {
            listeners,
            tls,
            connections: Arc::new(Semaphore::new(max_connections.max(1))),
        })
    }

    pub fn addrs(&self) -> io::Result<Vec<SocketAddr>> {
        self.listeners.iter().map(TcpListener::local_addr).collect()
    }

    /// Serves clients until `stop` turns true. Commands that have started to arrive then have
    /// `grace` to finish. Dropping the future closes all connections at once.
    pub async fn run(self, store: Store, stop: watch::Receiver<bool>, grace: Duration) {
        let shared = Arc::new(Shared {
            engine: store.engine,
            access: store.access,
            limits: store.limits,
            metrics: store.metrics,
            backups: store.backups,
            transactions: Semaphore::new(MAX_TRANSACTION_BYTES),
            arriving: Semaphore::new(MAX_ARRIVING_BYTES),
            unread: Semaphore::new(MAX_UNREAD_BYTES),
            searches: Turns::new(),
            comparisons: Turns::new(),
            longest_wait: MAX_WAIT,
        });
        let mut clients = JoinSet::new();
        let mut stopped = pin!(async {
            let _ = stop.clone().wait_for(|stop| *stop).await;
        });
        for id in 1.. {
            let accepted = tokio::select! {
                () = &mut stopped => break,
                accepted = self.accept() => accepted,
            };
            while let Some(ended) = clients.try_join_next() {
                report_panic(ended);
            }
            let (place, stream) = match accepted {
                Ok(accepted) => accepted,
                Err(e) => {
                    warn!("Could not accept a connection: {}", e);
                    sleep(ACCEPT_PAUSE).await;
                    continue;
                }
            };
            let (shared, tls, stop) = (shared.clone(), self.tls.clone(), stop.clone());
            clients.spawn(async move {
                let _place = place;
                let _connected = InProgress::new(&shared.metrics.connections);
                if let Err(e) = serve(stream, tls, &shared, id, stop).await {
                    debug!("A connection ended: {}", e);
                }
            });
        }
        // New clients get refused from here on.
        drop(self);
        let metrics = &shared.metrics;
        if metrics.copies.get() == 0 && (shared.engine.had_copies() || metrics.had_copies()) {
            warn!(
                "No copy of this server is connected. If there is one, it may lack the last \
                 changes until this server runs again"
            );
        }
        let all_done = async {
            while let Some(ended) = clients.join_next().await {
                report_panic(ended);
            }
        };
        if timeout(grace, all_done).await.is_err() {
            match metrics.copies.get() {
                0 => warn!("Closing connections whose commands take too long"),
                _ => warn!("Stopping, though a copy of this server lacks some changes"),
            }
            clients.shutdown().await;
        }
    }

    /// The next client, once there is a place for it.
    async fn accept(&self) -> io::Result<(tokio::sync::OwnedSemaphorePermit, TcpStream)> {
        let place = self.connections.clone().acquire_owned().await;
        let place = place.map_err(io::Error::other)?;
        let (stream, _) = poll_fn(|cx| {
            let mut accepted = self.listeners.iter().map(|l| l.poll_accept(cx));
            accepted.find(Poll::is_ready).unwrap_or(Poll::Pending)
        })
        .await?;
        Ok((place, stream))
    }
}

fn report_panic(ended: Result<(), tokio::task::JoinError>) {
    if let Err(e) = ended {
        error!("A connection failed: {}", e);
    }
}

async fn serve(
    stream: TcpStream,
    tls: Option<SslAcceptor>,
    shared: &Shared,
    id: u64,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let keepalive = TcpKeepalive::new().with_time(KEEPALIVE);
    SockRef::from(&stream).set_tcp_keepalive(&keepalive)?;
    let Some(tls) = tls else {
        return talk(stream, shared, id, stop).await;
    };
    let mut stream = SslStream::new(Ssl::new(tls.context())?, stream)?;
    tokio::select! {
        _ = stop.wait_for(|stop| *stop) => return Ok(()),
        accepted = timeout(TLS_TIMEOUT, Pin::new(&mut stream).accept()) => {
            accepted?.map_err(io::Error::other)?;
        }
    }
    talk(stream, shared, id, stop).await
}

/// A connection to a client before anything is known about it.
pub struct New<'a, S> {
    pub stream: S,
    /// What the client has sent so far.
    pub input: BytesMut,
    pub since: Instant,
    pub shared: &'a Shared,
    pub id: u64,
    pub stop: watch::Receiver<bool>,
}

/// Finds out which protocol the client speaks, and answers it until it leaves or the server
/// stops. The first byte is enough: a command in the protocol of Redis starts with `*`.
pub async fn talk<S: ClientStream>(
    mut stream: S,
    shared: &Shared,
    id: u64,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    let since = Instant::now();
    let mut input = BytesMut::with_capacity(1024);
    let wait = shared.limits.command_timeout().min(TOKEN_TIMEOUT);
    let deadline = shared.access.is_enabled().then_some(since + wait);
    tokio::select! {
        biased;
        () = stopped(&mut stop) => return Ok(()),
        // Goes on, because telling the client is up to a protocol.
        () = until(deadline) => {}
        read = read(&mut stream, &mut input, 1024) => {
            if read? == 0 {
                return close(stream, false).await;
            }
        }
    }
    let new = New {
        stream,
        input,
        since,
        shared,
        id,
        stop,
    };
    match new.input.first() {
        Some(first) if native::GREETING.starts_with(&[*first]) => {
            native::Connection::new(new).run().await
        }
        _ => resp::Connection::new(new).run().await,
    }
}

/// Sends the input to a new connection, and returns all answers, for the fuzzers.
#[cfg(any(test, fuzzing))]
pub async fn converse(engine: LsmEngine, input: Vec<u8>) -> Vec<u8> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let shared = Shared {
        engine,
        access: AccessControl::disabled(),
        limits: Limits::new(10),
        metrics: Arc::default(),
        backups: None,
        transactions: Semaphore::new(MAX_TRANSACTION_BYTES),
        arriving: Semaphore::new(MAX_ARRIVING_BYTES),
        unread: Semaphore::new(MAX_UNREAD_BYTES),
        searches: Turns::new(),
        comparisons: Turns::new(),
        // The stream of a fuzzer doesn't tell that the client has left.
        longest_wait: Duration::from_millis(1),
    };
    let (client, server) = tokio::io::duplex(64 * 1024);
    let (mut answers, mut requests) = tokio::io::split(client);
    let stop = watch::Sender::new(false);
    let mut all = Vec::new();
    let server = async {
        // Ends with an error if the client doesn't stay for the rest of the answers.
        let _ = talk(server, &shared, 1, stop.subscribe()).await;
    };
    let client = async {
        requests.write_all(&input).await.unwrap();
        requests.shutdown().await.unwrap();
    };
    let (_, _, read) = tokio::join!(server, client, answers.read_to_end(&mut all));
    read.unwrap();
    all
}
