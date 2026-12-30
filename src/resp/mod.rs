//! The protocol of Redis (RESP), so that its clients work with Tortoise.
//!
//! Commands that Redis has too do the same here, and anything about them that Tortoise can't do is
//! an error. Tortoise's own commands have a dot in their name.

mod arguments;
mod connection;
mod keys;
mod metrics;
mod parser;
mod reply;
mod session;
mod vectors;

use std::future::{poll_fn, Future};
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use openssl::ssl::{Ssl, SslAcceptor};
use socket2::{SockRef, TcpKeepalive};
use tokio::net::{lookup_host, TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore, SemaphorePermit};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tokio_openssl::SslStream;
use tracing::{debug, error, warn};

use crate::metrics::InProgress;
use crate::{AccessControl, BackupFolder, Limits, LsmEngine};
use connection::Connection;
pub use metrics::RespMetrics;

/// Splits the input into commands twice, once as a whole and once in pieces, for the fuzzers.
#[cfg(any(test, fuzzing))]
pub fn parse_in_pieces(input: &[u8]) {
    let Some((sizes, input)) = input.split_at_checked(2) else {
        return;
    };
    let authenticated = sizes[1] % 2 == 0;
    let read = |size: usize| {
        let mut parser = parser::Parser::default();
        let mut buffer = bytes::BytesMut::new();
        let mut commands = Vec::new();
        for piece in input.chunks(size) {
            buffer.extend_from_slice(piece);
            loop {
                match parser.next(&mut buffer, authenticated) {
                    Ok(Some(command)) => commands.push(command),
                    Ok(None) => break,
                    Err(invalid) => return (commands, Some(invalid)),
                }
            }
            // Nobody may make the server set aside more than was sent.
            assert!(parser.is_inside_command() || buffer.len() < 64);
        }
        (commands, None)
    };
    assert_eq!(read(usize::from(sizes[0]) + 1), read(input.len().max(1)));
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
        let connection = Connection::new(server, &shared, 1, stop.subscribe());
        connection.run().await.unwrap();
    };
    let client = async {
        requests.write_all(&input).await.unwrap();
        requests.shutdown().await.unwrap();
    };
    let (_, _, read) = tokio::join!(server, client, answers.read_to_end(&mut all));
    read.unwrap();
    all
}

/// How much room all transactions that clients have started, but not finished, can take up.
const MAX_TRANSACTION_BYTES: usize = 128 * 1024 * 1024;
/// The same for all large commands that are arriving or being answered.
const MAX_ARRIVING_BYTES: usize = 256 * 1024 * 1024;
/// Searches that are running or waiting, and the same for comparing branches.
const MAX_WAITING_PER_CORE: usize = 64;
const TLS_TIMEOUT: Duration = Duration::from_secs(10);
/// A client that has been silent for this long is asked whether it is still there, so that the
/// connections of machines that vanished don't stay open.
const KEEPALIVE: Duration = Duration::from_secs(300);
/// How long to wait if a connection can't be accepted, for example because of too many open files.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// What clients get access to.
pub struct RespStore {
    pub engine: LsmEngine,
    pub access: AccessControl,
    pub limits: Limits,
    pub metrics: Arc<RespMetrics>,
    /// Without it, there are no backups.
    pub backups: Option<BackupFolder>,
}

/// What all connections share.
struct Shared {
    engine: LsmEngine,
    access: AccessControl,
    limits: Limits,
    metrics: Arc<RespMetrics>,
    backups: Option<BackupFolder>,
    /// One permit for each byte, like `arriving`.
    transactions: Semaphore,
    arriving: Semaphore,
    searches: Turns,
    comparisons: Turns,
    /// For changes. Clients that ask for longer get an answer earlier.
    longest_wait: Duration,
}

/// Going through a whole set of vectors, or everything that a branch changed, keeps a processor
/// core busy, and the latter also takes memory. So only as many do so at once as there are cores, and
/// the others wait, but not too many.
struct Turns {
    running: Semaphore,
    accepted: Semaphore,
}

impl Turns {
    fn new() -> Turns {
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        Turns {
            running: Semaphore::new(cores),
            accepted: Semaphore::new(cores * MAX_WAITING_PER_CORE),
        }
    }

    /// Waits for its turn. `None` if too many are waiting already.
    async fn start(&self) -> Option<[SemaphorePermit<'_>; 2]> {
        let accepted = self.accepted.try_acquire().ok()?;
        Some([self.running.acquire().await.ok()?, accepted])
    }
}

pub struct RespServer {
    listeners: Vec<TcpListener>,
    tls: Option<SslAcceptor>,
    connections: Arc<Semaphore>,
}

impl RespServer {
    /// Starts to listen, but doesn't answer anyone before `run`.
    pub async fn bind(
        addr: &str,
        tls: Option<SslAcceptor>,
        max_connections: usize,
    ) -> io::Result<RespServer> {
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
        Ok(RespServer {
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
    pub async fn run(self, store: RespStore, stop: watch::Receiver<bool>, grace: Duration) {
        let shared = Arc::new(Shared {
            engine: store.engine,
            access: store.access,
            limits: store.limits,
            metrics: store.metrics,
            backups: store.backups,
            transactions: Semaphore::new(MAX_TRANSACTION_BYTES),
            arriving: Semaphore::new(MAX_ARRIVING_BYTES),
            searches: Turns::new(),
            comparisons: Turns::new(),
            longest_wait: session::MAX_WAIT,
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
        return Connection::new(stream, shared, id, stop).run().await;
    };
    let mut stream = SslStream::new(Ssl::new(tls.context())?, stream)?;
    tokio::select! {
        _ = stop.wait_for(|stop| *stop) => return Ok(()),
        accepted = timeout(TLS_TIMEOUT, Pin::new(&mut stream).accept()) => {
            accepted?.map_err(io::Error::other)?;
        }
    }
    Connection::new(stream, shared, id, stop).run().await
}

/// Runs all of them at the same time, but starts them in their order.
async fn run_in_order<F: Future>(futures: Vec<F>) -> Vec<F::Output> {
    let mut running: Vec<_> = futures
        .into_iter()
        .map(|future| (Box::pin(future), None))
        .collect();
    poll_fn(|cx| {
        let mut done = true;
        for (future, output) in &mut running {
            if output.is_none() {
                match future.as_mut().poll(cx) {
                    Poll::Ready(ready) => *output = Some(ready),
                    Poll::Pending => done = false,
                }
            }
        }
        match done {
            true => Poll::Ready(()),
            false => Poll::Pending,
        }
    })
    .await;
    running
        .into_iter()
        .filter_map(|(_, output)| output)
        .collect()
}
