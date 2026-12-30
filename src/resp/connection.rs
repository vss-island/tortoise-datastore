//! Reads the commands of one client, and sends the answers in the same order.

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::time::{Duration, Instant};

use bytes::{BufMut, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, Interest};
use tokio::net::TcpStream;
use tokio::sync::{watch, SemaphorePermit};
use tokio::time::timeout;
use tokio_openssl::SslStream;
use tracing::{info, warn};

use super::keys::KeyCommand;
use super::parser::{Command, Invalid, Parser, Reason};
use super::reply::{Failure, Reply};
use super::session::{Request, Session, Step, Task};
use super::Shared;
use crate::auth::TokenFeed;
use crate::copying;
use crate::metrics::InProgress;

/// How much is read at once.
const READ_SIZE: usize = 16 * 1024;
/// The same for clients that only need to send a token.
const READ_SIZE_BEFORE_AUTH: usize = 1024;
/// The room for larger commands is limited for all clients together. Otherwise they could fill up
/// the memory with commands that never end.
const MAX_UNCOUNTED_BYTES: usize = 16 * 1024;
/// How much room for input a client keeps between commands.
const MAX_IDLE_INPUT: usize = 64 * 1024;
/// How long a client may take to send a token. Those without one take up places that others need.
const TOKEN_TIMEOUT: Duration = Duration::from_secs(10);
/// Answers are sent when there are this many bytes, even if more commands are waiting.
const MAX_UNSENT: usize = 64 * 1024;
/// How many writes that a client has sent one after the other are saved together, and how many
/// reads are answered together.
const MAX_TOGETHER: usize = 128;
/// How long a client gets to read the last answer before the connection is closed.
const LAST_ANSWER_TIMEOUT: Duration = Duration::from_secs(1);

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

pub struct Connection<'a, S> {
    stream: S,
    shared: &'a Shared,
    session: Session<'a>,
    stop: watch::Receiver<bool>,
    parser: Parser,
    input: BytesMut,
    output: Vec<u8>,
    /// A command that was read while looking for more of the kind before it.
    waiting: Option<Request>,
    /// When the client started to send the current command.
    command_since: Option<Instant>,
    /// For a large command, how much of the room is taken by it.
    reserved: Option<SemaphorePermit<'a>>,
    /// The server is stopping, but the client was in the middle of a command.
    stopping: bool,
    /// That command has arrived, and no more are read.
    last: bool,
    /// The client won't read any more answers, so finding them out would be work for nobody.
    left: bool,
}

/// Why there is no next command.
enum End {
    /// The client has left, or the server is stopping.
    Closed,
    Invalid(Failure),
}

impl From<Invalid> for End {
    fn from(Invalid(reason): Invalid) -> End {
        End::Invalid(Failure::new(format!("Protocol error: {reason}")))
    }
}

impl From<io::Error> for End {
    fn from(_: io::Error) -> End {
        End::Closed
    }
}

impl<'a, S: ClientStream> Connection<'a, S> {
    pub fn new(stream: S, shared: &'a Shared, id: u64, stop: watch::Receiver<bool>) -> Self {
        Connection {
            stream,
            shared,
            session: Session::new(shared, id),
            stop,
            parser: Parser::default(),
            input: BytesMut::new(),
            output: Vec::new(),
            waiting: None,
            command_since: None,
            reserved: None,
            stopping: false,
            last: false,
            left: false,
        }
    }

    /// Answers commands until the client leaves or the server stops. Ends with an error if an
    /// answer can't be sent.
    pub async fn run(mut self) -> io::Result<()> {
        let failure = loop {
            let request = match self.waiting.take() {
                Some(request) => request,
                None => match self.next_command().await {
                    Ok(command) => self.session.interpret(command),
                    Err(End::Closed) => break None,
                    Err(End::Invalid(failure)) => break Some(failure),
                },
            };
            if let Err(Invalid(reason)) = self.answer(request).await? {
                break Some(Failure::new(format!("Protocol error: {reason}")));
            }
            if let Some(tokens) = self.session.copy.take() {
                self.flush().await?;
                return self.send_copy(tokens).await;
            }
            if self.session.quit {
                break None;
            }
            if self.output.len() > MAX_UNSENT {
                self.flush().await?;
            }
        };
        if let Some(failure) = failure {
            self.reply(&failure.into());
        }
        let unread = self.is_inside_command();
        self.flush().await?;
        self.stream.shutdown().await?;
        if unread {
            // Closing a connection with unread data can destroy an answer on its way.
            let _ = timeout(LAST_ANSWER_TIMEOUT, async {
                while self.stream.read_buf(&mut self.input).await? > 0 {
                    self.input.clear();
                }
                io::Result::Ok(())
            })
            .await;
        }
        Ok(())
    }

    /// From here on, the client is a copy of this server.
    async fn send_copy(self, tokens: TokenFeed) -> io::Result<()> {
        let metrics = &self.shared.metrics;
        let _copying = InProgress::new(&metrics.copies);
        let progress = metrics.new_copy();
        info!("Another server is becoming a copy of this one");
        let is_last = || metrics.connections.get() <= metrics.copies.get();
        let engine = &self.shared.engine;
        let ended = copying::send(self.stream, engine, tokens, self.stop, &progress, is_last).await;
        match &ended {
            Ok(()) => info!("A copy of this server has everything"),
            Err(e) => warn!("Lost the connection to a copy of this server: {}", e),
        }
        Ok(())
    }

    fn reply(&mut self, reply: &Reply) {
        reply.write(self.session.protocol, &mut self.output);
    }

    /// Answers the command, and with it those right behind it if all are writes or all are reads.
    /// Writes then share the time that it takes to save them, and reads the time that it takes to
    /// hand work to another thread, which is longer than most of them need.
    async fn answer(&mut self, mut request: Request) -> io::Result<Result<(), Invalid>> {
        let (mut writes, mut reads) = (Vec::new(), Vec::new());
        let mut labels = VecDeque::new();
        let after = loop {
            let Request {
                name,
                started,
                step,
            } = request;
            match step {
                Step::Write(write) if reads.is_empty() => writes.push(write),
                Step::Other(Task::Read(read)) if writes.is_empty() && !read.is_search() => {
                    reads.push(read);
                }
                Step::Other(task) if labels.is_empty() => {
                    // Until the answer is there, the command still takes up its room.
                    let _reserved = self.reserved.take();
                    if name == "KV.CHANGES" {
                        // It can wait for long, and the answers before it must not.
                        self.flush().await?;
                    }
                    let reply = self.run_task(name, task).await;
                    self.record(name, started, &reply);
                    return Ok(Ok(()));
                }
                step => {
                    self.waiting = Some(Request {
                        name,
                        started,
                        step,
                    });
                    break Ok(());
                }
            }
            labels.push_back((name, started));
            if labels.len() == MAX_TOGETHER {
                break Ok(());
            }
            // Only clients with access get as far as a write or a read.
            match self.parser.next(&mut self.input, true) {
                Ok(Some(command)) => request = self.session.interpret(command),
                Ok(None) => break Ok(()),
                Err(invalid) => break Err(invalid),
            }
        };

        // If a command is waiting, the room is for that one.
        let _reserved = match self.waiting {
            Some(_) => None,
            None => self.reserved.take(),
        };
        if !writes.is_empty() {
            let replies = self.session.write(writes).await;
            for ((name, started), reply) in labels.drain(..).zip(replies) {
                self.record(name, started, &reply);
            }
        }
        while !reads.is_empty() {
            // Without this, the answers to many reads could take up a lot of memory.
            if self.output.len() > MAX_UNSENT {
                self.flush().await?;
            }
            let count = reads.len();
            let (replies, rest) = self.read(reads).await;
            debug_assert_eq!(replies.len() + rest.len(), count);
            reads = rest;
            for ((name, started), reply) in labels.drain(..replies.len()).zip(replies) {
                self.record(name, started, &reply);
            }
        }
        Ok(after)
    }

    fn record(&mut self, name: &'static str, started: Instant, reply: &Reply) {
        self.shared.metrics.record(name, started, reply);
        self.reply(reply);
    }

    /// Answers the first ones of these commands, and returns the others. Gives up if the client
    /// leaves.
    async fn read(&mut self, reads: Vec<KeyCommand>) -> (Vec<Reply>, Vec<KeyCommand>) {
        let count = reads.len();
        if !self.left {
            tokio::select! {
                biased;
                answered = self.session.read_first(reads, MAX_UNSENT) => return answered,
                () = self.stream.left() => self.left = true,
            }
        }
        (vec![closed(); count], Vec::new())
    }

    /// Stops commands that only read if the client leaves. Those that change something still run,
    /// because some clients send them and leave without waiting for the answer.
    async fn run_task(&mut self, name: &'static str, task: Task) -> Reply {
        if !self.session.only_reads(name, &task) {
            return self.session.run(name, task).await;
        }
        if !self.left {
            tokio::select! {
                biased;
                reply = self.session.run(name, task) => return reply,
                () = self.stream.left() => self.left = true,
                // Nobody has to wait for changes that may never come.
                _ = self.stop.wait_for(|stop| *stop), if name == "KV.CHANGES" => {}
            }
        }
        self.session.skip(name);
        closed()
    }

    /// Waits for the next command. Before it does, it sends the answers so far.
    async fn next_command(&mut self) -> Result<Command, End> {
        loop {
            let authenticated = !self.session.is_stranger();
            if let Some(command) = self.parser.next(&mut self.input, authenticated)? {
                self.command_since = None;
                self.last = self.stopping;
                return Ok(command);
            }
            if self.last {
                return Err(End::Closed);
            }
            self.flush().await?;
            self.manage_room();

            let inside = self.is_inside_command();
            if inside && self.command_since.is_none() {
                self.command_since = Some(Instant::now());
            }
            let wait = self.shared.limits.command_timeout();
            let (deadline, reason) = match authenticated {
                true => (
                    self.command_since.map(|since| since + wait),
                    "The command took too long to arrive",
                ),
                false => (
                    Some(self.session.anonymous_since + wait.min(TOKEN_TIMEOUT)),
                    "It took too long to send a token",
                ),
            };
            let read_size = match authenticated {
                true => READ_SIZE,
                false => READ_SIZE_BEFORE_AUTH,
            };
            self.input.reserve(read_size);
            let mut input = (&mut self.input).limit(read_size);
            tokio::select! {
                biased;
                _ = self.stop.wait_for(|stop| *stop), if !self.stopping => {
                    // A client that is in the middle of a command still gets its answer.
                    if !inside || !authenticated {
                        return Err(End::Closed);
                    }
                    self.stopping = true;
                }
                () = until(deadline) => return Err(End::Invalid(Failure::new(reason))),
                // Also for clients that say nothing any more.
                () = tokio::time::sleep(wait), if authenticated => self.session.check_token(),
                more = self.stream.read_buf(&mut input) => {
                    if more? == 0 {
                        return Err(End::Closed);
                    }
                }
            }
        }
    }

    /// Before reading more, takes room for the current command, or gives it up if there is none.
    fn manage_room(&mut self) {
        let needed = self.parser.command_bytes();
        let reserved = self
            .reserved
            .as_ref()
            .map_or(0, SemaphorePermit::num_permits);
        if needed > MAX_UNCOUNTED_BYTES && needed > reserved {
            let more = (needed - reserved) as u32;
            match (
                self.shared.arriving.try_acquire_many(more),
                &mut self.reserved,
            ) {
                (Ok(more), Some(reserved)) => reserved.merge(more),
                (Ok(more), None) => self.reserved = Some(more),
                (Err(_), _) => self.parser.skip(Reason::NoRoom),
            }
        }
        if self.parser.command_bytes() == 0 {
            self.reserved = None;
            if self.input.capacity() > MAX_IDLE_INPUT {
                self.input = BytesMut::from(&self.input[..]);
            }
        }
    }

    fn is_inside_command(&self) -> bool {
        self.parser.is_inside_command() || !self.input.is_empty()
    }

    /// Fails if the client doesn't take any of the answers for too long.
    async fn flush(&mut self) -> io::Result<()> {
        let wait = self.shared.limits.command_timeout();
        let mut unsent = &self.output[..];
        while !unsent.is_empty() {
            match timeout(wait, self.stream.write(unsent)).await?? {
                0 => return Err(io::ErrorKind::WriteZero.into()),
                sent => unsent = &unsent[sent..],
            }
        }
        timeout(wait, self.stream.flush()).await??;
        self.output.clear();
        // One large answer must not take up room for as long as the client is connected.
        self.output.shrink_to(MAX_UNSENT);
        Ok(())
    }
}

fn closed() -> Reply {
    Failure::with_code(
        "CLOSED",
        "The connection was closed before the answer was there",
    )
    .into()
}

async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at.into()).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AccessControl, LsmEngine};
    use std::sync::Arc;
    use tokio::io::DuplexStream;
    use tokio::sync::Semaphore;

    const ADMIN: &str = "an-admin-token-for-tests";
    const GET: &str = "*2\r\n$3\r\nGET\r\n$1\r\na\r\n";
    const PING: &str = "*1\r\n$4\r\nPING\r\n";

    /// Everything that a client can meet a limit of, with only little room.
    struct Server {
        shared: Arc<Shared>,
        stop: watch::Sender<bool>,
        _dir: tempfile::TempDir,
    }

    impl Server {
        fn new(admin_token: Option<&str>, command_timeout: Duration) -> Server {
            let dir = tempfile::tempdir().unwrap();
            let shared = Arc::new(Shared {
                engine: LsmEngine::open(dir.path()).unwrap(),
                access: AccessControl::open(dir.path(), admin_token).unwrap(),
                limits: crate::Limits::with_timeout(1, command_timeout),
                metrics: Arc::default(),
                backups: None,
                transactions: Semaphore::new(1000),
                arriving: Semaphore::new(100_000),
                searches: crate::resp::Turns::new(),
                comparisons: crate::resp::Turns::new(),
                longest_wait: LONG,
            });
            Server {
                shared,
                stop: watch::Sender::new(false),
                _dir: dir,
            }
        }

        fn connect(&self) -> DuplexStream {
            let (client, server) = tokio::io::duplex(1024 * 1024);
            let (shared, stop) = (self.shared.clone(), self.stop.subscribe());
            tokio::spawn(async move { Connection::new(server, &shared, 1, stop).run().await });
            client
        }
    }

    const LONG: Duration = Duration::from_secs(60);
    const SHORT: Duration = Duration::from_millis(100);

    async fn send(client: &mut DuplexStream, text: &str) {
        client.write_all(text.as_bytes()).await.unwrap();
    }

    /// Sends commands and returns the start of the answer.
    async fn call(client: &mut DuplexStream, text: &str) -> String {
        send(client, text).await;
        let mut buffer = [0; 1000];
        let count = timeout(LONG, client.read(&mut buffer)).await;
        String::from_utf8_lossy(&buffer[..count.unwrap().unwrap()]).into_owned()
    }

    async fn rest(client: &mut DuplexStream) -> String {
        let mut text = String::new();
        let read = timeout(LONG, client.read_to_string(&mut text)).await;
        read.expect("the connection stays open").unwrap();
        text
    }

    fn set(len: usize) -> String {
        let value = "v".repeat(len);
        format!("*3\r\n$3\r\nSET\r\n$1\r\na\r\n${len}\r\n{value}\r\n")
    }

    #[tokio::test]
    async fn refuses_work_while_the_server_is_busy() {
        let server = Server::new(None, LONG);
        let mut client = server.connect();
        let place = server.shared.limits.try_start().unwrap();
        for work in [GET, &set(1)] {
            assert!(call(&mut client, work).await.starts_with("-BUSY"));
        }
        assert_eq!(call(&mut client, PING).await, "+PONG\r\n");
        drop(place);
        assert_eq!(call(&mut client, &set(1)).await, "+OK\r\n");
    }

    /// A client that goes on after the error must not change `main` instead of its branch.
    #[tokio::test]
    async fn a_login_that_is_refused_while_busy_leads_nowhere() {
        let server = Server::new(None, LONG);
        let auth = "*3\r\n$4\r\nAUTH\r\n$4\r\nmain\r\n$1\r\nx\r\n";
        let hello = "*5\r\n$5\r\nHELLO\r\n$1\r\n3\r\n$4\r\nAUTH\r\n$4\r\nmain\r\n$1\r\nx\r\n";
        for login in [auth, hello] {
            let mut client = server.connect();
            let place = server.shared.limits.try_start().unwrap();
            assert!(call(&mut client, login).await.starts_with("-BUSY"));
            drop(place);
            assert!(call(&mut client, &set(1)).await.starts_with("-NOAUTH"));
            assert_eq!(call(&mut client, auth).await, "+OK\r\n");
            // It has logged in now, so another attempt that fails changes nothing.
            let place = server.shared.limits.try_start().unwrap();
            assert!(call(&mut client, login).await.starts_with("-BUSY"));
            drop(place);
            assert_eq!(call(&mut client, &set(1)).await, "+OK\r\n");
        }
        // Without a branch or token, there is nothing to get wrong.
        let mut client = server.connect();
        let place = server.shared.limits.try_start().unwrap();
        let hello = "*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n";
        assert!(call(&mut client, hello).await.starts_with("-BUSY"));
        drop(place);
        assert_eq!(call(&mut client, &set(1)).await, "+OK\r\n");
    }

    #[tokio::test]
    async fn large_commands_share_a_limited_room() {
        let server = Server::new(None, LONG);
        let mut first = server.connect();
        let command = set(90_000);
        let (start, end) = command.split_at(50_000);
        send(&mut first, start).await;
        while server.shared.arriving.available_permits() == 100_000 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        let mut second = server.connect();
        assert!(call(&mut second, &command).await.starts_with("-BUSY"));
        assert_eq!(call(&mut second, &set(1)).await, "+OK\r\n");

        assert_eq!(call(&mut first, end).await, "+OK\r\n");
        assert_eq!(call(&mut second, &command).await, "+OK\r\n");
        // Idle clients don't keep any of it.
        assert_eq!(call(&mut first, PING).await, "+PONG\r\n");
        assert_eq!(server.shared.arriving.available_permits(), 100_000);
    }

    #[tokio::test]
    async fn unfinished_transactions_share_a_limited_room() {
        let server = Server::new(None, LONG);
        let multi = "*1\r\n$5\r\nMULTI\r\n";
        let mut first = server.connect();
        call(&mut first, multi).await;
        assert_eq!(call(&mut first, &set(800)).await, "+QUEUED\r\n");
        let mut second = server.connect();
        call(&mut second, multi).await;
        assert!(call(&mut second, &set(800)).await.starts_with("-BUSY"));
        let exec = "*1\r\n$4\r\nEXEC\r\n";
        assert!(call(&mut second, exec).await.starts_with("-EXECABORT"));

        assert_eq!(call(&mut first, exec).await, "*1\r\n+OK\r\n");
        assert_eq!(server.shared.transactions.available_permits(), 1000);
        // Leaving gives up the room as well.
        call(&mut first, multi).await;
        call(&mut first, &set(800)).await;
        drop(first);
        while server.shared.transactions.available_permits() < 1000 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    #[tokio::test]
    async fn gives_up_on_commands_and_tokens_that_do_not_arrive() {
        let server = Server::new(None, SHORT);
        let mut idle = server.connect();
        let mut slow = server.connect();
        send(&mut slow, "*1\r\n$4\r\nPI").await;
        assert!(rest(&mut slow).await.contains("too long to arrive"));
        tokio::time::sleep(SHORT * 2).await;
        assert_eq!(call(&mut idle, PING).await, "+PONG\r\n");

        let server = Server::new(Some(ADMIN), SHORT);
        let mut silent = server.connect();
        assert!(rest(&mut silent).await.contains("too long to send a token"));
        // Other commands don't win any time.
        let mut busy = server.connect();
        let started = Instant::now();
        while timeout(SHORT, busy.write_all(PING.as_bytes()))
            .await
            .is_ok_and(|sent| sent.is_ok())
        {
            assert!(started.elapsed() < LONG);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut known = server.connect();
        let auth = format!("*2\r\n$4\r\nAUTH\r\n${}\r\n{ADMIN}\r\n", ADMIN.len());
        assert_eq!(call(&mut known, &auth).await, "+OK\r\n");
        tokio::time::sleep(SHORT * 2).await;
        assert_eq!(call(&mut known, PING).await, "+PONG\r\n");
    }

    /// Waits for the client to be told to leave, however it passes the time.
    #[tokio::test]
    async fn a_revoked_token_gives_up_its_connection_and_room() {
        let server = Server::new(Some(ADMIN), SHORT);
        let engine = &server.shared.engine;
        let access = &server.shared.access;
        let admin = || crate::Caller::new(access, engine, Some(ADMIN.to_string())).unwrap();
        for idle in [true, false] {
            let new = crate::auth::NewToken {
                branch: "main".to_string(),
                access: crate::Access::Write,
                expires_in: None,
            };
            let (token, info) = admin().tokens().unwrap().create(new).await.unwrap();
            let mut client = server.connect();
            let auth = format!("*2\r\n$4\r\nAUTH\r\n${}\r\n{token}\r\n", token.len());
            assert_eq!(call(&mut client, &auth).await, "+OK\r\n");
            call(&mut client, "*1\r\n$5\r\nMULTI\r\n").await;
            assert_eq!(call(&mut client, &set(100)).await, "+QUEUED\r\n");
            assert!(admin().tokens().unwrap().revoke(info.id).await.unwrap());
            if !idle {
                assert!(call(&mut client, &set(100)).await.starts_with("-NOAUTH"));
                assert_eq!(server.shared.transactions.available_permits(), 1000);
                assert!(call(&mut client, PING).await.starts_with("-NOAUTH"));
            }
            assert!(rest(&mut client).await.contains("too long to send a token"));
            assert_eq!(server.shared.transactions.available_permits(), 1000);
        }
    }

    /// Asks for a position, and then for changes that don't come.
    async fn wait_for_changes(client: &mut DuplexStream) {
        let answer = call(client, "*1\r\n$10\r\nKV.CHANGES\r\n").await;
        let position = answer.split("\r\n").nth(2).unwrap();
        let since = format!("$5\r\nSINCE\r\n${}\r\n{position}\r\n", position.len());
        let wait = format!("*5\r\n$10\r\nKV.CHANGES\r\n{since}$4\r\nWAIT\r\n$5\r\n60000\r\n");
        send(client, &wait).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    #[tokio::test]
    async fn waiting_for_changes_holds_up_nothing() {
        // There is room for a single request.
        let server = Server::new(None, LONG);
        let mut clients = [server.connect(), server.connect()];
        for client in &mut clients {
            wait_for_changes(client).await;
        }
        let mut other = server.connect();
        assert_eq!(call(&mut other, &set(1)).await, "+OK\r\n");
        for client in &mut clients {
            assert!(call(client, "").await.contains("$1\r\na\r\n"));
            wait_for_changes(client).await;
        }
        server.stop.send_replace(true);
        for client in &mut clients {
            assert!(rest(client).await.starts_with("-CLOSED"));
        }
    }

    #[tokio::test]
    async fn a_revoked_token_hears_of_no_more_changes() {
        for change in [true, false] {
            let server = Server::new(Some(ADMIN), if change { LONG } else { SHORT });
            let (engine, access) = (&server.shared.engine, &server.shared.access);
            let admin = crate::Caller::new(access, engine, Some(ADMIN.to_string())).unwrap();
            let new = crate::auth::NewToken {
                branch: "main".to_string(),
                access: crate::Access::Read,
                expires_in: None,
            };
            let (token, info) = admin.tokens().unwrap().create(new).await.unwrap();
            let mut client = server.connect();
            let auth = format!("*2\r\n$4\r\nAUTH\r\n${}\r\n{token}\r\n", token.len());
            assert_eq!(call(&mut client, &auth).await, "+OK\r\n");
            wait_for_changes(&mut client).await;
            // This doesn't wait for the client either.
            assert!(admin.tokens().unwrap().revoke(info.id).await.unwrap());
            if change {
                engine.put("a".parse().unwrap(), "1".into()).await.unwrap();
            }
            assert!(call(&mut client, "").await.starts_with("-NOAUTH"));
        }
    }

    #[tokio::test]
    async fn stopping_finishes_the_command_that_is_arriving() {
        let server = Server::new(None, LONG);
        let mut idle = server.connect();
        assert_eq!(call(&mut idle, PING).await, "+PONG\r\n");
        let mut slow = server.connect();
        let (start, end) = PING.split_at(8);
        assert_eq!(
            call(&mut slow, &(PING.to_string() + start)).await,
            "+PONG\r\n"
        );
        server.stop.send_replace(true);
        assert_eq!(rest(&mut idle).await, "");
        send(&mut slow, &(end.to_string() + start)).await;
        assert_eq!(rest(&mut slow).await, "+PONG\r\n");
    }
}
