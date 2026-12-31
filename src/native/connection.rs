//! Works on the requests of one client, several at the same time.

use std::io;
use std::pin::{pin, Pin};
use std::time::Instant;

use bytes::BytesMut;
use futures_util::stream::FuturesUnordered;
use futures_util::{Future, FutureExt, StreamExt};
use tokio::sync::{watch, SemaphorePermit};
use tracing::{info, warn};

use super::codec::{encode_answer, Frame, Invalid, Reader, Reason, Request};
use super::GREETING;
use crate::auth::{AccessError, TokenFeed};
use crate::commands::{
    self, busy, existing_branch, Answer, Arguments, Context, Failure, KeyCommand, Reply, Shared,
    Step, Task, Transaction, Write,
};
use crate::copying::{self, PROTOCOL};
use crate::error::DatastoreError;
use crate::limits::{MAX_COMMAND_BYTES, TOKEN_TIMEOUT};
use crate::metrics::InProgress;
use crate::server::{close, read, send_all, stopped, until, ClientStream, New};
use crate::BranchName;

/// How much is read at once.
const READ_SIZE: usize = 16 * 1024;
/// The room for larger requests is limited for all clients together. Otherwise they could fill up
/// the memory with requests that never end.
const MAX_UNCOUNTED_BYTES: usize = 16 * 1024;
/// How much room for input a client keeps between requests.
const MAX_IDLE_INPUT: usize = 64 * 1024;
/// Answers are sent when there are this many bytes, even if more are on their way.
const MAX_UNSENT: usize = 64 * 1024;
/// How many writes that arrive together are saved together, and how many reads are answered
/// together. This saves time, and one client then takes up fewer places.
const MAX_TOGETHER: usize = 128;
/// How many pieces of work the server does for one client at once. No more requests are read
/// until one is done.
const MAX_WORK: usize = 16;
/// The same for commands that wait for changes. These don't count as work.
const MAX_WAITING: usize = 100;

/// How large the finished answers can be that a client has not read, before they need room that
/// all clients share. More than any single answer has, so a client that reads one after the other
/// never depends on what others do.
const MAX_UNCOUNTED_ANSWERS: usize = 16 * 1024 * 1024;
/// Smaller answers never need any.
const MAX_SMALL_ANSWER: usize = 16 * 1024;

/// Label of the metrics for all commands that don't exist.
const UNKNOWN: &str = "unknown";
/// The same for several commands in one request.
const TRANSACTION: &str = "TRANSACTION";
/// What there is besides the commands of the database.
const OWN_COMMANDS: [&str; 3] = ["AUTH", "PING", "COPY.FOLLOW"];
/// These do their work in several steps. If a later one fails, those before it stay.
const COMMANDS_WITH_STEPS: [&str; 3] = ["INDEX.CREATE", "INDEX.DROP", "VEC.DROP"];

/// What the answer to a request needs to know about it.
struct Label {
    id: u32,
    name: &'static str,
    started: Instant,
    /// Whether an error can take the place of the answer, because nothing was changed.
    only_reads: bool,
}

/// Answers that have not been sent.
#[derive(Default)]
struct Unsent<'a> {
    bytes: usize,
    room: Vec<SemaphorePermit<'a>>,
}

/// Requests that are worked on together.
enum Batch {
    Writes(Vec<Write>),
    Reads(Vec<KeyCommand>),
}

struct Pending<'a> {
    branch: BranchName,
    labels: Vec<Label>,
    batch: Batch,
    room: Vec<SemaphorePermit<'a>>,
}

/// A piece of work that has ended.
struct Done<'a> {
    answers: Vec<(Label, Reply)>,
    /// Reads that have no answer yet, because those before them are large.
    left: Option<Pending<'a>>,
    waited: bool,
    /// The room that the requests took up until now.
    room: Vec<SemaphorePermit<'a>>,
}

type Work<'a> = Pin<Box<dyn Future<Output = Done<'a>> + Send + 'a>>;

/// Why no more requests are read.
enum End {
    /// The client won't send any more.
    Left,
    Stopping,
    Invalid(Failure),
    /// The client is a server that wants to be a copy of this one.
    Copy(u32, TokenFeed),
}

impl From<Invalid> for End {
    fn from(Invalid(reason): Invalid) -> End {
        End::Invalid(Failure::new(format!("Protocol error: {reason}")))
    }
}

pub struct Connection<'a, S> {
    stream: S,
    shared: &'a Shared,
    /// The branch in it is the one for requests that don't name any.
    context: Context<'a>,
    stop: watch::Receiver<bool>,
    greeted: bool,
    reader: Reader,
    input: BytesMut,
    output: Vec<u8>,
    /// What is in `output`, and finished answers that aren't in it yet.
    unsent: Unsent<'a>,
    work: FuturesUnordered<Work<'a>>,
    waiting: usize,
    /// Tells work that only reads that nobody will see its answer.
    left: watch::Sender<bool>,
    /// Since when there has been nobody with a token.
    anonymous_since: Instant,
    /// When the client started to send the current request.
    request_since: Option<Instant>,
    /// For a large request, the room that it takes up.
    reserved: Option<SemaphorePermit<'a>>,
}

impl<'a, S: ClientStream> Connection<'a, S> {
    pub fn new(new: New<'a, S>) -> Self {
        Connection {
            stream: new.stream,
            shared: new.shared,
            context: Context::new(new.shared),
            stop: new.stop,
            greeted: false,
            reader: Reader::default(),
            input: new.input,
            output: GREETING.to_vec(),
            unsent: Unsent::default(),
            work: FuturesUnordered::new(),
            waiting: 0,
            left: watch::Sender::new(false),
            anonymous_since: new.since,
            request_since: None,
            reserved: None,
        }
    }

    /// Answers requests until the client leaves or the server stops. Ends with an error if an
    /// answer can't be sent.
    pub async fn run(mut self) -> io::Result<()> {
        let mut end = self.serve().await;
        if matches!(end, Ok(End::Left) | Err(_)) {
            self.left.send_replace(true);
        }
        // Every request that was read gets its answer first. So if the last frame arrives, the
        // client knows that nothing without an answer was done.
        while let Some(done) = self.work.next().await {
            self.finish(done);
            // Writes go on without the client, as it may have left without waiting for them.
            if end.is_err() {
                self.output.clear();
            } else if self.output.len() > MAX_UNSENT {
                if let Err(e) = self.flush().await {
                    self.left.send_replace(true);
                    end = Err(e);
                }
            }
        }
        let failure = match end? {
            End::Left => None,
            End::Stopping => Some(Failure::with_code("STOPPING", "The server stops")),
            End::Invalid(failure) => Some(failure),
            End::Copy(id, tokens) => {
                encode_answer(&mut self.output, id, &Reply::Status("OK"), true);
                self.flush().await?;
                return self.send_copy(tokens).await;
            }
        };
        if let Some(failure) = &failure {
            encode_answer(&mut self.output, 0, &failure.clone().into(), true);
        }
        self.flush().await?;
        close(self.stream, failure.is_some()).await
    }

    async fn serve(&mut self) -> io::Result<End> {
        loop {
            let may_read = match self.read_requests() {
                Ok(may_read) => may_read,
                Err(end) => return Ok(end),
            };
            self.manage_room();
            // More answers may be ready, and are then sent together.
            if self.output.len() > MAX_UNSENT {
                self.flush().await?;
                if !may_read {
                    continue;
                }
            }
            if !may_read || !self.reader.is_inside_request(&self.input) {
                self.request_since = None;
            } else if self.request_since.is_none() {
                self.request_since = Some(Instant::now());
            }
            let wait = self.shared.limits.command_timeout();
            let is_stranger = self.context.is_stranger();
            let (deadline, reason) = match is_stranger {
                false => (
                    self.request_since.map(|since| since + wait),
                    "The request took too long to arrive",
                ),
                true => (
                    Some(self.anonymous_since + wait.min(TOKEN_TIMEOUT)),
                    "It took too long to send a token",
                ),
            };
            tokio::select! {
                biased;
                () = stopped(&mut self.stop) => return Ok(End::Stopping),
                Some(done) = self.work.next() => self.finish(done),
                () = std::future::ready(()), if !self.output.is_empty() => self.flush().await?,
                () = until(deadline) => return Ok(End::Invalid(Failure::new(reason))),
                // Also for clients that say nothing any more.
                () = tokio::time::sleep(wait), if !is_stranger => self.check_token(),
                has_more = receive(&mut self.stream, &mut self.input, may_read) => {
                    if !has_more? {
                        return Ok(End::Left);
                    }
                }
            }
        }
    }

    /// Starts to work on the requests that have arrived. Returns whether it got through all of
    /// them, so that there may be more.
    fn read_requests(&mut self) -> Result<bool, End> {
        if !self.greeted {
            let start = self.input.len().min(GREETING.len());
            if self.input[..start] != GREETING[..start] {
                return Err(End::Invalid(Failure::with_code(
                    "NOPROTO",
                    "This server only speaks version 1 of the protocol, which starts with \
                     \"tortoise/1\" and a line break",
                )));
            }
            if start < GREETING.len() {
                return Ok(true);
            }
            self.input = self.input.split_off(start);
            self.greeted = true;
        }
        let mut pending: Option<Pending<'a>> = None;
        let may_read = loop {
            let is_busy = self.work.len() - self.waiting >= MAX_WORK;
            if is_busy || self.output.len() > MAX_UNSENT {
                break false;
            }
            self.check_token();
            let known = !self.context.is_stranger();
            let request = match self.reader.next(&mut self.input, known) {
                Ok(None) => break true,
                Ok(Some(Frame::Request(request))) => request,
                Ok(Some(Frame::Skipped(id, reason))) => {
                    self.reserved = None;
                    self.request_since = None;
                    let failure = match reason {
                        Reason::TooLarge => Failure::new(format!(
                            "The request is too large. The most is {MAX_COMMAND_BYTES} bytes"
                        )),
                        Reason::NoRoom => busy(),
                    };
                    self.refuse(Label::new(id, UNKNOWN), failure);
                    continue;
                }
                Err(invalid) => {
                    self.start_batch(pending);
                    return Err(invalid.into());
                }
            };
            self.request_since = None;
            let result = self.start(request, &mut pending);
            if let Err(end) = result {
                self.start_batch(pending);
                return Err(end);
            }
        };
        self.start_batch(pending);
        Ok(may_read)
    }

    /// Starts to work on a request, or puts it with others of its kind.
    fn start(&mut self, request: Request, pending: &mut Option<Pending<'a>>) -> Result<(), End> {
        let room = self.reserved.take();
        let mut label = Label::new(request.id, UNKNOWN);
        let step = match self.interpret(request, &mut label.name) {
            Ok(step) => step,
            Err(failure) => {
                self.refuse(label, failure);
                return Ok(());
            }
        };
        match step {
            Todo::Reply(reply) => self.answer(label, &reply),
            Todo::Copy(tokens) => {
                if !self.input.is_empty() {
                    return Err(Invalid("nothing may follow COPY.FOLLOW before its answer").into());
                }
                return Err(End::Copy(label.id, tokens));
            }
            Todo::Write(branch, write) => {
                let fits = |pending: &Pending| {
                    matches!(pending.batch, Batch::Writes(_)) && pending.fits(&branch)
                };
                if !pending.as_ref().is_some_and(fits) {
                    let new = Pending::new(branch, Batch::Writes(Vec::new()));
                    self.start_batch(pending.replace(new));
                }
                if let Some(pending) = pending {
                    pending.labels.push(label);
                    pending.room.extend(room);
                    if let Batch::Writes(writes) = &mut pending.batch {
                        writes.push(write);
                    }
                }
            }
            Todo::Read(branch, read) => {
                label.only_reads = true;
                let fits = |pending: &Pending| {
                    matches!(pending.batch, Batch::Reads(_)) && pending.fits(&branch)
                };
                if !pending.as_ref().is_some_and(fits) {
                    let new = Pending::new(branch, Batch::Reads(Vec::new()));
                    self.start_batch(pending.replace(new));
                }
                if let Some(pending) = pending {
                    pending.labels.push(label);
                    pending.room.extend(room);
                    if let Batch::Reads(reads) = &mut pending.batch {
                        reads.push(read);
                    }
                }
            }
            Todo::Task(branch, task) => {
                let waited = label.name == "KV.CHANGES";
                if waited && self.waiting == MAX_WAITING {
                    let failure = Failure::new(format!(
                        "A connection can have up to {MAX_WAITING} KV.CHANGES at once"
                    ));
                    self.refuse(label, failure);
                    return Ok(());
                }
                self.waiting += usize::from(waited);
                let only_reads = commands::only_reads(label.name, &task);
                label.only_reads = only_reads;
                let (context, name) = (self.context_for(branch), label.name);
                let work = async move { context.run(name, task).await };
                self.start_work(label, room, only_reads, waited, work);
            }
            Todo::Transaction(branch, transaction) => {
                let context = self.context_for(branch);
                let only_reads = !transaction.writes();
                label.only_reads = only_reads;
                let work = async move {
                    let Some(_place) = context.shared.limits.try_start() else {
                        return Err(busy());
                    };
                    context.transact(transaction).await
                };
                self.start_work(label, room, only_reads, false, work);
            }
        }
        Ok(())
    }

    fn context_for(&self, branch: BranchName) -> Context<'a> {
        Context {
            branch,
            ..self.context.clone()
        }
    }

    fn start_work(
        &mut self,
        label: Label,
        room: Option<SemaphorePermit<'a>>,
        only_reads: bool,
        waited: bool,
        work: impl Future<Output = Answer> + Send + 'a,
    ) {
        let (mut left, mut stop) = (self.left.subscribe(), self.stop.clone());
        self.work.push(Box::pin(async move {
            let answer = tokio::select! {
                biased;
                answer = work => answer,
                () = stopped(&mut left), if only_reads => Err(closed()),
                // Nobody has to wait for changes that may never come.
                () = stopped(&mut stop), if waited => Err(closed()),
            };
            Done {
                answers: vec![(label, answer.unwrap_or_else(Reply::from))],
                left: None,
                waited,
                room: room.into_iter().collect(),
            }
        }));
    }

    /// Starts to work on requests that belong together.
    fn start_batch(&mut self, pending: Option<Pending<'a>>) {
        let Some(Pending {
            branch,
            mut labels,
            batch,
            room,
        }) = pending
        else {
            return;
        };
        let context = self.context_for(branch.clone());
        let mut left = self.left.subscribe();
        let mut work: Work<'a> = Box::pin(async move {
            let (answers, rest) = match batch {
                Batch::Writes(writes) => (context.write(writes).await, Vec::new()),
                Batch::Reads(reads) => {
                    let count = reads.len();
                    tokio::select! {
                        biased;
                        answered = context.read_first(reads, MAX_UNSENT) => answered,
                        () = stopped(&mut left) => {
                            (vec![Err(closed()); count], Vec::new())
                        }
                    }
                }
            };
            let rest_labels = labels.split_off(answers.len());
            debug_assert_eq!(rest_labels.len(), rest.len());
            let answers = answers.into_iter().map(|a| a.unwrap_or_else(Reply::from));
            let left = (!rest.is_empty()).then(|| Pending {
                branch,
                labels: rest_labels,
                batch: Batch::Reads(rest),
                room: Vec::new(),
            });
            Done {
                answers: labels.into_iter().zip(answers).collect(),
                left,
                waited: false,
                room,
            }
        });
        // Reads of what is in memory are ready at once, which saves waiting for them.
        match (&mut work).now_or_never() {
            Some(done) => self.finish(done),
            None => self.work.push(work),
        }
    }

    fn finish(&mut self, mut done: Done<'a>) {
        self.unsent.add(&mut done, self.shared);
        self.put(done);
    }

    fn put(&mut self, done: Done<'a>) {
        self.waiting -= usize::from(done.waited);
        for (label, reply) in done.answers {
            self.answer(label, &reply);
        }
        self.start_batch(done.left);
    }

    /// The answer to a request after it was worked on.
    fn answer(&mut self, label: Label, reply: &Reply) {
        let unchanged = match reply {
            Reply::Failure(failure) => {
                failure.code != "FAILED" && !COMMANDS_WITH_STEPS.contains(&label.name)
            }
            _ => true,
        };
        self.send(label, reply, unchanged);
    }

    /// The answer to a request on which no work was started.
    fn refuse(&mut self, label: Label, failure: Failure) {
        self.send(label, &failure.into(), true);
    }

    fn send(&mut self, label: Label, reply: &Reply, unchanged: bool) {
        let Label {
            id, name, started, ..
        } = label;
        self.shared.metrics.record(name, started, reply);
        encode_answer(&mut self.output, id, reply, unchanged);
    }

    /// Works out what to do for a request, and puts the name of its command into `label`.
    fn interpret(&mut self, request: Request, label: &mut &'static str) -> Result<Todo, Failure> {
        let mut commands = Vec::with_capacity(request.commands.len());
        for parts in request.commands {
            let mut parts = parts.into_iter();
            let sent_name = parts.next().unwrap_or_default();
            let name = commands::find(&sent_name, &commands::COMMANDS)
                .or_else(|| commands::find(&sent_name, &OWN_COMMANDS));
            // Without a token, clients don't learn which commands there are.
            if self.context.caller.is_none() && name != Some("AUTH") {
                return Err(AccessError::NoToken.into());
            }
            let name = name.ok_or_else(|| unknown(&sent_name))?;
            commands.push((name, Arguments::new(name, parts)));
        }
        let is_alone = commands.len() == 1;
        if is_alone {
            *label = commands[0].0;
        }
        match commands.pop() {
            Some((name, arguments)) if is_alone && OWN_COMMANDS.contains(&name) => {
                return self.run_own(name, arguments);
            }
            last => commands.extend(last),
        }
        let branch = match request.branch.is_empty() {
            true => self.context.branch.clone(),
            false => existing_branch(request.branch)?,
        };
        if !is_alone {
            *label = TRANSACTION;
            let mut transaction = Transaction::default();
            for (i, (name, mut arguments)) in commands.into_iter().enumerate() {
                let command = KeyCommand::parse(name, &mut arguments).and_then(|command| {
                    command.ok_or_else(|| {
                        Failure::new(format!(
                            "{name} can't be in one request with other commands"
                        ))
                    })
                });
                let added = command.and_then(|command| transaction.add(command));
                added.map_err(|failure| Failure {
                    message: format!("Command {}: {}", i + 1, failure.message),
                    ..failure
                })?;
            }
            return Ok(Todo::Transaction(branch, transaction));
        }
        let Some((name, arguments)) = commands.pop() else {
            return Err(Failure::new("The request has no command"));
        };
        Ok(match Step::parse(name, arguments)? {
            Step::Write(write) => Todo::Write(branch, write),
            Step::Other(Task::Read(read)) if !read.is_search() => Todo::Read(branch, read),
            Step::Other(task) => Todo::Task(branch, task),
        })
    }

    fn run_own(&mut self, name: &str, mut arguments: Arguments) -> Result<Todo, Failure> {
        match name {
            "AUTH" => {
                let token = arguments.text()?;
                arguments.end()?;
                let Some(_place) = self.shared.limits.try_start() else {
                    return Err(busy());
                };
                let caller = self.context.log_in(token)?;
                self.context.branch = caller.only_branch()?.unwrap_or_else(BranchName::main);
                self.context.caller = Some(caller);
                Ok(Todo::Reply(Reply::Status("OK")))
            }
            "PING" => {
                arguments.end()?;
                Ok(Todo::Reply(Reply::Status("PONG")))
            }
            _ => {
                let protocol: u64 = arguments.number()?;
                arguments.end()?;
                let tokens = self.context.caller()?.copy_tokens()?;
                if self.shared.engine.is_copy() {
                    return Err(DatastoreError::Follower.into());
                }
                if protocol != PROTOCOL {
                    return Err(Failure::new(
                        "The servers have versions of Tortoise that don't fit together",
                    ));
                }
                Ok(Todo::Copy(tokens))
            }
        }
    }

    /// Forgets a client whose token has been revoked or has expired. Otherwise it could keep its
    /// connection by never using any data.
    fn check_token(&mut self) {
        let caller = self.context.caller.as_ref();
        if caller.is_some_and(|caller| !caller.is_valid()) {
            self.context.caller = None;
            self.anonymous_since = Instant::now();
        }
    }

    /// Before reading more, takes room for the request that is arriving.
    fn manage_room(&mut self) {
        let needed = self.reader.request_bytes(&self.input);
        if needed > MAX_UNCOUNTED_BYTES && self.reserved.is_none() {
            match self.shared.arriving.try_acquire_many(needed as u32) {
                Ok(room) => self.reserved = Some(room),
                Err(_) => self.reader.skip_frame(&mut self.input, Reason::NoRoom),
            }
        }
        if self.input.is_empty() && self.input.capacity() > MAX_IDLE_INPUT {
            self.input = BytesMut::new();
        }
    }

    /// Sends the answers, which takes as long as the client wants. The work goes on meanwhile, or
    /// it would keep what others wait for, such as its turn to search. There can be new answers
    /// afterwards.
    async fn flush(&mut self) -> io::Result<()> {
        let wait = self.shared.limits.command_timeout();
        // No more than the work that was in progress, because nothing new is read or started.
        let mut all_done = Vec::new();
        let sending = std::mem::take(&mut self.unsent);
        self.unsent.bytes = sending.bytes;
        let sent = {
            let mut send = pin!(send_all(&mut self.stream, &self.output, wait));
            loop {
                tokio::select! {
                    biased;
                    sent = &mut send => break sent,
                    Some(mut done) = self.work.next() => {
                        done.room.clear();
                        self.unsent.add(&mut done, self.shared);
                        all_done.push(done);
                    }
                }
            }
        };
        self.output.clear();
        // One large answer must not take up room for as long as the client is connected.
        self.output.shrink_to(MAX_UNSENT);
        self.unsent.bytes -= sending.bytes;
        drop(sending);
        for done in all_done {
            self.put(done);
        }
        sent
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
}

/// What a request asks for.
enum Todo {
    Reply(Reply),
    Write(BranchName, Write),
    Read(BranchName, KeyCommand),
    Task(BranchName, Task),
    Transaction(BranchName, Transaction),
    Copy(TokenFeed),
}

impl<'a> Unsent<'a> {
    /// Finds room for the answers. A client that asks for much and reads nothing could otherwise
    /// fill up the memory. If there is none, reads are refused after all.
    fn add(&mut self, done: &mut Done<'a>, shared: &'a Shared) {
        for (label, reply) in &mut done.answers {
            let mut bytes = reply.bytes();
            if bytes > MAX_SMALL_ANSWER && self.bytes + bytes > MAX_UNCOUNTED_ANSWERS {
                let needed = u32::try_from(bytes).unwrap_or(u32::MAX);
                match shared.unread.try_acquire_many(needed) {
                    Ok(room) => self.room.push(room),
                    Err(_) if label.only_reads => {
                        *reply = busy().into();
                        bytes = reply.bytes();
                    }
                    // The client has to know that something was changed.
                    Err(_) => {}
                }
            }
            self.bytes += bytes;
        }
    }
}

impl Label {
    fn new(id: u32, name: &'static str) -> Label {
        Label {
            id,
            name,
            started: Instant::now(),
            only_reads: false,
        }
    }
}

impl<'a> Pending<'a> {
    fn new(branch: BranchName, batch: Batch) -> Pending<'a> {
        Pending {
            branch,
            labels: Vec::new(),
            batch,
            room: Vec::new(),
        }
    }

    /// Whether another request for this branch can be added.
    fn fits(&self, branch: &BranchName) -> bool {
        self.branch == *branch && self.labels.len() < MAX_TOGETHER
    }
}

/// Waits for more input, or only until the client leaves if none may be read now. Returns whether
/// the client is still there.
async fn receive(
    stream: &mut impl ClientStream,
    input: &mut BytesMut,
    may_read: bool,
) -> io::Result<bool> {
    match may_read {
        true => Ok(read(stream, input, READ_SIZE).await? > 0),
        false => {
            stream.left().await;
            Ok(false)
        }
    }
}

fn closed() -> Failure {
    Failure::with_code("CLOSED", "The connection ended before the answer was there")
}

fn unknown(name: &[u8]) -> Failure {
    let instead = match name.to_ascii_uppercase().as_slice() {
        b"MULTI" | b"EXEC" | b"DISCARD" => {
            "Commands that are in one request take effect together, so there is no MULTI"
        }
        b"WATCH" | b"UNWATCH" => "There is no WATCH. Use KV.UPDATE with IFVERSION",
        b"BRANCH.USE" | b"SELECT" => "Every request names its branch, so there is none to choose",
        _ => return commands::unknown(name),
    };
    Failure::new(instead)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
    use tokio::sync::Semaphore;
    use tokio::time::timeout;

    use super::*;
    use crate::commands::Turns;
    use crate::native::{encode_request, read_answer, Answer, FRAME_START};
    use crate::{AccessControl, Limits, LsmEngine};

    const ADMIN: &str = "an-admin-token-for-tests";
    const LONG: Duration = Duration::from_secs(60);
    const SHORT: Duration = Duration::from_millis(100);

    /// Has only little room, and works on one request at a time.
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
                limits: Limits::with_timeout(1, command_timeout),
                metrics: Arc::default(),
                backups: None,
                transactions: Semaphore::new(1000),
                arriving: Semaphore::new(100_000),
                unread: Semaphore::new(20_000_000),
                searches: Turns::new(),
                comparisons: Turns::new(),
                longest_wait: LONG,
            });
            Server {
                shared,
                stop: watch::Sender::new(false),
                _dir: dir,
            }
        }

        async fn connect(&self) -> DuplexStream {
            let (mut client, server) = tokio::io::duplex(1024 * 1024);
            let (shared, stop) = (self.shared.clone(), self.stop.subscribe());
            tokio::spawn(async move { crate::server::talk(server, &shared, 1, stop).await });
            client.write_all(GREETING).await.unwrap();
            let mut greeting = [0; GREETING.len()];
            client.read_exact(&mut greeting).await.unwrap();
            client
        }
    }

    fn request(id: u32, parts: &[&str]) -> Vec<u8> {
        let mut out = Vec::new();
        encode_request(&mut out, id, "", &[parts]);
        out
    }

    /// The number of the next answer, and its text or the code of the error.
    async fn answer(client: &mut DuplexStream) -> (u32, String) {
        let mut start = [0; FRAME_START];
        let read = timeout(LONG, client.read_exact(&mut start)).await;
        read.expect("an answer in time").unwrap();
        let length = u32::from_le_bytes(start[..4].try_into().unwrap()) as usize - 4;
        let mut body = vec![0; length];
        client.read_exact(&mut body).await.unwrap();
        let text = match read_answer(&body).unwrap() {
            Answer::Error(refused) => {
                assert!(refused.unchanged);
                refused.code
            }
            answer => answer.to_string(),
        };
        (u32::from_le_bytes(start[4..].try_into().unwrap()), text)
    }

    async fn call(client: &mut DuplexStream, parts: &[&str]) -> String {
        client.write_all(&request(1, parts)).await.unwrap();
        answer(client).await.1
    }

    #[tokio::test]
    async fn refuses_work_while_the_server_is_busy() {
        let server = Server::new(None, LONG);
        let mut client = server.connect().await;
        let place = server.shared.limits.try_start().unwrap();
        for work in [&["GET", "a"][..], &["SET", "a", "1"], &["BRANCH.LIST"]] {
            assert_eq!(call(&mut client, work).await, "BUSY");
        }
        assert_eq!(call(&mut client, &["PING"]).await, "PONG");
        drop(place);
        assert_eq!(call(&mut client, &["SET", "a", "1"]).await, "OK");
    }

    #[tokio::test]
    async fn a_refused_request_gives_back_its_room() {
        let server = Server::new(None, LONG);
        let mut client = server.connect().await;
        let request = request(1, &["GET"; 10_000]);
        let (start, end) = request.split_at(50_000);
        client.write_all(start).await.unwrap();
        while server.shared.arriving.available_permits() == 100_000 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        client.write_all(end).await.unwrap();
        assert_eq!(answer(&mut client).await, (1, "ERR".to_string()));
        assert_eq!(server.shared.arriving.available_permits(), 100_000);
    }

    #[tokio::test]
    async fn answers_that_nobody_reads_share_a_limited_room() {
        let mut server = Server::new(None, LONG);
        let shared = Arc::get_mut(&mut server.shared).unwrap();
        shared.limits = Limits::with_timeout(100, LONG);
        shared.arriving = Semaphore::new(10_000_000);
        let mut client = server.connect().await;
        let value = "v".repeat(4_000_000);
        assert_eq!(call(&mut client, &["SET", "a", &value]).await, "OK");
        // Not together, or the later reads would wait until the first answer is sent.
        let mut sent = Vec::new();
        for id in 1..=16 {
            let get: [&[&str]; 2] = [&["GET", "a"], &["GET", "a"]];
            encode_request(&mut sent, id, "", &get);
        }
        client.write_all(&sent).await.unwrap();
        // Two of them need no room, and two more fit into it.
        while server.shared.unread.available_permits() > 5_000_000 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(SHORT).await;
        // Others that read their answers aren't affected.
        let mut other = server.connect().await;
        assert_eq!(call(&mut other, &["GET", "a"]).await.len(), value.len());

        let mut refused = 0;
        for _ in 0..16 {
            refused += usize::from(answer(&mut client).await.1 == "BUSY");
        }
        assert!((8..=13).contains(&refused), "{refused} were refused");
        assert_eq!(call(&mut client, &["PING"]).await, "PONG");
        assert_eq!(server.shared.unread.available_permits(), 20_000_000);
    }

    #[tokio::test]
    async fn a_refused_request_takes_no_time_from_the_next() {
        let wait = Duration::from_secs(2);
        let server = Server::new(None, wait);
        let mut client = server.connect().await;
        let mut sent = request(1, &["GET"; 10_000]);
        let next = sent.len() + 5;
        sent.extend(request(2, &["PING"]));
        client.write_all(&sent[..100]).await.unwrap();
        tokio::time::sleep(wait * 6 / 10).await;
        client.write_all(&sent[100..next]).await.unwrap();
        assert_eq!(answer(&mut client).await, (1, "ERR".to_string()));
        tokio::time::sleep(wait * 6 / 10).await;
        client.write_all(&sent[next..]).await.unwrap();
        assert_eq!(answer(&mut client).await, (2, "PONG".to_string()));
    }

    /// However many of them there are, they share one place.
    #[tokio::test]
    async fn requests_that_arrive_together_are_worked_on_together() {
        let server = Server::new(None, LONG);
        let mut client = server.connect().await;
        let sent: Vec<u8> = (1..=100)
            .flat_map(|id| request(id, &["SET", &format!("k{id}"), "1"]))
            .collect();
        client.write_all(&sent).await.unwrap();
        for id in 1..=100 {
            assert_eq!(answer(&mut client).await, (id, "OK".to_string()));
        }
    }

    #[tokio::test]
    async fn large_requests_share_a_limited_room() {
        let server = Server::new(None, LONG);
        let large = "v".repeat(90_000);
        let set = request(7, &["SET", "a", &large]);
        let (start, end) = set.split_at(50_000);
        let mut first = server.connect().await;
        first.write_all(start).await.unwrap();
        while server.shared.arriving.available_permits() == 100_000 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let mut second = server.connect().await;
        assert_eq!(call(&mut second, &["SET", "a", &large]).await, "BUSY");
        assert_eq!(call(&mut second, &["SET", "a", "1"]).await, "OK");
        first.write_all(end).await.unwrap();
        assert_eq!(answer(&mut first).await, (7, "OK".to_string()));
        assert_eq!(call(&mut second, &["SET", "a", &large]).await, "OK");
        assert_eq!(server.shared.arriving.available_permits(), 100_000);
    }

    #[tokio::test]
    async fn gives_up_on_requests_and_tokens_that_do_not_arrive() {
        let gone = |answer: (u32, String)| assert_eq!(answer, (0, "ERR".to_string()));
        let server = Server::new(None, SHORT);
        let mut idle = server.connect().await;
        let mut slow = server.connect().await;
        slow.write_all(&request(1, &["PING"])[..9]).await.unwrap();
        gone(answer(&mut slow).await);
        tokio::time::sleep(SHORT * 2).await;
        assert_eq!(call(&mut idle, &["PING"]).await, "PONG");

        // A client that never stops sending has always sent part of a request.
        let mut steady = server.connect().await;
        let ping = request(1, &["PING"]);
        steady.write_all(&ping[..9]).await.unwrap();
        for _ in 0..15 {
            tokio::time::sleep(SHORT / 5).await;
            steady.write_all(&ping[9..]).await.unwrap();
            steady.write_all(&ping[..9]).await.unwrap();
            assert_eq!(answer(&mut steady).await.1, "PONG");
        }

        let server = Server::new(Some(ADMIN), SHORT);
        gone(answer(&mut server.connect().await).await);
        // Other commands don't win any time.
        let mut busy = server.connect().await;
        let started = Instant::now();
        while call(&mut busy, &["PING"]).await == "NOAUTH" {
            assert!(started.elapsed() < LONG);
            tokio::time::sleep(SHORT / 10).await;
        }
        let mut known = server.connect().await;
        assert_eq!(call(&mut known, &["AUTH", ADMIN]).await, "OK");
        tokio::time::sleep(SHORT * 2).await;
        assert_eq!(call(&mut known, &["PING"]).await, "PONG");
    }

    #[tokio::test]
    async fn a_revoked_token_gives_up_its_connection_and_hears_nothing_more() {
        for idle in [true, false] {
            let server = Server::new(Some(ADMIN), SHORT);
            let mut admin = server.connect().await;
            assert_eq!(call(&mut admin, &["AUTH", ADMIN]).await, "OK");
            let access = &server.shared.access;
            let caller = crate::Caller::new(access, &server.shared.engine, Some(ADMIN.into()));
            let new = crate::auth::NewToken {
                branch: "main".to_string(),
                access: crate::Access::Write,
                expires_in: None,
            };
            let caller = caller.unwrap();
            let (token, info) = caller.tokens().unwrap().create(new).await.unwrap();
            let mut client = server.connect().await;
            assert_eq!(call(&mut client, &["AUTH", &token]).await, "OK");
            if !idle {
                let position = server.shared.engine.main().position().await.unwrap();
                let since = position.to_string();
                let wait = ["KV.CHANGES", "SINCE", &since, "WAIT", "60000"];
                client.write_all(&request(5, &wait)).await.unwrap();
                tokio::time::sleep(SHORT / 2).await;
            }
            assert!(caller.tokens().unwrap().revoke(info.id).await.unwrap());
            if !idle {
                assert_eq!(call(&mut admin, &["SET", "a", "1"]).await, "OK");
                assert_eq!(answer(&mut client).await, (5, "NOAUTH".to_string()));
            }
            assert_eq!(answer(&mut client).await, (0, "ERR".to_string()));
        }
    }
}
