//! What a client can do, and what the server remembers about it between commands.

use std::ops::Bound;
use std::pin::pin;
use std::time::{Duration, Instant};

use tokio::sync::SemaphorePermit;
use tokio::time::timeout;

use super::arguments::{existing_branch, Arguments};
use super::keys::{self, KeyCommand, Transaction, View, Write, BYTES_PER_KEY};
use super::parser::{Command, Reason, MAX_COMMAND_BYTES};
use super::reply::{Failure, Protocol, Reply};
use super::vectors::{self, VectorCommand};
use super::Shared;
use crate::auth::{expiry, Access, AccessError, Caller, NewToken, TokenFeed, TokenInfo};
use crate::blocking::run_blocking;
use crate::copying::PROTOCOL;
use crate::datastore::MAX_KEY_LEN;
use crate::error::DatastoreError;
use crate::limits::MAX_KEYS;
use crate::{
    first_page, Branch, BranchName, Checked, Conflict, Expected, Indexed, Key, MergeOptions,
    Merged, OnConflict, PageLimit, Position, Preview, SetName, Side, Stage,
};

type Answer = Result<Reply, Failure>;

/// The longest time that a client can ask to wait for changes.
pub const MAX_WAIT: Duration = Duration::from_secs(60 * 60);

/// The user that clients send if they were given only a password.
const DEFAULT_USER: &str = "default";

/// Label of the metrics for all commands that don't exist.
const UNKNOWN: &str = "unknown";

/// Every command except for those about the connection, and so all that count as work.
const DATA_COMMANDS: [&str; 48] = [
    "BACKUP.CREATE",
    "BACKUP.LIST",
    "BRANCH.CHANGES",
    "BRANCH.CREATE",
    "BRANCH.DROP",
    "BRANCH.EXPIRE",
    "BRANCH.LIST",
    "BRANCH.MERGE",
    "BRANCH.REFRESH",
    "BRANCH.USE",
    "COPY.FOLLOW",
    "DEL",
    "EXEC",
    "EXISTS",
    "GET",
    "INDEX.CREATE",
    "INDEX.DROP",
    "INDEX.LIST",
    "KV.CHANGES",
    "KV.DEL",
    "KV.GET",
    "KV.SCAN",
    "KV.SET",
    "KV.UPDATE",
    "MGET",
    "MSET",
    "SET",
    "TOKEN.CREATE",
    "TOKEN.LIST",
    "TOKEN.REVOKE",
    "VADD",
    "VCARD",
    "VDIM",
    "VEC.CREATE",
    "VEC.DROP",
    "VEC.LIST",
    "VEC.SEARCH",
    "VEMB",
    "VGETATTR",
    "VINFO",
    "VISMEMBER",
    "VRANGE",
    "VREM",
    "VSETATTR",
    "VSIM",
    "WATCH",
    // These two check a token.
    "AUTH",
    "HELLO",
];

/// Answered even if the server is busy, as they only touch the connection.
const CONNECTION_COMMANDS: [&str; 11] = [
    "CLIENT", "COMMAND", "DISCARD", "ECHO", "INFO", "MULTI", "PING", "QUIT", "RESET", "SELECT",
    "UNWATCH",
];

/// These work without a token.
const OPEN_COMMANDS: [&str; 4] = ["AUTH", "HELLO", "QUIT", "RESET"];

fn find_command(name: &[u8]) -> Option<&'static str> {
    DATA_COMMANDS
        .into_iter()
        .chain(CONNECTION_COMMANDS)
        .find(|known| known.as_bytes().eq_ignore_ascii_case(name))
}

fn shown_keys(position: Position, keys: Vec<String>) -> Reply {
    let keys = keys.into_iter().map(vectors::shown_key);
    Reply::List(vec![
        position.to_string().into(),
        Reply::List(keys.collect()),
    ])
}

/// What to do for a command, once it is its turn.
pub enum Step {
    /// Can be made together with the writes after it.
    Write(Write),
    Other(Task),
}

pub enum Task {
    /// There is nothing more to do.
    Reply(Reply),
    Read(KeyCommand),
    Run(Arguments),
}

/// A command that has been read, with its name for the metrics.
pub struct Request {
    pub name: &'static str,
    pub started: Instant,
    pub step: Step,
}

pub struct Session<'a> {
    shared: &'a Shared,
    id: u64,
    pub protocol: Protocol,
    /// `None` until the client has sent a valid token, if it needs one.
    caller: Option<Caller>,
    /// Since when there has been no caller.
    pub anonymous_since: Instant,
    /// The branch that commands work on.
    branch: BranchName,
    transaction: Transaction,
    /// Whether the client has sent MULTI.
    queueing: bool,
    /// Whether one of the queued commands was refused, so that the others must not run.
    broken: bool,
    /// Room taken by `transaction`.
    bytes: usize,
    reserved: Option<SemaphorePermit<'a>>,
    pub quit: bool,
    /// The client is a server that wants to be a copy of this one.
    pub copy: Option<TokenFeed>,
}

impl<'a> Session<'a> {
    pub fn new(shared: &'a Shared, id: u64) -> Session<'a> {
        Session {
            shared,
            id,
            protocol: Protocol::Resp2,
            caller: Caller::new(&shared.access, &shared.engine, None).ok(),
            anonymous_since: Instant::now(),
            branch: BranchName::main(),
            transaction: Transaction::default(),
            queueing: false,
            broken: false,
            bytes: 0,
            reserved: None,
            quit: false,
            copy: None,
        }
    }

    /// Whether this may be somebody without a token, who only gets a little room and time. Without
    /// tokens, everybody may use the server, also after a login that failed.
    pub fn is_stranger(&self) -> bool {
        self.caller.is_none() && self.shared.access.is_enabled()
    }

    /// Works out what to do for a command, without doing it yet.
    pub fn interpret(&mut self, command: Command) -> Request {
        let started = Instant::now();
        self.check_token();
        let mut parts = match command {
            Command::Complete(parts) => parts.into_iter(),
            Command::Skipped(reason) => {
                self.broken = self.queueing;
                let failure = match reason {
                    Reason::TooLarge => Failure::new(format!(
                        "The command is too large. The most is {MAX_COMMAND_BYTES} bytes"
                    )),
                    Reason::NoRoom => busy(),
                };
                return Request {
                    name: UNKNOWN,
                    started,
                    step: Step::Other(Task::Reply(failure.into())),
                };
            }
        };
        let sent_name = parts.next().unwrap_or_default();
        let name = find_command(&sent_name);
        let step = match name {
            // Without a token, clients don't learn which commands there are.
            _ if self.caller.is_none() && !name.is_some_and(|n| OPEN_COMMANDS.contains(&n)) => {
                Err(AccessError::NoToken.into())
            }
            Some(name) => self.step(name, Arguments::new(name, parts)),
            None => Err(unknown_command(&sent_name)),
        };
        let step = step.unwrap_or_else(|failure| {
            // The client expects all queued commands to run, or none.
            self.broken = self.queueing;
            Step::Other(Task::Reply(failure.into()))
        });
        Request {
            name: name.unwrap_or(UNKNOWN),
            started,
            step,
        }
    }

    fn step(&mut self, name: &'static str, mut arguments: Arguments) -> Result<Step, Failure> {
        if self.queueing {
            if matches!(name, "EXEC" | "DISCARD" | "QUIT" | "RESET") {
                return Ok(Step::Other(Task::Run(arguments)));
            }
            return match KeyCommand::parse(name, &mut arguments)? {
                Some(command) => Ok(Step::Other(Task::Reply(self.queue(command)?))),
                None => Err(Failure::new(format!(
                    "{name} can't be used in a transaction"
                ))),
            };
        }
        if let Some(write) = Write::parse(name, &mut arguments)? {
            return Ok(Step::Write(write));
        }
        Ok(match KeyCommand::parse(name, &mut arguments)? {
            Some(KeyCommand::Write(write)) => Step::Write(write.try_into()?),
            Some(KeyCommand::Vector(command)) if command.is_write() => {
                Step::Write(Write::Vector(command))
            }
            Some(command) => Step::Other(Task::Read(command)),
            None => Step::Other(Task::Run(arguments)),
        })
    }

    fn queue(&mut self, command: KeyCommand) -> Answer {
        let queued = &self.transaction.commands;
        let writes = command.is_write() || self.transaction.writes();
        if writes && (command.needs_no_writes() || queued.iter().any(KeyCommand::needs_no_writes)) {
            return Err(Failure::new(
                "KV.GET and commands that go through many keys, like KV.SCAN and VSIM, only work in \
                 transactions that don't change anything",
            ));
        }
        let keys: usize = queued.iter().map(KeyCommand::key_count).sum();
        if keys + command.key_count() > MAX_KEYS {
            return Err(Failure::new(format!(
                "A transaction can have up to {MAX_KEYS} keys"
            )));
        }
        self.reserve(command.bytes())?;
        self.transaction.commands.push(command);
        Ok(Reply::Status("QUEUED"))
    }

    /// Makes room for more of a transaction. Transactions that clients don't finish could
    /// otherwise fill up the memory.
    fn reserve(&mut self, bytes: usize) -> Result<(), Failure> {
        if self.bytes + bytes > MAX_COMMAND_BYTES {
            return Err(Failure::new(format!(
                "The transaction is too large. The most is {MAX_COMMAND_BYTES} bytes. For more, \
                 make the changes in a branch and merge it"
            )));
        }
        let Ok(more) = self.shared.transactions.try_acquire_many(bytes as u32) else {
            return Err(busy());
        };
        self.bytes += bytes;
        match &mut self.reserved {
            Some(reserved) => reserved.merge(more),
            None => self.reserved = Some(more),
        }
        Ok(())
    }

    /// Ends the transaction and stops watching, and returns what there was.
    fn take_transaction(&mut self) -> Transaction {
        self.queueing = false;
        self.broken = false;
        self.bytes = 0;
        self.reserved = None;
        std::mem::take(&mut self.transaction)
    }

    fn caller(&self) -> Result<&Caller, Failure> {
        Ok(self.caller.as_ref().ok_or(AccessError::NoToken)?)
    }

    /// Makes several updates at once, in their order.
    pub async fn write(&mut self, writes: Vec<Write>) -> Vec<Reply> {
        let place = self.shared.limits.try_start();
        if place.is_none() {
            return writes.iter().map(|_| busy().into()).collect();
        }
        let count = writes.len();
        let branch = self
            .caller
            .as_ref()
            .map_or(Err(AccessError::NoToken), |caller| {
                caller.branch(&self.branch, Access::Write)
            });
        let answers = match branch {
            Ok(branch) => keys::write(writes, &branch).await,
            Err(e) => {
                let failure = Failure::from(e);
                (0..count).map(|_| Err(failure.clone())).collect()
            }
        };
        answers
            .into_iter()
            .map(|reply| self.finish(reply))
            .collect()
    }

    /// Whether nothing is lost if the command is stopped or never runs.
    pub fn only_reads(&self, name: &str, task: &Task) -> bool {
        match task {
            Task::Read(_) => true,
            Task::Run(_) if ["KV.CHANGES", "BRANCH.CHANGES"].contains(&name) => true,
            Task::Run(arguments) if name == "BRANCH.MERGE" => is_preview(arguments, false),
            Task::Run(arguments) if name == "BRANCH.REFRESH" => is_preview(arguments, true),
            Task::Run(_) => name == "EXEC" && self.queueing && !self.transaction.writes(),
            Task::Reply(_) => false,
        }
    }

    /// Leaves out a command that only reads. An EXEC still ends its transaction, so that writes
    /// after it are not queued in there and lost.
    pub fn skip(&mut self, name: &str) {
        if name == "EXEC" {
            self.take_transaction();
        }
    }

    /// Does anything but a write.
    pub async fn run(&mut self, name: &'static str, task: Task) -> Reply {
        let logs_in = matches!(&task, Task::Run(arguments) if is_login(name, arguments));
        let place = self.shared.limits.try_start();
        let reply = match task {
            Task::Reply(reply) => return reply,
            _ if place.is_none() && !CONNECTION_COMMANDS.contains(&name) => {
                // As after any other EXEC that fails.
                if name == "EXEC" {
                    self.take_transaction();
                }
                Err(busy())
            }
            Task::Read(command) => self.read(command).await,
            Task::Run(arguments) => {
                if name == "KV.CHANGES" {
                    // It mostly waits, and that is no work.
                    drop(place);
                }
                self.answer(name, arguments).await
            }
        };
        // Without tokens, this client could do everything before it tried to log in. Some go on
        // after any error, like redis-cli, and would change `main` instead of their branch.
        let is_first = self.caller.as_ref().is_some_and(|c| !c.has_logged_in());
        if logs_in && reply.is_err() && is_first {
            self.forget_caller();
        }
        self.finish(reply)
    }

    /// Answers commands that only read and are not searches, in their order. Ends early once the
    /// answers have `enough` bytes, and then also returns the commands that are left. All that are
    /// answered see the same moment.
    pub async fn read_first(
        &mut self,
        commands: Vec<KeyCommand>,
        enough: usize,
    ) -> (Vec<Reply>, Vec<KeyCommand>) {
        let count = commands.len();
        let Some(_place) = self.shared.limits.try_start() else {
            return (vec![busy().into(); count], Vec::new());
        };
        let answers = async {
            let branch = self.caller()?.branch(&self.branch, Access::Read)?;
            keys::read_first(commands, enough, &branch).await
        };
        let (answers, left) = match answers.await {
            Ok(answered) => answered,
            Err(failure) => (vec![Err(failure); count], Vec::new()),
        };
        let answers = answers.into_iter().map(|reply| self.finish(reply));
        (answers.collect(), left)
    }

    async fn read(&self, command: KeyCommand) -> Answer {
        self.caller()?.branch(&self.branch, Access::Read)?;
        let _place = self.start_search(command.is_search()).await?;
        // The token can have been revoked while this waited.
        let branch = self.caller()?.branch(&self.branch, Access::Read)?;
        keys::read(command, &branch).await
    }

    /// Waits until there is a processor core for a search.
    async fn start_search(
        &self,
        is_search: bool,
    ) -> Result<Option<[SemaphorePermit<'_>; 2]>, Failure> {
        match is_search {
            true => self
                .shared
                .searches
                .start()
                .await
                .map(Some)
                .ok_or_else(busy),
            false => Ok(None),
        }
    }

    /// The same for finding out what a branch changed.
    async fn start_comparison(&self) -> Result<[SemaphorePermit<'_>; 2], Failure> {
        self.shared.comparisons.start().await.ok_or_else(busy)
    }

    fn finish(&mut self, reply: Answer) -> Reply {
        reply.unwrap_or_else(|failure| {
            // The token has been revoked or has expired. Without this, the connection could stay
            // open forever.
            if failure.code == "NOAUTH" && self.caller.is_some() {
                self.forget_caller();
            }
            failure.into()
        })
    }

    /// Gives up what a client had with a token that has been revoked or has expired. Otherwise it
    /// could keep that by never using any data.
    pub fn check_token(&mut self) {
        if self
            .caller
            .as_ref()
            .is_some_and(|caller| !caller.is_valid())
        {
            self.forget_caller();
        }
    }

    fn forget_caller(&mut self) {
        self.take_transaction();
        self.caller = None;
        self.anonymous_since = Instant::now();
    }

    async fn answer(&mut self, name: &'static str, mut arguments: Arguments) -> Answer {
        match name {
            "PING" => {
                let reply = match arguments.is_empty() {
                    true => Reply::Status("PONG"),
                    false => Reply::Bytes(arguments.bytes()?.to_vec()),
                };
                arguments.end()?;
                Ok(reply)
            }
            "ECHO" => {
                let bytes = arguments.bytes()?;
                arguments.end()?;
                Ok(Reply::Bytes(bytes.to_vec()))
            }
            "QUIT" => {
                self.quit = true;
                Ok(Reply::Status("OK"))
            }
            "RESET" => {
                arguments.end()?;
                *self = Session::new(self.shared, self.id);
                Ok(Reply::Status("RESET"))
            }
            "SELECT" => match arguments.number()? {
                0u64 => arguments.end().map(|()| Reply::Status("OK")),
                _ => Err(Failure::new(
                    "There is only database 0. Choose a branch with BRANCH.USE",
                )),
            },
            "CLIENT" => self.client(arguments),
            "COMMAND" => Ok(match arguments.option()?.as_deref() {
                Some("COUNT") => {
                    Reply::Number((DATA_COMMANDS.len() + CONNECTION_COMMANDS.len()) as u64)
                }
                // Clients that ask do without the answer.
                _ => Reply::List(Vec::new()),
            }),
            "INFO" => Ok(format!(
                "# Server\r\nserver_name:tortoise\r\ntortoise_version:{}\r\n\
                 redis_mode:standalone\r\n# Persistence\r\nloading:0\r\n\
                 # Replication\r\n{}",
                env!("CARGO_PKG_VERSION"),
                self.replication(),
            )
            .into()),
            "AUTH" => {
                let first = arguments.text()?;
                let (user, token) = match arguments.is_empty() {
                    true => (None, first),
                    false => (Some(first), arguments.text()?),
                };
                arguments.end()?;
                self.log_in(user, token)?;
                Ok(Reply::Status("OK"))
            }
            "HELLO" => self.hello(arguments),
            "MULTI" => {
                arguments.end()?;
                self.queueing = true;
                Ok(Reply::Status("OK"))
            }
            "DISCARD" => {
                arguments.end()?;
                if !self.queueing {
                    return Err(Failure::new("DISCARD without MULTI"));
                }
                self.take_transaction();
                Ok(Reply::Status("OK"))
            }
            "UNWATCH" => {
                arguments.end()?;
                self.take_transaction();
                Ok(Reply::Status("OK"))
            }
            "EXEC" => {
                arguments.end()?;
                if !self.queueing {
                    return Err(Failure::new("EXEC without MULTI"));
                }
                self.exec().await
            }
            "WATCH" => self.watch(arguments).await,
            "BRANCH.USE" => {
                let name = arguments.branch()?;
                arguments.end()?;
                self.must_not_watch()?;
                let branch = self.caller()?.branch(&name, Access::Read)?;
                branch.snapshot()?;
                drop(branch);
                self.branch = name;
                Ok(Reply::Status("OK"))
            }
            "BRANCH.LIST" => {
                arguments.end()?;
                let branches = self.caller()?.store(Access::Read)?.branches();
                let branches = branches.into_iter().map(|branch| {
                    let parent = branch.parent.map(String::from);
                    let expires_at = branch.expires_at.map_or(Reply::Null, Reply::Number);
                    let name = String::from(branch.name);
                    Reply::List(vec![name.into(), parent.into(), expires_at])
                });
                Ok(Reply::List(branches.collect()))
            }
            "BRANCH.CREATE" => {
                let name = arguments.text()?.parse::<BranchName>()?;
                if name.as_str() == DEFAULT_USER {
                    return Err(Failure::new(format!(
                        "A branch can't be named {DEFAULT_USER}, because that user stands for no \
                         branch in the address of the server"
                    )));
                }
                let mut parent = self.branch.clone();
                let mut expires_at = None;
                while let Some(option) = arguments.option()? {
                    match option.as_str() {
                        "FROM" => parent = arguments.branch()?,
                        "EXPIRESIN" => expires_at = Some(expiry(arguments.number()?)?),
                        _ => return Err(arguments.unknown_option(&option)),
                    }
                }
                let engine = self.caller()?.store(Access::Write)?;
                let parent = engine.branch(parent);
                parent.create_branch_until(name, expires_at).await?;
                Ok(Reply::Status("OK"))
            }
            "BRANCH.DROP" => {
                let name = arguments.branch()?;
                arguments.end()?;
                self.caller()?.delete_branch(&name).await??;
                Ok(Reply::Status("OK"))
            }
            "BRANCH.EXPIRE" => {
                let name = arguments.branch()?;
                let time = arguments.text()?;
                arguments.end()?;
                let seconds = match time.eq_ignore_ascii_case("NEVER") {
                    true => None,
                    false => Some(time.parse().map_err(|_| DatastoreError::Lifetime)?),
                };
                self.caller()?.expire_branch(&name, seconds).await??;
                Ok(Reply::Status("OK"))
            }
            "KV.CHANGES" => self.changed_keys(arguments).await,
            "BRANCH.CHANGES" => self.changes(arguments).await,
            "BRANCH.MERGE" => self.merge(arguments, false).await,
            "BRANCH.REFRESH" => self.merge(arguments, true).await,
            "COPY.FOLLOW" => {
                let protocol: u64 = arguments.number()?;
                arguments.end()?;
                let tokens = self.caller()?.copy_tokens()?;
                if self.shared.engine.is_copy() {
                    return Err(DatastoreError::Follower.into());
                }
                if protocol != PROTOCOL {
                    return Err(Failure::new(
                        "The servers have versions of Tortoise that don't fit together",
                    ));
                }
                self.copy = Some(tokens);
                Ok(Reply::Status("OK"))
            }
            "INDEX.CREATE" | "INDEX.DROP" => {
                let field = arguments.text()?;
                let mut prefix = String::new();
                while let Some(option) = arguments.option()? {
                    match option.as_str() {
                        "PREFIX" => prefix = arguments.text()?,
                        _ => return Err(arguments.unknown_option(&option)),
                    }
                }
                let of = Indexed::new(field, prefix)?;
                let branch = self.caller()?.branch(&self.branch, Access::Write)?;
                let mut work = match name {
                    "INDEX.CREATE" => branch.begin_create_index(of).await?,
                    _ => branch.begin_drop_index(of).await?,
                };
                drop(branch);
                let has_begun = work.is_some();
                while let Some(left) = work {
                    // Asked for again each time, so that revoking the token doesn't have to wait.
                    let branch = self.caller()?.branch(&self.branch, Access::Write)?;
                    work = branch.continue_index(left).await?;
                }
                Ok(Reply::Number(has_begun.into()))
            }
            "INDEX.LIST" => {
                arguments.end()?;
                let branch = self.caller()?.branch(&self.branch, Access::Read)?;
                let indexes = branch.indexes()?.into_iter().map(|index| {
                    let stage = match index.stage {
                        Stage::Building(_) => "BUILDING",
                        Stage::Ready => "READY",
                        Stage::Dropping(_) => "DROPPING",
                    };
                    let of = [index.of.field(), index.of.prefix()];
                    let [field, prefix] = of.map(|text| Reply::from(text.to_string()));
                    Reply::List(vec![field, prefix, Reply::Status(stage)])
                });
                Ok(Reply::List(indexes.collect()))
            }
            "VEC.LIST" => {
                let (mut start, mut items) = (String::new(), None);
                while let Some(option) = arguments.option()? {
                    match option.as_str() {
                        "START" => start = arguments.text()?,
                        "LIMIT" => items = Some(arguments.number()?),
                        _ => return Err(arguments.unknown_option(&option)),
                    }
                }
                let limit = PageLimit::for_client(items).map_err(Failure::new)?;
                let branch = self.caller()?.branch(&self.branch, Access::Read)?;
                let snapshot = branch.snapshot()?;
                run_blocking(move |stop| {
                    vectors::list(&mut View::new(&snapshot, stop), &start, limit)
                })
                .await?
            }
            "VEC.DROP" => {
                let set = arguments.text()?.parse::<SetName>()?;
                arguments.end()?;
                let branch = self.caller()?.branch(&self.branch, Access::Write)?;
                let write = Write::Vector(VectorCommand::drop(set.clone()));
                let answer = keys::write(vec![write], &branch).await.remove(0)?;
                drop(branch);
                // Also if the set was dropped before, because that can have been interrupted, or
                // a merge can have brought back some of it.
                let mut left = !matches!(answer, Reply::Failure(_));
                let mut start = None;
                while left {
                    // Asked for again each time, so that revoking the token doesn't have to wait.
                    let branch = self.caller()?.branch(&self.branch, Access::Write)?;
                    start = vectors::remove_dropped(&set, start, &branch).await?;
                    left = start.is_some();
                }
                Ok(answer)
            }
            "TOKEN.CREATE" => {
                let new = new_token(&mut arguments)?;
                let (token, info) = self.caller()?.tokens()?.create(new).await?;
                let mut entries = vec![("token", token.into())];
                entries.extend(token_entries(info));
                Ok(Reply::Map(entries))
            }
            "TOKEN.LIST" => {
                arguments.end()?;
                let tokens = self.caller()?.tokens()?.list()?;
                let tokens = tokens
                    .into_iter()
                    .map(|info| Reply::Map(token_entries(info)));
                Ok(Reply::List(tokens.collect()))
            }
            "TOKEN.REVOKE" => {
                let id = arguments.text()?;
                arguments.end()?;
                let revoked = self.caller()?.tokens()?.revoke(id).await?;
                Ok(Reply::Number(revoked.into()))
            }
            "BACKUP.CREATE" => {
                arguments.end()?;
                // Not kept, or revoking the token would have to wait for the whole backup.
                let engine = self.caller()?.store(Access::Write)?.clone();
                let folder = self.shared.backups.as_ref();
                let folder = folder.ok_or(DatastoreError::NoBackupFolder)?;
                let (name, checked, new_bytes) = folder.create(engine).await?;
                let Checked {
                    branches,
                    data_files,
                    bytes,
                } = checked;
                Ok(Reply::Map(vec![
                    ("name", name.into()),
                    ("branches", Reply::Number(branches as u64)),
                    ("data_files", Reply::Number(data_files as u64)),
                    ("bytes", Reply::Number(bytes)),
                    ("new_bytes", Reply::Number(new_bytes)),
                ]))
            }
            "BACKUP.LIST" => {
                arguments.end()?;
                let _store = self.caller()?.store(Access::Read)?;
                let folder = self.shared.backups.as_ref();
                let names = folder.ok_or(DatastoreError::NoBackupFolder)?.list().await?;
                Ok(Reply::List(names.into_iter().map(Reply::from).collect()))
            }
            // All others have been handled by `interpret`.
            _ => Err(unknown_command(name.as_bytes())),
        }
    }

    /// Commands that clients send about themselves when they connect.
    fn client(&self, mut arguments: Arguments) -> Answer {
        let command = arguments.text()?.to_ascii_uppercase();
        match command.as_str() {
            "ID" => arguments.end().map(|()| Reply::Number(self.id)),
            "SETNAME" | "SETINFO" => Ok(Reply::Status("OK")),
            _ => Err(arguments.unknown_option(&command)),
        }
    }

    /// In the words of Redis, which its tools look for.
    fn replication(&self) -> String {
        let metrics = &self.shared.metrics;
        if !self.shared.engine.is_copy() {
            let copies = metrics.copies.get();
            return format!("role:master\r\nconnected_slaves:{copies}\r\n");
        }
        let link = match metrics.following.get() {
            0 => "down",
            _ => "up",
        };
        let silence = metrics.leader_silence().unwrap_or_default().as_secs();
        format!(
            "role:slave\r\nmaster_link_status:{link}\r\n\
             master_last_io_seconds_ago:{silence}\r\n"
        )
    }

    fn hello(&mut self, mut arguments: Arguments) -> Answer {
        let mut protocol = self.protocol;
        if !arguments.is_empty() {
            protocol = match arguments.text()?.as_str() {
                "2" => Protocol::Resp2,
                "3" => Protocol::Resp3,
                _ => {
                    return Err(Failure::with_code(
                        "NOPROTO",
                        "unsupported protocol version",
                    ))
                }
            };
        }
        let mut login = None;
        while let Some(option) = arguments.option()? {
            match option.as_str() {
                "AUTH" => login = Some((arguments.text()?, arguments.text()?)),
                "SETNAME" => drop(arguments.text()?),
                _ => return Err(arguments.unknown_option(&option)),
            }
        }
        if let Some((user, token)) = login {
            self.log_in(Some(user), token)?;
        }
        self.caller()?;
        self.protocol = protocol;
        let role = match self.shared.engine.is_copy() {
            true => "replica",
            false => "master",
        };
        Ok(Reply::Map(vec![
            ("server", "tortoise".to_string().into()),
            ("version", env!("CARGO_PKG_VERSION").to_string().into()),
            (
                "proto",
                Reply::Number(match protocol {
                    Protocol::Resp2 => 2,
                    Protocol::Resp3 => 3,
                }),
            ),
            ("id", Reply::Number(self.id)),
            ("mode", "standalone".to_string().into()),
            ("role", role.to_string().into()),
            ("modules", Reply::List(Vec::new())),
        ]))
    }

    /// The user is the branch to work on, so that the address of the server is all that a client
    /// needs, except for `DEFAULT_USER`.
    fn log_in(&mut self, user: Option<String>, token: String) -> Result<(), Failure> {
        self.must_not_watch()?;
        if user.is_none() && !self.shared.access.is_enabled() {
            // From redis://try-1@host, redis-cli sends the branch as a password. Redis refuses
            // passwords that it doesn't need too.
            return Err(Failure::new(
                "This server needs no password. To work on a branch, send its name and any \
                 password, as in redis://try-1:x@127.0.0.1:8089",
            ));
        }
        let caller = Caller::new(&self.shared.access, &self.shared.engine, Some(token));
        let caller = caller.map_err(|_| Failure::with_code("WRONGPASS", "invalid token"))?;
        let branch = match user {
            Some(name) if !name.is_empty() && name != DEFAULT_USER => {
                let name = existing_branch(name)?;
                caller.branch(&name, Access::Read)?.snapshot()?;
                name
            }
            _ => caller.only_branch()?.unwrap_or_else(BranchName::main),
        };
        self.branch = branch;
        self.caller = Some(caller);
        Ok(())
    }

    /// Watched keys belong to the current branch, and dropping them without a word would let the
    /// next transaction overwrite what the client meant to protect.
    fn must_not_watch(&self) -> Result<(), Failure> {
        match self.transaction.watched.is_empty() {
            true => Ok(()),
            false => Err(Failure::new(
                "Keys of this branch are being watched. Send UNWATCH first",
            )),
        }
    }

    async fn watch(&mut self, mut arguments: Arguments) -> Answer {
        let mut keys = arguments.keys()?;
        keys.retain(|key| self.transaction.watched.iter().all(|(k, _)| k != key));
        keys.sort_unstable();
        keys.dedup();
        if self.transaction.watched.len() + keys.len() > MAX_KEYS {
            return Err(Failure::new(format!(
                "Up to {MAX_KEYS} keys can be watched"
            )));
        }
        self.reserve(
            keys.iter()
                .map(|key| key.as_str().len() + BYTES_PER_KEY)
                .sum(),
        )?;
        let branch = self.caller()?.branch(&self.branch, Access::Read)?;
        let snapshot = branch.snapshot()?;
        let watched = tokio::task::spawn_blocking(move || {
            let version = |key: Key| {
                let record = snapshot.get(key.as_str())?;
                Ok((key, record.and_then(|record| record.version())))
            };
            keys.into_iter()
                .map(version)
                .collect::<crate::Result<Vec<_>>>()
        });
        let watched = watched.await.map_err(DatastoreError::from)??;
        drop(branch);
        self.transaction.watched.extend(watched);
        Ok(Reply::Status("OK"))
    }

    async fn exec(&mut self) -> Answer {
        let broken = self.broken;
        // Kept until the end, because the transaction takes up its room until then.
        let _reserved = self.reserved.take();
        let transaction = self.take_transaction();
        if broken {
            return Err(Failure::with_code(
                "EXECABORT",
                "Transaction discarded because of previous errors.",
            ));
        }
        let needed = match transaction.writes() {
            true => Access::Write,
            false => Access::Read,
        };
        let is_search = transaction.commands.iter().any(KeyCommand::is_search);
        let _place = self.start_search(is_search).await?;
        let branch = self.caller()?.branch(&self.branch, needed)?;
        transaction.run(&branch).await
    }

    /// Which keys of the branch in use changed, once there are any.
    async fn changed_keys(&mut self, mut arguments: Arguments) -> Answer {
        let (mut since, mut prefix, mut items) = (None, String::new(), None);
        let mut wait = Duration::ZERO;
        while let Some(option) = arguments.option()? {
            match option.as_str() {
                "SINCE" => since = Some(arguments.text()?.parse::<Position>()?),
                "PREFIX" => prefix = arguments.text()?,
                "LIMIT" => items = Some(arguments.number()?),
                "WAIT" => wait = Duration::from_millis(arguments.number()?),
                _ => return Err(arguments.unknown_option(&option)),
            }
        }
        let limit = PageLimit::for_client(items).map_err(Failure::new)?;
        if wait > MAX_WAIT {
            return Err(Failure::new(format!(
                "WAIT can be up to {} milliseconds",
                MAX_WAIT.as_millis()
            )));
        }
        // Otherwise clients that wait could fill up the memory with them.
        if prefix.len() > MAX_KEY_LEN {
            return Err(Failure::new(format!(
                "No key is longer than {MAX_KEY_LEN} bytes, so PREFIX can't be either"
            )));
        }
        // Without what else it comes with, because that would hold up whoever revokes the token.
        let branch = Branch::clone(&*self.caller()?.branch(&self.branch, Access::Read)?);
        let Some(since) = since else {
            let position = branch.position().await?;
            return Ok(shown_keys(position, Vec::new()));
        };
        let wait = wait.min(self.shared.longest_wait);
        let mut changed = pin!(branch.changed_since(&since, &prefix, limit, wait));
        let changed = loop {
            let check = self.shared.limits.command_timeout();
            match timeout(check, &mut changed).await {
                Ok(changed) => break changed,
                Err(_) => drop(self.caller()?.branch(&self.branch, Access::Read)?),
            }
        };
        // The token can have been revoked while this waited.
        self.caller()?.branch(&self.branch, Access::Read)?;
        let changed = changed?;
        Ok(shown_keys(changed.position, changed.keys))
    }

    async fn changes(&self, mut arguments: Arguments) -> Answer {
        let name = arguments.branch()?;
        let (mut start, mut items) = (String::new(), None);
        while let Some(option) = arguments.option()? {
            match option.as_str() {
                "START" => start = arguments.text()?,
                "LIMIT" => items = Some(arguments.number()?),
                _ => return Err(arguments.unknown_option(&option)),
            }
        }
        let limit = PageLimit::for_client(items).map_err(Failure::new)?;
        let branch = self.caller()?.branch(&name, Access::Read)?;
        let _turn = self.start_comparison().await?;
        let page = branch.changes_page(Bound::Included(start), limit).await?;
        let changes = page.items.into_iter().map(vectors::shown_change);
        Ok(Reply::List(vec![
            page.next.into(),
            Reply::List(changes.collect()),
        ]))
    }

    async fn merge(&self, mut arguments: Arguments, refresh: bool) -> Answer {
        let name = arguments.branch()?;
        let (options, preview) = merge_options(&mut arguments, refresh)?;
        let caller = self.caller()?;
        let Some((start, limit)) = preview else {
            // A merge changes the parent, and a refresh shows what is in it, so access to the
            // branch isn't enough.
            let branch = caller.store(Access::Write)?.branch(name);
            return match refresh {
                true => merged("REFRESHED", branch.refresh(options).await?),
                false => merged("MERGED", branch.merge(options).await?),
            };
        };
        let branch = caller.store(Access::Read)?.branch(name);
        let _turn = self.start_comparison().await?;
        let preview = match refresh {
            true => branch.preview_refresh(options, start, limit).await?,
            false => branch.preview_merge(options, start, limit).await?,
        };
        match preview {
            Preview::Changes(page) => {
                let changes = page.items.into_iter().map(vectors::shown_change);
                Ok(Reply::List(vec![
                    Reply::Status("PREVIEW"),
                    page.next.into(),
                    Reply::List(changes.collect()),
                ]))
            }
            Preview::Conflicts { first, total } => Ok(shown_conflicts(first, total)),
            Preview::Outdated => Ok(outdated()),
        }
    }
}

fn unknown_command(name: &[u8]) -> Failure {
    if ["SCAN", "KEYS"]
        .map(str::as_bytes)
        .iter()
        .any(|known| known.eq_ignore_ascii_case(name))
    {
        return Failure::new("Use KV.SCAN, which lists keys in their order");
    }
    let name: String = String::from_utf8_lossy(name).chars().take(40).collect();
    Failure::new(format!("unknown command '{name}'"))
}

fn busy() -> Failure {
    Failure::with_code("BUSY", "Too many requests at once, try again later")
}

/// Where a preview starts, and how much of it to show.
type PreviewPage = (String, PageLimit);

/// How to merge, and if that is only a preview, which page of it.
fn merge_options(
    arguments: &mut Arguments,
    refresh: bool,
) -> Result<(MergeOptions, Option<PreviewPage>), Failure> {
    let mut options = MergeOptions::from(OnConflict::Fail);
    let (mut preview, mut start, mut items) = (false, None, None);
    while let Some(option) = arguments.option()? {
        match option.as_str() {
            "ONCONFLICT" => {
                options.on_conflict = match arguments.text()?.to_ascii_uppercase().as_str() {
                    "FAIL" => OnConflict::Fail,
                    "BRANCH" => OnConflict::UseBranch,
                    "PARENT" => OnConflict::UseParent,
                    _ => return Err(Failure::new("ONCONFLICT must be FAIL, BRANCH or PARENT")),
                }
            }
            "FIELDS" => options.by_field = true,
            "PREVIEW" => preview = true,
            "START" => start = Some(arguments.text()?),
            "LIMIT" => items = Some(arguments.number()?),
            // A refresh takes in what is new in the parent, so there it makes no sense.
            "IFCURRENT" if !refresh => options.if_current = true,
            "RESOLVE" => {
                let key = String::from(arguments.key()?);
                let version = arguments.text()?;
                let expected = match version.eq_ignore_ascii_case("MISSING") {
                    true => Expected::Missing,
                    false => Expected::Version(version.parse()?),
                };
                let side = match arguments.text()?.to_ascii_uppercase().as_str() {
                    "BRANCH" => Side::Branch,
                    "PARENT" => Side::Parent,
                    _ => return Err(Failure::new("RESOLVE must end with BRANCH or PARENT")),
                };
                let resolved = &mut options.resolved;
                if resolved.insert(key.clone(), (expected, side)).is_some() {
                    return Err(DatastoreError::RepeatedKey(key).into());
                }
                if resolved.len() > MAX_KEYS {
                    return Err(Failure::new(format!(
                        "A merge can resolve up to {MAX_KEYS} keys"
                    )));
                }
            }
            _ => return Err(arguments.unknown_option(&option)),
        }
    }
    if !preview && (start.is_some() || items.is_some()) {
        return Err(Failure::new("START and LIMIT need PREVIEW"));
    }
    let limit = PageLimit::for_client(items).map_err(Failure::new)?;
    let page = (start.unwrap_or_default(), limit);
    Ok((options, preview.then_some(page)))
}

/// Whether the client sends a token or the name of a branch. HELLO can also do without.
fn is_login(name: &str, arguments: &Arguments) -> bool {
    match name {
        "AUTH" => true,
        "HELLO" => {
            let mut arguments = arguments.clone();
            std::iter::from_fn(|| arguments.bytes().ok()).any(|a| a.eq_ignore_ascii_case(b"AUTH"))
        }
        _ => false,
    }
}

/// Whether the merge or refresh changes nothing.
fn is_preview(arguments: &Arguments, refresh: bool) -> bool {
    let mut arguments = arguments.clone();
    let _branch = arguments.branch();
    matches!(merge_options(&mut arguments, refresh), Ok((_, Some(_))))
}

fn merged(done: &'static str, merged: Merged) -> Answer {
    let conflicts = match merged {
        Merged::Done(count) => {
            return Ok(Reply::List(vec![
                Reply::Status(done),
                Reply::Number(count as u64),
            ]))
        }
        Merged::Outdated => return Ok(outdated()),
        Merged::Conflicts(conflicts) => conflicts,
    };
    let total = conflicts.len();
    // Only the first ones, because there can be as many as the branch has changes.
    let page = first_page(conflicts.into_iter().map(Ok), PageLimit::MAX)?;
    Ok(shown_conflicts(page.items, total))
}

fn outdated() -> Reply {
    Reply::List(vec![Reply::Status("OUTDATED")])
}

fn shown_conflicts(first: Vec<Conflict>, total: usize) -> Reply {
    let first = first.into_iter().map(vectors::shown_conflict);
    Reply::List(vec![
        Reply::Status("CONFLICTS"),
        Reply::Number(total as u64),
        Reply::List(first.collect()),
    ])
}

fn new_token(arguments: &mut Arguments) -> Result<NewToken, Failure> {
    let branch = arguments.text()?;
    let access = match arguments.text()?.to_ascii_uppercase().as_str() {
        "READ" => Access::Read,
        "WRITE" => Access::Write,
        _ => return Err(Failure::new("The access must be READ or WRITE")),
    };
    let expires_in = match arguments.option()?.as_deref() {
        None => None,
        Some("EXPIRESIN") => Some(arguments.number()?),
        Some(option) => return Err(arguments.unknown_option(option)),
    };
    arguments.end()?;
    Ok(NewToken {
        branch,
        access,
        expires_in,
    })
}

fn token_entries(info: TokenInfo) -> Vec<(&'static str, Reply)> {
    let access = match info.access {
        Access::Read => "read",
        Access::Write => "write",
    };
    vec![
        ("id", info.id.into()),
        ("branch", info.scope.to_string().into()),
        ("access", access.to_string().into()),
        ("created_at", Reply::Number(info.created_at)),
        (
            "expires_at",
            info.expires_at.map_or(Reply::Null, Reply::Number),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_command_is_described() {
        let described = [
            include_str!("../../docs/commands.md"),
            include_str!("../../docs/vectors.md"),
        ]
        .concat();
        for name in DATA_COMMANDS.into_iter().chain(CONNECTION_COMMANDS) {
            // Only for servers that follow this one.
            if name != "COPY.FOLLOW" {
                let found = [" ", "`"].map(|end| described.contains(&format!("`{name}{end}")));
                assert!(found.contains(&true), "the docs don't describe {name}");
            }
        }
    }
}
