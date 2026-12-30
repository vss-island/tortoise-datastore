//! What the server remembers about a client of Redis between its commands.

use std::time::Instant;

use tokio::sync::SemaphorePermit;

use super::parser::{Command, Reason};
use super::reply::Protocol;
use crate::auth::{Access, AccessError};
use crate::commands::{
    self, busy, existing_branch, Answer, Arguments, Context, Failure, KeyCommand, Reply, Shared,
    Transaction, Write, BYTES_PER_KEY, DEFAULT_USER,
};
use crate::error::DatastoreError;
use crate::limits::{MAX_COMMAND_BYTES, MAX_KEYS};
use crate::{BranchName, Key};

/// Label of the metrics for all commands that don't exist.
const UNKNOWN: &str = "unknown";

/// These use data or check a token, and so count as work.
const SESSION_COMMANDS: [&str; 5] = ["AUTH", "BRANCH.USE", "EXEC", "HELLO", "WATCH"];

/// Answered even if the server is busy, as they only touch the connection.
const CONNECTION_COMMANDS: [&str; 11] = [
    "CLIENT", "COMMAND", "DISCARD", "ECHO", "INFO", "MULTI", "PING", "QUIT", "RESET", "SELECT",
    "UNWATCH",
];

/// These work without a token.
const OPEN_COMMANDS: [&str; 4] = ["AUTH", "HELLO", "QUIT", "RESET"];

/// All that is only there for clients of Redis.
fn own_commands() -> Vec<&'static str> {
    [&SESSION_COMMANDS[..], &CONNECTION_COMMANDS].concat()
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
    Data(commands::Task),
    /// One of `own_commands`.
    Own(Arguments),
}

/// A command that has been read, with its name for the metrics.
pub struct Request {
    pub name: &'static str,
    pub started: Instant,
    pub step: Step,
}

pub struct Session<'a> {
    context: Context<'a>,
    id: u64,
    pub protocol: Protocol,
    /// Since when there has been no caller.
    pub anonymous_since: Instant,
    transaction: Transaction,
    /// Whether the client has sent MULTI.
    queueing: bool,
    /// Whether one of the queued commands was refused, so that the others must not run.
    broken: bool,
    /// Room taken by `transaction`.
    reserved: Option<SemaphorePermit<'a>>,
    pub quit: bool,
}

impl<'a> Session<'a> {
    pub fn new(shared: &'a Shared, id: u64) -> Session<'a> {
        Session {
            context: Context::new(shared),
            id,
            protocol: Protocol::Resp2,
            anonymous_since: Instant::now(),
            transaction: Transaction::default(),
            queueing: false,
            broken: false,
            reserved: None,
            quit: false,
        }
    }

    pub fn is_stranger(&self) -> bool {
        self.context.is_stranger()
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
        let name = commands::find(&sent_name, &commands::COMMANDS)
            .or_else(|| commands::find(&sent_name, &own_commands()));
        let step = match name {
            // Without a token, clients don't learn which commands there are.
            _ if self.context.caller.is_none()
                && !name.is_some_and(|n| OPEN_COMMANDS.contains(&n)) =>
            {
                Err(AccessError::NoToken.into())
            }
            Some(name) => self.step(name, Arguments::new(name, parts)),
            None => Err(commands::unknown(&sent_name)),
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
                return Ok(Step::Other(Task::Own(arguments)));
            }
            return match KeyCommand::parse(name, &mut arguments)? {
                Some(command) => Ok(Step::Other(Task::Reply(self.queue(command)?))),
                None => Err(Failure::new(format!(
                    "{name} can't be used in a transaction"
                ))),
            };
        }
        if own_commands().contains(&name) {
            return Ok(Step::Other(Task::Own(arguments)));
        }
        Ok(match commands::Step::parse(name, arguments)? {
            commands::Step::Write(write) => Step::Write(write),
            commands::Step::Other(task) => Step::Other(Task::Data(task)),
        })
    }

    fn queue(&mut self, command: KeyCommand) -> Answer {
        let before = self.transaction.bytes;
        let added = self.transaction.add(command);
        let added = added.and_then(|()| self.reserve(self.transaction.bytes - before));
        if let Err(failure) = added {
            // It will never run, so it must not take up memory that nobody counts.
            self.transaction = Transaction::default();
            self.reserved = None;
            return Err(failure);
        }
        Ok(Reply::Status("QUEUED"))
    }

    /// Makes room for more of a transaction. Transactions that clients don't finish could
    /// otherwise fill up the memory.
    fn reserve(&mut self, bytes: usize) -> Result<(), Failure> {
        let shared = self.context.shared;
        let Ok(more) = shared.transactions.try_acquire_many(bytes as u32) else {
            return Err(busy());
        };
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
        self.reserved = None;
        std::mem::take(&mut self.transaction)
    }

    /// Makes several updates at once, in their order.
    pub async fn write(&mut self, writes: Vec<Write>) -> Vec<Reply> {
        let answers = self.context.write(writes).await;
        self.finish_all(answers)
    }

    /// Whether nothing is lost if the command is stopped or never runs.
    pub fn only_reads(&self, name: &str, task: &Task) -> bool {
        match task {
            Task::Data(task) => commands::only_reads(name, task),
            Task::Own(_) => name == "EXEC" && self.queueing && !self.transaction.writes(),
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
        let arguments = match task {
            Task::Reply(reply) => return reply,
            Task::Data(task) => {
                let answer = self.context.run(name, task).await;
                return self.finish(answer);
            }
            Task::Own(arguments) => arguments,
        };
        let logs_in = is_login(name, &arguments);
        let place = self.context.shared.limits.try_start();
        let answer = if place.is_none() && !CONNECTION_COMMANDS.contains(&name) {
            // As after any other EXEC that fails.
            self.skip(name);
            Err(busy())
        } else {
            self.answer(name, arguments).await
        };
        // Without tokens, this client could do everything before it tried to log in. Some go on
        // after any error, like redis-cli, and would change `main` instead of their branch.
        let is_first = (self.context.caller.as_ref()).is_some_and(|c| !c.has_logged_in());
        if logs_in && answer.is_err() && is_first {
            self.forget_caller();
        }
        self.finish(answer)
    }

    /// See `Context::read_first`.
    pub async fn read_first(
        &mut self,
        commands: Vec<KeyCommand>,
        enough: usize,
    ) -> (Vec<Reply>, Vec<KeyCommand>) {
        let (answers, left) = self.context.read_first(commands, enough).await;
        (self.finish_all(answers), left)
    }

    fn finish_all(&mut self, answers: Vec<Answer>) -> Vec<Reply> {
        answers
            .into_iter()
            .map(|answer| self.finish(answer))
            .collect()
    }

    fn finish(&mut self, answer: Answer) -> Reply {
        answer.unwrap_or_else(|failure| {
            // The token has been revoked or has expired. Without this, the connection could stay
            // open forever.
            if failure.code == "NOAUTH" && self.context.caller.is_some() {
                self.forget_caller();
            }
            failure.into()
        })
    }

    /// Gives up what a client had with a token that has been revoked or has expired. Otherwise it
    /// could keep that by never using any data.
    pub fn check_token(&mut self) {
        let caller = self.context.caller.as_ref();
        if caller.is_some_and(|caller| !caller.is_valid()) {
            self.forget_caller();
        }
    }

    fn forget_caller(&mut self) {
        self.take_transaction();
        self.context.caller = None;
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
                *self = Session::new(self.context.shared, self.id);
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
                    Reply::Number((commands::COMMANDS.len() + own_commands().len()) as u64)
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
                let branch = self.context.caller()?.branch(&name, Access::Read)?;
                branch.snapshot()?;
                drop(branch);
                self.context.branch = name;
                Ok(Reply::Status("OK"))
            }
            _ => Err(commands::unknown(name.as_bytes())),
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
        let metrics = &self.context.shared.metrics;
        if !self.context.shared.engine.is_copy() {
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
        self.context.caller()?;
        self.protocol = protocol;
        let role = match self.context.shared.engine.is_copy() {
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
        if user.is_none() && !self.context.shared.access.is_enabled() {
            // From redis://try-1@host, redis-cli sends the branch as a password. Redis refuses
            // passwords that it doesn't need too.
            return Err(Failure::new(
                "This server needs no password. To work on a branch, send its name and any \
                 password, as in redis://try-1:x@127.0.0.1:8089",
            ));
        }
        let caller = self.context.log_in(token)?;
        let branch = match user {
            Some(name) if !name.is_empty() && name != DEFAULT_USER => {
                let name = existing_branch(name)?;
                caller.branch(&name, Access::Read)?.snapshot()?;
                name
            }
            _ => caller.only_branch()?.unwrap_or_else(BranchName::main),
        };
        self.context.branch = branch;
        self.context.caller = Some(caller);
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
        let bytes = keys.iter().map(|key| key.as_str().len() + BYTES_PER_KEY);
        let bytes: usize = bytes.sum();
        if self.transaction.bytes + bytes > MAX_COMMAND_BYTES {
            return Err(Failure::new("The keys that are watched are too large"));
        }
        self.reserve(bytes)?;
        self.transaction.bytes += bytes;
        let branch = self
            .context
            .caller()?
            .branch(&self.context.branch, Access::Read)?;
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
        self.context.transact(transaction).await
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_command_is_described() {
        let described = include_str!("../../docs/redis.md");
        for name in own_commands() {
            let found = [" ", "`"].map(|end| described.contains(&format!("`{name}{end}")));
            assert!(found.contains(&true), "the docs don't describe {name}");
        }
    }
}
