//! What clients can ask of the database. Nothing in here knows how they send it: a protocol turns
//! what arrives into commands, runs them in a [`Context`], and writes down the [`Reply`].

mod arguments;
mod keys;
mod reply;
mod vectors;

use std::future::{poll_fn, Future};
use std::ops::Bound;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::timeout;

pub use arguments::{existing_branch, kept, Arguments};
pub use keys::{KeyCommand, Transaction, Write, BYTES_PER_KEY};
pub use reply::{Failure, Reply};

use crate::auth::{expiry, Access, AccessError, Caller, NewToken, TokenInfo};
use crate::blocking::run_blocking;
use crate::datastore::MAX_KEY_LEN;
use crate::error::DatastoreError;
use crate::limits::MAX_KEYS;
use crate::server::ServerMetrics;
use crate::{
    first_page, AccessControl, BackupFolder, Branch, BranchName, Checked, Conflict, Expected,
    Indexed, Limits, LsmEngine, MergeOptions, Merged, OnConflict, PageLimit, Position, Preview,
    SetName, Side, Stage,
};
use keys::View;
use vectors::VectorCommand;

pub type Answer = Result<Reply, Failure>;

/// The longest time that a client can ask to wait for changes.
pub const MAX_WAIT: Duration = Duration::from_secs(60 * 60);

/// Stands for no branch in the address of some clients, so no branch can have this name.
pub const DEFAULT_USER: &str = "default";

/// The commands that work the same whatever protocol they come with. Each protocol adds a few
/// that are about its connections.
pub const COMMANDS: [&str; 42] = [
    "BACKUP.CREATE",
    "BACKUP.LIST",
    "BRANCH.CHANGES",
    "BRANCH.CREATE",
    "BRANCH.DROP",
    "BRANCH.EXPIRE",
    "BRANCH.LIST",
    "BRANCH.MERGE",
    "BRANCH.REFRESH",
    "DEL",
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
];

pub fn find(name: &[u8], commands: &[&'static str]) -> Option<&'static str> {
    let mut commands = commands.iter().copied();
    commands.find(|known| known.as_bytes().eq_ignore_ascii_case(name))
}

/// How much room all transactions that clients have started, but not finished, can take up.
pub const MAX_TRANSACTION_BYTES: usize = 128 * 1024 * 1024;
/// The same for all large commands that are arriving or being answered.
pub const MAX_ARRIVING_BYTES: usize = 256 * 1024 * 1024;
/// The same for answers that wait for clients to read them, besides what each client can have
/// anyway.
pub const MAX_UNREAD_BYTES: usize = 256 * 1024 * 1024;
/// Searches that are running or waiting, and the same for comparing branches.
const MAX_WAITING_PER_CORE: usize = 64;

/// What all connections share.
pub struct Shared {
    pub engine: LsmEngine,
    pub access: AccessControl,
    pub limits: Limits,
    pub metrics: Arc<ServerMetrics>,
    pub backups: Option<BackupFolder>,
    /// One permit for each byte, like `arriving`.
    pub transactions: Semaphore,
    pub arriving: Semaphore,
    pub unread: Semaphore,
    pub searches: Turns,
    pub comparisons: Turns,
    /// For changes. Clients that ask for longer get an answer earlier.
    pub longest_wait: Duration,
}

/// Going through a whole set of vectors, or everything that a branch changed, keeps a processor
/// core busy, and the latter also takes memory. So only as many do so at once as there are cores, and
/// the others wait, but not too many.
pub struct Turns {
    running: Semaphore,
    accepted: Semaphore,
}

impl Turns {
    pub fn new() -> Turns {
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

/// What to do for a command, once it is its turn.
pub enum Step {
    /// Can be made together with the writes after it.
    Write(Write),
    Other(Task),
}

pub enum Task {
    Read(KeyCommand),
    Run(Arguments),
}

impl Step {
    pub fn parse(name: &'static str, mut arguments: Arguments) -> Result<Step, Failure> {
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
}

/// Whether nothing is lost if the command is stopped or never runs.
pub fn only_reads(name: &str, task: &Task) -> bool {
    match task {
        Task::Read(_) => true,
        Task::Run(_) if ["KV.CHANGES", "BRANCH.CHANGES"].contains(&name) => true,
        Task::Run(arguments) if name == "BRANCH.MERGE" => is_preview(arguments, false),
        Task::Run(arguments) if name == "BRANCH.REFRESH" => is_preview(arguments, true),
        Task::Run(_) => false,
    }
}

/// Somebody who sends commands, and the branch that those work on. Has nothing that belongs to a
/// protocol, and nothing changes in here from one command to the next.
#[derive(Clone)]
pub struct Context<'a> {
    pub shared: &'a Shared,
    /// `None` until the client has sent a valid token, if it needs one.
    pub caller: Option<Caller>,
    pub branch: BranchName,
}

impl<'a> Context<'a> {
    pub fn new(shared: &'a Shared) -> Context<'a> {
        Context {
            shared,
            caller: Caller::new(&shared.access, &shared.engine, None).ok(),
            branch: BranchName::main(),
        }
    }

    /// Whether this may be somebody without a token, who only gets a little room and time. Without
    /// tokens, everybody may use the server, also after a login that failed.
    pub fn is_stranger(&self) -> bool {
        self.caller.is_none() && self.shared.access.is_enabled()
    }

    pub fn caller(&self) -> Result<&Caller, Failure> {
        Ok(self.caller.as_ref().ok_or(AccessError::NoToken)?)
    }

    /// Whoever has this token, which is anyone if the server has none.
    pub fn log_in(&self, token: String) -> Result<Caller, Failure> {
        Caller::new(&self.shared.access, &self.shared.engine, Some(token))
            .map_err(|_| Failure::with_code("WRONGPASS", "invalid token"))
    }

    /// Makes several updates at once, in their order.
    pub async fn write(&self, writes: Vec<Write>) -> Vec<Answer> {
        let count = writes.len();
        let Some(_place) = self.shared.limits.try_start() else {
            return vec![Err(busy()); count];
        };
        let branch = self.caller().and_then(|caller| {
            let branch = caller.branch(&self.branch, Access::Write);
            branch.map_err(Failure::from)
        });
        match branch {
            Ok(branch) => keys::write(writes, &branch).await,
            Err(failure) => vec![Err(failure); count],
        }
    }

    /// Does anything but a write.
    pub async fn run(&self, name: &'static str, task: Task) -> Answer {
        let Some(place) = self.shared.limits.try_start() else {
            return Err(busy());
        };
        match task {
            Task::Read(command) => self.read(command).await,
            Task::Run(arguments) => {
                if name == "KV.CHANGES" {
                    // It mostly waits, and that is no work.
                    drop(place);
                }
                self.answer(name, arguments).await
            }
        }
    }

    /// Answers commands that only read and are not searches, in their order. Ends early once the
    /// answers have `enough` bytes, and then also returns the commands that are left. All that are
    /// answered see the same moment.
    pub async fn read_first(
        &self,
        commands: Vec<KeyCommand>,
        enough: usize,
    ) -> (Vec<Answer>, Vec<KeyCommand>) {
        let count = commands.len();
        let Some(_place) = self.shared.limits.try_start() else {
            return (vec![Err(busy()); count], Vec::new());
        };
        let answers = async {
            let branch = self.caller()?.branch(&self.branch, Access::Read)?;
            keys::read_first(commands, enough, &branch).await
        };
        match answers.await {
            Ok(answered) => answered,
            Err(failure) => (vec![Err(failure); count], Vec::new()),
        }
    }

    /// Runs commands that take effect together. The caller has a place for it already.
    pub async fn transact(&self, transaction: Transaction) -> Answer {
        let needed = match transaction.writes() {
            true => Access::Write,
            false => Access::Read,
        };
        let is_search = transaction.commands.iter().any(KeyCommand::is_search);
        let _turn = self.start_search(is_search).await?;
        let branch = self.caller()?.branch(&self.branch, needed)?;
        transaction.run(&branch).await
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

    async fn answer(&self, name: &'static str, mut arguments: Arguments) -> Answer {
        match name {
            "BRANCH.LIST" => {
                arguments.end()?;
                let branches = self.caller()?.store(Access::Read)?.branches();
                let branches = branches.into_iter().map(|branch| {
                    let parent = branch.parent.map(String::from);
                    let expires_at = branch.expires_at.map_or(Reply::Null, Reply::Number);
                    let name = String::from(branch.name);
                    Reply::Record(vec![
                        ("name", name.into()),
                        ("parent", parent.into()),
                        ("expires_at", expires_at),
                    ])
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
                Ok(Reply::Flag(has_begun))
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
                    Reply::Record(vec![
                        ("field", field),
                        ("prefix", prefix),
                        ("state", Reply::Status(stage)),
                    ])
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
                Ok(Reply::Flag(revoked))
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
            // All others have been handled by `Step::parse`.
            _ => Err(unknown(name.as_bytes())),
        }
    }

    /// Which keys of the branch in use changed, once there are any.
    async fn changed_keys(&self, mut arguments: Arguments) -> Answer {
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
        Ok(Reply::Record(vec![
            ("next", page.next.into()),
            ("changes", Reply::List(changes.collect())),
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
                Ok(Reply::Record(vec![
                    ("status", Reply::Status("PREVIEW")),
                    ("next", page.next.into()),
                    ("changes", Reply::List(changes.collect())),
                ]))
            }
            Preview::Conflicts { first, total } => Ok(shown_conflicts(first, total)),
            Preview::Outdated => Ok(outdated()),
        }
    }
}

fn shown_keys(position: Position, keys: Vec<String>) -> Reply {
    let keys = keys.into_iter().map(vectors::shown_key);
    Reply::Record(vec![
        ("position", position.to_string().into()),
        ("keys", Reply::List(keys.collect())),
    ])
}

pub fn unknown(name: &[u8]) -> Failure {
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

pub fn busy() -> Failure {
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

/// Whether the merge or refresh changes nothing.
fn is_preview(arguments: &Arguments, refresh: bool) -> bool {
    let mut arguments = arguments.clone();
    let _branch = arguments.branch();
    matches!(merge_options(&mut arguments, refresh), Ok((_, Some(_))))
}

fn merged(done: &'static str, merged: Merged) -> Answer {
    let conflicts = match merged {
        Merged::Done(count) => {
            return Ok(Reply::Record(vec![
                ("status", Reply::Status(done)),
                ("count", Reply::Number(count as u64)),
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
    Reply::Record(vec![("status", Reply::Status("OUTDATED"))])
}

fn shown_conflicts(first: Vec<Conflict>, total: usize) -> Reply {
    let first = first.into_iter().map(vectors::shown_conflict);
    Reply::Record(vec![
        ("status", Reply::Status("CONFLICTS")),
        ("count", Reply::Number(total as u64)),
        ("conflicts", Reply::List(first.collect())),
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

#[cfg(test)]
mod tests {
    use super::COMMANDS;

    #[test]
    fn every_command_is_described() {
        let described = concat!(
            include_str!("../../docs/commands-keys.md"),
            include_str!("../../docs/commands-branches.md"),
            include_str!("../../docs/commands-vectors.md"),
            include_str!("../../docs/commands-server.md"),
        );
        let list = include_str!("../../docs/commands.md");
        for name in COMMANDS {
            let heading = format!("# {name}");
            assert!(
                described.lines().any(|line| line.ends_with(&heading)),
                "the docs don't describe {name}"
            );
            assert!(
                list.contains(&format!("[`{name}`](")),
                "docs/commands.md doesn't list {name}"
            );
        }
    }
}
