//! Commands that read and write keys, alone or in a transaction.

use std::cell::Cell;
use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;

use super::arguments::Arguments;
use super::reply::{Failure, Reply};
use super::run_in_order;
use super::vectors::VectorCommand;
use crate::blocking::run_blocking;
use crate::datastore::{key_range, Record};
use crate::limits::{MAX_COMMAND_BYTES, MAX_KEYS};
use crate::{
    Branch, Condition, Edit, Expected, Key, PageLimit, Result, Snapshot, Update, Updated, Value,
    Version,
};

/// How often a transaction starts again because others changed the keys that it uses.
const MAX_ATTEMPTS: usize = 100;

fn check_count(count: usize) -> std::result::Result<(), Failure> {
    match count > MAX_KEYS {
        true => Err(Failure::new(format!(
            "A command can have up to {MAX_KEYS} keys"
        ))),
        false => Ok(()),
    }
}

/// The most that the values in one answer take up. More than a page, so that a page always fits.
const MAX_ANSWER_BYTES: usize = 2 * PageLimit::MAX.bytes;
/// What a key takes up in memory on top of its text, roughly.
pub const BYTES_PER_KEY: usize = 100;

/// What the protocol adds to a value in an answer, with its version, roughly.
const BYTES_AROUND_VALUE: usize = 64;

/// Reads with more than this always go to another thread.
const MAX_QUICK_KEYS: usize = 16;
const MAX_QUICK_BYTES: usize = 16 * 1024;
/// So many blocks of data files are copied from the memory of the operating system before a read
/// goes to another thread, which takes about as long. With more keys than this waiting, all that
/// aren't in Tortoise's own memory go there together.
const MAX_QUICK_COPIES: usize = 4;

/// The commands that work the same way inside and outside of a transaction.
#[derive(Debug)]
pub enum KeyCommand {
    Get(Key),
    GetMany(Vec<Key>),
    CountExisting(Vec<Key>),
    /// A value and its version.
    GetVersion(Key),
    Scan {
        start: Bound<String>,
        end: Bound<String>,
        /// Only lists what this holds for.
        condition: Option<Condition>,
        limit: PageLimit,
    },
    Write(SimpleWrite),
    Vector(VectorCommand),
}

#[derive(Debug)]
pub enum SimpleWrite {
    Set {
        key: Key,
        value: Value,
        expected: Option<Expected>,
    },
    /// No key is repeated in these two.
    SetMany(BTreeMap<Key, Value>),
    Delete(HashSet<Key>),
}

impl KeyCommand {
    /// Returns `None` for other commands.
    pub fn parse(
        name: &str,
        arguments: &mut Arguments,
    ) -> std::result::Result<Option<KeyCommand>, Failure> {
        if let Some(command) = VectorCommand::parse(name, arguments)? {
            return Ok(Some(KeyCommand::Vector(command)));
        }
        check_count(arguments.len().div_ceil(if name == "MSET" { 2 } else { 1 }))?;
        let command = match name {
            "GET" => KeyCommand::Get(arguments.key()?),
            "MGET" => KeyCommand::GetMany(arguments.keys()?),
            "EXISTS" => KeyCommand::CountExisting(arguments.keys()?),
            "KV.GET" => KeyCommand::GetVersion(arguments.key()?),
            "KV.SCAN" => {
                let (mut prefix, mut start, mut end, mut items) = (None, None, None, None);
                let mut condition = None;
                while let Some(option) = arguments.option()? {
                    match option.as_str() {
                        "PREFIX" => prefix = Some(arguments.text()?),
                        "START" => start = Some(arguments.text()?),
                        "END" => end = Some(arguments.text()?),
                        "LIMIT" => items = Some(arguments.number()?),
                        "WHERE" if condition.is_some() => {
                            return Err(Failure::new("KV.SCAN can have one WHERE"));
                        }
                        "WHERE" => {
                            condition = Some(Condition {
                                field: arguments.text()?.into(),
                                text: arguments.text()?,
                            })
                        }
                        _ => return Err(arguments.unknown_option(&option)),
                    }
                }
                // Reserved keys are only listed if they are asked for.
                let is_open = |bound: &Option<String>| bound.as_ref().is_none_or(String::is_empty);
                if is_open(&prefix) && is_open(&start) {
                    start = Some(char::from(Key::RESERVED as u8 + 1).to_string());
                }
                let (start, end) = key_range(prefix, start, end);
                let limit = PageLimit::for_client(items).map_err(Failure::new)?;
                KeyCommand::Scan {
                    start,
                    end,
                    condition,
                    limit,
                }
            }
            "SET" => {
                let (key, value) = (arguments.key()?, arguments.value()?);
                let expected =
                    match arguments.option()?.as_deref() {
                        None => None,
                        Some("NX") => Some(Expected::Missing),
                        Some("XX") => Some(Expected::Exists),
                        // Ignoring them could keep a key that should expire.
                        Some(_) => return Err(Failure::new(
                            "SET only has the options NX and XX, one at a time. Keys don't expire",
                        )),
                    };
                KeyCommand::Write(SimpleWrite::Set {
                    key,
                    value,
                    expected,
                })
            }
            "MSET" => {
                // As in Redis, the last value of a repeated key wins.
                let mut values = BTreeMap::from([(arguments.key()?, arguments.value()?)]);
                while !arguments.is_empty() {
                    values.insert(arguments.key()?, arguments.value()?);
                }
                KeyCommand::Write(SimpleWrite::SetMany(values))
            }
            "DEL" => {
                let keys = arguments.keys()?.into_iter().collect();
                KeyCommand::Write(SimpleWrite::Delete(keys))
            }
            _ => return Ok(None),
        };
        arguments.end()?;
        Ok(Some(command))
    }

    pub fn is_write(&self) -> bool {
        match self {
            KeyCommand::Write(_) => true,
            KeyCommand::Vector(command) => command.is_write(),
            _ => false,
        }
    }

    /// Whether this can't be in a transaction that also writes. The version of a key that the
    /// transaction changes isn't known yet, and others could add keys to a range meanwhile.
    pub fn needs_no_writes(&self) -> bool {
        match self {
            KeyCommand::GetVersion(_) | KeyCommand::Scan { .. } => true,
            KeyCommand::Vector(command) => command.reads_range(),
            _ => false,
        }
    }

    /// Whether this keeps a processor core busy.
    pub fn is_search(&self) -> bool {
        match self {
            KeyCommand::Vector(command) => command.is_search(),
            KeyCommand::Scan { condition, .. } => condition.is_some(),
            _ => false,
        }
    }

    /// The answer and roughly its size, if it can be put together from memory in less time than it
    /// takes to hand the command to another thread. Then it can't hold up other clients.
    fn answer_quickly(&self, snapshot: &Snapshot, copies: &Cell<usize>) -> Option<(Reply, usize)> {
        let mut bytes_left = MAX_QUICK_BYTES;
        let mut get = |key: &Key| {
            let record = snapshot.get_quickly(key.as_str(), bytes_left, copies)?;
            let value = record.as_ref().and_then(|record| record.value.as_ref());
            bytes_left -= value.map_or(0, |value| value.len());
            Some(record)
        };
        let reply = match self {
            KeyCommand::Get(key) => get(key)?.and_then(|record| record.value).into(),
            KeyCommand::GetVersion(key) => get(key)?.map_or(Reply::Null, with_version),
            KeyCommand::GetMany(keys) if keys.len() <= MAX_QUICK_KEYS => {
                let value = |key| Some(Reply::from(get(key)?.and_then(|record| record.value)));
                Reply::List(keys.iter().map(value).collect::<Option<_>>()?)
            }
            KeyCommand::CountExisting(keys) if keys.len() <= MAX_QUICK_KEYS => {
                let mut count = 0;
                for key in keys {
                    count += u64::from(get(key)?.is_some());
                }
                Reply::Number(count)
            }
            _ => return None,
        };
        let bytes = MAX_QUICK_BYTES - bytes_left + (self.key_count() + 1) * BYTES_AROUND_VALUE;
        Some((reply, bytes))
    }

    /// Roughly what it takes up in memory.
    pub fn bytes(&self) -> usize {
        let text = match self {
            KeyCommand::Get(key) | KeyCommand::GetVersion(key) => key.as_str().len(),
            KeyCommand::GetMany(keys) | KeyCommand::CountExisting(keys) => {
                keys.iter().map(|key| key.as_str().len()).sum()
            }
            KeyCommand::Scan {
                start,
                end,
                condition,
                ..
            } => {
                let bounds = [start, end].into_iter().map(|bound| match bound {
                    Bound::Included(key) | Bound::Excluded(key) => key.len(),
                    Bound::Unbounded => 0,
                });
                let condition = condition.as_ref();
                bounds.sum::<usize>() + condition.map_or(0, |c| c.field.len() + c.text.len())
            }
            KeyCommand::Write(SimpleWrite::Set { key, value, .. }) => {
                key.as_str().len() + value.len()
            }
            KeyCommand::Write(SimpleWrite::SetMany(values)) => values
                .iter()
                .map(|(key, value)| key.as_str().len() + value.len())
                .sum(),
            KeyCommand::Write(SimpleWrite::Delete(keys)) => {
                keys.iter().map(|key| key.as_str().len()).sum()
            }
            KeyCommand::Vector(command) => command.bytes(),
        };
        text + self.key_count() * BYTES_PER_KEY
    }

    pub fn key_count(&self) -> usize {
        match self {
            KeyCommand::Get(_)
            | KeyCommand::GetVersion(_)
            | KeyCommand::Scan { .. }
            | KeyCommand::Write(SimpleWrite::Set { .. }) => 1,
            KeyCommand::GetMany(keys) | KeyCommand::CountExisting(keys) => keys.len(),
            KeyCommand::Write(SimpleWrite::SetMany(values)) => values.len(),
            KeyCommand::Write(SimpleWrite::Delete(keys)) => keys.len(),
            // The element, and what its set is like.
            KeyCommand::Vector(_) => 2,
        }
    }
}

/// A command that changes something on its own.
pub enum Write {
    Update(UpdateWrite),
    /// This has to read before it can write.
    Vector(VectorCommand),
}

/// An update, and how to answer the command that it is for.
pub struct UpdateWrite {
    update: Update,
    answer: Answer,
}

enum Answer {
    /// `OK`, or null if it was refused.
    Done,
    /// How many keys were deleted, or null if it was refused.
    Count,
    /// The new version, or null if it was refused.
    Version,
    /// Every new version, or those that were in the way.
    Versions,
}

impl TryFrom<SimpleWrite> for Write {
    type Error = crate::error::DatastoreError;

    fn try_from(write: SimpleWrite) -> Result<Write> {
        let (update, answer) = match write {
            SimpleWrite::Set {
                key,
                value,
                expected,
            } => (
                Update::single(Edit::Set(key, value), expected),
                Answer::Done,
            ),
            SimpleWrite::SetMany(values) => {
                let changes = values.into_iter().map(|(key, value)| Edit::Set(key, value));
                (Update::new(Vec::new(), changes.collect())?, Answer::Done)
            }
            SimpleWrite::Delete(keys) => {
                let changes = keys.into_iter().map(|key| Edit::Delete(key.into()));
                (Update::new(Vec::new(), changes.collect())?, Answer::Count)
            }
        };
        Ok(Write::Update(UpdateWrite { update, answer }))
    }
}

impl Write {
    /// Reads Tortoise's own commands that write keys. Returns `None` for other commands.
    pub fn parse(
        name: &str,
        arguments: &mut Arguments,
    ) -> std::result::Result<Option<Write>, Failure> {
        let (update, answer) = match name {
            "KV.SET" => {
                let (key, value) = (arguments.key()?, arguments.value()?);
                let expected = match arguments.option()?.as_deref() {
                    None => None,
                    Some("NX") => Some(Expected::Missing),
                    Some("XX") => Some(Expected::Exists),
                    Some("IFVERSION") => Some(Expected::Version(version(arguments)?)),
                    Some(option) => return Err(arguments.unknown_option(option)),
                };
                (
                    Update::single(Edit::Set(key, value), expected),
                    Answer::Version,
                )
            }
            "KV.DEL" => {
                let key = arguments.key()?;
                let expected = match arguments.option()?.as_deref() {
                    None => None,
                    Some("IFVERSION") => Some(Expected::Version(version(arguments)?)),
                    Some(option) => return Err(arguments.unknown_option(option)),
                };
                (
                    Update::single(Edit::Delete(key.into()), expected),
                    Answer::Count,
                )
            }
            "KV.UPDATE" => {
                let (mut conditions, mut changes) = (Vec::new(), Vec::new());
                while let Some(option) = arguments.option()? {
                    let key = arguments.key()?;
                    match option.as_str() {
                        "IFVERSION" => {
                            let expected = Expected::Version(version(arguments)?);
                            conditions.push((key.into(), expected));
                        }
                        "IFMISSING" => conditions.push((key.into(), Expected::Missing)),
                        "IFEXISTS" => conditions.push((key.into(), Expected::Exists)),
                        "SET" => changes.push(Edit::Set(key, arguments.value()?)),
                        "DEL" => changes.push(Edit::Delete(key.into())),
                        _ => return Err(arguments.unknown_option(&option)),
                    }
                }
                if changes.is_empty() {
                    return Err(Failure::new("KV.UPDATE needs at least one SET or DEL"));
                }
                if changes.len() > MAX_KEYS || conditions.len() > MAX_KEYS {
                    return Err(Failure::new(format!(
                        "An update can have up to {MAX_KEYS} conditions and {MAX_KEYS} changes"
                    )));
                }
                (Update::new(conditions, changes)?, Answer::Versions)
            }
            _ => return Ok(None),
        };
        arguments.end()?;
        Ok(Some(Write::Update(UpdateWrite { update, answer })))
    }
}

impl UpdateWrite {
    /// Sends the update to `branch` when it is first polled, so the order of that is the order
    /// in which updates are made.
    async fn run(self, branch: &Branch) -> std::result::Result<Reply, Failure> {
        Ok(match (branch.update(self.update).await?, self.answer) {
            (Updated::Done { .. }, Answer::Done) => Reply::Status("OK"),
            (Updated::Done { written, .. }, Answer::Count) => Reply::Number(written as u64),
            (Updated::Done { versions, .. }, Answer::Version) => {
                Reply::from(versions.first().and_then(|written| written.version))
            }
            (Updated::Done { versions, .. }, Answer::Versions) => {
                let versions = versions.into_iter().map(|written| written.version.into());
                Reply::Record(vec![
                    ("status", Reply::Status("UPDATED")),
                    ("versions", Reply::List(versions.collect())),
                ])
            }
            (Updated::Refused(keys), Answer::Versions) => {
                let keys = keys.into_iter().map(|current| {
                    let version = current.version.into();
                    Reply::Record(vec![("key", current.key.into()), ("version", version)])
                });
                Reply::Record(vec![
                    ("status", Reply::Status("REFUSED")),
                    ("keys", Reply::List(keys.collect())),
                ])
            }
            (Updated::Refused(_), _) => Reply::Null,
        })
    }
}

/// Makes changes that take effect one after the other, and answers each.
pub async fn write(
    writes: Vec<Write>,
    branch: &Branch,
) -> Vec<std::result::Result<Reply, Failure>> {
    let mut answers = Vec::with_capacity(writes.len());
    let mut writes = writes.into_iter().peekable();
    while writes.peek().is_some() {
        let mut updates = Vec::new();
        while let Some(Write::Update(update)) =
            writes.next_if(|write| matches!(write, Write::Update(_)))
        {
            updates.push(update.run(branch));
        }
        answers.extend(run_in_order(updates).await);

        // Together, they only need to be saved once.
        let (mut commands, mut bytes) = (Vec::new(), 0);
        while let Some(Write::Vector(command)) = writes.next_if(|write| match write {
            Write::Vector(next) => bytes == 0 || bytes + next.bytes() <= MAX_COMMAND_BYTES,
            Write::Update(_) => false,
        }) {
            bytes += command.bytes();
            commands.push(KeyCommand::Vector(command));
        }
        if !commands.is_empty() {
            answers.extend(run_separate(commands, branch).await);
        }
    }
    answers
}

/// Runs commands that are not a transaction for the client, so one that fails doesn't stop the
/// others.
async fn run_separate(
    commands: Vec<KeyCommand>,
    branch: &Branch,
) -> Vec<std::result::Result<Reply, Failure>> {
    let count = commands.len();
    let transaction = Transaction {
        commands,
        separate: true,
        ..Transaction::default()
    };
    match transaction.run(branch).await {
        Ok(Reply::List(replies)) => replies.into_iter().map(Ok).collect(),
        Ok(other) => vec![Ok(other); count],
        Err(failure) => vec![Err(failure); count],
    }
}

fn version(arguments: &mut Arguments) -> std::result::Result<Version, Failure> {
    Ok(arguments.text()?.parse::<Version>()?)
}

/// The version that a key had when the client started to watch it.
pub type Watched = (Key, Option<Version>);

/// Commands that take effect together, and only if no watched key has changed. Their answers are
/// all from the moment at which their changes are made.
#[derive(Default)]
pub struct Transaction {
    pub commands: Vec<KeyCommand>,
    pub watched: Vec<Watched>,
    /// A command that fails gets its own answer, and the others still take effect.
    pub separate: bool,
    /// Roughly what it takes up in memory.
    pub bytes: usize,
}

/// What a transaction does if the branch is as it is in a snapshot.
struct Plan {
    replies: Vec<Reply>,
    /// `None` if there is nothing to change.
    update: Option<Update>,
}

impl Transaction {
    pub fn writes(&self) -> bool {
        self.commands.iter().any(KeyCommand::is_write)
    }

    /// Adds a command, unless it can't be together with those before it.
    pub fn add(&mut self, command: KeyCommand) -> std::result::Result<(), Failure> {
        let writes = command.is_write() || self.writes();
        let needs_none = |command: &KeyCommand| command.needs_no_writes();
        if writes && (needs_none(&command) || self.commands.iter().any(needs_none)) {
            return Err(Failure::new(
                "KV.GET and commands that go through many keys, like KV.SCAN and VSIM, only work in \
                 transactions that don't change anything",
            ));
        }
        let keys: usize = self.commands.iter().map(KeyCommand::key_count).sum();
        if keys + command.key_count() > MAX_KEYS {
            return Err(Failure::new(format!(
                "A transaction can have up to {MAX_KEYS} keys"
            )));
        }
        self.bytes += command.bytes();
        if self.bytes > MAX_COMMAND_BYTES {
            return Err(Failure::new(format!(
                "The transaction is too large. The most is {MAX_COMMAND_BYTES} bytes. For more, \
                 make the changes in a branch and merge it"
            )));
        }
        self.commands.push(command);
        Ok(())
    }

    /// Works on a snapshot, and then makes the changes if everything that was read is still the
    /// same. So nothing has to be locked.
    pub async fn run(self, branch: &Branch) -> std::result::Result<Reply, Failure> {
        let transaction = Arc::new(self);
        for _ in 0..MAX_ATTEMPTS {
            let snapshot = branch.snapshot()?;
            let planning = transaction.clone();
            let plan = run_blocking(move |stop| planning.plan(&snapshot, stop)).await;
            let Some(plan) = plan?? else {
                return Ok(Reply::NoList);
            };
            // The snapshot alone answers for a transaction that only reads.
            let Some(update) = plan.update else {
                return Ok(Reply::List(plan.replies));
            };
            if let Updated::Done { .. } = branch.update(update).await? {
                return Ok(Reply::List(plan.replies));
            }
        }
        Err(Failure::with_code(
            "BUSY",
            "Others keep changing the same keys. Nothing was changed, try again later",
        ))
    }

    /// Returns `None` if a watched key has changed.
    fn plan(
        &self,
        snapshot: &Snapshot,
        stop: &AtomicBool,
    ) -> std::result::Result<Option<Plan>, Failure> {
        let mut view = View::new(snapshot, stop);
        for (key, version) in &self.watched {
            if view.version(key)? != *version {
                return Ok(None);
            }
        }
        let replies: std::result::Result<_, Failure> = self
            .commands
            .iter()
            .map(|command| match view.run(command) {
                Err(failure) if self.separate => Ok(failure.into()),
                answer => answer,
            })
            .collect();
        let expected = |version: Option<_>| version.map_or(Expected::Missing, Expected::Version);
        let conditions = view.read.into_iter();
        let conditions = conditions.map(|(key, version)| (key.into(), expected(version)));
        let no_changes = view.changes.is_empty();
        let changes = view.changes.into_iter().map(|(key, value)| match value {
            Some(value) => Edit::Set(key, value),
            None => Edit::Delete(key.into()),
        });
        let update = match no_changes {
            true => None,
            false => Some(Update::new(conditions.collect(), changes.collect())?),
        };
        Ok(Some(Plan {
            replies: replies?,
            update,
        }))
    }
}

/// Answers one command that only reads. All of its keys are read at the same moment.
pub async fn read(command: KeyCommand, branch: &Branch) -> std::result::Result<Reply, Failure> {
    let snapshot = branch.snapshot()?;
    run_blocking(move |stop| View::new(&snapshot, stop).run(&command)).await?
}

/// Answers of commands, and the commands that have none yet.
type Answered = (Vec<std::result::Result<Reply, Failure>>, Vec<KeyCommand>);

/// Answers commands that only read, like `read` for each of them but all at the same moment. Ends
/// once the answers have `enough` bytes. At least one command is answered.
pub async fn read_first(
    mut commands: Vec<KeyCommand>,
    enough: usize,
    branch: &Branch,
) -> std::result::Result<Answered, Failure> {
    let snapshot = branch.snapshot()?;
    let keys: usize = commands.iter().map(KeyCommand::key_count).sum();
    let copies = Cell::new(if keys <= MAX_QUICK_COPIES {
        MAX_QUICK_COPIES
    } else {
        0
    });
    let (mut answers, mut bytes) = (Vec::new(), 0);
    while let Some(command) = commands.get(answers.len()).filter(|_| bytes < enough) {
        let Some((answer, len)) = command.answer_quickly(&snapshot, &copies) else {
            break;
        };
        bytes += len;
        answers.push(Ok(answer));
    }
    // The next call goes on with the others, if there are any.
    if !answers.is_empty() {
        let left = commands.split_off(answers.len());
        return Ok((answers, left));
    }
    Ok(run_blocking(move |stop| answer_first(commands, enough, &snapshot, stop)).await?)
}

fn answer_first(
    mut commands: Vec<KeyCommand>,
    enough: usize,
    snapshot: &Snapshot,
    stop: &AtomicBool,
) -> Answered {
    let (mut answers, mut bytes) = (Vec::with_capacity(commands.len()), 0);
    for command in &commands {
        let mut view = View::new(snapshot, stop);
        answers.push(view.run(command));
        bytes += view.answer_bytes + (view.answered + 1) * BYTES_AROUND_VALUE;
        if bytes >= enough || stop.load(Relaxed) {
            break;
        }
    }
    let left = commands.split_off(answers.len());
    (answers, left)
}

fn with_version(record: Record) -> Reply {
    let version = record.version();
    Reply::Record(vec![
        ("value", record.value.into()),
        ("version", version.into()),
    ])
}

/// A snapshot with changes on top that have not been made yet.
pub struct View<'a> {
    pub snapshot: &'a Snapshot,
    /// Set when nobody waits for the answer any more.
    pub stop: &'a AtomicBool,
    pub changes: BTreeMap<Key, Option<Value>>,
    /// The version of each key that the answers depend on.
    read: BTreeMap<Key, Option<Version>>,
    answer_bytes: usize,
    /// How many values are in the answers.
    answered: usize,
}

impl View<'_> {
    pub fn new<'a>(snapshot: &'a Snapshot, stop: &'a AtomicBool) -> View<'a> {
        View {
            snapshot,
            stop,
            changes: BTreeMap::new(),
            read: BTreeMap::new(),
            answer_bytes: 0,
            answered: 0,
        }
    }

    fn version(&mut self, key: &Key) -> Result<Option<Version>> {
        self.get(key)?;
        Ok(self.read.get(key).copied().flatten())
    }

    pub fn get(&mut self, key: &Key) -> Result<Option<Value>> {
        if let Some(value) = self.changes.get(key) {
            return Ok(value.clone());
        }
        let record = self.snapshot.get(key.as_str())?;
        let version = record.as_ref().and_then(|record| record.version());
        self.read.insert(key.clone(), version);
        Ok(record.and_then(|record| record.value))
    }

    /// Like `get`, for a value that becomes part of the answer.
    fn answer(&mut self, key: &Key) -> std::result::Result<Reply, Failure> {
        let value = self.get(key)?;
        self.count_bytes(value.as_ref().map_or(0, |value| value.len()))?;
        Ok(value.into())
    }

    pub fn count_bytes(&mut self, bytes: usize) -> std::result::Result<(), Failure> {
        self.answer_bytes += bytes;
        self.answered += 1;
        if self.answer_bytes > MAX_ANSWER_BYTES {
            return Err(Failure::new(format!(
                "The values are larger than {MAX_ANSWER_BYTES} bytes together. Read fewer keys at \
                 once"
            )));
        }
        Ok(())
    }

    fn run(&mut self, command: &KeyCommand) -> std::result::Result<Reply, Failure> {
        Ok(match command {
            KeyCommand::Vector(command) => command.run(self)?,
            KeyCommand::Get(key) => self.answer(key)?,
            KeyCommand::GetMany(keys) => {
                let values: std::result::Result<_, Failure> =
                    keys.iter().map(|key| self.answer(key)).collect();
                Reply::List(values?)
            }
            KeyCommand::GetVersion(key) => {
                let Some(record) = self.snapshot.get(key.as_str())? else {
                    return Ok(Reply::Null);
                };
                self.count_bytes(record.value.as_ref().map_or(0, |value| value.len()))?;
                with_version(record)
            }
            KeyCommand::Scan {
                start,
                end,
                condition,
                limit,
            } => {
                let limit = PageLimit {
                    bytes: limit.bytes.min(MAX_ANSWER_BYTES - self.answer_bytes),
                    ..*limit
                };
                let (snapshot, start, end) = (self.snapshot, start.clone(), end.clone());
                let page = match condition {
                    None => snapshot.scan_page(start, end, limit)?,
                    Some(condition) => {
                        snapshot.scan_matches(start, end, condition, limit, self.stop)?
                    }
                };
                let mut items = Vec::with_capacity(page.items.len());
                for record in page.items {
                    let version = record.version();
                    let value_len = record.value.as_ref().map_or(0, |value| value.len());
                    self.count_bytes(record.key.len() + value_len)?;
                    items.push(Reply::Record(vec![
                        ("key", record.key.into()),
                        ("value", record.value.into()),
                        ("version", version.into()),
                    ]));
                }
                Reply::Record(vec![
                    ("next", page.next.into()),
                    ("items", Reply::List(items)),
                ])
            }
            KeyCommand::CountExisting(keys) => {
                let mut count = 0;
                for key in keys {
                    count += u64::from(self.get(key)?.is_some());
                }
                Reply::Number(count)
            }
            KeyCommand::Write(SimpleWrite::Set {
                key,
                value,
                expected,
            }) => {
                if let Some(expected) = expected {
                    let exists = self.get(key)?.is_some();
                    if exists != (*expected == Expected::Exists) {
                        return Ok(Reply::Null);
                    }
                }
                self.changes.insert(key.clone(), Some(value.clone()));
                Reply::Status("OK")
            }
            KeyCommand::Write(SimpleWrite::SetMany(values)) => {
                let changes = values.iter().map(|(k, v)| (k.clone(), Some(v.clone())));
                self.changes.extend(changes);
                Reply::Status("OK")
            }
            KeyCommand::Write(SimpleWrite::Delete(keys)) => {
                let mut count = 0;
                for key in keys {
                    count += u64::from(self.get(key)?.is_some());
                    self.changes.insert(key.clone(), None);
                }
                Reply::Number(count)
            }
        })
    }
}
