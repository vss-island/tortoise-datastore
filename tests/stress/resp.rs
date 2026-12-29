//! Everything about the Redis protocol is in here. This is a small client that tells apart
//! requests that can't have had an effect from those that may have had one, which general
//! clients don't.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use crate::api::{short, Answer, Ask, Condition, Failure, Item};
use crate::model::{Bytes, Change, Conflict, OnConflict, Text, MAIN};

/// Far longer than any request should take, so running into it is reported as a bug.
const TIMEOUT: Duration = Duration::from_secs(60);

pub struct Client {
    address: String,
    connection: Option<Connection>,
}

struct Connection {
    stream: BufReader<TcpStream>,
    /// The branch that commands work on.
    branch: String,
}

#[derive(Debug, PartialEq)]
enum Reply {
    /// Either kind of text, which can hold any bytes.
    Text(Bytes),
    Number(usize),
    Null,
    List(Vec<Reply>),
    Error(String),
}

impl Client {
    pub fn new(address: impl Into<String>) -> Client {
        Client {
            address: address.into(),
            connection: None,
        }
    }

    pub fn ask(&mut self, ask: &Ask) -> Result<Answer, Failure> {
        let mut connection = match self.connection.take() {
            Some(connection) => connection,
            None => Connection::open(&self.address).map_err(|_| Failure::NotSent)?,
        };
        let branch = branch_of(ask).unwrap_or(&connection.branch).to_string();
        if branch != connection.branch {
            // Changes nothing, so if it fails there was no effect.
            let reply = connection.call(&[b"BRANCH.USE", branch.as_bytes()]);
            match reply.map_err(|_| Failure::NotSent)? {
                reply if reply.is("OK") => connection.branch = branch,
                other => {
                    self.connection = Some(connection);
                    return Ok(to_answer(ask, other));
                }
            }
        }
        let command = to_command(ask);
        let command: Vec<&[u8]> = command.iter().map(|part| &**part).collect();
        let reply = connection.call(&command).map_err(|_| Failure::Unknown)?;
        self.connection = Some(connection);
        Ok(to_answer(ask, reply))
    }
}

impl Connection {
    fn open(address: &str) -> io::Result<Connection> {
        let stream = TcpStream::connect(address)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        Ok(Connection {
            stream: BufReader::new(stream),
            branch: MAIN.to_string(),
        })
    }

    fn call(&mut self, command: &[&[u8]]) -> io::Result<Reply> {
        let mut bytes = format!("*{}\r\n", command.len()).into_bytes();
        for part in command {
            bytes.extend(format!("${}\r\n", part.len()).as_bytes());
            bytes.extend(*part);
            bytes.extend(b"\r\n");
        }
        self.stream.get_mut().write_all(&bytes)?;
        self.read()
    }

    fn read(&mut self) -> io::Result<Reply> {
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        let mut line = String::new();
        self.stream.read_line(&mut line)?;
        let line = line
            .strip_suffix("\r\n")
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        let (kind, rest) = line.split_at_checked(1).ok_or_else(invalid)?;
        let number = || rest.parse::<usize>().map_err(|_| invalid());
        Ok(match kind {
            "+" => Reply::Text(rest.into()),
            "-" => Reply::Error(rest.to_string()),
            ":" => Reply::Number(number()?),
            "$" | "*" if rest == "-1" => Reply::Null,
            "$" => {
                let mut bytes = vec![0; number()? + 2];
                self.stream.read_exact(&mut bytes)?;
                bytes.truncate(bytes.len() - 2);
                Reply::Text(bytes.into())
            }
            "*" => {
                let items = (0..number()?).map(|_| self.read());
                Reply::List(items.collect::<io::Result<_>>()?)
            }
            _ => return Err(invalid()),
        })
    }
}

/// The branch that has to be in use for this, if it matters.
fn branch_of(ask: &Ask) -> Option<&str> {
    match ask {
        Ask::Get { branch, .. }
        | Ask::Scan { branch, .. }
        | Ask::Set { branch, .. }
        | Ask::Update { branch, .. } => Some(branch),
        _ => None,
    }
}

fn to_command(ask: &Ask) -> Vec<Bytes> {
    let mut command: Vec<Bytes> = Vec::new();
    let mut add = |parts: &[&str]| command.extend(parts.iter().map(Bytes::from));
    match ask {
        Ask::Get { key, .. } => add(&["KV.GET", key]),
        Ask::Scan {
            prefix,
            start,
            end,
            limit,
            ..
        } => {
            add(&["KV.SCAN", "PREFIX", prefix, "LIMIT", &limit.to_string()]);
            for (name, bound) in [("START", start), ("END", end)] {
                if let Some(bound) = bound {
                    add(&[name, bound]);
                }
            }
        }
        Ask::Changes {
            branch,
            start,
            limit,
        } => {
            add(&["BRANCH.CHANGES", branch, "LIMIT", &limit.to_string()]);
            if let Some(start) = start {
                add(&["START", start]);
            }
        }
        Ask::Set {
            key,
            value: Some(value),
            condition,
            ..
        } => {
            let mut parts = vec![Bytes::from("KV.SET"), key.as_bytes().into(), value.clone()];
            match condition {
                None => {}
                Some(Condition::Missing) => parts.push("NX".into()),
                Some(Condition::Exists) => parts.push("XX".into()),
                Some(Condition::Version(version)) => {
                    parts.extend(["IFVERSION".into(), version.as_bytes().into()])
                }
            }
            return parts;
        }
        Ask::Set { key, condition, .. } => match condition {
            None => add(&["KV.DEL", key]),
            Some(Condition::Version(version)) => add(&["KV.DEL", key, "IFVERSION", version]),
            Some(Condition::Missing) => add(&["KV.UPDATE", "IFMISSING", key, "DEL", key]),
            Some(Condition::Exists) => add(&["KV.UPDATE", "IFEXISTS", key, "DEL", key]),
        },
        Ask::Update {
            conditions,
            changes,
            ..
        } => {
            add(&["KV.UPDATE"]);
            for (key, version) in conditions {
                match version {
                    Some(version) => add(&["IFVERSION", key, version]),
                    None => add(&["IFMISSING", key]),
                }
            }
            for (key, value) in changes {
                let verb = if value.is_some() { "SET" } else { "DEL" };
                command.extend([verb.into(), key.as_bytes().into()]);
                command.extend(value.clone());
            }
        }
        Ask::Create { name, from } => add(&["BRANCH.CREATE", name, "FROM", from]),
        Ask::Merge {
            name,
            on_conflict,
            refresh,
        } => {
            let what = match refresh {
                true => "BRANCH.REFRESH",
                false => "BRANCH.MERGE",
            };
            let on_conflict = match on_conflict {
                OnConflict::Fail => "FAIL",
                OnConflict::Branch => "BRANCH",
                OnConflict::Parent => "PARENT",
            };
            add(&[what, name, "ONCONFLICT", on_conflict]);
        }
        Ask::Drop { name } => add(&["BRANCH.DROP", name]),
        Ask::Branches => add(&["BRANCH.LIST"]),
        Ask::Backup => add(&["BACKUP.CREATE"]),
    }
    command
}

/// What the reply says. Anything that doesn't fit the question becomes `Unexpected`.
fn to_answer(ask: &Ask, reply: Reply) -> Answer {
    if let Reply::Error(message) = &reply {
        return match message.split(' ').next() {
            Some("NOBRANCH") => Answer::NoBranch,
            Some("NOPARENT") => Answer::NoParent,
            Some("BRANCHEXISTS") => Answer::BranchExists,
            _ if message.starts_with("ERR The main branch") => Answer::IsMain,
            _ => Answer::Unexpected(message.clone()),
        };
    }
    let shown = short(&reply, 300);
    understand(ask, reply).unwrap_or(Answer::Unexpected(shown))
}

fn understand(ask: &Ask, reply: Reply) -> Option<Answer> {
    let is_ok = reply.is("OK");
    Some(match ask {
        Ask::Get { .. } if reply == Reply::Null => Answer::NoKey,
        Ask::Get { .. } => {
            let [value, version] = reply.items()?;
            Answer::Value(value.bytes()?, Some(version.text()?))
        }
        Ask::Scan { .. } => {
            let [next, items] = reply.items()?;
            let items = items.each(|item| {
                let [key, value, version] = item.items()?;
                Some(Item {
                    key: key.text()?,
                    value: value.bytes()?,
                    version: version.text()?,
                })
            });
            Answer::Keys(items?, next.optional()?)
        }
        Ask::Changes { .. } => {
            let [next, items] = reply.items()?;
            let items = items.each(|item| {
                let [key, before, after] = item.items()?;
                Some(Change {
                    key: key.text()?,
                    before: before.optional_bytes()?,
                    after: after.optional_bytes()?,
                })
            });
            Answer::Changes(items?, next.optional()?)
        }
        Ask::Set { value: Some(_), .. } => match reply.optional()? {
            None => Answer::Refused(Vec::new()),
            version => Answer::Set(version),
        },
        Ask::Set {
            condition: condition @ Some(Condition::Missing | Condition::Exists),
            ..
        } => {
            let [what, versions] = reply.items()?;
            match (&*what.text()?, condition) {
                ("REFUSED", _) => Answer::Refused(Vec::new()),
                // There was nothing to delete.
                ("UPDATED", Some(Condition::Missing)) => Answer::NoKey,
                ("UPDATED", _) => {
                    let [version] = versions.items()?;
                    Answer::Set(version.optional()?)
                }
                _ => return None,
            }
        }
        Ask::Set { .. } => match reply {
            Reply::Null => Answer::Refused(Vec::new()),
            Reply::Number(0) => Answer::NoKey,
            Reply::Number(1) => Answer::Set(None),
            _ => return None,
        },
        Ask::Update { changes, .. } => {
            let [what, items] = reply.items()?;
            match &*what.text()? {
                "UPDATED" => {
                    let versions = items.each(Reply::optional)?;
                    if versions.len() != changes.len() {
                        return None;
                    }
                    let keys = changes.iter().map(|(key, _)| key.clone());
                    Answer::Updated(keys.zip(versions).collect())
                }
                "REFUSED" => Answer::Refused(items.each(|item| {
                    let [key, version] = item.items()?;
                    Some((key.text()?, version.optional()?))
                })?),
                _ => return None,
            }
        }
        Ask::Create { .. } if is_ok => Answer::Created,
        Ask::Drop { .. } if is_ok => Answer::Dropped,
        Ask::Create { .. } | Ask::Drop { .. } => return None,
        Ask::Merge { refresh, .. } => {
            let Reply::List(mut parts) = reply else {
                return None;
            };
            let done = if *refresh { "REFRESHED" } else { "MERGED" };
            let conflicts = (parts.len() == 3).then(|| parts.pop()).flatten();
            let [what, count] = Reply::List(parts).items()?;
            let Reply::Number(count) = count else {
                return None;
            };
            match (&*what.text()?, conflicts) {
                (what, None) if what == done => Answer::Merged(count),
                ("CONFLICTS", Some(conflicts)) => {
                    let conflicts = conflicts.each(|conflict| {
                        let [key, base, branch, parent] = conflict.items()?;
                        Some(Conflict {
                            key: key.text()?,
                            base: base.optional_bytes()?,
                            branch: branch.optional_bytes()?,
                            parent: parent.optional_bytes()?,
                        })
                    });
                    Answer::Conflicts(conflicts?, count)
                }
                _ => return None,
            }
        }
        Ask::Branches => {
            let branches = reply.each(|branch| {
                let [name, parent, _expires_at] = branch.items()?;
                let parent = parent.optional()?.map(|parent| parent.to_string());
                Some((name.text()?.to_string(), parent))
            });
            Answer::Branches(branches?.into_iter().collect())
        }
        Ask::Backup => {
            let Reply::List(entries) = reply else {
                return None;
            };
            let mut entries = entries.into_iter();
            entries.find(|entry| entry.is("name"))?;
            Answer::Backup(entries.next()?.text()?.to_string())
        }
    })
}

impl Reply {
    /// The items of a list that has to have this many.
    fn items<const N: usize>(self) -> Option<[Reply; N]> {
        match self {
            Reply::List(items) => items.try_into().ok(),
            _ => None,
        }
    }

    fn each<T>(self, parse: impl Fn(Reply) -> Option<T>) -> Option<Vec<T>> {
        match self {
            Reply::List(items) => items.into_iter().map(parse).collect(),
            _ => None,
        }
    }

    fn is(&self, text: &str) -> bool {
        matches!(self, Reply::Text(found) if **found == *text.as_bytes())
    }

    fn bytes(self) -> Option<Bytes> {
        match self {
            Reply::Text(bytes) => Some(bytes),
            _ => None,
        }
    }

    fn text(self) -> Option<Text> {
        std::str::from_utf8(&self.bytes()?).ok().map(Into::into)
    }

    fn optional(self) -> Option<Option<Text>> {
        match self {
            Reply::Null => Some(None),
            text => text.text().map(Some),
        }
    }

    fn optional_bytes(self) -> Option<Option<Bytes>> {
        match self {
            Reply::Null => Some(None),
            bytes => bytes.bytes().map(Some),
        }
    }
}
