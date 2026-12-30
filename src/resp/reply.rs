//! Answers, and how they are sent.

use tracing::error;

use crate::auth::AccessError;
use crate::error::DatastoreError;
use crate::{Value, Version};

/// The version of the protocol that a client has asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Resp2,
    Resp3,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Reply {
    Status(&'static str),
    Number(u64),
    /// RESP2 has no type for it and gets 1 or 0.
    Flag(bool),
    /// The same, so RESP2 gets text.
    Decimal(f64),
    /// Any bytes. Most are text.
    Bytes(Vec<u8>),
    /// There is no such value, or nothing was done.
    Null,
    /// A transaction that did nothing. RESP2 has its own null for a missing list.
    NoList,
    List(Vec<Reply>),
    /// RESP2 has no maps, so it gets a list in which each name is followed by its value.
    Map(Vec<(&'static str, Reply)>),
    /// Names with the same few things about each. Without any, just a list of names. RESP3 gets a
    /// map, in which more than one thing is a list, and RESP2 one flat list.
    About(Vec<(String, Vec<Reply>)>),
    Failure(Failure),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Failure {
    /// The first word of the answer, by which clients tell failures apart.
    pub code: &'static str,
    message: String,
}

impl Failure {
    /// The client sent something that can't work.
    pub fn new(message: impl Into<String>) -> Failure {
        Failure::with_code("ERR", message)
    }

    pub fn with_code(code: &'static str, message: impl Into<String>) -> Failure {
        Failure {
            code,
            message: message.into(),
        }
    }
}

impl From<AccessError> for Failure {
    fn from(e: AccessError) -> Failure {
        match e {
            AccessError::NoToken => Failure::with_code("NOAUTH", "Authentication required"),
            AccessError::Forbidden => Failure::with_code("NOPERM", e.to_string()),
            AccessError::NotSetUp => Failure::new(e.to_string()),
        }
    }
}

impl From<DatastoreError> for Failure {
    fn from(e: DatastoreError) -> Failure {
        let code = match e {
            DatastoreError::NoBranch(_) => "NOBRANCH",
            DatastoreError::BranchExists(_) => "BRANCHEXISTS",
            DatastoreError::NoParent(_) => "NOPARENT",
            DatastoreError::OldPosition => "OLDPOSITION",
            DatastoreError::BackupRunning => "BUSY",
            DatastoreError::Follower => "READONLY",
            DatastoreError::MainBranch
            | DatastoreError::BranchName
            | DatastoreError::KeyLength
            | DatastoreError::ReservedKey
            | DatastoreError::InvalidVersion
            | DatastoreError::InvalidPosition
            | DatastoreError::InvalidVector
            | DatastoreError::InvalidAttributes
            | DatastoreError::InvalidFilter(_)
            | DatastoreError::InvalidWords
            | DatastoreError::Dimensions { .. }
            | DatastoreError::SetName
            | DatastoreError::UnknownSet
            | DatastoreError::IndexName
            | DatastoreError::TooManyIndexes
            | DatastoreError::IndexChanged
            | DatastoreError::RepeatedKey(_)
            | DatastoreError::NoAdminToken
            | DatastoreError::NoBackupFolder
            | DatastoreError::Lifetime => "ERR",
            // Listed one by one, so that a new error has to be put on one side or the other.
            DatastoreError::Serde(_)
            | DatastoreError::IO(_)
            | DatastoreError::Join(_)
            | DatastoreError::Corrupt(_)
            | DatastoreError::WriteFailed(_)
            | DatastoreError::OwnData
            | DatastoreError::OtherHistory
            | DatastoreError::CopyIsAhead
            | DatastoreError::Random(_)
            | DatastoreError::Stopped => {
                error!("Datastore error: {}", e);
                return Failure::with_code("FAILED", "Datastore error");
            }
        };
        Failure::with_code(code, e.to_string())
    }
}

impl From<Failure> for Reply {
    fn from(failure: Failure) -> Reply {
        Reply::Failure(failure)
    }
}

impl From<String> for Reply {
    fn from(text: String) -> Reply {
        Reply::Bytes(text.into_bytes())
    }
}

impl From<Value> for Reply {
    fn from(value: Value) -> Reply {
        Reply::Bytes(value.into_bytes())
    }
}

impl From<Version> for Reply {
    fn from(version: Version) -> Reply {
        version.to_string().into()
    }
}

impl<T: Into<Reply>> From<Option<T>> for Reply {
    fn from(value: Option<T>) -> Reply {
        value.map_or(Reply::Null, T::into)
    }
}

impl Reply {
    pub fn write(&self, protocol: Protocol, out: &mut Vec<u8>) {
        match self {
            Reply::Status(text) => line(out, b'+', text),
            Reply::Number(number) => line(out, b':', &number.to_string()),
            Reply::Flag(flag) => match protocol {
                Protocol::Resp2 => line(out, b':', if *flag { "1" } else { "0" }),
                Protocol::Resp3 => line(out, b'#', if *flag { "t" } else { "f" }),
            },
            Reply::Decimal(number) => match protocol {
                Protocol::Resp2 => bulk(out, number.to_string().as_bytes()),
                Protocol::Resp3 => line(out, b',', &number.to_string()),
            },
            Reply::Bytes(bytes) => bulk(out, bytes),
            Reply::Null | Reply::NoList if protocol == Protocol::Resp3 => line(out, b'_', ""),
            Reply::Null => line(out, b'$', "-1"),
            Reply::NoList => line(out, b'*', "-1"),
            Reply::List(items) => {
                line(out, b'*', &items.len().to_string());
                items.iter().for_each(|item| item.write(protocol, out));
            }
            Reply::Map(entries) => {
                match protocol {
                    Protocol::Resp2 => line(out, b'*', &(entries.len() * 2).to_string()),
                    Protocol::Resp3 => line(out, b'%', &entries.len().to_string()),
                }
                for (name, value) in entries {
                    bulk(out, name.as_bytes());
                    value.write(protocol, out);
                }
            }
            Reply::About(entries) => {
                let details = entries.first().map_or(0, |(_, details)| details.len());
                let is_map = protocol == Protocol::Resp3 && details > 0;
                match is_map {
                    true => line(out, b'%', &entries.len().to_string()),
                    false => line(out, b'*', &(entries.len() * (1 + details)).to_string()),
                }
                for (name, details) in entries {
                    bulk(out, name.as_bytes());
                    if is_map && details.len() > 1 {
                        line(out, b'*', &details.len().to_string());
                    }
                    details.iter().for_each(|item| item.write(protocol, out));
                }
            }
            Reply::Failure(failure) => {
                // The message can quote the client, and a line break would end the answer early.
                let message = failure.message.replace(char::is_control, " ");
                line(out, b'-', &format!("{} {message}", failure.code));
            }
        }
    }
}

fn bulk(out: &mut Vec<u8>, bytes: &[u8]) {
    line(out, b'$', &bytes.len().to_string());
    out.extend_from_slice(bytes);
    out.extend_from_slice(b"\r\n");
}

fn line(out: &mut Vec<u8>, kind: u8, text: &str) {
    out.push(kind);
    out.extend_from_slice(text.as_bytes());
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(reply: Reply, protocol: Protocol) -> String {
        let mut out = Vec::new();
        reply.write(protocol, &mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn writes_what_each_protocol_expects() {
        let reply = || {
            Reply::Map(vec![
                ("a", Reply::Number(1)),
                ("b", Reply::List(vec![Reply::Null, Reply::NoList])),
            ])
        };
        assert_eq!(
            written(reply(), Protocol::Resp2),
            "*4\r\n$1\r\na\r\n:1\r\n$1\r\nb\r\n*2\r\n$-1\r\n*-1\r\n"
        );
        assert_eq!(
            written(reply(), Protocol::Resp3),
            "%2\r\n$1\r\na\r\n:1\r\n$1\r\nb\r\n*2\r\n_\r\n_\r\n"
        );
    }

    #[test]
    fn a_quoted_key_can_not_end_the_answer_early() {
        let failure = Failure::from(DatastoreError::RepeatedKey("a\r\n+OK\r\n".to_string()));
        let text = written(failure.into(), Protocol::Resp2);
        assert_eq!(text.find('\r'), Some(text.len() - 2));
    }
}
