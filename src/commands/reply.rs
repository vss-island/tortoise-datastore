//! Answers, before a protocol writes them down.

use tracing::error;

use crate::auth::AccessError;
use crate::error::DatastoreError;
use crate::{Value, Version};

#[derive(Clone, Debug, PartialEq)]
pub enum Reply {
    /// One of a few words, such as OK.
    Status(&'static str),
    Number(u64),
    Flag(bool),
    Decimal(f64),
    Text(String),
    /// Any bytes, such as a value.
    Bytes(Vec<u8>),
    /// There is no such value, or nothing was done.
    Null,
    /// A transaction that did nothing.
    NoList,
    List(Vec<Reply>),
    /// Named things of which there can be more in later versions.
    Map(Vec<(&'static str, Reply)>),
    /// A few things that belong together. The Redis protocol leaves out their names.
    Record(Vec<(&'static str, Reply)>),
    /// Elements that a search has found, with the same few things about each.
    Found(Vec<(String, Vec<(&'static str, Reply)>)>),
    Failure(Failure),
}

impl Reply {
    /// Roughly what it takes up in memory.
    pub fn bytes(&self) -> usize {
        let named = |fields: &[(&'static str, Reply)]| -> usize {
            fields.iter().map(|(_, field)| field.bytes()).sum()
        };
        let content = match self {
            Reply::Text(text) => text.len(),
            Reply::Bytes(bytes) => bytes.len(),
            Reply::List(items) => items.iter().map(Reply::bytes).sum(),
            Reply::Map(fields) | Reply::Record(fields) => named(fields),
            Reply::Found(found) => {
                let bytes = |(name, details): &(String, Vec<_>)| name.len() + named(details);
                found.iter().map(bytes).sum()
            }
            _ => 0,
        };
        size_of::<Reply>() + content
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Failure {
    /// The first word of the answer, by which clients tell failures apart.
    pub code: &'static str,
    pub message: String,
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
            // The client has left, so nothing is wrong, and nobody sees the answer.
            DatastoreError::Stopped => return Failure::with_code("FAILED", e.to_string()),
            // Listed one by one, so that a new error has to be put on one side or the other.
            DatastoreError::Serde(_)
            | DatastoreError::IO(_)
            | DatastoreError::Join(_)
            | DatastoreError::Corrupt(_)
            | DatastoreError::WriteFailed(_)
            | DatastoreError::OwnData
            | DatastoreError::OtherHistory
            | DatastoreError::CopyIsAhead
            | DatastoreError::Random(_) => {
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
        Reply::Text(text)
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
