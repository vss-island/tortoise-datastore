//! What the test asks the server and what it can answer, whatever protocol carries it. To test
//! another protocol, replace `resp.rs`.

use std::collections::BTreeMap;
use std::fmt::{self, Debug, Write};

use crate::model::{Bytes, Change, Conflict, OnConflict, Text};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// The server never got the request.
    NotSent,
    /// There was no complete answer, so the request may or may not have had an effect.
    Unknown,
}

/// What a key must hold for a change to be made.
#[derive(Debug, Clone)]
pub enum Condition {
    Missing,
    Exists,
    Version(Text),
}

/// A key with its new or current version, or `None` if the key doesn't exist.
pub type KeyVersion = (Text, Option<Text>);

#[derive(Debug, Clone)]
pub enum Ask {
    Get {
        branch: String,
        key: Text,
    },
    Scan {
        branch: String,
        prefix: String,
        start: Option<Text>,
        end: Option<Text>,
        limit: usize,
    },
    Changes {
        branch: String,
        start: Option<Text>,
        limit: usize,
    },
    /// Stores the value, or deletes the key if there is none.
    Set {
        branch: String,
        key: Text,
        value: Option<Bytes>,
        condition: Option<Condition>,
    },
    Update {
        branch: String,
        /// The version that each of these must have, or `None` if it must not exist.
        conditions: Vec<KeyVersion>,
        changes: Vec<(Text, Option<Bytes>)>,
    },
    Create {
        name: String,
        from: String,
    },
    Merge {
        name: String,
        on_conflict: OnConflict,
        /// Takes in the changes of the parent, instead of changing it.
        refresh: bool,
    },
    Drop {
        name: String,
    },
    Branches,
    Backup,
}

impl Ask {
    pub fn is_write(&self) -> bool {
        use Ask::*;
        !matches!(self, Get { .. } | Scan { .. } | Changes { .. } | Branches)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub key: Text,
    pub value: Bytes,
    pub version: Text,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    Value(Bytes, Option<Text>),
    /// A page, and the key that the next one starts with.
    Keys(Vec<Item>, Option<Text>),
    Changes(Vec<Change>, Option<Text>),
    /// The new version of the key, or `None` if it was deleted.
    Set(Option<Text>),
    Updated(Vec<KeyVersion>),
    /// A condition doesn't hold. Names those keys only for updates of several.
    Refused(Vec<KeyVersion>),
    Created,
    /// How many keys changed in the parent, or how many changes are left after a refresh.
    Merged(usize),
    /// The first conflicts, and how many there are.
    Conflicts(Vec<Conflict>, usize),
    Dropped,
    /// Each branch and its parent.
    Branches(BTreeMap<String, Option<String>>),
    /// The name of its folder.
    Backup(String),
    NoKey,
    NoBranch,
    NoParent,
    BranchExists,
    /// The main branch can't be merged or deleted.
    IsMain,
    /// Anything else, which is always wrong.
    Unexpected(String),
}

/// At most `len` characters of what `{:?}` gives. Stops there, because answers can be long and
/// this is done for each of them.
pub fn short(value: &impl Debug, len: usize) -> String {
    let mut short = Short {
        text: String::new(),
        left: len,
    };
    if write!(short, "{value:?}").is_err() {
        short.text.push_str("...");
    }
    short.text
}

struct Short {
    text: String,
    left: usize,
}

impl Write for Short {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        for c in text.chars() {
            self.left = self.left.checked_sub(1).ok_or(fmt::Error)?;
            self.text.push(c);
        }
        Ok(())
    }
}
