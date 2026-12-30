//! What the test asks the server and what it can answer, whatever protocol carries it. To test
//! another protocol, replace `resp.rs`.

use std::collections::BTreeMap;
use std::fmt::{self, Debug, Write};

use crate::model::{Bytes, Change, Conflict, OnConflict, Text};
use crate::vectors::{Added, Query, Shape};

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
        /// Only what has this text in the field `t`.
        text: Option<&'static str>,
        limit: usize,
    },
    Changes {
        branch: String,
        start: Option<Text>,
        limit: usize,
    },
    /// Which keys changed since a position, or only the position of now if there is none.
    Hear {
        branch: String,
        since: Option<Text>,
        prefix: Option<String>,
        limit: usize,
        /// In milliseconds.
        wait: u64,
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
        /// In seconds from now.
        expires_in: Option<u64>,
    },
    Expire {
        name: String,
        /// `None` for never.
        seconds: Option<u64>,
    },
    Merge {
        name: String,
        on_conflict: OnConflict,
        /// Takes in the changes of the parent, instead of changing it.
        refresh: bool,
        /// Only if the parent has nothing new. Not for a refresh.
        if_current: bool,
    },
    Drop {
        name: String,
    },
    Branches,
    Backup,
    /// Makes an empty set.
    CreateSet {
        branch: String,
        set: String,
        shape: Shape,
        /// Not for the server. See `vectors`.
        unknown: u64,
    },
    /// Adds vectors to a set, or replaces them, all at once.
    AddVectors {
        branch: String,
        set: String,
        added: Vec<Added>,
        /// Not for the server. See `vectors`.
        unknown: u64,
    },
    RemoveVector {
        branch: String,
        set: String,
        element: Text,
    },
    SetAttributes {
        branch: String,
        set: String,
        element: Text,
        attributes: Text,
    },
    DropSet {
        branch: String,
        set: String,
    },
    Search {
        branch: String,
        set: String,
        query: Query,
    },
    CountVectors {
        branch: String,
        set: String,
    },
    /// The names of elements, from one on.
    Elements {
        branch: String,
        set: String,
        start: Text,
        count: usize,
    },
    /// Makes or drops an index on `t`. No answer to anything else may depend on it.
    Index {
        branch: String,
        prefix: String,
        create: bool,
    },
    /// The names of sets, from one on.
    Sets {
        branch: String,
        start: String,
        limit: usize,
    },
}

impl Ask {
    pub fn is_write(&self) -> bool {
        use Ask::*;
        !matches!(
            self,
            Get { .. }
                | Scan { .. }
                | Changes { .. }
                | Hear { .. }
                | Branches
                | Search { .. }
                | CountVectors { .. }
                | Elements { .. }
                | Sets { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub key: Text,
    pub value: Bytes,
    pub version: Text,
}

/// A vector that a search found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hit {
    pub element: Text,
    pub score: Text,
    pub attributes: Option<Text>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    Value(Bytes, Option<Text>),
    /// A page, and the key that the next one starts with.
    Keys(Vec<Item>, Option<Text>),
    Changes(Vec<Change>, Option<Text>),
    /// The keys that changed, and the position to go on from.
    Heard(Text, Vec<Text>),
    /// The server can't tell what changed since then.
    OldPosition,
    /// The new version of the key, or `None` if it was deleted.
    Set(Option<Text>),
    Updated(Vec<KeyVersion>),
    /// A condition doesn't hold. Names those keys only for updates of several.
    Refused(Vec<KeyVersion>),
    Created,
    /// How many keys changed in the parent, or how many changes are left after a refresh.
    Merged(usize),
    Outdated,
    /// The first conflicts, and how many there are.
    Conflicts(Vec<Conflict>, usize),
    Dropped,
    Expires,
    /// Each branch and its parent, and when it expires, in seconds since 1970.
    Branches(BTreeMap<String, (Option<String>, Option<u64>)>),
    /// The name of its folder.
    Backup(String),
    /// For each vector whether it is new, or whether there was such a vector or set.
    Flags(Vec<bool>),
    Hits(Vec<Hit>),
    Count(usize),
    Names(Vec<Text>),
    /// There is a set with this name, but of another shape.
    OtherShape,
    /// A dot product has no highest value to be near to.
    NoEpsilon,
    /// The vector has more or fewer numbers than those of the set.
    WrongDimensions,
    NoElement,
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
