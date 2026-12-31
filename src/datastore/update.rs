//! Changes to several keys at once, and changes that depend on what keys hold.

use std::collections::HashSet;
use std::fmt;
use std::str::FromStr;

use super::{Key, Record, Value};
use crate::error::DatastoreError;
use crate::Result;

/// Tells apart the values that a key has held in a branch. Writing a key gives it a new
/// version even if the value stays the same.
///
/// Within a branch the timestamps of a key only go up. The checksum is for versions from
/// elsewhere, such as another branch, that happen to have the same timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Version {
    timestamp: u128,
    checksum: u32,
}

impl Version {
    /// The same value, written at this time.
    pub(super) fn at(self, timestamp: u128) -> Version {
        Version { timestamp, ..self }
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:x}-{:08x}", self.timestamp, self.checksum)
    }
}

impl FromStr for Version {
    type Err = DatastoreError;

    fn from_str(text: &str) -> Result<Version> {
        let parse = || {
            let (timestamp, checksum) = text.split_once('-')?;
            Some(Version {
                timestamp: u128::from_str_radix(timestamp, 16).ok()?,
                checksum: u32::from_str_radix(checksum, 16).ok()?,
            })
        };
        parse()
            .filter(|version| version.to_string() == text)
            .ok_or(DatastoreError::InvalidVersion)
    }
}

impl Record {
    /// `None` if the key is deleted.
    pub fn version(&self) -> Option<Version> {
        let value = self.value.as_ref()?;
        Some(Version {
            timestamp: self.timestamp,
            checksum: crc32fast::hash(value),
        })
    }
}

/// What a key must hold for an update to go ahead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expected {
    Missing,
    /// Any value.
    Exists,
    /// The value that had this version when it was read, not written since.
    Version(Version),
}

impl Expected {
    pub(super) fn holds(self, current: Option<Version>) -> bool {
        match self {
            Expected::Missing => current.is_none(),
            Expected::Exists => current.is_some(),
            Expected::Version(version) => current == Some(version),
        }
    }
}

/// A change to one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Edit {
    Set(Key, Value),
    /// Works for any key, so that a store can get rid of those that couldn't be set today.
    Delete(String),
}

impl Edit {
    pub fn key(&self) -> &str {
        match self {
            Edit::Set(key, _) => key.as_str(),
            Edit::Delete(key) => key,
        }
    }

    /// Of the key and the value, in bytes.
    pub(super) fn size(&self) -> usize {
        match self {
            Edit::Set(key, value) => key.as_str().len() + value.len(),
            Edit::Delete(key) => key.len(),
        }
    }

    /// The key and its new value, or `None` if it is deleted.
    pub(super) fn into_parts(self) -> (String, Option<Value>) {
        match self {
            Edit::Set(key, value) => (key.into(), Some(value)),
            Edit::Delete(key) => (key, None),
        }
    }
}

/// Changes that are made together, and only if all conditions hold. Conditions can be about
/// keys that the update doesn't change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Update {
    conditions: Vec<(String, Expected)>,
    /// No key is repeated.
    changes: Vec<Edit>,
}

impl Update {
    /// Fails if a key is changed more than once.
    pub fn new(conditions: Vec<(String, Expected)>, changes: Vec<Edit>) -> Result<Update> {
        let mut seen = HashSet::new();
        if let Some(key) = changes.iter().map(Edit::key).find(|key| !seen.insert(*key)) {
            return Err(DatastoreError::RepeatedKey(key.to_string()));
        }
        Ok(Update {
            conditions,
            changes,
        })
    }

    /// Sets or deletes one key, if it holds what is expected.
    pub fn single(change: Edit, expected: Option<Expected>) -> Update {
        Update {
            conditions: expected
                .map(|expected| (change.key().to_string(), expected))
                .into_iter()
                .collect(),
            changes: vec![change],
        }
    }

    /// The conditions and the changes.
    pub(super) fn into_parts(self) -> (Vec<(String, Expected)>, Vec<Edit>) {
        (self.conditions, self.changes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Updated {
    Done {
        /// Each key of the update with its new version, in the same order.
        versions: Vec<KeyVersion>,
        /// How many keys were written. Deleting a key that doesn't exist writes nothing.
        written: usize,
    },
    /// Nothing was changed, because the conditions on these keys don't hold.
    Refused(Vec<KeyVersion>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyVersion {
    pub key: String,
    /// `None` if the key doesn't exist.
    pub version: Option<Version>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_survive_being_written_as_text() {
        for timestamp in [0, 1_798_000_000_000, u128::MAX] {
            let record = Record {
                key: "k".to_string(),
                value: Some("v".into()),
                timestamp,
            };
            let version = record.version().unwrap();
            assert_eq!(version.to_string().parse::<Version>().unwrap(), version);
        }
        for text in [
            "",
            "-",
            "1",
            "1-2",
            "+1-00000002",
            "01-00000002",
            "A-0000000a",
        ] {
            assert!(text.parse::<Version>().is_err(), "{}", text);
        }
    }
}
