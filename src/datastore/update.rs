//! Changes to several keys at once, and changes that depend on what keys hold.

use std::collections::HashSet;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use super::Record;
use crate::error::DatastoreError;
use crate::Result;

/// Tells apart the values that a key has held in a branch. Writing a key gives it a new
/// version even if the value stays the same.
///
/// Within a branch the timestamps of a key only go up. The checksum is for versions from
/// elsewhere, such as another branch, that happen to have the same timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Version {
    timestamp: u128,
    checksum: u32,
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:x}-{:08x}", self.timestamp, self.checksum)
    }
}

impl From<Version> for String {
    fn from(version: Version) -> String {
        version.to_string()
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

impl TryFrom<String> for Version {
    type Error = DatastoreError;

    fn try_from(text: String) -> Result<Version> {
        text.parse()
    }
}

impl Record {
    /// `None` if the key is deleted.
    pub fn version(&self) -> Option<Version> {
        let value = self.value.as_ref()?;
        Some(Version {
            timestamp: self.timestamp,
            checksum: crc32fast::hash(value.as_bytes()),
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

/// Changes that are made together, and only if all conditions hold. Conditions can be about
/// keys that the update doesn't change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Update {
    conditions: Vec<(String, Expected)>,
    /// No key is repeated.
    changes: Vec<(String, Option<String>)>,
}

impl Update {
    /// The changes set each key to its value, or delete it if there is none. Fails if a key is
    /// changed more than once.
    pub fn new(
        conditions: Vec<(String, Expected)>,
        changes: Vec<(String, Option<String>)>,
    ) -> Result<Update> {
        let mut seen = HashSet::new();
        if let Some((key, _)) = changes.iter().find(|(key, _)| !seen.insert(key)) {
            return Err(DatastoreError::RepeatedKey(key.clone()));
        }
        Ok(Update {
            conditions,
            changes,
        })
    }

    /// Sets or deletes one key, if it holds what is expected.
    pub fn single(key: String, value: Option<String>, expected: Option<Expected>) -> Update {
        Update {
            conditions: expected
                .map(|expected| (key.clone(), expected))
                .into_iter()
                .collect(),
            changes: vec![(key, value)],
        }
    }

    /// The conditions and the changes.
    #[allow(clippy::type_complexity)]
    pub(super) fn into_parts(self) -> (Vec<(String, Expected)>, Vec<(String, Option<String>)>) {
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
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
                value: Some("v".to_string()),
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
