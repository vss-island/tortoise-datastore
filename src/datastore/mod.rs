use crate::Result;
use serde::{Deserialize, Deserializer, Serialize};

pub trait Operations {
    fn get(key: String) -> Result<Option<Value>>;
    fn set(&mut self, key: String, value: Value) -> Result<()>;
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub key: String,
    /// `None` marks the key as deleted. It is stored as `"value":null`.
    #[serde(deserialize_with = "required")]
    pub value: Option<Value>,
    pub timestamp: u128,
}

impl Record {
    pub fn is_deleted(&self) -> bool {
        self.value.is_none()
    }
}

/// Serde treats a missing `Option` field as `None`. Going through `deserialize_with` makes the
/// field required, so a damaged line is an error and is never read as a delete.
pub(crate) fn required<'de, D, T>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(deserializer)
}

#[cfg(test)]
mod anomalies;
mod backup;
mod blocks;
mod branches;
mod change_log;
mod disk;
mod fields;
mod folder;
mod follow;
#[cfg(any(test, fuzzing))]
pub mod fuzzing;
mod history;
mod ids;
mod index;
mod key;
mod lsm;
mod merge;
mod metrics;
mod name;
mod page;
mod prepared;
mod recent_key;
mod scan;
mod stored_index;
mod table;
mod tables;
mod update;
mod value;
mod vectors;
mod wal;

pub use self::backup::{check_store, Checked};
pub use self::branches::{BranchInfo, Change};
pub use self::change_log::{ChangedKeys, Position};
pub use self::follow::{Feed, FileStamp, FileToSend, Follower, Held, Part, SavedBatch};
pub(crate) use self::history::{hex, random_hex};
pub use self::index::Condition;
pub use self::key::Key;
pub(crate) use self::key::MAX_KEY_LEN;
pub use self::lsm::{
    Branch, Conflict, LsmEngine, MergeOptions, Merged, OnConflict, Options, Preview, Side, Snapshot,
};
pub use self::name::BranchName;
pub use self::page::{first_page, key_range, Page, PageLimit};
pub use self::stored_index::{Indexed, Stage, StoredIndex};
pub use self::update::{Edit, Expected, KeyVersion, Update, Updated, Version};
pub use self::value::Value;
pub use self::vectors::combine;
pub use self::vectors::{
    Attributes, Definition, Distance, Element, Filter, Hit, Mentions, Nearest, ReservedKey,
    SetName, Shape, Vector, VectorSet, Words,
};

/// Puts a simulated disk in charge of the folder, which also doesn't wait for the real one.
#[cfg(test)]
pub fn watch_disk(dir: &std::path::Path) -> impl Sized {
    disk::Disk::watch(dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_log_lines_still_parse_and_serialize_unchanged() {
        let line = r#"{"key":"k","value":"v","timestamp":5}"#;
        let record: Record = serde_json::from_str(line).unwrap();
        assert_eq!(record.value, Some("v".into()));
        assert_eq!(serde_json::to_string(&record).unwrap(), line);
    }

    #[test]
    fn delete_marker_is_a_null_value_and_not_an_empty_string() {
        let line = r#"{"key":"k","value":null,"timestamp":5}"#;
        let record: Record = serde_json::from_str(line).unwrap();
        assert!(record.is_deleted());
        assert_eq!(serde_json::to_string(&record).unwrap(), line);

        let empty: Record =
            serde_json::from_str(r#"{"key":"k","value":"","timestamp":5}"#).unwrap();
        assert!(!empty.is_deleted());
    }

    #[test]
    fn missing_value_is_an_error() {
        assert!(serde_json::from_str::<Record>(r#"{"key":"k","timestamp":5}"#).is_err());
    }
}
