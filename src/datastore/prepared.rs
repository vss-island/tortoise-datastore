//! An update with everything done that doesn't depend on what the branch holds.
//!
//! One thread makes all changes, so whatever it does holds up everybody else. Hence whoever wants
//! an update writes it as JSON for the log and puts its records where they stay in memory. All that
//! is missing then are the timestamps.

use std::io::Write;

use super::branches::{size, Grouping, Memory, NewGroup};
use super::ids::BranchId;
use super::update::{Edit, Expected, KeyVersion, Update};
use super::Record;
use crate::Result;

/// The most that the keys and values of a small update take up, in bytes.
/// Less in tests, so that they try both ways.
const MAX_UNPREPARED: usize = if cfg!(any(test, fuzzing)) {
    40
} else {
    16 * 1024
};

pub struct Prepared {
    pub conditions: Vec<(String, Expected)>,
    pub changes: Changes,
}

pub enum Changes {
    /// For a small update, preparing more takes longer than it saves. The thread that makes the
    /// changes would have to free it, which takes long for memory from another thread. And if a
    /// client sends many small updates at once, they would arrive one by one, and fewer of them
    /// would share a sync of the log.
    Few(Vec<Edit>),
    Many(NewRecords),
}

/// In the order of the changes, and with the timestamp 0.
pub struct NewRecords {
    pub groups: Vec<NewGroup>,
    pub json: Json,
    /// What each key has once its record is written. Without the right timestamps too.
    pub versions: Vec<KeyVersion>,
}

/// All records of an update, one after the other, each up to its timestamp.
pub struct Json {
    bytes: Vec<u8>,
    /// Where each ends.
    ends: Vec<usize>,
}

impl Prepared {
    pub fn new(update: Update, memory: &Memory) -> Result<Prepared> {
        let (conditions, edits) = update.into_parts();
        let changes = match edits.iter().map(Edit::size).sum::<usize>() > MAX_UNPREPARED {
            true => Changes::Many(NewRecords::new(edits, memory)?),
            false => Changes::Few(edits),
        };
        Ok(Prepared {
            conditions,
            changes,
        })
    }
}

impl NewRecords {
    fn new(edits: Vec<Edit>, memory: &Memory) -> Result<NewRecords> {
        let mut versions = Vec::with_capacity(edits.len());
        let mut records = Vec::with_capacity(edits.len());
        for edit in edits {
            let (key, value) = edit.into_parts();
            let record = Record {
                key,
                value,
                timestamp: 0,
            };
            versions.push(KeyVersion {
                key: record.key.clone(),
                version: record.version(),
            });
            records.push(record);
        }
        Ok(NewRecords {
            json: Json::new(&records)?,
            groups: in_groups(records, memory),
            versions,
        })
    }
}

impl Json {
    fn new(records: &[Record]) -> Result<Json> {
        let len: u64 = records.iter().map(|record| size(record) + 40).sum();
        let mut bytes = Vec::with_capacity(len as usize);
        let mut ends = Vec::with_capacity(records.len());
        for record in records {
            bytes.extend_from_slice(b"{\"key\":");
            serde_json::to_writer(&mut bytes, &record.key)?;
            bytes.extend_from_slice(b",\"value\":");
            serde_json::to_writer(&mut bytes, &record.value)?;
            bytes.extend_from_slice(b",\"timestamp\":");
            ends.push(bytes.len());
        }
        Ok(Json { bytes, ends })
    }
}

/// Puts records that are next to each other into the same groups.
pub fn in_groups(records: Vec<Record>, memory: &Memory) -> Vec<NewGroup> {
    let mut groups = Vec::new();
    let mut group = Vec::new();
    let mut grouping = Grouping::default();
    for record in records {
        if grouping.starts_with(&record) && !group.is_empty() {
            groups.push(NewGroup::new(group.drain(..), memory));
        }
        group.push(record);
    }
    if !group.is_empty() {
        groups.push(NewGroup::new(group, memory));
    }
    groups
}

/// Adds the line for a write to a branch to those of a batch. It is the same as that of an
/// `Entry::Write`.
pub struct WriteLine<'a> {
    lines: &'a mut Vec<u8>,
    start: usize,
    is_empty: bool,
}

impl WriteLine<'_> {
    pub fn new(branch: BranchId, lines: &mut Vec<u8>) -> Result<WriteLine<'_>> {
        let start = lines.len();
        lines.extend_from_slice(b"{\"write\":{\"branch\":");
        serde_json::to_writer(&mut *lines, &branch)?;
        lines.extend_from_slice(b",\"records\":[");
        Ok(WriteLine {
            lines,
            start,
            is_empty: true,
        })
    }

    fn separate(&mut self) {
        if !std::mem::take(&mut self.is_empty) {
            self.lines.push(b',');
        }
    }

    /// Adds the record that has this number in the update.
    pub fn add(&mut self, json: &Json, index: usize, timestamp: u128) -> Result<()> {
        let start = index.checked_sub(1).map_or(0, |before| json.ends[before]);
        self.separate();
        self.lines
            .extend_from_slice(&json.bytes[start..json.ends[index]]);
        write!(self.lines, "{timestamp}}}")?;
        Ok(())
    }

    pub fn add_record(&mut self, record: &Record) -> Result<()> {
        self.separate();
        Ok(serde_json::to_writer(&mut *self.lines, record)?)
    }

    /// Without any records, there is no line.
    pub fn finish(mut self) {
        if !self.is_empty {
            self.lines.extend_from_slice(b"]}}\n");
            self.start = self.lines.len();
        }
    }
}

impl Drop for WriteLine<'_> {
    /// Takes back a line that isn't finished, because something failed.
    fn drop(&mut self) {
        self.lines.truncate(self.start);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datastore::wal::{add_line, Entry};
    use crate::datastore::Value;

    #[test]
    fn the_line_is_that_of_the_entry() {
        let values = [
            Some(Value::from("a\t\"é\0\n\u{2028}")),
            Some(Value::from(&b"\xff\t"[..])),
            Some(Value::from("large ".repeat(1000))),
            Some(Value::default()),
            None,
        ];
        let record = |i: usize, timestamp| Record {
            key: format!("k\\\"é\t{i}"),
            value: values[i].clone(),
            timestamp,
        };
        let times = [1, 1_798_000_000_000, 0, u128::MAX, 2];
        for count in [1, values.len()] {
            let records: Vec<Record> = (0..count).map(|i| record(i, 0)).collect();
            let json = Json::new(&records).unwrap();
            let groups = in_groups(records, &Memory::default());
            let grouped = (groups.iter()).flat_map(|g| (0..g.len()).map(|i| g.get(i)));
            assert!(grouped.cloned().eq((0..count).map(|i| record(i, 0))));
            for skipped in 0..=count {
                let mut lines = b"before\n".to_vec();
                let mut line = WriteLine::new(BranchId::MAIN, &mut lines).unwrap();
                let mut records = Vec::new();
                for i in (0..count).filter(|i| *i != skipped) {
                    line.add(&json, i, times[i]).unwrap();
                    records.push(record(i, times[i]));
                }
                records.push(record(0, 7));
                line.add_record(&records[records.len() - 1]).unwrap();
                line.finish();
                let mut expected = b"before\n".to_vec();
                let entry = Entry::Write {
                    branch: BranchId::MAIN,
                    records,
                };
                add_line(&mut expected, &entry).unwrap();
                assert_eq!(lines, expected);
            }
        }
    }

    #[test]
    fn leaves_no_line_without_records_or_after_an_error() {
        let mut lines = b"before\n".to_vec();
        WriteLine::new(BranchId::MAIN, &mut lines).unwrap().finish();
        assert_eq!(lines, b"before\n");
        let record = Record {
            key: "k".to_string(),
            value: None,
            timestamp: 0,
        };
        let json = Json::new(&[record]).unwrap();
        let mut line = WriteLine::new(BranchId::MAIN, &mut lines).unwrap();
        line.add(&json, 0, 1).unwrap();
        drop(line);
        assert_eq!(lines, b"before\n");
    }
}
