//! One log for all branches, so that a single sync covers writes to many.

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;
use std::sync::{Condvar, Mutex};

use crate::codec::{put_bytes, put_value, Reader};
use crate::{BranchId, Error, Key, Result, Value};

#[derive(Debug, PartialEq)]
pub enum Entry {
    Create {
        id: BranchId,
        parent: BranchId,
    },
    Write {
        id: BranchId,
        changes: Vec<(Key, Value)>,
    },
    /// Changes the parent, and makes the child's current state the point that
    /// its next merge is compared with.
    Merge {
        child: BranchId,
        parent: BranchId,
        changes: Vec<(Key, Value)>,
    },
    Drop {
        id: BranchId,
    },
    /// The branch's records in memory are now in this file.
    Flush {
        id: BranchId,
        table: u64,
    },
    /// All of the branch's records are now in this file alone.
    Compact {
        id: BranchId,
        table: u64,
    },
}

impl Entry {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let mut head = |tag: u8, a: u64, b: u64| {
            out.push(tag);
            out.extend(a.to_le_bytes());
            out.extend(b.to_le_bytes());
        };
        let changes = match self {
            Entry::Create { id, parent } => {
                head(0, *id, *parent);
                return out;
            }
            Entry::Write { id, changes } => {
                head(1, *id, 0);
                changes
            }
            Entry::Merge {
                child,
                parent,
                changes,
            } => {
                head(2, *child, *parent);
                changes
            }
            Entry::Drop { id } => {
                head(3, *id, 0);
                return out;
            }
            Entry::Flush { id, table } => {
                head(4, *id, *table);
                return out;
            }
            Entry::Compact { id, table } => {
                head(5, *id, *table);
                return out;
            }
        };
        for (key, value) in changes {
            put_bytes(&mut out, key);
            put_value(&mut out, value);
        }
        out
    }

    fn decode(bytes: &[u8]) -> Result<Entry> {
        let mut reader = Reader(bytes);
        let (tag, a, b) = (reader.u8()?, reader.u64()?, reader.u64()?);
        let mut changes = Vec::new();
        while !reader.is_empty() {
            changes.push((reader.bytes()?.into(), reader.value()?.map(Into::into)));
        }
        Ok(match tag {
            0 => Entry::Create { id: a, parent: b },
            1 => Entry::Write { id: a, changes },
            2 => Entry::Merge {
                child: a,
                parent: b,
                changes,
            },
            3 => Entry::Drop { id: a },
            4 => Entry::Flush { id: a, table: b },
            5 => Entry::Compact { id: a, table: b },
            tag => return Err(Error::Damaged(format!("log entry of unknown kind {tag}"))),
        })
    }
}

pub struct Log {
    file: File,
    sync: bool,
    state: Mutex<State>,
    synced: Condvar,
}

#[derive(Default)]
struct State {
    written: u64,
    synced: u64,
    syncing: bool,
    /// Set once a write or sync fails. What is on disk is unknown from then on.
    failed: bool,
}

impl Log {
    /// Returns the log and the entries in it. An entry that was cut short by a
    /// crash ends the log, and is removed.
    pub fn open(path: &Path, sync: bool) -> Result<(Log, Vec<Entry>)> {
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let mut entries = Vec::new();
        let mut reader = Reader(&bytes);
        let mut good = 0;
        while let (Ok(crc), Ok(entry)) = (reader.u32(), reader.bytes()) {
            if crc32fast::hash(entry) != crc {
                break;
            }
            entries.push(Entry::decode(entry)?);
            good = bytes.len() - reader.0.len();
        }
        if good < bytes.len() {
            file.set_len(good as u64)?;
        }
        file.sync_all()?;
        let log = Log {
            file,
            sync,
            state: Mutex::default(),
            synced: Condvar::new(),
        };
        Ok((log, entries))
    }

    /// Writes the entry and returns a ticket for `wait`. Callers hold the lock
    /// of the branches it is about, so the log has the order of the changes.
    pub fn append(&self, entry: &Entry) -> Result<u64> {
        let entry = entry.encode();
        let mut bytes = Vec::with_capacity(entry.len() + 8);
        bytes.extend(crc32fast::hash(&entry).to_le_bytes());
        put_bytes(&mut bytes, &entry);
        let mut state = self.state.lock().unwrap();
        if state.failed {
            return Err(Error::LogFailed);
        }
        if let Err(error) = (&self.file).write_all(&bytes) {
            state.failed = true;
            return Err(error.into());
        }
        state.written += 1;
        Ok(state.written)
    }

    /// Returns once the entry is on disk. One caller syncs for everyone who is
    /// waiting at that moment.
    pub fn wait(&self, ticket: u64) -> Result<()> {
        if !self.sync {
            return Ok(());
        }
        let mut state = self.state.lock().unwrap();
        loop {
            if state.synced >= ticket {
                return Ok(());
            }
            if state.failed {
                return Err(Error::LogFailed);
            }
            if state.syncing {
                state = self.synced.wait(state).unwrap();
                continue;
            }
            state.syncing = true;
            let written = state.written;
            drop(state);
            let result = self.file.sync_data();
            state = self.state.lock().unwrap();
            state.syncing = false;
            match result {
                Ok(()) => state.synced = written,
                Err(_) => state.failed = true,
            }
            self.synced.notify_all();
        }
    }
}
