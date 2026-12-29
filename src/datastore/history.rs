//! Which history a store has, in `history.json` next to the log.
//!
//! A store and its copies on other servers share the numbers of data files and branches only as
//! long as one of them makes all changes. The name of that history is random. A copy that starts
//! to make changes of its own, or a store that lost some, forgets it and gets another. So a
//! server never mixes up its data with that of a store that went another way.
//!
//! Backups don't have the file, and earlier versions ignore it.

use std::io::{ErrorKind, Write};
use std::path::Path;

use openssl::rand::rand_bytes;
use serde::{Deserialize, Serialize};

use super::disk::{self as fs, File};
use super::table::sync_dir;
use crate::error::DatastoreError;
use crate::Result;

const NAME: &str = "history.json";

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct History {
    /// `None` for a copy that has not got anything yet.
    pub name: Option<String>,
    /// All changes come from another server.
    pub follows: bool,
    /// Names that it had before it lost the end of its log.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub earlier: Vec<Earlier>,
}

/// The store went on from before this batch, and gave its number to another one. So a copy that has
/// it has changes that are lost here.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Earlier {
    name: String,
    until: u64,
}

/// Copies from before that many losses can't go on.
const MAX_EARLIER: usize = 100;

impl History {
    pub fn random() -> Result<History> {
        Ok(History {
            name: Some(random_hex(16)?),
            follows: false,
            earlier: Vec::new(),
        })
    }

    /// The batch with this number is dropped, because it can't be read.
    pub fn after_loss(mut self, batch: u64) -> Result<History> {
        if let Some(name) = self.name.replace(random_hex(16)?) {
            self.earlier.push(Earlier { name, until: batch });
        }
        let excess = self.earlier.len().saturating_sub(MAX_EARLIER);
        self.earlier.drain(..excess);
        Ok(self)
    }

    /// Whether a copy that follows this history, and expects this batch next, has nothing that
    /// isn't here.
    pub fn includes(&self, name: &str, next_batch: u64) -> bool {
        // It may have been through several losses since.
        let same = self.name.as_deref() == Some(name);
        let from = self.earlier.iter().position(|earlier| earlier.name == name);
        let losses = match (same, from) {
            (true, _) => &[],
            (false, Some(from)) => &self.earlier[from..],
            (false, None) => return false,
        };
        losses.iter().all(|earlier| next_batch <= earlier.until)
    }

    pub fn read(dir: &Path) -> Result<Option<History>> {
        match fs::read(dir.join(NAME)) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| DatastoreError::Corrupt(format!("{NAME}: {e}"))),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub fn save(&self, dir: &Path) -> Result<()> {
        let temporary = dir.join("history.tmp");
        let mut file = File::create(&temporary)?;
        file.write_all(&serde_json::to_vec(self)?)?;
        file.sync_all()?;
        fs::rename(&temporary, dir.join(NAME))?;
        sync_dir(dir)
    }

    /// The store goes its own way from here.
    pub fn forget(dir: &Path) -> Result<()> {
        match fs::remove_file(dir.join(NAME)) {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        sync_dir(dir)
    }
}

pub(crate) fn random_hex(len: usize) -> Result<String> {
    let mut bytes = vec![0; len];
    rand_bytes(&mut bytes).map_err(|e| DatastoreError::Random(e.to_string()))?;
    Ok(hex(&bytes))
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
