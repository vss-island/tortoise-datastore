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
}

impl History {
    pub fn random() -> Result<History> {
        Ok(History {
            name: Some(random_hex(16)?),
            follows: false,
        })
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
