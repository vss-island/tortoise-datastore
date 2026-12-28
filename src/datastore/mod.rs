use crate::Result;
use serde::{Deserialize, Serialize};

pub trait Operations {
    fn get(key: String) -> Result<Option<String>>;
    fn set(&mut self, key: String, value: String) -> Result<()>;
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub key: String,
    pub value: String,
    pub timestamp: u128,
}

mod lsm;
mod memtable;
mod table;
mod tables;
mod wal;

pub use self::lsm::LsmEngine;
pub use self::memtable::MemTable;
pub use self::tables::TableSet;
