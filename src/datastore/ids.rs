//! Numbers of branches and data files. Each has a type of its own, because both are often at
//! hand in the same place, and a mix-up would read or delete the wrong data.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Stays the same while the branch exists and is never used again, unlike its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BranchId(u64);

impl BranchId {
    /// The branch that every store starts with.
    pub const MAIN: BranchId = BranchId(0);

    pub const fn next(self) -> BranchId {
        BranchId(self.0 + 1)
    }
}

impl fmt::Display for BranchId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The number in the name of a data file. It is never used again, not even after the file is
/// deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FileId(u64);

impl FileId {
    pub const FIRST: FileId = FileId(1);

    pub const fn new(number: u64) -> FileId {
        FileId(number)
    }

    pub const fn next(self) -> FileId {
        FileId(self.0 + 1)
    }
}

impl fmt::Display for FileId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Stores `None` as 0, which no data file made by a flush has as its number.
pub mod zero_is_none {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::FileId;

    pub fn serialize<S: Serializer>(id: &Option<FileId>, to: S) -> Result<S::Ok, S::Error> {
        id.unwrap_or(FileId(0)).serialize(to)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Option<FileId>, D::Error> {
        let id = FileId::deserialize(from)?;
        Ok((id != FileId(0)).then_some(id))
    }
}
