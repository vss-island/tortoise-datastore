use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::error::DatastoreError;
use crate::Result;

/// The name of a branch, whether or not there is one with this name. Making one checks it, so
/// whatever takes a `BranchName` doesn't have to.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BranchName(Arc<str>);

impl BranchName {
    /// The name of the branch that every store starts with.
    pub fn main() -> BranchName {
        BranchName("main".into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for BranchName {
    type Err = DatastoreError;

    fn from_str(name: &str) -> Result<BranchName> {
        let valid = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
        // "." and ".." would get lost in a URL.
        if !(1..=100).contains(&name.len()) || !name.chars().all(valid) || name.starts_with('.') {
            return Err(DatastoreError::BranchName);
        }
        Ok(BranchName(name.into()))
    }
}

impl TryFrom<String> for BranchName {
    type Error = DatastoreError;

    fn try_from(name: String) -> Result<BranchName> {
        name.parse()
    }
}

impl From<BranchName> for String {
    fn from(name: BranchName) -> String {
        name.as_str().to_string()
    }
}

impl fmt::Display for BranchName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_valid_names_can_be_made() {
        let longest = "x".repeat(100);
        for text in ["main", "a", "try-1_b.c", "-", &longest] {
            assert_eq!(text.parse::<BranchName>().unwrap().as_str(), text);
        }
        let too_long = "x".repeat(101);
        for text in ["", ".", "..", ".a", "a/b", "a b", "*", "é", &too_long] {
            assert!(text.parse::<BranchName>().is_err(), "{text}");
            let json = serde_json::to_string(text).unwrap();
            assert!(serde_json::from_str::<BranchName>(&json).is_err(), "{text}");
        }
        assert_eq!(
            serde_json::to_string(&BranchName::main()).unwrap(),
            "\"main\""
        );
    }
}
