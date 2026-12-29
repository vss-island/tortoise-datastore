use std::fmt;
use std::str::FromStr;

use crate::error::DatastoreError;
use crate::Result;

pub(crate) const MAX_KEY_LEN: usize = 16 * 1024;

/// A key that can be given a value. Making one checks it, so whatever takes a `Key` doesn't
/// have to.
///
/// Records have plain strings as keys, because a store can hold keys from before there were
/// rules for them. Those can still be read and deleted.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key(String);

impl Key {
    /// Starts the keys of records that belong to Tortoise itself.
    pub(crate) const RESERVED: char = '\0';

    /// A key that clients can't use.
    pub(super) fn reserved(key: String) -> Result<Key> {
        debug_assert!(key.starts_with(Key::RESERVED));
        match key.len() > MAX_KEY_LEN {
            true => Err(DatastoreError::KeyLength),
            false => Ok(Key(key)),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Key {
    type Error = DatastoreError;

    fn try_from(key: String) -> Result<Key> {
        if key.is_empty() || key.len() > MAX_KEY_LEN {
            return Err(DatastoreError::KeyLength);
        }
        if key.starts_with(Key::RESERVED) {
            return Err(DatastoreError::ReservedKey);
        }
        Ok(Key(key))
    }
}

impl FromStr for Key {
    type Err = DatastoreError;

    fn from_str(key: &str) -> Result<Key> {
        key.to_string().try_into()
    }
}

impl From<Key> for String {
    fn from(key: Key) -> String {
        key.0
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_valid_keys_can_be_made() {
        let longest = "é".repeat(MAX_KEY_LEN / 2);
        for text in ["a", " ", "a\0", "\t\n", "user/1", &longest] {
            assert_eq!(text.parse::<Key>().unwrap().as_str(), text);
        }
        let too_long = format!("{longest}x");
        for text in ["", &too_long] {
            let error = text.parse::<Key>().unwrap_err();
            assert_eq!(error.to_string(), "Keys must have 1 to 16384 bytes");
        }
        for text in ["\0", "\0a"] {
            let error = text.parse::<Key>().unwrap_err();
            assert_eq!(error.to_string(), "Keys can't start with a NUL character");
        }
    }
}
