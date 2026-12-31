//! Reads the arguments of a command.

use bytes::{Bytes, BytesMut};

use super::reply::Failure;
use crate::error::DatastoreError;
use crate::limits::MAX_VALUE_LEN;
use crate::{BranchName, Key, Value};

/// Shorter arguments are copied. Each would otherwise keep the whole buffer that it arrived in,
/// which can be far larger.
const MIN_SHARED: usize = 16 * 1024;

/// An argument in the form in which it can be kept.
pub fn kept(argument: BytesMut) -> Bytes {
    match argument.len() < MIN_SHARED {
        true => Bytes::copy_from_slice(&argument),
        false => argument.freeze(),
    }
}

#[derive(Clone)]
pub struct Arguments {
    command: &'static str,
    rest: std::vec::IntoIter<Bytes>,
}

impl Arguments {
    pub fn new(command: &'static str, rest: std::vec::IntoIter<Bytes>) -> Arguments {
        Arguments { command, rest }
    }

    fn wrong_number(&self) -> Failure {
        Failure::new(format!(
            "wrong number of arguments for '{}' command",
            self.command.to_lowercase()
        ))
    }

    pub fn is_empty(&self) -> bool {
        self.rest.len() == 0
    }

    pub fn len(&self) -> usize {
        self.rest.len()
    }

    /// Fails if there are more arguments, because ignoring one could do something else than what
    /// the client asked for.
    pub fn end(&self) -> Result<(), Failure> {
        match self.is_empty() {
            true => Ok(()),
            false => Err(self.wrong_number()),
        }
    }

    pub fn bytes(&mut self) -> Result<Bytes, Failure> {
        self.rest.next().ok_or_else(|| self.wrong_number())
    }

    pub fn text(&mut self) -> Result<String, Failure> {
        let bytes = self.bytes()?;
        // Copied, because this may be kept, and the bytes can be part of a larger buffer.
        std::str::from_utf8(&bytes)
            .map(str::to_string)
            .map_err(|_| Failure::new("Keys and options must be UTF-8 text"))
    }

    /// The name of an option in upper case, or `None` after the last argument.
    pub fn option(&mut self) -> Result<Option<String>, Failure> {
        match self.is_empty() {
            true => Ok(None),
            false => Ok(Some(self.text()?.to_ascii_uppercase())),
        }
    }

    pub fn unknown_option(&self, option: &str) -> Failure {
        let option: String = option.chars().take(40).collect();
        Failure::new(format!("{} has no option {option}", self.command))
    }

    /// The name of a branch that should be there. No branch has an invalid name, so that gets the
    /// same answer as any other missing one.
    pub fn branch(&mut self) -> Result<BranchName, Failure> {
        existing_branch(self.text()?)
    }

    pub fn key(&mut self) -> Result<Key, Failure> {
        Ok(Key::try_from(self.text()?)?)
    }

    pub fn value(&mut self) -> Result<Value, Failure> {
        let value = self.bytes()?;
        if value.len() > MAX_VALUE_LEN {
            return Err(Failure::new(format!(
                "Values can have up to {MAX_VALUE_LEN} bytes"
            )));
        }
        // Copied for the same reason as text.
        Ok(Value::from(&value[..]))
    }

    /// All other arguments as keys, of which there must be at least one.
    pub fn keys(&mut self) -> Result<Vec<Key>, Failure> {
        let mut keys = vec![self.key()?];
        while !self.is_empty() {
            keys.push(self.key()?);
        }
        Ok(keys)
    }

    pub fn number<T: std::str::FromStr>(&mut self) -> Result<T, Failure> {
        let text = self.text()?;
        text.parse()
            .map_err(|_| Failure::new("value is not an integer or out of range"))
    }
}

/// See `Arguments::branch`.
pub fn existing_branch(name: String) -> Result<BranchName, Failure> {
    let parsed = name.parse();
    parsed.map_err(|_| DatastoreError::NoBranch(name).into())
}
