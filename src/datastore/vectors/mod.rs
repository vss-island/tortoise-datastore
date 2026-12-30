//! Sets of vectors, which can be searched for those that are most similar to another one.
//!
//! A set is made of ordinary records, so merges, conflicts, conditions and backups work for each
//! vector as for any other key. Their keys start with NUL, which other keys must not. The set
//! `facts` with a vector called `a` is stored as:
//!
//! ```text
//! \0sfacts                    {"generation":1,"shape":{"dimensions":768,"distance":"cosine"}}
//! \0vfacts\01:768:cosine\0a   see `vector`
//! ```
//!
//! A merge can bring vectors into a set that was dropped or made anew in the other branch.
//! Therefore the key of a vector also says what its set was like. A set that is dropped keeps its
//! definition, without a shape, so that the next one with this name gets another generation.
//! The first generation is always 1, so that branches that each make the same set can be merged.
//! Later ones are random. If they counted up, a set made after a drop could get the same number as
//! one of another branch, and what a merge has left of that one would be in it.

mod cache;
mod code;
mod filter;
mod packed;
mod search;
mod vector;
mod words;

use std::fmt;

use rand::Rng;
use serde::{Deserialize, Serialize};

pub use self::cache::{Part, PartCache};
pub use self::filter::Filter;
pub use self::search::{count, search, Hit, Nearest, Sources};
pub use self::vector::{Attributes, Element, Vector};
pub use self::words::{combine, search_words, Mentions, Words};
use crate::datastore::key::{Key, MAX_KEY_LEN};
use crate::datastore::Value;
use crate::error::DatastoreError;
use crate::Result;

const DEFINITION: &str = "\0s";
const VECTOR: &str = "\0v";
const SEPARATOR: char = '\0';

/// The name of a set. It isn't empty, has no NUL, and leaves room for elements in a key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SetName(String);

impl std::str::FromStr for SetName {
    type Err = DatastoreError;

    fn from_str(name: &str) -> Result<SetName> {
        let is_valid = (1..=SetName::MAX_LEN).contains(&name.len()) && !name.contains(SEPARATOR);
        match is_valid {
            true => Ok(SetName(name.to_string())),
            false => Err(DatastoreError::SetName),
        }
    }
}

impl From<SetName> for String {
    fn from(name: SetName) -> String {
        name.0
    }
}

impl SetName {
    const MAX_LEN: usize = MAX_KEY_LEN / 2;
    /// All definitions are behind this.
    pub const DEFINITIONS: &'static str = DEFINITION;

    /// Where the definition of the set is.
    pub fn key(&self) -> Key {
        let key = Key::reserved(format!("{DEFINITION}{}", self.0));
        key.expect("names are much shorter than keys")
    }

    /// What the keys of all vectors start with that were ever in a set with this name.
    pub fn all_vectors(&self) -> String {
        format!("{VECTOR}{}{SEPARATOR}", self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Distance {
    /// Compares only directions, not lengths.
    Cosine,
    /// The sum of the products of the numbers.
    Dot,
    Euclidean,
}

impl std::str::FromStr for Distance {
    type Err = ();

    fn from_str(name: &str) -> std::result::Result<Distance, ()> {
        let all = [Distance::Cosine, Distance::Dot, Distance::Euclidean];
        let found = all.into_iter().find(|distance| distance.name() == name);
        found.ok_or(())
    }
}

impl Distance {
    fn name(self) -> &'static str {
        match self {
            Distance::Cosine => "cosine",
            Distance::Dot => "dot",
            Distance::Euclidean => "euclidean",
        }
    }

    /// How the vector with this key is compared. `None` if it isn't the key of a vector, or if a
    /// later version of Tortoise made it.
    fn of_vector(key: &str) -> Option<Distance> {
        let (_, rest) = key.strip_prefix(VECTOR)?.split_once(SEPARATOR)?;
        let (shape, _) = rest.split_once(SEPARATOR)?;
        shape.rsplit_once(':')?.1.parse().ok()
    }
}

impl fmt::Display for Distance {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// What all vectors of a set have in common.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Shape {
    pub dimensions: usize,
    pub distance: Distance,
}

/// What is stored for the set itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Definition {
    /// Tells apart the sets that had this name.
    pub generation: u64,
    /// `None` if the set was dropped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shape: Option<Shape>,
}

impl Definition {
    /// For a new set, given what is stored under its name.
    pub fn next(previous: Option<Definition>, shape: Shape) -> Definition {
        Definition {
            generation: match previous {
                None => 1,
                // Earlier versions counted up, so small numbers can be taken.
                Some(_) => rand::thread_rng().gen_range(1 << 32..=u64::MAX),
            },
            shape: Some(shape),
        }
    }

    pub fn dropped(self) -> Definition {
        Definition {
            shape: None,
            ..self
        }
    }

    pub fn to_value(self) -> Value {
        let json = serde_json::to_string(&self);
        json.expect("numbers and names can be written").into()
    }

    pub fn from_value(value: &Value) -> Result<Definition> {
        serde_json::from_slice(value).map_err(|_| DatastoreError::UnknownSet)
    }
}

/// A set as it is at the moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorSet {
    pub name: SetName,
    pub generation: u64,
    pub shape: Shape,
}

impl VectorSet {
    /// `None` if the set was dropped.
    pub fn new(name: SetName, definition: Definition) -> Option<VectorSet> {
        Some(VectorSet {
            name,
            generation: definition.generation,
            shape: definition.shape?,
        })
    }

    /// What the keys of all its vectors start with.
    pub fn prefix(&self) -> String {
        let Shape {
            dimensions,
            distance,
        } = self.shape;
        let (vectors, generation) = (self.name.all_vectors(), self.generation);
        format!("{vectors}{generation}:{dimensions}:{distance}{SEPARATOR}")
    }

    /// Fails if the name of the element is too long.
    pub fn key(&self, element: &str) -> Result<Key> {
        Key::reserved(self.prefix() + element)
    }
}

/// What a reserved key is for.
#[derive(Debug, PartialEq, Eq)]
pub enum ReservedKey<'a> {
    Set(&'a str),
    Vector {
        set: &'a str,
        generation: u64,
        element: &'a str,
    },
}

impl ReservedKey<'_> {
    /// `None` for any other key.
    pub fn parse(key: &str) -> Option<ReservedKey<'_>> {
        if let Some(set) = key.strip_prefix(DEFINITION) {
            return Some(ReservedKey::Set(set));
        }
        let (set, rest) = key.strip_prefix(VECTOR)?.split_once(SEPARATOR)?;
        let (shape, element) = rest.split_once(SEPARATOR)?;
        Some(ReservedKey::Vector {
            set,
            generation: shape.split_once(':')?.0.parse().ok()?,
            element,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Stores hold these, so they must never change.
    #[test]
    fn the_stored_form_stays_the_same() {
        let shape = Shape {
            dimensions: 3,
            distance: Distance::Cosine,
        };
        let name: SetName = "facts".parse().unwrap();
        let first = Definition::next(None, shape);
        let second = Definition {
            generation: 2,
            ..first
        };
        for (definition, json) in [
            (
                first,
                r#"{"generation":1,"shape":{"dimensions":3,"distance":"cosine"}}"#,
            ),
            (first.dropped(), r#"{"generation":1}"#),
        ] {
            assert_eq!(definition.to_value(), json.into());
            assert_eq!(Definition::from_value(&json.into()).unwrap(), definition);
        }
        assert_eq!(name.key().as_str(), "\0sfacts");
        let set = VectorSet::new(name.clone(), second).unwrap();
        let key = String::from(set.key("a\0b").unwrap());
        assert_eq!(key, "\0vfacts\x002:3:cosine\0a\0b");
        assert!(key.starts_with(&name.all_vectors()));
        assert_eq!(
            ReservedKey::parse(&key),
            Some(ReservedKey::Vector {
                set: "facts",
                generation: 2,
                element: "a\0b",
            })
        );
        assert_eq!(
            ReservedKey::parse(name.key().as_str()),
            Some(ReservedKey::Set("facts"))
        );
        for other in ["facts", "\0x", "\0vfacts", "\0vfacts\0x\0y", ""] {
            assert_eq!(ReservedKey::parse(other), None);
        }
        assert_eq!(VectorSet::new(name, first.dropped()), None);

        let next = || Definition::next(Some(first.dropped()), shape).generation;
        assert!(next() >= 1 << 32 && next() != next());
    }

    #[test]
    fn a_later_kind_of_set_is_an_error_and_not_a_missing_one() {
        for json in [
            r#"{"generation":1,"shape":{"dimensions":3,"distance":"other"}}"#,
            r#"{"generation":1,"shape":{"dimensions":3,"distance":"cosine","more":1}}"#,
        ] {
            assert!(Definition::from_value(&json.into()).is_err());
        }
    }

    #[test]
    fn set_names_are_checked() {
        let longest = "a".repeat(SetName::MAX_LEN);
        assert!(longest.parse::<SetName>().is_ok());
        for name in ["", "a\0b", &(longest + "a")] {
            assert!(name.parse::<SetName>().is_err());
        }
    }
}
