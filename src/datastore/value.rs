//! What a key holds.

use std::fmt;
use std::ops::Deref;

use base64::prelude::{Engine as _, BASE64_STANDARD};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Any bytes, up to the length that fits in a data file.
///
/// In JSON, and so in the log, UTF-8 text is a string and anything else is an object:
/// `{"base64":"/w=="}`. The log has to stay free of raw bytes, because a tab in it means the
/// start of a batch. Data files hold the bytes as they are.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct Value(Vec<u8>);

impl Value {
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }

    /// The value as text, if it is UTF-8.
    pub fn as_text(&self) -> Option<&str> {
        std::str::from_utf8(&self.0).ok()
    }
}

impl Deref for Value {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        fmt::Debug::fmt(&String::from_utf8_lossy(&self.0), f)
    }
}

impl From<Vec<u8>> for Value {
    fn from(bytes: Vec<u8>) -> Value {
        Value(bytes)
    }
}

impl From<&[u8]> for Value {
    fn from(bytes: &[u8]) -> Value {
        Value(bytes.to_vec())
    }
}

impl From<String> for Value {
    fn from(text: String) -> Value {
        Value(text.into_bytes())
    }
}

impl From<&str> for Value {
    fn from(text: &str) -> Value {
        Value(text.as_bytes().to_vec())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Encoded {
    base64: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Stored {
    Text(String),
    Encoded(Encoded),
}

impl Serialize for Value {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.as_text() {
            Some(text) => serializer.serialize_str(text),
            None => Encoded {
                base64: BASE64_STANDARD.encode(&self.0),
            }
            .serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Value, D::Error> {
        match Stored::deserialize(deserializer)? {
            Stored::Text(text) => Ok(text.into()),
            Stored::Encoded(Encoded { base64 }) => {
                let bytes = BASE64_STANDARD.decode(base64).map_err(D::Error::custom)?;
                Ok(Value(bytes))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_is_a_string_in_json_and_other_bytes_are_base64() {
        for (value, json) in [
            (Value::from("a\t\"é\0"), r#""a\t\"é\u0000""#),
            (Value::from(""), r#""""#),
            (Value::from(&b"\xff\t\n"[..]), r#"{"base64":"/wkK"}"#),
            // Text that looks like the other form stays text.
            (
                Value::from(r#"{"base64":"/wkK"}"#),
                r#""{\"base64\":\"/wkK\"}""#,
            ),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), json);
            assert_eq!(serde_json::from_str::<Value>(json).unwrap(), value);
        }
        for json in [r#"{"base64":"?"}"#, r#"{"base64":"","more":1}"#, "{}", "1"] {
            assert!(serde_json::from_str::<Value>(json).is_err(), "{}", json);
        }
    }
}
