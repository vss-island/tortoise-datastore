//! Combines two versions of a JSON object field by field.
//!
//! Fields keep the text that they were written with, because reading numbers and writing them
//! again could change them.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::{Error as _, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use super::{OnConflict, Value};
use crate::limits::MAX_VALUE_LEN;

/// How deep objects in objects are looked at. What is further inside only counts as the same if
/// its text is.
const MAX_DEPTH: usize = 32;

#[derive(Debug, PartialEq, Eq)]
pub enum Combined {
    /// The parent has all of the branch's changes, or keeps its own.
    Parent,
    Both(Value),
    /// The values are not objects, or changed in the same field and that is not allowed.
    No,
}

/// The parent's object with what the branch changed since `base`. `on_conflict` is for fields
/// that both changed to different values.
pub fn combine(
    base: Option<&Value>,
    branch: &Value,
    parent: &Value,
    on_conflict: OnConflict,
) -> Combined {
    let (Some(branch), Some(parent)) = (parse(branch), parse(parent)) else {
        return Combined::No;
    };
    let base = match base.map(parse) {
        None => Object::default(),
        Some(Some(base)) => base,
        Some(None) => return Combined::No,
    };
    match merge(&base, &branch, &parent, on_conflict, 0) {
        Ok(None) => Combined::Parent,
        Ok(Some(text)) if text.len() <= MAX_VALUE_LEN => Combined::Both(text.into()),
        _ => Combined::No,
    }
}

fn parse(value: &Value) -> Option<Object<'_>> {
    serde_json::from_slice(value).ok()
}

#[derive(Default)]
struct Object<'a> {
    fields: BTreeMap<String, &'a RawValue>,
    /// The names in the order of the text.
    order: Vec<String>,
}

impl<'a> Object<'a> {
    fn get(&self, name: &str) -> Option<&'a RawValue> {
        self.fields.get(name).copied()
    }
}

impl<'de> Deserialize<'de> for Object<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = Object<'de>;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Object<'de>, A::Error> {
                let mut object = Object::default();
                while let Some((name, value)) = map.next_entry::<String, &RawValue>()? {
                    // Programs don't agree on which one counts.
                    if object.fields.insert(name.clone(), value).is_some() {
                        return Err(A::Error::custom("a field is repeated"));
                    }
                    object.order.push(name);
                }
                Ok(object)
            }
        }
        deserializer.deserialize_map(Fields)
    }
}

/// Both changed the same field to different values.
struct Clash;

/// The text of the new object, or `None` if it is the parent's.
fn merge(
    base: &Object,
    branch: &Object,
    parent: &Object,
    on_conflict: OnConflict,
    depth: usize,
) -> Result<Option<String>, Clash> {
    let mut text = String::from("{");
    let mut differs = false;
    let added = (branch.order.iter()).filter(|name| !parent.fields.contains_key(*name));
    for name in parent.order.iter().chain(added) {
        let (before, after) = (base.get(name), branch.get(name));
        let current = parent.get(name);
        let inner;
        // First, because comparing objects before looking into them would do the same work again
        // at each level.
        let kept = if let Some((after, now)) = objects(after, current, depth) {
            let before = before.and_then(object).unwrap_or_default();
            inner = merge(&before, &after, &now, on_conflict, depth + 1)?;
            differs |= inner.is_some();
            inner.as_deref().or(current.map(RawValue::get))
        } else if same(before, after, depth) || same(after, current, depth) {
            current.map(RawValue::get)
        } else if same(before, current, depth) {
            differs = true;
            after.map(RawValue::get)
        } else {
            match on_conflict {
                OnConflict::Fail => return Err(Clash),
                OnConflict::UseParent => current.map(RawValue::get),
                OnConflict::UseBranch => {
                    differs = true;
                    after.map(RawValue::get)
                }
            }
        };
        if let Some(value) = kept {
            if text.len() > 1 {
                text.push(',');
            }
            text.push_str(&serde_json::Value::from(name.as_str()).to_string());
            text.push(':');
            text.push_str(value);
        }
    }
    text.push('}');
    Ok(differs.then_some(text))
}

fn object(value: &RawValue) -> Option<Object<'_>> {
    // Trying to parse a long text or list would fail at once too.
    serde_json::from_str(value.get()).ok()
}

fn objects<'a>(
    one: Option<&'a RawValue>,
    other: Option<&'a RawValue>,
    depth: usize,
) -> Option<(Object<'a>, Object<'a>)> {
    if depth >= MAX_DEPTH {
        return None;
    }
    Some((object(one?)?, object(other?)?))
}

/// Whether the values mean the same, however they are written. Numbers have to be written the
/// same way, because some differ by less than what most programs notice.
fn same(one: Option<&RawValue>, other: Option<&RawValue>, depth: usize) -> bool {
    let (one, other) = match (one, other) {
        (None, None) => return true,
        (Some(one), Some(other)) => (one, other),
        _ => return false,
    };
    if one.get() == other.get() {
        return true;
    }
    let starts = |start| one.get().starts_with(start) && other.get().starts_with(start);
    if starts('"') {
        let [one, other] = [one, other].map(|text| serde_json::from_str::<String>(text.get()));
        return matches!((one, other), (Ok(one), Ok(other)) if one == other);
    }
    if depth >= MAX_DEPTH {
        return false;
    }
    if starts('[') {
        let [one, other] =
            [one, other].map(|list| serde_json::from_str::<Vec<&RawValue>>(list.get()));
        let (Ok(one), Ok(other)) = (one, other) else {
            return false;
        };
        let mut pairs = one.iter().zip(&other);
        return one.len() == other.len()
            && pairs.all(|(one, other)| same(Some(one), Some(other), depth + 1));
    }
    if starts('{') {
        let (Some(one), Some(other)) = (object(one), object(other)) else {
            return false;
        };
        let mut fields = one.fields.iter();
        return one.fields.len() == other.fields.len()
            && fields.all(|(name, value)| {
                let other = other.get(name);
                other.is_some() && same(Some(value), other, depth + 1)
            });
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, Rng, SeedableRng};
    use serde_json::{json, Map, Value as Json};

    fn check(base: Option<&str>, branch: &str, parent: &str, expected: Combined) {
        let base = base.map(Value::from);
        let combined = combine(
            base.as_ref(),
            &branch.into(),
            &parent.into(),
            OnConflict::Fail,
        );
        assert_eq!(combined, expected, "{base:?} {branch} {parent}");
    }

    fn both(text: &str) -> Combined {
        Combined::Both(text.into())
    }

    #[test]
    fn different_fields_are_combined() {
        let base = Some(r#"{"a": 1, "b": 1, "c": 1}"#);
        check(
            base,
            r#"{"a": 2, "b": 1, "c": 1}"#,
            r#"{"c": 1, "b": 3, "a": 1}"#,
            both(r#"{"c":1,"b":3,"a":2}"#),
        );
        // New fields and fields that are gone.
        check(
            base,
            r#"{"b": 1, "c": 1, "d": [1, 2]}"#,
            r#"{"a": 1, "b": 1, "e": 5}"#,
            both(r#"{"b":1,"e":5,"d":[1, 2]}"#),
        );
        // Objects in objects.
        check(
            Some(r#"{"p":{"x":1,"y":1}}"#),
            r#"{"p":{"x":2,"y":1}}"#,
            r#"{"p":{"x":1,"y":2},"q":0}"#,
            both(r#"{"p":{"x":2,"y":2},"q":0}"#),
        );
        // Both made the key.
        check(None, r#"{"a":1}"#, r#"{"b":2}"#, both(r#"{"b":2,"a":1}"#));
    }

    #[test]
    fn the_same_field_changed_to_different_values_is_a_conflict() {
        for (branch, parent) in [
            (r#"{"a":2}"#, r#"{"a":3}"#),
            (r#"{}"#, r#"{"a":3}"#),
            (r#"{"a":2}"#, r#"{}"#),
            (r#"{"a":[1,2]}"#, r#"{"a":[1,3]}"#),
        ] {
            check(Some(r#"{"a":1}"#), branch, parent, Combined::No);
        }
        // A list is one value.
        let base = Some(r#"{"l":[]}"#);
        check(base, r#"{"l":[1]}"#, r#"{"l":[2]}"#, Combined::No);
    }

    #[test]
    fn only_objects_are_combined() {
        let object = r#"{"a":1}"#;
        for other in [
            "1",
            "[]",
            "text",
            "",
            "null",
            r#"{"a":1"#,
            r#"{"a":1,"a":2}"#,
        ] {
            check(Some("{}"), object, other, Combined::No);
            check(Some("{}"), other, object, Combined::No);
            check(Some(other), object, r#"{"b":1}"#, Combined::No);
        }
    }

    #[test]
    fn how_a_value_is_written_makes_no_difference() {
        let base = Some(r#"{"a": "\u00e9", "l": [1, {"x": 1, "y": 2}], "n": 1}"#);
        let rewritten = r#"{"n":1,"l":[1,{"y":2,"x":1}],"a":"é"}"#;
        let parent = r#"{"a":"new","l":[],"n":1}"#;
        check(base, rewritten, parent, Combined::Parent);
        // Only the parent wrote it in another way.
        check(
            base,
            r#"{"a": "x", "l": [], "n": 1}"#,
            rewritten,
            both(r#"{"n":1,"l":[],"a":"x"}"#),
        );
    }

    #[test]
    fn numbers_keep_all_their_digits() {
        let long = "123456789012345678901234567890.10";
        let other = "123456789012345678901234567890.20";
        check(
            Some(&format!(r#"{{"n":{long},"a":1}}"#)),
            &format!(r#"{{"n":{other},"a":1}}"#),
            &format!(r#"{{"n":{long},"a":2}}"#),
            both(&format!(r#"{{"n":{other},"a":2}}"#)),
        );
    }

    #[test]
    fn deep_values_are_no_problem() {
        let deep = |inner: &str| {
            let n = 100_000;
            format!(r#"{}{}{}"#, r#"{"a":"#.repeat(n), inner, "}".repeat(n))
        };
        let (base, one, other) = (deep("1"), deep("2"), deep("3"));
        check(Some(&base), &one, &other, Combined::No);
        check(Some(&base), &one, &base, both(&one));
    }

    #[test]
    fn a_result_that_is_too_long_is_a_conflict() {
        let long = "x".repeat(MAX_VALUE_LEN * 2 / 3);
        let one = format!(r#"{{"a":"{long}"}}"#);
        let other = format!(r#"{{"b":"{long}"}}"#);
        check(Some("{}"), &one, &other, Combined::No);
    }

    /// What `combine` should do, without caring about how values are written.
    fn model(
        base: &Map<String, Json>,
        branch: &Map<String, Json>,
        parent: &Map<String, Json>,
        on_conflict: OnConflict,
    ) -> Option<Map<String, Json>> {
        let mut result = parent.clone();
        for name in ["a", "b", "c"] {
            let (before, after, now) = (base.get(name), branch.get(name), parent.get(name));
            if before == after || after == now {
                continue;
            }
            let value = match (after, now) {
                _ if before == now => after.cloned(),
                (Some(Json::Object(after)), Some(Json::Object(now))) => {
                    let none = Map::new();
                    let before = before.and_then(Json::as_object).unwrap_or(&none);
                    Some(Json::Object(model(before, after, now, on_conflict)?))
                }
                _ => match on_conflict {
                    OnConflict::Fail => return None,
                    OnConflict::UseBranch => after.cloned(),
                    OnConflict::UseParent => continue,
                },
            };
            match value {
                Some(value) => result.insert(name.to_string(), value),
                None => result.remove(name),
            };
        }
        Some(result)
    }

    fn random(rng: &mut StdRng, depth: usize) -> Map<String, Json> {
        let mut object = Map::new();
        for name in ["a", "b", "c"] {
            let value = match rng.gen_range(0..6) {
                0 | 1 => continue,
                2 if depth < 2 => Json::Object(random(rng, depth + 1)),
                3 => json!([rng.gen_range(0..2)]),
                n => json!(n % 2),
            };
            object.insert(name.to_string(), value);
        }
        object
    }

    #[test]
    fn random_objects_are_combined_like_in_the_model() {
        let mut rng = StdRng::seed_from_u64(1);
        let mut seen = [0; 3];
        for _ in 0..50_000 {
            let base = random(&mut rng, 0);
            let mut near = |_| match rng.gen_bool(0.5) {
                true => random(&mut rng, 0),
                false => {
                    let mut near = base.clone();
                    near.insert("b".to_string(), json!(rng.gen_range(0..4)));
                    near
                }
            };
            let [branch, parent] = [0, 1].map(&mut near);
            let [base_text, branch_text, parent_text] =
                [&base, &branch, &parent].map(|o| Value::from(serde_json::to_string(o).unwrap()));
            for on_conflict in [
                OnConflict::Fail,
                OnConflict::UseBranch,
                OnConflict::UseParent,
            ] {
                let expected = model(&base, &branch, &parent, on_conflict);
                let combined = combine(Some(&base_text), &branch_text, &parent_text, on_conflict);
                let context = format!("{base:?} {branch:?} {parent:?} {on_conflict:?}");
                match combined {
                    Combined::Parent => {
                        assert_eq!(expected.as_ref(), Some(&parent), "{context}");
                        seen[0] += 1;
                    }
                    Combined::Both(value) => {
                        let result: Map<_, _> = serde_json::from_slice(&value).unwrap();
                        assert_eq!(expected.as_ref(), Some(&result), "{context}");
                        assert_ne!(result, parent, "{context}");
                        seen[1] += 1;
                    }
                    Combined::No => {
                        assert_eq!(expected, None, "{context}");
                        seen[2] += 1;
                    }
                }
            }
        }
        assert!(seen.iter().all(|count| *count > 1000), "{seen:?}");
    }
}
