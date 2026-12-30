//! Conditions on the attributes of vectors, in the language that Redis has for its vector sets.
//!
//! What an expression means is the same as in Redis, however odd: a text that is compared with a
//! number counts as a number, or as 0 if it doesn't look like one, and an expression with a field
//! that a vector doesn't have never holds.

use std::borrow::Cow;
use std::fmt;
use std::ops::Range;

use serde::de::{Deserialize, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

use super::packed::{Packed, Values};
use crate::error::DatastoreError;
use crate::Result;

/// Longer ones would take too much time for each vector.
const MAX_LEN: usize = 8 * 1024;
/// How deep parentheses and the like can be nested, because each level takes room on the stack.
const MAX_DEPTH: usize = 100;

#[derive(Debug, Clone, PartialEq)]
pub struct Filter {
    /// Operands first, then the operator that takes them.
    steps: Vec<Step>,
    /// The fields that the steps use, by number.
    fields: Vec<String>,
    /// The steps of each condition that must hold: those between the outermost `and`s, or all.
    conditions: Vec<Range<usize>>,
}

#[derive(Debug, Clone, PartialEq)]
enum Step {
    Literal(Item),
    Field(usize),
    Not,
    Apply(Operator),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Operator {
    Or,
    And,
    Equal,
    NotEqual,
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
    In,
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    Power,
}

impl Operator {
    /// In the order in which they are looked for: `**` before `*`.
    const ALL: [(&'static str, Operator); 17] = [
        ("||", Operator::Or),
        ("or", Operator::Or),
        ("&&", Operator::And),
        ("and", Operator::And),
        ("==", Operator::Equal),
        ("!=", Operator::NotEqual),
        ("<=", Operator::LessOrEqual),
        ("<", Operator::Less),
        (">=", Operator::GreaterOrEqual),
        (">", Operator::Greater),
        ("in", Operator::In),
        ("+", Operator::Add),
        ("-", Operator::Subtract),
        ("**", Operator::Power),
        ("*", Operator::Multiply),
        ("/", Operator::Divide),
        ("%", Operator::Remainder),
    ];

    /// Those with a higher number are worked out first.
    fn precedence(self) -> u8 {
        match self {
            Operator::Or => 0,
            Operator::And => 1,
            Operator::Equal
            | Operator::NotEqual
            | Operator::Less
            | Operator::LessOrEqual
            | Operator::Greater
            | Operator::GreaterOrEqual
            | Operator::In => 2,
            Operator::Add | Operator::Subtract => 3,
            Operator::Multiply | Operator::Divide | Operator::Remainder => 4,
            Operator::Power => 5,
        }
    }

    fn apply(self, a: Operand, b: Operand) -> f64 {
        let holds = match self {
            Operator::Add => return a.number() + b.number(),
            Operator::Subtract => return a.number() - b.number(),
            Operator::Multiply => return a.number() * b.number(),
            Operator::Divide => return a.number() / b.number(),
            Operator::Remainder => return a.number() % b.number(),
            Operator::Power => return a.number().powf(b.number()),
            Operator::Or => a.is_true() || b.is_true(),
            Operator::And => a.is_true() && b.is_true(),
            Operator::Equal => a.equals(b),
            Operator::NotEqual => !a.equals(b),
            Operator::Less => a.number() < b.number(),
            Operator::LessOrEqual => a.number() <= b.number(),
            Operator::Greater => a.number() > b.number(),
            Operator::GreaterOrEqual => a.number() >= b.number(),
            Operator::In => match (a, b) {
                (_, Operand::List(items)) => items.iter().any(|item| a.equals(item.operand())),
                (_, Operand::Packed(mut items)) => items.any(|item| a.equals(item)),
                (Operand::Text(part), Operand::Text(text)) => as_text(text).contains(as_text(part)),
                _ => false,
            },
        };
        f64::from(u8::from(holds))
    }
}

/// True and false are 1 and 0.
#[derive(Debug, Clone, PartialEq)]
pub enum Item {
    Null,
    Number(f64),
    Text(String),
    List(Vec<Item>),
}

impl Item {
    fn operand(&self) -> Operand<'_> {
        match self {
            Item::Null => Operand::Null,
            Item::Number(number) => Operand::Number(*number),
            Item::Text(text) => Operand::Text(text.as_bytes()),
            Item::List(items) => Operand::List(items),
        }
    }
}

/// The same as an `Item`, but only borrowed, because filters run for many vectors.
#[derive(Clone, Copy)]
pub enum Operand<'a> {
    Null,
    Number(f64),
    /// Always UTF-8, but not checking that saves time.
    Text(&'a [u8]),
    List(&'a [Item]),
    /// Also a list.
    Packed(Values<'a>),
}

fn as_text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).unwrap_or_default()
}

impl Operand<'_> {
    fn number(self) -> f64 {
        match self {
            Operand::Number(number) => number,
            Operand::Text(text) => as_text(text).trim_start().parse().unwrap_or(0.0),
            Operand::Null | Operand::List(_) | Operand::Packed(_) => 0.0,
        }
    }

    fn is_true(self) -> bool {
        match self {
            Operand::Null => false,
            Operand::Number(number) => number != 0.0,
            Operand::Text(text) => !text.is_empty(),
            Operand::List(_) | Operand::Packed(_) => true,
        }
    }

    fn equals(self, other: Operand) -> bool {
        match (self, other) {
            (Operand::Text(a), Operand::Text(b)) => a == b,
            (Operand::Null, Operand::Null) => true,
            (Operand::Null, _) | (_, Operand::Null) => false,
            _ => self.number() == other.number(),
        }
    }
}

impl std::str::FromStr for Filter {
    type Err = DatastoreError;

    fn from_str(text: &str) -> Result<Filter> {
        let mut parser = Parser {
            rest: text,
            filter: Filter {
                steps: Vec::new(),
                fields: Vec::new(),
                conditions: Vec::new(),
            },
        };
        let complete = text.len() <= MAX_LEN && parser.expression(0, MAX_DEPTH).is_some();
        match complete && parser.rest.trim_start().is_empty() {
            true => {
                let mut filter = parser.filter;
                filter.conditions = conditions(&filter.steps);
                Ok(filter)
            }
            false => {
                let near = parser.rest.chars().take(40).collect();
                Err(DatastoreError::InvalidFilter(near))
            }
        }
    }
}

/// Takes an expression apart at its outermost `and`s.
fn conditions(steps: &[Step]) -> Vec<Range<usize>> {
    // Where the operands begin that wait for an operator, and for each operator its second one.
    let (mut waiting, mut second) = (Vec::new(), vec![0; steps.len()]);
    for (index, step) in steps.iter().enumerate() {
        match step {
            Step::Literal(_) | Step::Field(_) => waiting.push(index),
            Step::Not => {}
            Step::Apply(_) => second[index] = waiting.pop().expect("both operands come first"),
        }
    }
    let mut found = Vec::new();
    let mut left = Vec::new();
    left.push(0..steps.len());
    while let Some(part) = left.pop() {
        let last = part.end - 1;
        if steps[last] == Step::Apply(Operator::And) {
            left.push(second[last]..last);
            left.push(part.start..second[last]);
        } else {
            found.push(part);
        }
    }
    found
}

struct Parser<'a> {
    rest: &'a str,
    filter: Filter,
}

/// All of these return `None` if the text is not valid.
impl<'a> Parser<'a> {
    /// Reads operators of at least this precedence and what they apply to.
    fn expression(&mut self, precedence: u8, depth: usize) -> Option<()> {
        self.operand(depth.checked_sub(1)?)?;
        while let Some((rest, operator)) = self.operator() {
            let found = operator.precedence();
            if found < precedence {
                break;
            }
            self.rest = rest;
            // Of several powers the last comes first, and of anything else the first.
            let next = found + u8::from(operator != Operator::Power);
            self.expression(next, depth - 1)?;
            self.filter.steps.push(Step::Apply(operator));
        }
        Some(())
    }

    /// The next operator and what is behind it.
    fn operator(&self) -> Option<(&'a str, Operator)> {
        let text = self.rest.trim_start();
        Operator::ALL
            .iter()
            .find_map(|(name, operator)| Some((word(text, name)?, *operator)))
    }

    /// Goes on behind `text`, if it is next.
    fn skip(&mut self, text: &str) -> bool {
        let rest = word(self.rest.trim_start(), text);
        self.rest = rest.unwrap_or(self.rest);
        rest.is_some()
    }

    fn operand(&mut self, depth: usize) -> Option<()> {
        if self.skip("!") || self.skip("not") {
            self.operand(depth.checked_sub(1)?)?;
            self.filter.steps.push(Step::Not);
            return Some(());
        }
        if self.skip("(") {
            self.expression(0, depth)?;
            return self.skip(")").then_some(());
        }
        if self.skip(".") {
            let is_name = |c: char| c.is_alphanumeric() || c == '_' || c == '-';
            let end = self.rest.find(|c| !is_name(c)).unwrap_or(self.rest.len());
            let (name, rest) = self.rest.split_at(end);
            if name.is_empty() {
                return None;
            }
            self.rest = rest;
            let fields = &mut self.filter.fields;
            let known = fields.iter().position(|field| field == name);
            let index = known.unwrap_or_else(|| {
                fields.push(name.to_string());
                fields.len() - 1
            });
            self.filter.steps.push(Step::Field(index));
            return Some(());
        }
        let item = if self.skip("[") {
            Item::List(self.list()?)
        } else {
            self.literal()?
        };
        self.filter.steps.push(Step::Literal(item));
        Some(())
    }

    fn list(&mut self) -> Option<Vec<Item>> {
        let mut items = Vec::new();
        while !self.skip("]") {
            items.push(self.literal()?);
            if !self.skip(",") {
                return self.skip("]").then_some(items);
            }
        }
        Some(items)
    }

    fn literal(&mut self) -> Option<Item> {
        let words = [
            ("null", Item::Null),
            ("true", Item::Number(1.0)),
            ("false", Item::Number(0.0)),
        ];
        for (name, item) in words {
            if self.skip(name) {
                return Some(item);
            }
        }
        let text = self.rest.trim_start();
        match text.chars().next()? {
            quote @ ('"' | '\'') => self.text(&text[1..], quote),
            '0'..='9' | '-' => {
                let bytes = text.as_bytes();
                let is_part = |i: usize| match bytes[i] {
                    b'0'..=b'9' | b'.' | b'e' | b'E' => true,
                    b'-' | b'+' => i == 0 || matches!(bytes[i - 1], b'e' | b'E'),
                    _ => false,
                };
                let end = (0..text.len()).find(|i| !is_part(*i));
                let (number, rest) = text.split_at(end.unwrap_or(text.len()));
                self.rest = rest;
                Some(Item::Number(number.parse().ok()?))
            }
            _ => None,
        }
    }

    fn text(&mut self, text: &'a str, quote: char) -> Option<Item> {
        let mut item = String::new();
        let mut chars = text.char_indices();
        loop {
            match chars.next()?.1 {
                '\\' => item.push(match chars.next()?.1 {
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    other => other,
                }),
                c if c == quote => break,
                c => item.push(c),
            }
        }
        self.rest = chars.as_str();
        Some(Item::Text(item))
    }
}

/// What is behind `expected` if the text starts with it. A word must end there.
fn word<'a>(text: &'a str, expected: &str) -> Option<&'a str> {
    let rest = text.strip_prefix(expected)?;
    let is_word = expected.ends_with(|c: char| c.is_ascii_alphabetic());
    let goes_on = rest.starts_with(|c: char| c.is_alphabetic() || c == '_');
    (!is_word || !goes_on).then_some(rest)
}

impl Filter {
    /// `attributes` is a JSON object, or nothing.
    pub fn accepts(&self, attributes: &[u8]) -> bool {
        self.read(attributes).is_some_and(|fields| {
            let (field, mut stack) = (|index: usize| fields[index].operand(), Vec::new());
            (self.conditions.iter()).all(|condition| self.holds(condition, field, &mut stack))
        })
    }

    /// Whether one of the conditions holds.
    fn holds<'a>(
        &'a self,
        condition: &Range<usize>,
        field: impl Fn(usize) -> Operand<'a>,
        stack: &mut Vec<Operand<'a>>,
    ) -> bool {
        stack.clear();
        for step in &self.steps[condition.clone()] {
            let item = match step {
                Step::Literal(item) => item.operand(),
                Step::Field(index) => field(*index),
                Step::Not => {
                    let item = stack.pop().expect("the operand comes first");
                    Operand::Number(f64::from(u8::from(!item.is_true())))
                }
                Step::Apply(operator) => {
                    let b = stack.pop().expect("both operands come first");
                    let a = stack.pop().expect("both operands come first");
                    Operand::Number(operator.apply(a, b))
                }
            };
            stack.push(item);
        }
        stack.pop().is_some_and(Operand::is_true)
    }

    /// For going through many vectors whose attributes are packed together.
    pub(super) fn on<'a>(&'a self, packed: &'a Packed) -> Check<'a> {
        Check {
            filter: self,
            packed,
            names: self.fields.iter().map(|name| packed.name(name)).collect(),
            fields: Vec::new(),
            stack: Vec::new(),
            first: 0,
        }
    }

    /// Roughly what it takes up in memory.
    pub fn bytes(&self) -> usize {
        self.steps.len() * size_of::<Step>() + MAX_LEN
    }

    /// The values of the fields that are needed, or `None` if one is missing.
    fn read(&self, attributes: &[u8]) -> Option<Vec<Item>> {
        // Redis finds no vector without attributes either, even if the filter is just `1`.
        if attributes.is_empty() {
            return None;
        }
        let mut json = serde_json::Deserializer::from_slice(attributes);
        let found = json.deserialize_map(FieldVisitor(&self.fields)).ok()?;
        found.into_iter().collect()
    }
}

/// A filter for vectors whose attributes are packed together.
pub(super) struct Check<'a> {
    filter: &'a Filter,
    packed: &'a Packed,
    /// For each field of the filter the number of its name, if any of the vectors has it.
    names: Vec<Option<u8>>,
    /// These are only here so that not every vector needs new ones.
    fields: Vec<Option<Operand<'a>>>,
    stack: Vec<Operand<'a>>,
    /// The condition that did not hold last time. Often it is the same one again.
    first: usize,
}

impl Check<'_> {
    /// The same as `Filter::accepts`. `attributes` are those that were packed as number `index`.
    pub fn accepts(&mut self, index: usize, attributes: &[u8]) -> bool {
        // As in `Filter::read`.
        if attributes.is_empty() {
            return false;
        }
        let Some(values) = self.packed.fields(index) else {
            return self.filter.accepts(attributes);
        };
        self.fields.clear();
        self.fields.resize(self.names.len(), None);
        // If a field is there several times, the last one counts.
        for (name, value) in values {
            if let Some(field) = self.names.iter().position(|n| *n == Some(name)) {
                self.fields[field] = value;
            }
        }
        if self.fields.iter().any(Option::is_none) {
            return false;
        }
        let fields = &self.fields;
        let field = |index: usize| fields[index].expect("none is missing");
        let count = self.filter.conditions.len();
        for condition in (self.first..count).chain(0..self.first) {
            let steps = &self.filter.conditions[condition];
            if !self.filter.holds(steps, field, &mut self.stack) {
                self.first = condition;
                return false;
            }
        }
        true
    }
}

/// Reads all fields of a JSON object. `None` if it isn't one.
pub(super) fn read_all(attributes: &[u8], mut found: impl FnMut(&str, Option<Item>)) -> Option<()> {
    let mut json = serde_json::Deserializer::from_slice(attributes);
    json.deserialize_map(AllVisitor(&mut found)).ok()
}

struct AllVisitor<'a>(&'a mut dyn FnMut(&str, Option<Item>));

impl<'de> Visitor<'de> for AllVisitor<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
        while let Some((Name(name), Read(item))) = map.next_entry()? {
            (self.0)(&name, item);
        }
        Ok(())
    }
}

/// Reads only some fields, because this runs for many vectors.
struct FieldVisitor<'a>(&'a [String]);

impl<'de> Visitor<'de> for FieldVisitor<'_> {
    type Value = Vec<Option<Item>>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut found = vec![None; self.0.len()];
        while let Some(Name(name)) = map.next_key()? {
            match self.0.iter().position(|field| *field == name) {
                Some(index) => found[index] = map.next_value::<Read>()?.0,
                None => drop(map.next_value::<IgnoredAny>()?),
            }
        }
        Ok(found)
    }
}

/// The name of a field, which is only copied if it has escapes.
#[derive(serde::Deserialize)]
struct Name<'a>(#[serde(borrow)] Cow<'a, str>);

/// `None` for an object, which counts as a missing field.
struct Read(Option<Item>);

impl<'de> Deserialize<'de> for Read {
    fn deserialize<D: Deserializer<'de>>(json: D) -> std::result::Result<Read, D::Error> {
        json.deserialize_any(ItemVisitor).map(Read)
    }
}

struct ItemVisitor;

impl<'de> Visitor<'de> for ItemVisitor {
    type Value = Option<Item>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("any value")
    }

    fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
        Ok(Some(Item::Null))
    }

    fn visit_bool<E>(self, value: bool) -> std::result::Result<Self::Value, E> {
        Ok(Some(Item::Number(f64::from(u8::from(value)))))
    }

    fn visit_i64<E>(self, value: i64) -> std::result::Result<Self::Value, E> {
        Ok(Some(Item::Number(value as f64)))
    }

    fn visit_u64<E>(self, value: u64) -> std::result::Result<Self::Value, E> {
        Ok(Some(Item::Number(value as f64)))
    }

    fn visit_f64<E>(self, value: f64) -> std::result::Result<Self::Value, E> {
        Ok(Some(Item::Number(value)))
    }

    fn visit_str<E>(self, value: &str) -> std::result::Result<Self::Value, E> {
        Ok(Some(Item::Text(value.to_string())))
    }

    fn visit_seq<A: SeqAccess<'de>>(
        self,
        mut list: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut items = Vec::new();
        while let Some(Read(item)) = list.next_element()? {
            items.push(item.unwrap_or(Item::Null));
        }
        Ok(Some(Item::List(items)))
    }

    fn visit_map<A: MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ATTRIBUTES: &str = r#"{"y":2,"t":["x","z",3],"n":null,"b":true,"f":false,"s":"5",
        "g":"action","o":{"y":1},"e":"","big":1e300,"neg":-3,"q":"a\"bé","a-b":1}"#;

    /// Packed attributes must give the same answer, also next to others.
    fn accepts(filter: &Filter, attributes: &str) -> bool {
        let mut packed = Packed::default();
        for attributes in [
            r#"{"other":[1,"y"],"y":2}"#,
            attributes,
            r#"{"g":"action"}"#,
        ] {
            packed.add(attributes.as_bytes());
        }
        let answer = filter.accepts(attributes.as_bytes());
        let mut check = filter.on(&packed);
        check.accepts(0, br#"{"other":[1,"y"],"y":2}"#);
        assert_eq!(check.accepts(1, attributes.as_bytes()), answer);
        answer
    }

    #[test]
    fn packed_attributes_give_the_same_answers() {
        let long = "x".repeat(300);
        let many_names: String = (0..300).map(|i| format!(r#""f{i}":{i},"#)).collect();
        let all = [
            r#"{"y":1,"y":2}"#.to_string(),
            r#"{"y":2,"y":{"y":2}}"#.to_string(),
            r#"{"y":{"y":2},"y":2}"#.to_string(),
            r#"{"y":[[2],{"a":1},null,2]}"#.to_string(),
            r#"{"y":[[2],{"a":1}]}"#.to_string(),
            format!(r#"{{"y":2,"long":"{long}"}}"#),
            format!(r#"{{"y":"{long}2"}}"#),
            format!(r#"{{"y":["{long}",2]}}"#),
            format!(r#"{{"{long}":1,"y":2}}"#),
            format!(r#"{{{many_names}"y":2}}"#),
            "[2]".to_string(),
            "{}".to_string(),
            r#"{"y":2"#.to_string(),
        ];
        for text in [
            ".y == 2",
            "2 in .y",
            "null in .y",
            "'2' in .y",
            ".y",
            "not .y",
            "1",
            ".f299 == 299",
            ".long",
        ] {
            let filter: Filter = text.parse().unwrap();
            let accepted = all.iter().filter(|a| accepts(&filter, a)).count();
            assert!(accepted < all.len(), "{text}");
        }
    }

    /// The answers are those of Redis 8.12.
    #[test]
    fn finds_what_redis_finds() {
        let accepted = r#"
            .y == 2; .y == "2"; "2" == .y; .s == 5; .s > 4; .g == 'action'; .g != "x"; .g == 0
            .b; .b == 1; not .f; !.f; .f == 0; .n == null; not .n; not (.y == 1)
            .y in [1,2,3]; .y in ["2"]; .g in ["action","b"]; "x" in .t; 3 in .t; "3" in .t
            "act" in .g; .t; not .e; .e == ""; "abc"; 1; .y + 1 == 3; .y * 2 ** 3 == 16
            2 ** 3 ** 2 == 512; .y % 2 == 0; .neg % 2 == -1; .y / 0 > 1; .y - 1 == 1; .y -1 == 1
            .neg < -2; .y == 2 and .g == "action" or .y == 3; .y == 3 and .y == 3 or .y == 2
            .y > 1 == 1; 1 < .y < 3; .y == 2 && .b || .f; .y==2and.b; .y in [1, 2 , 3 ]; [1,2]
            .a-b == 1; .b in [1]; .y ** -1 == 0.5; 3 - 2 - 1 == 0; 8 / 4 / 2 == 1; 5-3 == 2
            2 + 3 * 4 == 14; 1 or 0 and 0; .y > 1 + 0; "" == 0; "abc" == 0; null < 1; "10" > 9
            null == null; .y>= -3; (1)-3 == -2; .y == 2or.b; 1and 1; not0; ["a",]=="a"; .y == 2e0
            .y == 2 and (.g == "action" and (.b or .f))"#;
        let refused = r#"
            .g > 1; .f; .n; .n == 0; .miss == 1 or .y == 2; .y == 2 or .miss == 1; not .miss
            .miss == null; .miss != 1; .o; not .y == 1; "q" in .t; "x" in .g; .e; 0; ""
            2 ** 3 ** 2 == 64; .y-1 == 1; .y == 3 or .y == 2 and .g == "zz"; .y in []; .y in 2
            not .y in [1]; "a" < "b"; [1] in [1]; null; .y in .t; null in .t; 1 == 2 > 1
            null == 0; "5abc" == 5; 2 in "123""#;
        let invalid = r#"
            .y = 2; .o.y == 1; -.y == -2; (.y == 2; .y == 2); (); .y 2; .y ==; == 2; foo
            .y == foo; .y == 0x2; .y == +2; .y in [1 2]; AND; .y == 2 AND .b; .y=>2; .g == "action
            .y ** - 1 == 0.5; .yand 1; "a" in [["a"]]; ."#;
        let each = |text: &'static str| text.split([';', '\n']).map(str::trim);
        for text in each(accepted).filter(|text| !text.is_empty()) {
            let filter: Filter = text.parse().expect(text);
            assert!(accepts(&filter, ATTRIBUTES), "{text}");
            assert!(!accepts(&filter, ""), "{text}");
        }
        for text in each(refused).filter(|text| !text.is_empty()) {
            let filter: Filter = text.parse().expect(text);
            assert!(!accepts(&filter, ATTRIBUTES), "{text}");
        }
        for text in each(invalid) {
            assert!(text.parse::<Filter>().is_err(), "{text}");
        }
    }

    #[test]
    fn reads_escapes_and_words_for_true_and_false() {
        for text in [
            r#".q == "a\"bé""#,
            r#""a\\b" == 'a\\b'"#,
            ".b == true",
            ".f == false",
            "not not .y",
        ] {
            let filter: Filter = text.parse().expect(text);
            assert!(accepts(&filter, ATTRIBUTES), "{text}");
        }
    }

    #[test]
    fn deep_and_long_filters_are_refused_instead_of_using_up_the_stack() {
        let nested = |depth| format!("{}1{}", "(".repeat(depth), ")".repeat(depth));
        assert!(nested(40).parse::<Filter>().is_ok());
        for text in [
            nested(4_000),
            "!".repeat(8_000) + "1",
            "2**".repeat(2_000) + "1",
            "1+".repeat(5_000) + "1",
        ] {
            assert!(text.parse::<Filter>().is_err());
        }
        let long: Filter = ("1+".repeat(4_000) + "1").parse().unwrap();
        assert!(long.accepts(b"{}"));
    }
}
