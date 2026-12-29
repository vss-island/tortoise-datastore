//! Conditions on the attributes of vectors, in the language that Redis has for its vector sets.
//!
//! What an expression means is the same as in Redis, however odd: a text that is compared with a
//! number counts as a number, or as 0 if it doesn't look like one, and an expression with a field
//! that a vector doesn't have never holds.

use std::borrow::Cow;
use std::fmt;

use serde::de::{Deserialize, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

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

    fn apply(self, a: &Item, b: &Item) -> f64 {
        let (x, y) = (a.number(), b.number());
        let holds = match self {
            Operator::Add => return x + y,
            Operator::Subtract => return x - y,
            Operator::Multiply => return x * y,
            Operator::Divide => return x / y,
            Operator::Remainder => return x % y,
            Operator::Power => return x.powf(y),
            Operator::Or => a.is_true() || b.is_true(),
            Operator::And => a.is_true() && b.is_true(),
            Operator::Equal => a.equals(b),
            Operator::NotEqual => !a.equals(b),
            Operator::Less => x < y,
            Operator::LessOrEqual => x <= y,
            Operator::Greater => x > y,
            Operator::GreaterOrEqual => x >= y,
            Operator::In => match (a, b) {
                (_, Item::List(items)) => items.iter().any(|item| a.equals(item)),
                (Item::Text(part), Item::Text(text)) => text.contains(part.as_str()),
                _ => false,
            },
        };
        f64::from(u8::from(holds))
    }
}

/// True and false are 1 and 0.
#[derive(Debug, Clone, PartialEq)]
enum Item {
    Null,
    Number(f64),
    Text(String),
    List(Vec<Item>),
}

impl Item {
    fn number(&self) -> f64 {
        match self {
            Item::Number(number) => *number,
            Item::Text(text) => text.trim_start().parse().unwrap_or(0.0),
            Item::Null | Item::List(_) => 0.0,
        }
    }

    fn is_true(&self) -> bool {
        match self {
            Item::Null => false,
            Item::Number(number) => *number != 0.0,
            Item::Text(text) => !text.is_empty(),
            Item::List(_) => true,
        }
    }

    fn equals(&self, other: &Item) -> bool {
        match (self, other) {
            (Item::Text(a), Item::Text(b)) => a == b,
            (Item::Null, Item::Null) => true,
            (Item::Null, _) | (_, Item::Null) => false,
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
            },
        };
        let complete = text.len() <= MAX_LEN && parser.expression(0, MAX_DEPTH).is_some();
        match complete && parser.rest.trim_start().is_empty() {
            true => Ok(parser.filter),
            false => {
                let near = parser.rest.chars().take(40).collect();
                Err(DatastoreError::InvalidFilter(near))
            }
        }
    }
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
        let Some(fields) = self.read(attributes) else {
            return false;
        };
        let mut stack: Vec<Cow<Item>> = Vec::new();
        for step in &self.steps {
            let item = match step {
                Step::Literal(item) => Cow::Borrowed(item),
                Step::Field(index) => Cow::Borrowed(&fields[*index]),
                Step::Not => {
                    let item = stack.pop().expect("the operand comes first");
                    Cow::Owned(Item::Number(f64::from(u8::from(!item.is_true()))))
                }
                Step::Apply(operator) => {
                    let b = stack.pop().expect("both operands come first");
                    let a = stack.pop().expect("both operands come first");
                    Cow::Owned(Item::Number(operator.apply(&a, &b)))
                }
            };
            stack.push(item);
        }
        stack.pop().is_some_and(|item| item.is_true())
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
            assert!(filter.accepts(ATTRIBUTES.as_bytes()), "{text}");
            assert!(!filter.accepts(b""), "{text}");
        }
        for text in each(refused).filter(|text| !text.is_empty()) {
            let filter: Filter = text.parse().expect(text);
            assert!(!filter.accepts(ATTRIBUTES.as_bytes()), "{text}");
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
            assert!(filter.accepts(ATTRIBUTES.as_bytes()), "{text}");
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
