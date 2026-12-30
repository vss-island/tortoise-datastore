//! Attributes in a form that filters can read much faster than JSON.
//!
//! Each field is the number of its name, a kind, and what belongs to that kind:
//!
//! ```text
//! NULL
//! NUMBER, f64
//! TEXT, length u8, bytes
//! LIST, length of all items u8, items
//! OBJECT
//! ```

use super::filter::{read_all, Item, Operand};

/// Longer attributes are left out. Reading them as JSON takes most of the time anyway if a filter
/// needs a long text, and else they would take up twice the memory.
const MAX_LEN: usize = 1024;

const NULL: u8 = 0;
const NUMBER: u8 = 1;
const TEXT: u8 = 2;
const LIST: u8 = 3;
/// Counts as a missing field.
const OBJECT: u8 = 4;

/// The attributes of several vectors. Those that take up much are left out, so all of it is never
/// much larger than the JSON.
#[derive(Default)]
pub struct Packed {
    names: Vec<Box<str>>,
    bytes: Vec<u8>,
    /// Where the attributes of each vector end, and whether they are left out.
    ends: Vec<(u32, bool)>,
}

impl Packed {
    /// `attributes` is a JSON object, or nothing.
    pub fn add(&mut self, attributes: &[u8]) {
        let start = self.bytes.len();
        if !attributes.is_empty() && self.pack(attributes).is_none() {
            self.bytes.truncate(start);
            return self.leave_out();
        }
        let end = u32::try_from(self.bytes.len()).expect("parts are small");
        self.ends.push((end, false));
    }

    /// Leaves out the attributes of the next vector.
    pub fn leave_out(&mut self) {
        let end = u32::try_from(self.bytes.len()).expect("parts are small");
        self.ends.push((end, true));
    }

    fn pack(&mut self, attributes: &[u8]) -> Option<()> {
        if attributes.len() > MAX_LEN {
            return None;
        }
        let mut fits = true;
        read_all(attributes, |name, item| {
            fits = fits && self.pack_field(name, item.as_ref()).is_some();
        })?;
        fits.then_some(())
    }

    fn pack_field(&mut self, name: &str, item: Option<&Item>) -> Option<()> {
        let number = match self.name(name) {
            Some(number) => number,
            None => {
                let number = u8::try_from(self.names.len()).ok()?;
                self.names.push(name.into());
                number
            }
        };
        self.bytes.push(number);
        match item {
            Some(item) => pack_item(item, &mut self.bytes),
            None => {
                self.bytes.push(OBJECT);
                Some(())
            }
        }
    }

    /// Of how many vectors this has the attributes.
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    /// The number of a field's name, if any vector has it.
    pub fn name(&self, name: &str) -> Option<u8> {
        let index = self.names.iter().position(|known| **known == *name)?;
        u8::try_from(index).ok()
    }

    /// The numbers of the names and the values of vector number `index`, or `None` if they were
    /// left out.
    pub fn fields(&self, index: usize) -> Option<Fields<'_>> {
        let (end, is_left_out) = self.ends[index];
        let start = index.checked_sub(1).map_or(0, |last| self.ends[last].0);
        (!is_left_out).then(|| Fields(&self.bytes[start as usize..end as usize]))
    }

    pub fn shrink_to_fit(&mut self) {
        self.names.shrink_to_fit();
        self.bytes.shrink_to_fit();
        self.ends.shrink_to_fit();
    }

    /// Roughly what it takes up in memory.
    pub fn bytes(&self) -> usize {
        let names: usize = self.names.iter().map(|name| name.len()).sum();
        names
            + self.names.len() * size_of::<Box<str>>()
            + self.bytes.len()
            + self.ends.len() * size_of::<(u32, bool)>()
    }
}

/// `None` if it is too long.
fn pack_item(item: &Item, bytes: &mut Vec<u8>) -> Option<()> {
    match item {
        Item::Null => bytes.push(NULL),
        Item::Number(number) => {
            bytes.push(NUMBER);
            bytes.extend_from_slice(&number.to_le_bytes());
        }
        Item::Text(text) => {
            bytes.extend_from_slice(&[TEXT, u8::try_from(text.len()).ok()?]);
            bytes.extend_from_slice(text.as_bytes());
        }
        Item::List(items) => {
            bytes.extend_from_slice(&[LIST, 0]);
            let start = bytes.len();
            for item in items {
                pack_item(item, bytes)?;
            }
            bytes[start - 1] = u8::try_from(bytes.len() - start).ok()?;
        }
    }
    Some(())
}

/// Takes the next value off the bytes. The outer `None` means that there is none, the inner one
/// that it is an object.
#[inline]
fn next_value<'a>(bytes: &mut &'a [u8]) -> Option<Option<Operand<'a>>> {
    let (kind, rest) = bytes.split_first()?;
    *bytes = rest;
    let mut short = || {
        let (len, rest) = bytes.split_first()?;
        let (value, rest) = rest.split_at_checked(usize::from(*len))?;
        *bytes = rest;
        Some(value)
    };
    Some(match *kind {
        NULL => Some(Operand::Null),
        NUMBER => {
            let (number, rest) = bytes.split_first_chunk()?;
            *bytes = rest;
            Some(Operand::Number(f64::from_le_bytes(*number)))
        }
        TEXT => Some(Operand::Text(short()?)),
        LIST => Some(Operand::Packed(Values(short()?))),
        _ => None,
    })
}

/// The items of a list.
#[derive(Clone, Copy)]
pub struct Values<'a>(&'a [u8]);

impl<'a> Iterator for Values<'a> {
    type Item = Operand<'a>;

    fn next(&mut self) -> Option<Operand<'a>> {
        next_value(&mut self.0).map(|value| value.unwrap_or(Operand::Null))
    }
}

pub struct Fields<'a>(&'a [u8]);

impl<'a> Iterator for Fields<'a> {
    type Item = (u8, Option<Operand<'a>>);

    fn next(&mut self) -> Option<Self::Item> {
        let (name, rest) = self.0.split_first()?;
        self.0 = rest;
        Some((*name, next_value(&mut self.0)?))
    }
}
