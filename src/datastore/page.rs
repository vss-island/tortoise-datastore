use super::{Change, Conflict, Record};
use crate::Result;

/// The most a page holds, unless its first item alone is larger.
#[derive(Debug, Clone, Copy)]
pub struct PageLimit {
    pub items: usize,
    /// Counts keys and values.
    pub bytes: usize,
}

/// Part of a longer list, in key order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<T> {
    pub items: Vec<T>,
    /// The key that the next page starts with, or `None` if this is the last one.
    pub next: Option<String>,
}

pub trait Item {
    fn into_key(self) -> String;
    fn bytes(&self) -> usize;
}

impl Item for Record {
    fn into_key(self) -> String {
        self.key
    }

    fn bytes(&self) -> usize {
        self.key.len() + self.value.as_ref().map_or(0, String::len)
    }
}

impl Item for Change {
    fn into_key(self) -> String {
        self.key
    }

    fn bytes(&self) -> usize {
        let values = [&self.before, &self.after];
        self.key.len() + values.into_iter().flatten().map(String::len).sum::<usize>()
    }
}

impl Item for Conflict {
    fn into_key(self) -> String {
        self.key
    }

    fn bytes(&self) -> usize {
        let values = [&self.base, &self.branch, &self.parent];
        self.key.len() + values.into_iter().flatten().map(String::len).sum::<usize>()
    }
}

/// Reads no further than one item past the page.
pub fn first_page<T: Item>(
    list: impl Iterator<Item = Result<T>>,
    limit: PageLimit,
) -> Result<Page<T>> {
    let mut items = Vec::new();
    let mut bytes = 0;
    for item in list {
        let item = item?;
        bytes += item.bytes();
        if !items.is_empty() && (items.len() >= limit.items || bytes > limit.bytes) {
            let next = Some(item.into_key());
            return Ok(Page { items, next });
        }
        items.push(item);
    }
    Ok(Page { items, next: None })
}
