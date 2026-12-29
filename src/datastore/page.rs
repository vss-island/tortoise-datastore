use std::ops::Bound;

use super::{Change, Conflict, Record};
use crate::Result;

/// The most a page holds, unless its first item alone is larger.
#[derive(Debug, Clone, Copy)]
pub struct PageLimit {
    pub items: usize,
    /// Counts keys and values.
    pub bytes: usize,
}

impl PageLimit {
    /// Else a page of the largest values would take 4 GB of memory.
    pub const MAX: PageLimit = PageLimit {
        items: 1000,
        bytes: 4 * 1024 * 1024,
    };
    const DEFAULT_ITEMS: usize = 100;

    /// The limit for a client that asks for this many items. The error is for the client.
    pub fn for_client(items: Option<usize>) -> std::result::Result<PageLimit, String> {
        let items = items.unwrap_or(PageLimit::DEFAULT_ITEMS);
        if items == 0 || items > PageLimit::MAX.items {
            return Err(format!(
                "limit must be between 1 and {}",
                PageLimit::MAX.items
            ));
        }
        Ok(PageLimit {
            items,
            ..PageLimit::MAX
        })
    }
}

/// Part of a longer list, in key order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<T> {
    pub items: Vec<T>,
    /// The key that the next page starts with, or `None` if this is the last one.
    pub next: Option<String>,
}

impl<T> Page<T> {
    pub const EMPTY: Page<T> = Page {
        items: Vec::new(),
        next: None,
    };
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
        self.key.len() + self.value.as_ref().map_or(0, |value| value.len())
    }
}

impl Item for Change {
    fn into_key(self) -> String {
        self.key
    }

    fn bytes(&self) -> usize {
        let values = [&self.before, &self.after];
        self.key.len()
            + values
                .into_iter()
                .flatten()
                .map(|value| value.len())
                .sum::<usize>()
    }
}

impl Item for Conflict {
    fn into_key(self) -> String {
        self.key
    }

    fn bytes(&self) -> usize {
        let values = [&self.base, &self.branch, &self.parent];
        self.key.len()
            + values
                .into_iter()
                .flatten()
                .map(|value| value.len())
                .sum::<usize>()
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

/// The keys that start with `prefix` and are between `start`, inclusive, and `end`, exclusive.
pub fn key_range(
    prefix: Option<String>,
    start: Option<String>,
    end: Option<String>,
) -> (Bound<String>, Bound<String>) {
    let prefix = prefix.unwrap_or_default();
    // A prefix is the range from the prefix itself up to the first key past it, so it combines
    // with start and end by taking the narrower of each.
    let end = match (end, prefix_end(&prefix)) {
        (Some(end), Some(prefix_end)) => Some(end.min(prefix_end)),
        (end, prefix_end) => end.or(prefix_end),
    };
    let start = start.unwrap_or_default().max(prefix);
    (
        Bound::Included(start),
        end.map_or(Bound::Unbounded, Bound::Excluded),
    )
}

/// The smallest string greater than every string that starts with `prefix`, if there is one.
fn prefix_end(prefix: &str) -> Option<String> {
    let mut end = prefix.to_string();
    while let Some(last) = end.pop() {
        // `find_map` skips the surrogate range, which has no valid `char`.
        if let Some(next) = (last as u32 + 1..=char::MAX as u32).find_map(char::from_u32) {
            end.push(next);
            return Some(end);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_end_is_just_past_the_prefix() {
        assert_eq!(prefix_end("user:"), Some("user;".to_string()));
        assert_eq!(prefix_end("a\u{10FFFF}"), Some("b".to_string()));
        assert_eq!(prefix_end("\u{D7FF}"), Some("\u{E000}".to_string()));
        assert_eq!(prefix_end("\u{10FFFF}"), None);
        assert_eq!(prefix_end(""), None);
    }
}
