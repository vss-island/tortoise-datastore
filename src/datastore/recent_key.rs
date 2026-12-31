//! The keys of recent records, as the map of them needs them.
//!
//! That map is copied in parts all the time, because reads and branches keep using earlier states
//! of it. So a key has to be quick to copy and to compare: most fit in here, without anything
//! elsewhere in memory to count or to look at.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::sync::Arc;

/// With this, a key takes up 32 bytes.
const MAX_INLINE: usize = 30;

/// Sorts like the text, because UTF-8 does.
#[derive(Clone)]
pub enum RecentKey {
    Inline(u8, [u8; MAX_INLINE]),
    Shared(Arc<str>),
}

impl RecentKey {
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            RecentKey::Inline(len, bytes) => &bytes[..usize::from(*len)],
            RecentKey::Shared(key) => key.as_bytes(),
        }
    }
}

impl From<&str> for RecentKey {
    fn from(key: &str) -> RecentKey {
        if key.len() > MAX_INLINE {
            return RecentKey::Shared(key.into());
        }
        let mut bytes = [0; MAX_INLINE];
        bytes[..key.len()].copy_from_slice(key.as_bytes());
        RecentKey::Inline(key.len() as u8, bytes)
    }
}

impl Borrow<[u8]> for RecentKey {
    fn borrow(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl Ord for RecentKey {
    fn cmp(&self, other: &RecentKey) -> Ordering {
        self.as_bytes().cmp(other.as_bytes())
    }
}

impl PartialOrd for RecentKey {
    fn partial_cmp(&self, other: &RecentKey) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for RecentKey {
    fn eq(&self, other: &RecentKey) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for RecentKey {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_of_all_lengths_sort_like_their_text() {
        assert_eq!(size_of::<RecentKey>(), 32);
        let mut texts = vec![String::new(), "\0".into(), "b".into(), "é".into()];
        for len in [MAX_INLINE - 1, MAX_INLINE, MAX_INLINE + 1, 1000] {
            for last in ["", "\0", "a", "é", "\u{10ffff}"] {
                texts.push("a".repeat(len.saturating_sub(last.len())) + last);
            }
        }
        for one in &texts {
            let key = RecentKey::from(one.as_str());
            assert_eq!(key.as_bytes(), one.as_bytes());
            for other in &texts {
                let other_key = RecentKey::from(other.as_str());
                assert_eq!(key.cmp(&other_key), one.cmp(other));
                assert_eq!(key == other_key, one == other);
            }
        }
    }
}
