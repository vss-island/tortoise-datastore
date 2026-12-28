use crate::datastore::Record;
use crate::Result;
use std::cmp::Ordering;
use std::iter::Peekable;

/// Merges two sources that are each in key order, with at most one record per key.
///
/// A key found in both keeps the record with the higher timestamp, and `newer` wins a tie.
/// Delete markers are kept, so the caller must hide them after the last merge.
pub fn merge<N, O>(newer: N, older: O) -> Merge<N, O>
where
    N: Iterator<Item = Result<Record>>,
    O: Iterator<Item = Result<Record>>,
{
    Merge {
        newer: newer.peekable(),
        older: older.peekable(),
    }
}

pub struct Merge<N: Iterator, O: Iterator> {
    newer: Peekable<N>,
    older: Peekable<O>,
}

impl<N, O> Iterator for Merge<N, O>
where
    N: Iterator<Item = Result<Record>>,
    O: Iterator<Item = Result<Record>>,
{
    type Item = Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        let order = match (self.newer.peek(), self.older.peek()) {
            // Report an error as soon as it is seen, since the order is unknown past it.
            (Some(Err(_)), _) | (_, None) => Ordering::Less,
            (_, Some(Err(_))) | (None, _) => Ordering::Greater,
            (Some(Ok(newer)), Some(Ok(older))) => newer.key.cmp(&older.key),
        };
        match order {
            Ordering::Less => self.newer.next(),
            Ordering::Greater => self.older.next(),
            Ordering::Equal => match (self.newer.next()?, self.older.next()?) {
                (Ok(newer), Ok(older)) if older.timestamp > newer.timestamp => Some(Ok(older)),
                (newer, _) => Some(newer),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(key: &str, value: Option<&str>, timestamp: u128) -> Record {
        Record {
            key: key.to_string(),
            value: value.map(str::to_string),
            timestamp,
        }
    }

    fn merged(newer: Vec<Record>, older: Vec<Record>) -> Vec<Record> {
        merge(newer.into_iter().map(Ok), older.into_iter().map(Ok))
            .collect::<Result<_>>()
            .unwrap()
    }

    #[test]
    fn interleaves_in_key_order() {
        let a = record("a", Some("1"), 1);
        let b = record("b", Some("2"), 1);
        let c = record("c", Some("3"), 1);
        assert_eq!(
            merged(vec![b.clone()], vec![a.clone(), c.clone()]),
            vec![a, b, c]
        );
    }

    #[test]
    fn highest_timestamp_wins_even_from_the_older_source() {
        let late = record("k", Some("late arrival"), 1);
        let deleted = record("k", None, 2);
        assert_eq!(merged(vec![late], vec![deleted.clone()]), vec![deleted]);
    }

    #[test]
    fn newer_source_wins_a_tie() {
        let newer = record("k", None, 1);
        let older = record("k", Some("v"), 1);
        assert_eq!(merged(vec![newer.clone()], vec![older]), vec![newer]);
    }

    #[test]
    fn passes_errors_on() {
        let failed = || Err(std::io::Error::new(std::io::ErrorKind::Other, "disk").into());
        let result: Result<Vec<Record>> = merge(
            vec![Ok(record("a", Some("1"), 1))].into_iter(),
            vec![failed()].into_iter(),
        )
        .collect();
        assert!(result.is_err());
    }
}
