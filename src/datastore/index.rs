use crate::datastore::Record;
use crossbeam_skiplist::map::Entry;
use crossbeam_skiplist::SkipMap;

use super::MemTable;
use std::ops::Bound;

pub struct Index {
    lookup: SkipMap<String, Record>,
}

impl Index {
    pub fn new(lookup: SkipMap<String, Record>) -> Self {
        Self { lookup }
    }
    pub fn get(&self, key: String) -> Option<Entry<'_, String, Record>> {
        self.lookup.get(&key)
    }

    pub fn set(&self, entry: Record) {
        let existing_record = self.get(entry.key.clone());
        if let Some(record) = existing_record {
            if entry.timestamp < record.value().timestamp {
                return;
            }
        }
        self.lookup.insert(entry.key.clone(), entry);
    }

    /// Records between the bounds in key order, including delete markers.
    pub fn range(
        &self,
        start: Bound<String>,
        end: Bound<String>,
    ) -> impl Iterator<Item = Record> + '_ {
        self.lookup
            .range((start, end))
            .map(|entry| entry.value().clone())
    }

    pub fn len(&self) -> usize {
        self.lookup.len()
    }

    pub fn read_memtable(&self, memtable: MemTable) {
        for record in memtable.entries() {
            self.set(record);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(key: &str, value: &str, timestamp: u128) -> Record {
        Record {
            key: key.to_string(),
            value: Some(value.to_string()),
            timestamp,
        }
    }

    #[test]
    fn stores_and_reads_back_records() {
        let index = Index::new(SkipMap::new());
        for i in 0..2000 {
            index.set(record(&format!("k{}", i), "v", 1));
        }
        assert_eq!(index.len(), 2000);
        assert_eq!(
            index
                .get("k1999".to_string())
                .unwrap()
                .value()
                .value
                .as_deref(),
            Some("v")
        );
        assert!(index.get("missing".to_string()).is_none());
    }

    #[test]
    fn ignores_older_records() {
        let index = Index::new(SkipMap::new());
        index.set(record("k", "new", 2));
        index.set(record("k", "old", 1));
        assert_eq!(
            index.get("k".to_string()).unwrap().value().value.as_deref(),
            Some("new")
        );
    }
}
