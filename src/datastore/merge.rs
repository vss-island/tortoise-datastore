//! Works out what merging a branch into its parent changes, or which changes a branch keeps
//! when it starts again from what its parent is now.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;

use super::branches::{Change, State};
use super::lsm::{next_record, Conflict, OnConflict};
use super::stored_index::{self, Stage, StoredIndex};
use super::Record;
use crate::error::DatastoreError;
use crate::Result;

/// What happens to each key that the branch changed. It is made from one moment of both
/// branches. For keys written after that, `recheck` brings it up to date.
pub struct MergePlan {
    on_conflict: OnConflict,
    steps: BTreeMap<String, Step>,
    /// The indexes of the parent.
    indexes: Arc<Vec<StoredIndex>>,
    /// What the steps change in them, except for the rechecked keys.
    in_indexes: Vec<Record>,
    rechecked: BTreeSet<String>,
}

enum Step {
    /// The parent has the value already or keeps its own.
    Nothing,
    Write(Record),
    Conflict(Conflict),
}

impl Step {
    fn record(&self) -> Option<&Record> {
        match self {
            Step::Write(record) => Some(record),
            _ => None,
        }
    }
}

impl MergePlan {
    /// Gives up with an error once `stop` is set.
    pub fn new(
        branch: &State,
        base: &State,
        parent: &State,
        on_conflict: OnConflict,
        stop: &AtomicBool,
    ) -> Result<MergePlan> {
        let mut plan = MergePlan {
            on_conflict,
            steps: BTreeMap::new(),
            indexes: parent.shared_indexes().clone(),
            in_indexes: Vec::new(),
            rechecked: BTreeSet::new(),
        };
        for change in branch.changes_since(base, Bound::Unbounded)? {
            check_stop(stop)?;
            plan.add(change?, parent)?;
        }
        plan.add_index_changes(None, parent, stop)?;
        // Writing them in order is faster, and that holds up other writes.
        (plan.in_indexes).sort_unstable_by(|a, b| a.key.cmp(&b.key));
        Ok(plan)
    }

    /// Works out what writing these keys changes in the indexes, or all keys without any.
    fn add_index_changes(
        &mut self,
        keys: Option<BTreeSet<String>>,
        parent: &State,
        stop: &AtomicBool,
    ) -> Result<()> {
        if self.indexes.is_empty() {
            return Ok(());
        }
        let records: Vec<&Record> = match &keys {
            Some(keys) => {
                let steps = keys.iter().filter_map(|key| self.steps.get(key));
                steps.filter_map(Step::record).collect()
            }
            None => self.steps.values().filter_map(Step::record).collect(),
        };
        let mut writes = Vec::with_capacity(records.len());
        for record in records {
            check_stop(stop)?;
            writes.push((parent.get(&record.key)?, record));
        }
        for changes in stored_index::changes(parent, &writes) {
            check_stop(stop)?;
            self.in_indexes.extend(changes?);
        }
        Ok(())
    }

    /// Has to be called after all calls of `recheck`, with the parent as it is now.
    pub fn update_indexes(&mut self, parent: &State) -> Result<()> {
        let never = AtomicBool::new(false);
        let rechecked = std::mem::take(&mut self.rechecked);
        let indexes = parent.shared_indexes();
        let is_building = |index: &StoredIndex| matches!(index.stage, Stage::Building(_));
        // What builds an index changes its records without writing to the keys that they are for.
        if !Arc::ptr_eq(&self.indexes, indexes) || indexes.iter().any(is_building) {
            self.indexes = indexes.clone();
            self.in_indexes.clear();
            return self.add_index_changes(None, parent, &never);
        }
        if rechecked.is_empty() {
            return Ok(());
        }
        self.in_indexes.retain(|entry| {
            !stored_index::key_of(&entry.key).is_some_and(|k| rechecked.contains(k))
        });
        self.add_index_changes(Some(rechecked), parent, &never)
    }

    fn add(&mut self, change: Change, parent: &State) -> Result<()> {
        let key = change.key.clone();
        let current = parent.value(&key)?;
        let conflicts = current != change.before && current != change.after;
        let step = match self.on_conflict {
            _ if current == change.after => Step::Nothing,
            OnConflict::UseParent if conflicts => Step::Nothing,
            OnConflict::Fail if conflicts => Step::Conflict(Conflict {
                key: change.key,
                base: change.before,
                branch: change.after,
                parent: current,
            }),
            _ => next_record(parent, change.key, change.after)?.map_or(Step::Nothing, Step::Write),
        };
        self.steps.insert(key, step);
        Ok(())
    }

    /// Whether the branch changed the key. A write to any other key of the parent makes no
    /// difference to the merge.
    pub fn has(&self, key: &str) -> bool {
        self.steps.contains_key(key)
    }

    /// Looks at a key again, because it was written in the branch or its parent.
    pub fn recheck(
        &mut self,
        key: String,
        branch: &State,
        base: &State,
        parent: &State,
    ) -> Result<()> {
        self.steps.remove(&key);
        let (before, after) = (base.value(&key)?, branch.value(&key)?);
        if before != after {
            let key = key.clone();
            self.add(Change { key, before, after }, parent)?;
        }
        self.rechecked.insert(key);
        Ok(())
    }

    /// The records to write to the parent, first those of the keys and then those of indexes. Or
    /// else the conflicts, if there are any.
    pub fn finish(self) -> std::result::Result<(Vec<Record>, Vec<Record>), Vec<Conflict>> {
        let mut records = Vec::new();
        let mut conflicts = Vec::new();
        for step in self.steps.into_values() {
            match step {
                Step::Nothing => {}
                Step::Write(record) => records.push(record),
                Step::Conflict(conflict) => conflicts.push(conflict),
            }
        }
        if conflicts.is_empty() {
            Ok((records, self.in_indexes))
        } else {
            Err(conflicts)
        }
    }
}

fn check_stop(stop: &AtomicBool) -> Result<()> {
    if stop.load(SeqCst) {
        return Err(DatastoreError::WriteFailed(
            "the store is closing".to_string(),
        ));
    }
    Ok(())
}
