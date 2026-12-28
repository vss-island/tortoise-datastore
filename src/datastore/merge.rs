//! Works out what merging a branch into its parent changes, or which changes a branch keeps
//! when it starts again from what its parent is now.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use super::branches::{Change, State};
use super::lsm::{next_record, Conflict, OnConflict};
use super::Record;
use crate::error::DatastoreError;
use crate::Result;

/// What happens to each key that the branch changed. It is made from one moment of both
/// branches. For keys written after that, `recheck` brings it up to date.
pub struct MergePlan {
    on_conflict: OnConflict,
    steps: BTreeMap<String, Step>,
}

enum Step {
    /// The parent has the value already or keeps its own.
    Nothing,
    Write(Record),
    Conflict(Conflict),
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
        };
        for change in branch.changes_since(base, Bound::Unbounded)? {
            if stop.load(SeqCst) {
                return Err(DatastoreError::WriteFailed(
                    "the store is closing".to_string(),
                ));
            }
            plan.add(change?, parent)?;
        }
        Ok(plan)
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
            self.add(Change { key, before, after }, parent)?;
        }
        Ok(())
    }

    /// The records to write to the parent, or else the conflicts, if there are any.
    pub fn finish(self) -> std::result::Result<Vec<Record>, Vec<Conflict>> {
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
            Ok(records)
        } else {
            Err(conflicts)
        }
    }
}
