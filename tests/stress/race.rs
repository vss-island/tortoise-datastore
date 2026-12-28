//! Requests of one worker that overlap: a merge of many changes, while both of its branches are
//! written to, merged, dropped or made again.
//!
//! They must have the same effect, and get the same answers, as if they had run one after the
//! other in some order that fits the times at which they were sent and answered.

use std::collections::HashSet;
use std::thread;
use std::time::Instant;

use crate::api::{short, Answer, Ask, Failure};
use crate::model::{Merge, Model, MAIN};
use crate::resp::Client;
use crate::worker::Moment;

/// Makes the change in the model, and returns what the answer should be.
fn apply(ask: &Ask, model: &mut Model) -> Answer {
    match ask {
        Ask::Update {
            branch,
            conditions,
            changes,
        } => {
            let Some(branch) = model.branches.get_mut(branch) else {
                return Answer::NoBranch;
            };
            // Here, conditions are only that a key is missing.
            if conditions
                .iter()
                .any(|(key, _)| branch.values.get(key).is_some())
            {
                return Answer::Refused(Vec::new());
            }
            for (key, value) in changes {
                branch.values.set(key, value.clone());
            }
            Answer::Updated(Vec::new())
        }
        Ask::Merge { name, .. } | Ask::Drop { name } if name == MAIN => Answer::IsMain,
        Ask::Merge { name, .. } if !model.branches.contains_key(name) => Answer::NoBranch,
        Ask::Merge {
            name,
            on_conflict,
            refresh,
        } => match model.merge(name, *on_conflict, *refresh) {
            Merge::Done(count) => Answer::Merged(count),
            Merge::Conflicts(listed, total) => Answer::Conflicts(listed, total),
            Merge::NoParent => Answer::NoParent,
        },
        Ask::Drop { name } => match model.branches.remove(name) {
            Some(_) => Answer::Dropped,
            None => Answer::NoBranch,
        },
        Ask::Create { from, .. } if !model.branches.contains_key(from) => Answer::NoBranch,
        Ask::Create { name, .. } if model.branches.contains_key(name) => Answer::BranchExists,
        Ask::Create { name, from } => {
            model.create(name, from);
            Answer::Created
        }
        other => unreachable!("{other:?} is not used here"),
    }
}

/// Leaves out versions, which the model doesn't know.
fn fits(found: &Answer, expected: &Answer) -> bool {
    match (found, expected) {
        (Answer::Updated(_), Answer::Updated(_)) | (Answer::Refused(_), Answer::Refused(_)) => true,
        (found, expected) => found == expected,
    }
}

/// A step that was sent, unless that failed for sure.
pub struct Sent {
    ask: Ask,
    from: Instant,
    /// `None` if it is unknown whether the step had an effect.
    answer: Option<(Instant, Answer)>,
}

impl Sent {
    fn describe(&self) -> String {
        let answer = self.answer.as_ref().map(|(_, answer)| answer);
        format!("{} -> {}", short(&self.ask, 300), short(&answer, 100))
    }
}

pub struct Raced {
    lanes: Vec<Vec<Sent>>,
    /// Whether a request failed, so the server must have been stopped.
    pub lost: bool,
}

/// Sends the steps of each lane one after the other, and the lanes at the same time.
pub fn run(address: &str, lanes: Vec<Vec<Ask>>) -> Raced {
    let threads: Vec<_> = lanes
        .into_iter()
        .map(|steps| {
            let mut client = Client::new(address);
            thread::spawn(move || {
                let mut all = Vec::new();
                for ask in steps {
                    let from = Instant::now();
                    let answer = match client.ask(&ask) {
                        Ok(answer) => Some((Instant::now(), answer)),
                        Err(Failure::NotSent) => return (all, true),
                        Err(Failure::Unknown) => None,
                    };
                    let lost = answer.is_none();
                    all.push(Sent { ask, from, answer });
                    if lost {
                        return (all, true);
                    }
                }
                (all, false)
            })
        })
        .collect();
    let mut raced = Raced {
        lanes: Vec::new(),
        lost: false,
    };
    for thread in threads {
        let (sent, lost) = thread.join().unwrap();
        raced.lanes.push(sent);
        raced.lost |= lost;
    }
    raced
}

/// The states that explain the answers.
pub struct Explained {
    /// After some of the requests, but not all that were answered.
    pub between: Vec<Moment>,
    pub after: Vec<Moment>,
}

impl Raced {
    pub fn describe(&self) -> Vec<String> {
        let lanes = self.lanes.iter().enumerate();
        lanes
            .flat_map(|(lane, sent)| {
                let lines = sent.iter();
                lines.map(move |sent| format!("at once, {lane}: {}", sent.describe()))
            })
            .collect()
    }

    /// Tries every order that is possible.
    pub fn explain(&self, before: &Model, started: Instant) -> Explained {
        let mut found = Explained {
            between: Vec::new(),
            after: Vec::new(),
        };
        let mut seen = HashSet::new();
        let mut open = vec![(vec![0; self.lanes.len()], before.clone())];
        while let Some((done, model)) = open.pop() {
            if !seen.insert((done.clone(), model.fingerprint())) {
                continue;
            }
            let rest = || {
                self.lanes
                    .iter()
                    .zip(&done)
                    .map(|(lane, done)| &lane[*done..])
            };
            // Those that were answered before others were sent come first.
            let first_answer = rest()
                .filter_map(|rest| Some(rest.first()?.answer.as_ref()?.0))
                .min();
            for (lane, rest) in rest().enumerate() {
                let Some(next) = rest.first() else {
                    continue;
                };
                if first_answer.is_some_and(|answer| answer < next.from) {
                    continue;
                }
                let mut model = model.clone();
                let expected = apply(&next.ask, &mut model);
                let found = next.answer.as_ref();
                if found.is_some_and(|(_, found)| !fits(found, &expected)) {
                    continue;
                }
                let mut done = done.clone();
                done[lane] += 1;
                open.push((done, model));
            }
            let complete = rest().flatten().all(|sent| sent.answer.is_none());
            // It can't begin before the last of its requests was sent, and it is over when one of
            // the others is answered.
            let sent = self.lanes.iter().zip(&done);
            let sent = sent.filter_map(|(lane, done)| Some(lane[..*done].last()?.from));
            let moment = Moment {
                model,
                from: sent.max().unwrap_or(started),
                until: first_answer,
                is_pending: false,
            };
            match complete {
                true => found.after.push(moment),
                false => found.between.push(moment),
            }
        }
        found
    }
}
