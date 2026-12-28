//! Reads everything a worker owns and compares it with what the worker expects.

use std::collections::BTreeMap;

use crate::api::{short, Answer, Ask, Failure, Item};
use crate::model::{changes, hash_of, Bytes, Change, Model, Text, MAIN};
use crate::resp::Client;

/// Keys that all workers change, and their prefix.
pub const SHARED: &str = "shared/";

#[derive(Debug)]
pub enum Problem {
    Lost(Failure),
    Wrong(String),
}

impl From<Failure> for Problem {
    fn from(failure: Failure) -> Problem {
        Problem::Lost(failure)
    }
}

impl From<String> for Problem {
    fn from(reason: String) -> Problem {
        Problem::Wrong(reason)
    }
}

pub fn prefix_of(worker: usize) -> String {
    format!("w{worker:02}/")
}

/// All branches of the worker start with this. The one for transfers is extra.
pub fn branches_of(worker: usize) -> String {
    format!("w{worker:02}-")
}

pub fn transfer_branch(worker: usize) -> String {
    format!("w{worker:02}-transfer")
}

/// Reads pages until the last one.
fn read_all<T>(
    client: &mut Client,
    mut ask: impl FnMut(Option<Text>) -> Ask,
    page: impl Fn(Answer) -> Result<(Vec<T>, Option<Text>), Answer>,
) -> Result<Vec<T>, Problem> {
    let mut all = Vec::new();
    let mut start = None;
    loop {
        let ask = ask(start);
        let (items, next) = page(client.ask(&ask)?)
            .map_err(|answer| format!("{ask:?} got {}", short(&answer, 300)))?;
        all.extend(items);
        match next {
            Some(_) => start = next,
            None => return Ok(all),
        }
    }
}

fn read_keys(client: &mut Client, branch: &str, prefix: &str) -> Result<Vec<Item>, Problem> {
    let ask = |start| Ask::Scan {
        branch: branch.to_string(),
        prefix: prefix.to_string(),
        start,
        end: None,
        limit: 1000,
    };
    read_all(client, ask, |answer| match answer {
        Answer::Keys(items, next) => Ok((items, next)),
        other => Err(other),
    })
}

fn read_changes(client: &mut Client, branch: &str) -> Result<Vec<Change>, Problem> {
    let ask = |start| Ask::Changes {
        branch: branch.to_string(),
        start,
        limit: 1000,
    };
    read_all(client, ask, |answer| match answer {
        Answer::Changes(items, next) => Ok((items, next)),
        other => Err(other),
    })
}

/// The shared accounts. Each transfer moves an amount between two of them, adds 1 to the count
/// of both and to the count of the worker, all at once. So a lost or half-made transfer shows.
pub struct Accounts {
    pub accounts: Vec<(Item, i64, u64)>,
    /// The number of transfers of each worker.
    pub transfers: Vec<(Item, u64)>,
    pub text: Text,
}

impl Accounts {
    pub fn read(client: &mut Client, branch: &str) -> Result<Accounts, Problem> {
        let items = read_keys(client, branch, SHARED)?;
        let mut text = String::new();
        let (mut accounts, mut transfers) = (Vec::new(), Vec::new());
        for item in items {
            text.push_str(&format!("{}={:?}@{}\n", item.key, item.value, item.version));
            let value = String::from_utf8_lossy(&item.value).into_owned();
            let mut numbers = value.split(' ').map(|n| n.parse::<i64>().unwrap_or(-1));
            let mut number = || numbers.next().unwrap_or(-1);
            if item.key.contains("/account-") {
                let (balance, count) = (number(), number());
                accounts.push((item, balance, count as u64));
            } else {
                let count = number() as u64;
                transfers.push((item, count));
            }
        }
        let all = Accounts {
            accounts,
            transfers,
            text: text.into(),
        };
        let balance: i64 = all.accounts.iter().map(|(_, balance, _)| balance).sum();
        let counted: u64 = all.accounts.iter().map(|(_, _, count)| count).sum();
        if balance != 0 || counted != 2 * all.total() || all.transfers.is_empty() {
            let text = &all.text;
            let wrong = format!("the shared accounts in {branch} don't add up:\n{text}");
            return Err(wrong.into());
        }
        Ok(all)
    }

    pub fn total(&self) -> u64 {
        self.transfers.iter().map(|(_, count)| count).sum()
    }
}

/// Returns those of the possible states that the server is in. It is an error if there are
/// none. Only one worker's part has to stand still meanwhile.
pub fn matching(
    client: &mut Client,
    worker: usize,
    mut possible: Vec<Model>,
) -> Result<Vec<Model>, Problem> {
    let mut branches = match client.ask(&Ask::Branches)? {
        Answer::Branches(branches) => branches,
        other => return Err(format!("the list of branches is {}", short(&other, 300)).into()),
    };
    branches.retain(|name, _| {
        let mine = name.starts_with(&branches_of(worker)) && *name != transfer_branch(worker);
        mine || name == MAIN
    });
    keep(&mut possible, |model| {
        let expected = model.list();
        if expected == branches {
            return Ok(());
        }
        Err(format!("branches are {branches:?}, expected {expected:?}"))
    })?;

    for name in branches.keys() {
        let items = read_keys(client, name, &prefix_of(worker))?;
        let hash = items.iter().fold(0u64, |sum, item| {
            sum.wrapping_add(hash_of(&item.key, &item.value))
        });
        // Else this would take long for the many states during a backup.
        let few = possible.len() <= 100;
        keep(&mut possible, |model| {
            let values = &mut model.branches[name].values;
            if values.hash() != hash {
                return Err(format!("in {name}, {}", difference(values, &items)));
            }
            if few {
                for item in &items {
                    values
                        .check_version(&item.key, Some(&item.version))
                        .map_err(|e| format!("in {name}, {e}"))?;
                }
            }
            Ok(())
        })?;

        let shared = Accounts::read(client, name)?;
        let transfers = shared.transfers[worker].1;
        keep(&mut possible, |model| {
            let made = model.transfers;
            let branch = &mut model.branches[name];
            let expected = if name == MAIN { made } else { branch.transfers };
            if transfers != expected {
                return Err(format!(
                    "{name} has {transfers} transfers by this worker, expected {expected}"
                ));
            }
            if name != MAIN {
                let known = branch.shared.get_or_insert_with(|| shared.text.clone());
                if *known != shared.text {
                    let text = &shared.text;
                    return Err(format!(
                        "shared keys changed in {name}, from\n{known}to\n{text}"
                    ));
                }
            }
            Ok(())
        })?;
    }
    for name in branches.keys().filter(|name| *name != MAIN) {
        let found = read_changes(client, name)?;
        keep(&mut possible, |model| {
            let branch = &model.branches[name];
            let expected = changes(&branch.base, &branch.values);
            if found == expected {
                return Ok(());
            }
            let (count, wanted) = (found.len(), expected.len());
            let first = found.iter().zip(&expected).find(|(a, b)| a != b);
            Err(format!(
                "{name} lists {count} changes, expected {wanted}. First difference: {}",
                short(&first, 300)
            ))
        })?;
    }
    Ok(possible)
}

fn keep(
    possible: &mut Vec<Model>,
    mut check: impl FnMut(&mut Model) -> Result<(), String>,
) -> Result<(), String> {
    let mut reasons = Vec::new();
    possible.retain_mut(|model| check(model).map_err(|e| reasons.push(e)).is_ok());
    if possible.is_empty() {
        let count = reasons.len();
        // The first is the state before the last request.
        reasons.truncate(2);
        let reasons = reasons.join("\nor: ");
        return Err(format!("none of {count} possible states: {reasons}"));
    }
    Ok(())
}

fn difference(expected: &crate::model::Values, found: &[Item]) -> String {
    let found: BTreeMap<&str, &Bytes> = found.iter().map(|i| (&*i.key, &i.value)).collect();
    let wanted: BTreeMap<&str, &Bytes> = expected.iter().map(|(k, h)| (&**k, &h.value)).collect();
    let mut keys: Vec<_> = found.keys().chain(wanted.keys()).collect();
    keys.sort();
    keys.dedup();
    let different: Vec<_> = keys
        .into_iter()
        .filter(|key| found.get(*key) != wanted.get(*key))
        .collect();
    let shown: Vec<_> = different
        .iter()
        .take(5)
        .map(|key| {
            let (found, wanted) = (found.get(*key), wanted.get(*key));
            let (found, wanted) = (short(&found, 80), short(&wanted, 80));
            format!("{key:?} is {found}, expected {wanted}")
        })
        .collect();
    format!("{} keys differ: {}", different.len(), shown.join("; "))
}
