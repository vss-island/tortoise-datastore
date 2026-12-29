//! Reads everything a worker owns and compares it with what the worker expects.

use std::collections::{BTreeMap, HashMap};

use crate::api::{short, Answer, Ask, Failure, Item};
use crate::model::{changes, hash_of, Bytes, Change, Model, Text, Values, MAIN};
use crate::resp::Client;
use crate::vectors::shown_change;

/// Keys that all workers change, and their prefix.
pub const SHARED: &str = "shared/";
const ACCOUNTS: usize = 16;

fn account(number: usize) -> Text {
    format!("{SHARED}account-{number:02}").into()
}

/// The key that counts the transfers of a worker.
fn transfers_of(worker: usize) -> Text {
    format!("{SHARED}transfers-{worker:02}").into()
}

/// Accounts that add up to 0, and a count of transfers for each worker.
pub fn first_accounts(workers: usize) -> Vec<(Text, Option<Bytes>)> {
    let accounts = (0..ACCOUNTS).map(|i| (account(i), Some("0 0 none".into())));
    let counts = (0..workers).map(|i| (transfers_of(i), Some("0".into())));
    accounts.chain(counts).collect()
}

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

/// One that expires soon, so that nobody can tell what is in it at a certain moment.
pub fn expiring_branch(worker: usize) -> String {
    format!("w{worker:02}-expiring")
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
    let mut start: Option<Text> = None;
    loop {
        let ask = ask(start.clone());
        let (items, next) = page(client.ask(&ask)?)
            .map_err(|answer| format!("{ask:?} got {}", short(&answer, 300)))?;
        all.extend(items);
        match next {
            None => return Ok(all),
            // Else this would never end.
            Some(_) if next <= start => {
                return Err(format!("{ask:?} says that the next page starts at {next:?}").into())
            }
            Some(_) => start = next,
        }
    }
}

fn read_keys(client: &mut Client, branch: &str, prefix: &str) -> Result<Vec<Item>, Problem> {
    let ask = |start| Ask::Scan {
        branch: branch.to_string(),
        prefix: prefix.to_string(),
        start,
        end: None,
        text: None,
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
    pub fn read(client: &mut Client, branch: &str, workers: usize) -> Result<Accounts, Problem> {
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
        let accounts = all.accounts.iter().map(|(item, _, _)| &item.key);
        let transfers = all.transfers.iter().map(|(item, _)| &item.key);
        let complete = accounts.eq(&(0..ACCOUNTS).map(account).collect::<Vec<_>>())
            && transfers.eq(&(0..workers).map(transfers_of).collect::<Vec<_>>());
        let balance: i64 = all.accounts.iter().map(|(_, balance, _)| balance).sum();
        let counted: u64 = all.accounts.iter().map(|(_, _, count)| count).sum();
        if !complete || balance != 0 || counted != 2 * all.total() {
            let text = &all.text;
            let wrong =
                format!("the shared accounts in {branch} are incomplete or don't add up:\n{text}");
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
    workers: usize,
    mut possible: Vec<Model>,
) -> Result<Vec<Model>, Problem> {
    let mut branches = match client.ask(&Ask::Branches)? {
        Answer::Branches(branches) => branches,
        other => return Err(format!("the list of branches is {}", short(&other, 300)).into()),
    };
    branches.retain(|name, _| {
        // Those are compared elsewhere.
        let others = [transfer_branch(worker), expiring_branch(worker)];
        let mine = name.starts_with(&branches_of(worker)) && !others.contains(name);
        mine || name == MAIN
    });
    let parents = branches
        .iter()
        .map(|(name, (parent, _))| (name.clone(), parent.clone()));
    let parents: BTreeMap<_, _> = parents.collect();
    keep(&mut possible, |model| {
        let expected = model.list();
        if expected != parents {
            return Err(format!("branches are {parents:?}, expected {expected:?}"));
        }
        for (name, (_, found)) in &branches {
            let expires = &mut model.branches[name].expires;
            let fits = match (*expires, *found) {
                (Some((first, last)), Some(at)) => (first..=last).contains(&at),
                (expected, found) => expected.is_none() && found.is_none(),
            };
            if !fits {
                return Err(format!("{name} expires at {found:?}, expected {expires:?}"));
            }
            *expires = found.map(|at| (at, at));
        }
        Ok(())
    })?;

    // Sets of vectors. The server alone chooses some of the numbers in these.
    let mut reserved = BTreeMap::new();
    for name in branches.keys() {
        let mine = prefix_of(worker);
        let mut items = read_keys(client, name, &format!("\0s{mine}"))?;
        items.extend(read_keys(client, name, &format!("\0v{mine}"))?);
        reserved.insert(name.clone(), items);
    }
    keep(&mut possible, |model| model.learn(&reserved))?;

    for (name, mut items) in reserved {
        let name = &name;
        items.extend(read_keys(client, name, &prefix_of(worker))?);
        let hash = items.iter().fold(0u64, |sum, item| {
            sum.wrapping_add(hash_of(&item.key, &item.value))
        });
        keep(&mut possible, |model| {
            let values = &model.branches[name].values;
            if values.hash() != hash {
                return Err(format!("in {name}, {}", difference(values, &items)));
            }
            Ok(())
        })?;
        // During a backup there are many states, but most of them know the same about a branch.
        let mut checked: HashMap<u64, Result<Values, String>> = HashMap::new();
        keep(&mut possible, |model| {
            let values = &mut model.branches[name].values;
            let result = checked.entry(values.versions()).or_insert_with(|| {
                let mut values = values.clone();
                for item in &items {
                    values
                        .check_version(&item.key, Some(&item.version))
                        .map_err(|e| format!("in {name}, {e}"))?;
                }
                Ok(values)
            });
            *values = result.clone()?;
            Ok(())
        })?;

        let shared = Accounts::read(client, name, workers)?;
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
            let expected = changes(&branch.base, &branch.values).into_iter();
            let expected: Vec<_> = expected.map(shown_change).collect();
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

fn difference(expected: &Values, found: &[Item]) -> String {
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
