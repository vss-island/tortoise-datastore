//! A second server that follows the first one. It may be a little behind, but only ever shows
//! what the first one had, and takes over again and again.

use std::fs;
use std::io;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rand::{rngs::StdRng, Rng, SeedableRng};

use crate::api::{Answer, Ask};
use crate::check::{Accounts, Problem};
use crate::model::MAIN;
use crate::resp::Client;
use crate::server::{self, Server};
use crate::worker::{common_moment, History, Moment};
use crate::{check_backup, settled, Shared, Totals};

/// The key in main that shows how far the copy is.
const MARK: &str = "copy/mark";
/// Far more than it takes to send everything.
const CATCHING_UP_TAKES: Duration = Duration::from_secs(120);
/// The server promises to pass on all writes before it stops, unless that takes 8 seconds.
const PROMISED: Duration = Duration::from_secs(7);

type Connections = Arc<Mutex<Vec<TcpStream>>>;

/// Passes everything on to the current server, whose address changes, until it is cut.
struct Line {
    address: String,
    open: Connections,
}

impl Line {
    fn new(shared: Arc<Shared>) -> io::Result<Line> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = format!("tortoise://{}", listener.local_addr()?);
        let open = Connections::default();
        let all = open.clone();
        thread::spawn(move || {
            for copy in listener.incoming().flatten() {
                let address = shared.current.lock().unwrap().1.clone();
                // If there is no server, this closes the connection of the copy too.
                let _ = TcpStream::connect(address).and_then(|leader| join(copy, leader, &all));
            }
        });
        Ok(Line { address, open })
    }

    fn cut(&self) {
        for stream in self.open.lock().unwrap().drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
}

fn join(copy: TcpStream, leader: TcpStream, open: &Connections) -> io::Result<()> {
    let _ = (copy.set_nodelay(true), leader.set_nodelay(true));
    let mut open = open.lock().unwrap();
    open.clear();
    open.extend([copy.try_clone()?, leader.try_clone()?]);
    for (mut from, mut to) in [(copy.try_clone()?, leader.try_clone()?), (leader, copy)] {
        thread::spawn(move || {
            let how = match io::copy(&mut from, &mut to) {
                Ok(_) => Shutdown::Write,
                Err(_) => Shutdown::Both,
            };
            let _ = (
                to.shutdown(how),
                how == Shutdown::Both && from.shutdown(how).is_ok(),
            );
        });
    }
    Ok(())
}

pub struct LiveCopy {
    server: Server,
    data: PathBuf,
    backups: PathBuf,
    line: Line,
    totals: Totals,
    /// Whether it has ever had everything. Before that it shows what it has so far.
    is_complete: bool,
    marks: u64,
    /// The most transfers that it has shown.
    transfers: u64,
}

impl LiveCopy {
    pub fn start(folder: &Path, shared: Arc<Shared>) -> Result<LiveCopy, String> {
        let (data, backups) = (folder.join("copy"), folder.join("copy-backups"));
        let line = Line::new(shared).map_err(|e| e.to_string())?;
        Ok(LiveCopy {
            server: Server::follow(&data, &backups, &line.address)?,
            data,
            backups,
            line,
            totals: Totals::default(),
            is_complete: false,
            marks: 0,
            transfers: 0,
        })
    }

    pub fn is_complete(&self) -> bool {
        self.is_complete
    }

    /// Returns once the copy has everything that was confirmed before this began.
    fn catch_up(&mut self, shared: &Shared) -> Result<(), String> {
        self.marks += 1;
        let mark = self.marks.to_string();
        let set = Ask::Set {
            branch: MAIN.to_string(),
            key: MARK.into(),
            value: Some(mark.as_str().into()),
            condition: None,
        };
        loop {
            let (_, address) = shared.wait_for_server(0)?;
            match Client::new(address).ask(&set) {
                Ok(Answer::Set(Some(_))) => break,
                Ok(other) => return Err(format!("{set:?} got {other:?}")),
                Err(_) => thread::sleep(Duration::from_millis(10)),
            }
        }
        let get = Ask::Get {
            branch: MAIN.to_string(),
            key: MARK.into(),
        };
        let mut client = Client::new(&self.server.address);
        let mut since = (0, Instant::now());
        loop {
            let (generation, _) = shared.wait_for_server(0)?;
            if generation != since.0 {
                since = (generation, Instant::now());
            }
            match client.ask(&get) {
                Ok(Answer::Value(value, _)) if value[..] == *mark.as_bytes() => break,
                Ok(Answer::Value(..) | Answer::NoKey) => {}
                other => {
                    let ended = self.server.ended();
                    return Err(format!(
                        "{get:?} to the copy got {other:?}, ended: {ended:?}"
                    ));
                }
            }
            if since.1.elapsed() > CATCHING_UP_TAKES {
                return Err(format!("the copy did not get mark {mark}"));
            }
            thread::sleep(Duration::from_millis(3));
        }
        self.is_complete = true;
        Ok(())
    }

    /// The shared accounts always add up, and the copy never goes back.
    fn check_accounts(&mut self, shared: &Shared, at_least: u64) -> Result<(), String> {
        let mut client = Client::new(&self.server.address);
        let accounts = Accounts::read(&mut client, MAIN, shared.config.workers);
        let total = accounts.map_err(described)?.total();
        let at_least = at_least.max(self.transfers);
        if total < at_least {
            return Err(format!("{total} transfers, after {at_least}"));
        }
        self.transfers = total;
        Ok(())
    }

    fn end(&mut self, by_force: bool) -> Result<(), String> {
        self.totals.add(&self.server)?;
        match by_force {
            true => self.server.kill(),
            false => self.server.stop()?,
        }
        self.totals.add_log(&self.server)
    }

    fn restart(&mut self, rng: &mut StdRng) -> Result<(), String> {
        self.end(rng.gen_bool(0.7))?;
        if rng.gen_bool(0.3) {
            let after = Duration::from_millis(rng.gen_range(0..200));
            Server::interrupt_start(&self.data, after, Some(&self.line.address))?;
        }
        self.server = Server::follow(&self.data, &self.backups, &self.line.address)?;
        Ok(())
    }

    /// Makes backups of the copy, with all states that they may show.
    fn back_up(
        &mut self,
        shared: &Shared,
        histories: &[History],
        rng: &mut StdRng,
    ) -> Result<Backups, String> {
        shared.watchers.fetch_add(1, SeqCst);
        let earliest = Instant::now();
        let seen = shared.transfers();
        self.catch_up(shared)?;
        self.check_accounts(shared, seen)?;
        let mut made = Vec::new();
        for _ in 0..rng.gen_range(1..=2) {
            thread::sleep(Duration::from_millis(rng.gen_range(0..200)));
            match Client::new(&self.server.address).ask(&Ask::Backup) {
                Ok(Answer::Backup(name)) => made.push((self.backups.join(name), Instant::now())),
                other => return Err(format!("making a backup got {other:?}")),
            }
        }
        let states = settled(shared, histories, || true);
        shared.watchers.fetch_sub(1, SeqCst);
        Ok(Backups {
            made,
            states,
            earliest,
        })
    }

    /// Ends the server and lets the copy be the server from now on. Without `by_force`, nothing
    /// that was confirmed may be missing. Else the last changes may be, but the same for all.
    /// Returns false if the server took too long to stop, so that it has to start again itself.
    pub fn take_over(
        &mut self,
        shared: &Shared,
        server: &mut Server,
        data: &mut PathBuf,
        backups: &PathBuf,
        by_force: bool,
        rng: &mut StdRng,
    ) -> Result<bool, String> {
        shared.watchers.fetch_add(1, SeqCst);
        let from = Instant::now();
        self.catch_up(shared)?;
        if by_force {
            thread::sleep(Duration::from_millis(rng.gen_range(0..1000)));
            server.kill();
        } else {
            let started = Instant::now();
            server.stop()?;
            if started.elapsed() > PROMISED {
                shared.watchers.fetch_sub(1, SeqCst);
                return Ok(false);
            }
        }
        let ended = Instant::now();
        server::check(data)?;
        self.end(rng.gen())?;
        server::check(&self.data)?;
        if rng.gen_bool(0.3) && Server::follow(data, backups, &self.line.address).is_ok() {
            return Err("a server with data of its own became a copy".to_string());
        }
        std::mem::swap(data, &mut self.data);
        fs::remove_dir_all(&self.data).map_err(|e| e.to_string())?;
        *server = Server::start(data, Some(backups))?;
        if by_force {
            let mut client = Client::new(&server.address);
            let accounts = Accounts::read(&mut client, MAIN, shared.config.workers);
            shared.go_back(accounts.map_err(described)?.total());
        }
        shared.announce(&server.address);
        (self.is_complete, self.transfers) = (false, 0);
        self.server = Server::follow(&self.data, &self.backups, &self.line.address)?;
        if by_force {
            let found = shared.wait_for_reports()?;
            if common_moment(&found, from, ended).is_none() {
                return Err("it mixes different moments, or lost too much".to_string());
            }
        }
        shared.watchers.fetch_sub(1, SeqCst);
        shared.takeovers.fetch_add(1, SeqCst);
        Ok(true)
    }
}

struct Backups {
    /// Each with when it was complete.
    made: Vec<(PathBuf, Instant)>,
    states: Vec<Vec<Moment>>,
    /// The copy had caught up with what was confirmed by then.
    earliest: Instant,
}

impl Backups {
    /// Each has to show one moment, in the right order.
    fn check(self, shared: &Shared) -> Result<(), String> {
        let mut earliest = self.earliest;
        for (backup, ended) in self.made {
            if shared.failed() {
                break;
            }
            server::check(&backup)?;
            earliest = check_backup(&backup, self.states.clone(), earliest, ended)
                .map_err(|e| format!("its backup {}: {e}", backup.display()))?;
            fs::remove_dir_all(&backup).map_err(|e| e.to_string())?;
            shared.copy_checks.fetch_add(1, SeqCst);
        }
        Ok(())
    }
}

fn described(problem: Problem) -> String {
    match problem {
        Problem::Wrong(reason) => reason,
        Problem::Lost(failure) => format!("lost it: {failure:?}"),
    }
}

/// Checks the copy, kills it, and cuts its connection, until the end of the test.
pub fn run(shared: &Shared, copy: &Mutex<LiveCopy>, histories: &[History]) -> Result<(), String> {
    let mut rng = StdRng::seed_from_u64(shared.config.seed.wrapping_add(3_000_000));
    while !shared.finished.load(SeqCst) {
        thread::sleep(Duration::from_millis(rng.gen_range(0..600)));
        let mut copy = copy.lock().unwrap();
        if copy.is_complete {
            copy.check_accounts(shared, 0)?;
        }
        match rng.gen_range(0..10) {
            0..=2 => copy.restart(&mut rng)?,
            3..=4 => copy.line.cut(),
            _ => {
                let backups = copy.back_up(shared, histories, &mut rng)?;
                // This takes longer, and the copy can take over meanwhile.
                drop(copy);
                backups.check(shared)?;
            }
        }
    }
    Ok(())
}

/// Once nothing changes any more, the copy has to become the same.
pub fn check_end(
    shared: &Shared,
    copy: &mut LiveCopy,
    histories: &[History],
) -> Result<(), String> {
    let mut rng = StdRng::seed_from_u64(shared.config.seed);
    for history in histories {
        let mut history = history.lock().unwrap();
        let old = history.len() - 1;
        history.drain(..old);
    }
    copy.back_up(shared, histories, &mut rng)?.check(shared)?;
    copy.end(false)?;
    server::check(&copy.data)
}
