//! Starts, stops and kills the real server.

use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::api::short;

pub struct Server {
    process: Child,
    /// For Redis clients.
    pub address: String,
    /// For HTTP, which has the metrics.
    http_address: String,
    /// Warnings and errors that it logged.
    pub problems: Arc<Mutex<Vec<String>>>,
}

fn command(data: &Path, follow: Option<&str>) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_server"));
    command
        .env("TORTOISE_MONITORING_ADDR", "127.0.0.1:0")
        .env("TORTOISE_DATA_DIR", data)
        .env("TORTOISE_ADDR", "127.0.0.1:0")
        .env("NO_COLOR", "1")
        .env_remove("RUST_LOG")
        .env_remove("TORTOISE_ADMIN_TOKEN")
        .env_remove("TORTOISE_RECOVER")
        .env_remove("TORTOISE_FOLLOW")
        .stdout(Stdio::piped());
    if let Some(leader) = follow {
        command.env("TORTOISE_FOLLOW", leader);
    }
    command
}

impl Server {
    pub fn start(data: &Path, backups: Option<&PathBuf>) -> Result<Server, String> {
        Server::run(command(data, None), backups)
    }

    /// Starts one that is a copy of the server with that address.
    pub fn follow(data: &Path, backups: &PathBuf, leader: &str) -> Result<Server, String> {
        Server::run(command(data, Some(leader)), Some(backups))
    }

    fn run(mut command: Command, backups: Option<&PathBuf>) -> Result<Server, String> {
        if let Some(backups) = backups {
            command.env("TORTOISE_BACKUP_DIR", backups);
        }
        let mut process = command.spawn().map_err(|e| e.to_string())?;
        let mut lines = BufReader::new(process.stdout.take().unwrap()).lines();
        let problems = Arc::new(Mutex::new(Vec::new()));
        let note = {
            let problems = problems.clone();
            move |line: &str| {
                if line.contains(" WARN ") || line.contains(" ERROR ") {
                    problems.lock().unwrap().push(line.to_string());
                }
            }
        };
        let mut address_after = |scheme: &str| {
            lines.by_ref().map_while(Result::ok).find_map(|line| {
                note(&line);
                Some(line.split_once(scheme)?.1.to_string())
            })
        };
        let http_address = address_after("http://");
        let address = http_address.and_then(|http| Some((http, address_after("tortoise://")?)));
        let Some((http_address, address)) = address else {
            let status = process.wait().map_err(|e| e.to_string())?;
            let problems = problems.lock().unwrap().join("\n");
            return Err(format!("the server did not start: {status}\n{problems}"));
        };
        // Keeps reading, else the server could not log any more.
        std::thread::spawn(move || lines.map_while(Result::ok).for_each(|line| note(&line)));
        Ok(Server {
            process,
            address,
            http_address,
            problems,
        })
    }

    /// Starts a server and kills it before it can be ready.
    pub fn interrupt_start(
        data: &Path,
        after: Duration,
        follow: Option<&str>,
    ) -> Result<(), String> {
        let run = || {
            let mut process = command(data, follow).stdout(Stdio::null()).spawn()?;
            std::thread::sleep(after);
            process.kill()?;
            process.wait()
        };
        run().map(|_| ()).map_err(|e| e.to_string())
    }

    /// `None` while it runs.
    pub fn ended(&mut self) -> Option<ExitStatus> {
        self.process.try_wait().ok().flatten()
    }

    /// SIGKILL, so the server can't do anything about it.
    pub fn kill(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }

    pub fn stop(&mut self) -> Result<(), String> {
        let pid = self.process.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status();
        if !sent.is_ok_and(|status| status.success()) {
            return Err("could not send SIGTERM".to_string());
        }
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(30) {
            match self.ended() {
                Some(status) if status.success() => return Ok(()),
                Some(status) => return Err(format!("the server stopped with {status}")),
                None => std::thread::sleep(Duration::from_millis(5)),
            }
        }
        Err("the server did not stop within 30 s of SIGTERM".to_string())
    }

    /// All metrics, as text.
    pub fn metrics(&self) -> Result<String, String> {
        let read = || {
            let mut stream = TcpStream::connect(&self.http_address)?;
            let timeout = Some(Duration::from_secs(60));
            stream.set_read_timeout(timeout)?;
            stream.set_write_timeout(timeout)?;
            stream
                .write_all(b"GET /metrics HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")?;
            io::read_to_string(stream)
        };
        match read() {
            Ok(metrics) if metrics.starts_with("HTTP/1.1 200 ") => Ok(metrics),
            other => Err(format!("reading the metrics got {}", short(&other, 300))),
        }
    }

    /// Memory in MB, where the system tells.
    pub fn memory(&self) -> u64 {
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.process.id()));
        let status = status.unwrap_or_default();
        let line = status.lines().find(|line| line.starts_with("VmRSS:"));
        line.and_then(|line| line.split_whitespace().nth(1)?.parse::<u64>().ok())
            .map_or(0, |kb| kb / 1024)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill();
    }
}

/// Runs `server check`, which reads everything in a folder.
pub fn check(folder: &Path) -> Result<(), String> {
    let output = Command::new(env!("CARGO_BIN_EXE_server"))
        .arg("check")
        .arg(folder)
        .output()
        .map_err(|e| e.to_string())?;
    if output.status.success() {
        return Ok(());
    }
    let reason = String::from_utf8_lossy(&output.stderr);
    Err(format!("{} is damaged: {reason}", folder.display()))
}
