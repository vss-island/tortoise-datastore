//! Runs the real server and checks how it reports on itself and how it stops.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

mod client;

use client::command;
use openssl::ssl::{SslConnector, SslMethod};
use tempfile::TempDir;

fn server_command(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_server"));
    command
        .env("TORTOISE_ADDR", "127.0.0.1:0")
        .env("TORTOISE_RESP_ADDR", "127.0.0.1:0")
        .env("TORTOISE_DATA_DIR", dir)
        .env("NO_COLOR", "1")
        .env_remove("RUST_LOG")
        .stdout(Stdio::piped());
    command
}

struct Server {
    process: Child,
    address: String,
    resp_address: String,
    dir: TempDir,
}

impl Server {
    fn start(settings: &[(&str, &str)]) -> Server {
        Server::start_in(tempfile::tempdir().unwrap(), settings)
    }

    fn start_in(dir: TempDir, settings: &[(&str, &str)]) -> Server {
        let mut process = server_command(dir.path())
            .envs(settings.iter().copied())
            .spawn()
            .unwrap();
        let mut log = BufReader::new(process.stdout.take().unwrap()).lines();
        let mut address_after = |scheme| {
            log.find_map(|line| Some(line.unwrap().split_once(scheme)?.1.to_string()))
                .expect("the server says where it listens")
        };
        let address = address_after("://");
        let resp_address = address_after("://");
        // Keeps reading, else the server could not log any more.
        std::thread::spawn(move || log.for_each(drop));
        Server {
            process,
            address,
            resp_address,
            dir,
        }
    }

    fn send(&self, request: &str) -> TcpStream {
        let mut stream = TcpStream::connect(&self.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        stream
    }

    fn send_resp(&self, commands: &str) -> TcpStream {
        let mut stream = TcpStream::connect(&self.resp_address).unwrap();
        let timeout = Some(Duration::from_secs(20));
        stream.set_read_timeout(timeout).unwrap();
        stream.write_all(commands.as_bytes()).unwrap();
        stream
    }

    fn get(&self, path: &str) -> String {
        read(self.send(&format!(
            "GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"
        )))
    }

    /// Sends commands on a connection of their own, and returns all of the answers.
    fn commands(&self, commands: &[&[&str]]) -> String {
        let commands: Vec<_> = commands.iter().map(|parts| command(parts)).collect();
        read(self.send_resp(&(commands.concat() + &command(&["QUIT"]))))
    }

    fn signal(&self, name: &str) {
        let pid = self.process.id().to_string();
        let sent = Command::new("kill").args([name, &pid]).status().unwrap();
        assert!(sent.success());
    }

    /// Waits for the server to end by itself, and returns whether it reported success.
    fn wait(&mut self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if let Some(status) = self.process.try_wait().unwrap() {
                return status.success();
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("the server did not stop");
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn read(mut stream: TcpStream) -> String {
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

/// Reads until the server has answered, and leaves the connection open.
fn read_some(stream: &mut TcpStream) -> String {
    let mut buffer = [0; 1024];
    let count = stream.read(&mut buffer).unwrap();
    String::from_utf8_lossy(&buffer[..count]).into_owned()
}

const PING: &str = "*1\r\n$4\r\nPING\r\n";

/// A write whose client has sent only the first of the two bytes of the value.
const HALF_A_WRITE: &str = "*3\r\n$3\r\nSET\r\n$4\r\nslow\r\n$2\r\na";

#[test]
fn metrics_describe_commands_without_naming_keys_or_branches() {
    let server = Server::start(&[]);
    assert!(server.get("/health").starts_with("HTTP/1.1 200"));
    server.commands(&[
        &["BRANCH.CREATE", "secret-branch"],
        &["BRANCH.USE", "secret-branch"],
        &["get", "secret-key"],
        &["secret-command"],
    ]);
    let mut idle = server.send_resp(PING);
    assert_eq!(read_some(&mut idle), "+PONG\r\n");

    let metrics = server.get("/metrics");
    for line in [
        r#"tortoise_resp_commands_total{command="GET",result="ok"} 1"#,
        r#"tortoise_resp_commands_total{command="unknown",result="ERR"} 1"#,
        r#"tortoise_resp_command_seconds_count{command="GET"} 1"#,
        "tortoise_branches 2",
        "tortoise_writable 1",
        "tortoise_log_write_seconds_count 1",
    ] {
        assert!(metrics.lines().any(|l| l == line), "no {line} in {metrics}");
    }
    assert!(!metrics.contains("secret"), "{metrics}");
}

#[test]
fn silent_clients_do_not_hold_up_the_health_check() {
    rlimit::increase_nofile_limit(4096).unwrap();
    let server = Server::start(&[]);
    // More than the server lets in at once.
    let silent: Vec<_> = (0..1100)
        .map(|i| server.send(if i % 2 == 0 { "" } else { "GET /hea" }))
        .collect();
    let started = Instant::now();
    assert!(server.get("/health").starts_with("HTTP/1.1 200"));
    // The health check of the container image waits for 3 seconds.
    let took = started.elapsed();
    assert!(took < Duration::from_millis(2500), "{took:?}");
    drop(silent);
}

#[test]
fn http_only_serves_monitoring() {
    let admin = "an-admin-token-for-tests";
    let server = Server::start(&[("TORTOISE_ADMIN_TOKEN", admin)]);
    let login: &[&str] = &["AUTH", admin];
    let made = server.commands(&[login, &["TOKEN.CREATE", "main", "write"]]);
    let one_branch = made
        .split("\r\n")
        .find(|part| part.starts_with("tortoise_"));
    let get = |path: &str, token: &str| {
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\
             Authorization: Bearer {token}\r\n\r\n"
        );
        read(server.send(&request))[9..12].to_string()
    };
    assert_eq!(server.get("/health")[9..12], *"200");
    assert_eq!(server.get("/metrics")[9..12], *"401");
    assert_eq!(get("/metrics", "wrong"), "401");
    assert_eq!(get("/metrics", one_branch.unwrap()), "403");
    assert_eq!(get("/metrics", admin), "200");
    for path in ["/kv", "/kv/a", "/branches", "/tokens", "/backups"] {
        assert_eq!(get(path, admin), "404", "{path}");
    }
}

#[test]
fn stopping_finishes_a_command_and_does_not_wait_for_idle_clients() {
    for signal in ["-TERM", "-INT"] {
        let mut server = Server::start(&[]);
        let mut idle_http = server.send("GET /health HTTP/1.1\r\nHost: test\r\n\r\n");
        assert!(read_some(&mut idle_http).starts_with("HTTP/1.1 200"));
        let mut idle = server.send_resp(PING);
        assert_eq!(read_some(&mut idle), "+PONG\r\n");
        let mut slow = server.send_resp(HALF_A_WRITE);
        std::thread::sleep(Duration::from_millis(300));

        server.signal(signal);
        std::thread::sleep(Duration::from_millis(300));
        assert!(TcpStream::connect(&server.address).is_err());
        assert!(TcpStream::connect(&server.resp_address).is_err());
        assert_eq!(read(idle), "");
        slow.write_all(b"b\r\n").unwrap();
        assert_eq!(read(slow), "+OK\r\n");

        let answered = Instant::now();
        assert!(server.wait());
        assert!(answered.elapsed() < Duration::from_secs(3));
    }
}

/// As with `server 2>&1 | tee log`, once `tee` is gone.
#[test]
fn stops_even_if_nobody_reads_its_output() {
    let dir = tempfile::tempdir().unwrap();
    let mut process = server_command(dir.path())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let log = BufReader::new(process.stdout.take().unwrap()).lines();
    let listening = log.filter(|line| line.as_ref().unwrap().contains("://"));
    assert_eq!(listening.take(2).count(), 2);
    drop(process.stderr.take());

    let mut server = Server {
        process,
        address: String::new(),
        resp_address: String::new(),
        dir,
    };
    server.signal("-TERM");
    assert!(server.wait());
}

#[test]
fn a_second_signal_stops_at_once() {
    let mut server = Server::start(&[]);
    let _slow = server.send_resp(HALF_A_WRITE);
    std::thread::sleep(Duration::from_millis(300));
    server.signal("-INT");
    std::thread::sleep(Duration::from_millis(300));
    let started = Instant::now();
    server.signal("-INT");
    server.wait();
    assert!(started.elapsed() < Duration::from_secs(3));
}

/// Makes a certificate for `localhost` and its key, and returns their paths.
fn certificate(dir: &Path) -> (String, String) {
    let path = |name: &str| dir.join(name).to_str().unwrap().to_string();
    let (cert, key) = (path("cert.pem"), path("key.pem"));
    let made = Command::new("openssl")
        .args([
            "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        ])
        .args([
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
        ])
        .args(["-keyout", &key, "-out", &cert])
        .output()
        .unwrap();
    assert!(made.status.success());
    (cert, key)
}

#[test]
fn both_protocols_use_tls_if_it_is_set_up() {
    let dir = tempfile::tempdir().unwrap();
    let (cert, key) = certificate(dir.path());
    let server = Server::start(&[("TORTOISE_TLS_CERT", &cert), ("TORTOISE_TLS_KEY", &key)]);
    let mut connector = SslConnector::builder(SslMethod::tls()).unwrap();
    connector.set_ca_file(&cert).unwrap();
    let connector = connector.build();
    for (address, request, answer) in [
        (
            &server.address,
            "GET /health HTTP/1.0\r\n\r\n",
            "HTTP/1.0 200",
        ),
        (&server.resp_address, PING, "+PONG"),
    ] {
        let stream = TcpStream::connect(address).unwrap();
        let mut stream = connector.connect("localhost", stream).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut start = vec![0; answer.len()];
        stream.read_exact(&mut start).unwrap();
        assert_eq!(String::from_utf8(start).unwrap(), answer);
    }
    // Without TLS there is no answer in plain text.
    let mut plain = server.send_resp(PING);
    let mut answer = Vec::new();
    let _ = plain.read_to_end(&mut answer);
    assert!(!answer.starts_with(b"+"));
}

/// Runs `server check` and returns whether it found the store undamaged.
fn check(folder: &Path) -> bool {
    let checked = Command::new(env!("CARGO_BIN_EXE_server"))
        .arg("check")
        .arg(folder)
        .output()
        .unwrap();
    checked.status.success()
}

#[test]
fn tells_its_version() {
    let output = Command::new(env!("CARGO_BIN_EXE_server"))
        .arg("--version")
        .output()
        .unwrap();
    let expected = format!("tortoise {}\n", env!("CARGO_PKG_VERSION"));
    assert_eq!(String::from_utf8(output.stdout).unwrap(), expected);
}

#[test]
fn a_backup_can_be_checked_and_started() {
    let backups = tempfile::tempdir().unwrap();
    let setting = [("TORTOISE_BACKUP_DIR", backups.path().to_str().unwrap())];
    let server = Server::start(&setting);
    let made = server.commands(&[
        &["SET", "a", "before"],
        &["BRANCH.CREATE", "b"],
        &["BRANCH.USE", "b"],
        &["SET", "a", "in b"],
        &["BACKUP.CREATE"],
    ]);
    assert!(made.contains("$8\r\nbranches\r\n:2\r\n"), "{made}");
    let name = made.split("$4\r\nname\r\n").nth(1).unwrap();
    let name = name.split("\r\n").nth(1).unwrap();
    // As a crash would leave it.
    std::fs::create_dir(backups.path().join("unfinished.partial")).unwrap();
    let listed = server.commands(&[&["SET", "a", "after"], &["BACKUP.LIST"]]);
    let length = name.len();
    let expected = format!("+OK\r\n*1\r\n${length}\r\n{name}\r\n+OK\r\n");
    assert_eq!(listed, expected);

    let backup = backups.path().join(name);
    assert!(check(&backup));
    assert!(!check(server.dir.path()), "it is running");
    let copy = tempfile::tempdir().unwrap();
    std::fs::create_dir(copy.path().join("sst")).unwrap();
    for file in ["wal.log", "sst/00.sst"] {
        std::fs::copy(backup.join(file), copy.path().join(file)).unwrap();
    }
    let restored = Server::start_in(copy, &[]);
    let both: &[&[&str]] = &[&["GET", "a"], &["BRANCH.USE", "b"], &["GET", "a"]];
    let values = restored.commands(both);
    assert_eq!(values, "$6\r\nbefore\r\n+OK\r\n$4\r\nin b\r\n+OK\r\n");
    assert!(server.commands(&[&["GET", "a"]]).contains("after"));

    let log = backup.join("wal.log");
    let mut bytes = std::fs::read(&log).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    std::fs::write(&log, bytes).unwrap();
    assert!(!check(&backup));
}

#[test]
fn branches_that_expired_are_dropped() {
    let server = Server::start(&[]);
    let create = command(&["BRANCH.CREATE", "short", "EXPIRESIN", "1"]);
    let keep = command(&["BRANCH.CREATE", "long", "EXPIRESIN", "1000"]);
    let mut stream = server.send_resp(&(create + &keep));
    let start = Instant::now();
    loop {
        stream
            .write_all(command(&["BRANCH.LIST"]).as_bytes())
            .unwrap();
        let list = read_some(&mut stream);
        if list.contains("long") && !list.contains("short") {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(20), "{list}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn backups_need_a_folder() {
    let server = Server::start(&[]);
    for command in ["BACKUP.LIST", "BACKUP.CREATE"] {
        let answer = server.commands(&[&[command]]);
        assert!(answer.starts_with("-ERR") && answer.contains("TORTOISE_BACKUP_DIR"));
    }
}
