//! Runs the real server and checks how it reports on itself and how it stops.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicI32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

mod client;

use client::command;
use openssl::ssl::{SslConnector, SslMethod};
use tempfile::TempDir;

fn server_command(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_server"));
    command
        .env("TORTOISE_MONITORING_ADDR", "127.0.0.1:0")
        .env("TORTOISE_ADDR", "127.0.0.1:0")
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
    /// What it has logged since it listens.
    log: Arc<Mutex<Vec<String>>>,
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
        let kept = Arc::new(Mutex::new(Vec::new()));
        let keep = kept.clone();
        std::thread::spawn(move || {
            log.map_while(Result::ok)
                .for_each(|line| keep.lock().unwrap().push(line))
        });
        Server {
            process,
            address,
            resp_address,
            dir,
            log: kept,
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
        r#"tortoise_commands_total{command="GET",result="ok"} 1"#,
        r#"tortoise_commands_total{command="unknown",result="ERR"} 1"#,
        r#"tortoise_command_seconds_count{command="GET"} 1"#,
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
        log: Arc::default(),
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

/// Waits until the commands get an answer that fits.
fn wait_for(server: &Server, commands: &[&[&str]], fits: impl Fn(&str) -> bool) {
    let start = Instant::now();
    loop {
        let answer = server.commands(commands);
        if fits(&answer) {
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(20), "{answer}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

const ADMIN: &str = "an-admin-token-for-tests";

#[test]
fn a_copy_follows_and_takes_over() {
    let certificates = tempfile::tempdir().unwrap();
    let (cert, key) = certificate(certificates.path());
    let settings = [
        ("TORTOISE_ADMIN_TOKEN", ADMIN),
        ("TORTOISE_TLS_CERT", &cert),
        ("TORTOISE_TLS_KEY", &key),
    ];
    // The copy itself is without TLS, so that the test can talk to it.
    let leader = Server::start(&settings);
    let port = leader.resp_address.rsplit_once(':').unwrap().1;
    let address = format!("tortoises://localhost:{port}");
    let mut connector = SslConnector::builder(SslMethod::tls()).unwrap();
    connector.set_ca_file(&cert).unwrap();
    let connector = connector.build();
    let ask = |commands: &[&[&str]]| {
        let stream = TcpStream::connect(&leader.resp_address).unwrap();
        let mut stream = connector.connect("localhost", stream).unwrap();
        for parts in [&[&["AUTH", ADMIN][..]], commands, &[&["QUIT"]]].concat() {
            stream.write_all(command(parts).as_bytes()).unwrap();
        }
        let mut answers = String::new();
        let _ = stream.read_to_string(&mut answers);
        answers
    };
    let made = ask(&[
        &["SET", "a", "one"],
        &["BRANCH.CREATE", "b"],
        &["TOKEN.CREATE", "b", "WRITE"],
    ]);
    let token = made
        .split("\r\n")
        .find(|line| line.starts_with("tortoise_"));
    let token = token.unwrap();
    let id = token.split('_').nth(1).unwrap();

    // The server changes to its data folder after it has read its settings.
    let depth = std::env::current_dir().unwrap().components().count() - 1;
    let relative_cert = format!("{}{}", "../".repeat(depth), &cert[1..]);
    let following = [
        ("TORTOISE_ADMIN_TOKEN", ADMIN),
        ("TORTOISE_FOLLOW", &address),
        ("TORTOISE_FOLLOW_CA", &relative_cert),
    ];
    let mut copy = Server::start(&following);
    let get: &[&[&str]] = &[&["AUTH", ADMIN], &["GET", "a"]];
    wait_for(&copy, get, |answer| answer.contains("one"));
    ask(&[&["SET", "a", "two"]]);
    wait_for(&copy, get, |answer| answer.contains("two"));

    // The token works here too, but nobody can change anything.
    let refused = copy.commands(&[
        &["AUTH", token],
        &["GET", "a"],
        &["SET", "a", "x"],
        &["AUTH", ADMIN],
        &["BRANCH.DROP", "b"],
        &["TOKEN.REVOKE", id],
        &["TOKEN.CREATE", "b", "READ"],
        &["INFO"],
    ]);
    assert!(
        refused.starts_with("+OK\r\n$3\r\none\r\n-READONLY"),
        "{refused}"
    );
    assert_eq!(refused.matches("-READONLY").count(), 4, "{refused}");
    // A copy can't have copies of its own.
    let follow = Command::new(env!("CARGO_BIN_EXE_tortoise"))
        .args(["-u", &format!("tortoise://{}", copy.resp_address)])
        .args(["COPY.FOLLOW", "1"])
        .env("TORTOISE_TOKEN", ADMIN)
        .output()
        .unwrap();
    assert!(follow.stderr.starts_with(b"READONLY"), "{follow:?}");
    assert!(refused.contains("role:slave\r\nmaster_link_status:up"));
    assert!(ask(&[&["INFO"]]).contains("role:master\r\nconnected_slaves:1"));
    let log_in: &[&[&str]] = &[&["AUTH", token]];
    assert!(copy.commands(log_in).starts_with("+OK"));
    ask(&[&["TOKEN.REVOKE", id]]);
    wait_for(&copy, log_in, |answer| answer.starts_with("-WRONGPASS"));

    // It catches up after a crash.
    copy.signal("-KILL");
    assert!(!copy.wait());
    ask(&[&["SET", "a", "three"]]);
    let dir = std::mem::replace(&mut copy.dir, tempfile::tempdir().unwrap());
    let mut copy = Server::start_in(dir, &following);
    wait_for(&copy, get, |answer| answer.contains("three"));

    // It takes over.
    drop(leader);
    wait_for(&copy, &[&["AUTH", ADMIN], &["INFO"]], |answer| {
        answer.contains("master_link_status:down")
    });
    copy.signal("-TERM");
    assert!(copy.wait());
    let dir = std::mem::replace(&mut copy.dir, tempfile::tempdir().unwrap());
    let copy = Server::start_in(dir, &following[..1]);
    let answers = copy.commands(&[&["AUTH", ADMIN], &["GET", "a"], &["SET", "a", "four"]]);
    assert_eq!(answers, "+OK\r\n$5\r\nthree\r\n+OK\r\n+OK\r\n");
    // And can't become a copy again.
    let refused = server_command(copy.dir.path()).envs(following).output();
    assert!(!refused.unwrap().status.success());
}

/// So that a planned change to the other server loses nothing.
#[test]
fn a_server_that_is_stopped_passes_on_every_confirmed_write() {
    for _ in 0..3 {
        let mut leader = Server::start(&[]);
        let address = format!("tortoise://{}", leader.resp_address);
        let copy = Server::start(&[("TORTOISE_FOLLOW", &address)]);
        leader.commands(&[&["SET", "ready", "yes"]]);
        wait_for(&copy, &[&["GET", "ready"]], |answer| answer.contains("yes"));
        let counts: Arc<[AtomicI32; 4]> = Default::default();
        let writers: Vec<_> = (0..4)
            .map(|writer| {
                let mut stream = leader.send_resp("");
                let counts = counts.clone();
                std::thread::spawn(move || {
                    for i in 0.. {
                        let set = command(&["SET", &format!("w{writer}"), &i.to_string()]);
                        let sent = stream.write_all(set.as_bytes()).is_ok();
                        let mut answer = [0; 5];
                        if !sent || stream.read_exact(&mut answer).is_err() {
                            return i;
                        }
                        assert_eq!(&answer, b"+OK\r\n");
                        counts[writer].store(i + 1, SeqCst);
                    }
                    unreachable!()
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(300));
        // On a busy disk, few writes are confirmed in that time.
        let started = Instant::now();
        while counts.iter().any(|count| count.load(SeqCst) <= 5) {
            assert!(started.elapsed() < Duration::from_secs(20), "{counts:?}");
            std::thread::sleep(Duration::from_millis(10));
        }
        let started = Instant::now();
        leader.signal("-TERM");
        let confirmed: Vec<i32> = writers.into_iter().map(|w| w.join().unwrap()).collect();
        assert!(leader.wait());
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "waits for its copy"
        );
        for (writer, confirmed) in confirmed.into_iter().enumerate() {
            assert!(confirmed > 5);
            let value = copy.commands(&[&["GET", &format!("w{writer}")]]);
            let value: i32 = value.split("\r\n").nth(1).unwrap().parse().unwrap();
            assert!(value >= confirmed - 1, "{value} of {confirmed}");
        }
    }
}

/// The other server keeps only so much for a copy that doesn't read. After that, the copy has to
/// get the saved state and the files again.
#[test]
fn a_copy_that_was_too_slow_starts_over() {
    let admin = [("TORTOISE_ADMIN_TOKEN", ADMIN)];
    let leader = Server::start(&admin);
    let address = format!("tortoise://{}", leader.resp_address);
    let copy = Server::start(&[admin[0], ("TORTOISE_FOLLOW", &address)]);
    let log_in: &[&str] = &["AUTH", ADMIN];
    let made = leader.commands(&[
        log_in,
        &["SET", "a", "old"],
        &["BRANCH.CREATE", "gone"],
        &["TOKEN.CREATE", "gone", "WRITE"],
    ]);
    let token = |made: &str| {
        let mut lines = made.split("\r\n");
        lines
            .find(|l| l.starts_with("tortoise_"))
            .unwrap()
            .to_string()
    };
    let old_token = token(&made);
    wait_for(&copy, &[log_in, &["GET", "a"]], |answer| {
        answer.contains("old")
    });

    copy.signal("-STOP");
    // More than what is kept for a copy and what the operating system takes, and again and again
    // the same keys, so that files which the copy has are replaced meanwhile.
    let value = "x".repeat(4_000_000);
    for round in 0..15 {
        let value = format!("{round}{value}");
        let set = |key| ["SET", key, &value];
        let answers = leader.commands(&[log_in, &set("k0"), &set("k1"), &set("k2"), &set("k3")]);
        assert_eq!(answers.matches("+OK").count(), 6);
    }
    // A branch with the same name, whose token must not be that of the one before.
    let made = leader.commands(&[
        log_in,
        &["BRANCH.DROP", "gone"],
        &["BRANCH.CREATE", "gone"],
        &["TOKEN.CREATE", "gone", "READ"],
        &["SET", "a", "new"],
    ]);
    let new_token = token(&made);
    copy.signal("-CONT");

    wait_for(&copy, &[log_in, &["GET", "a"]], |answer| {
        answer.contains("new")
    });
    for key in ["k0", "k1", "k2", "k3"] {
        let get: &[&[&str]] = &[log_in, &["GET", key]];
        assert!(leader.commands(get) == copy.commands(get), "{key}");
    }
    assert!(copy.commands(&[&["AUTH", &new_token]]).starts_with("+OK"));
    let refused = copy.commands(&[&["AUTH", &old_token]]);
    assert!(refused.starts_with("-WRONGPASS"), "{refused}");
    let log = copy.log.lock().unwrap().join("\n");
    assert_eq!(log.matches("Now a copy of").count(), 2, "{log}");
    // Everything goes on as before.
    leader.commands(&[log_in, &["SET", "a", "newest"]]);
    wait_for(&copy, &[log_in, &["GET", "a"]], |answer| {
        answer.contains("newest")
    });
}

/// A copy with a wrong setting gets nothing, says why, and goes on with what it has.
#[test]
fn a_copy_needs_the_right_token_and_certificate() {
    let (dir, other_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (cert, key) = certificate(dir.path());
    let (other_cert, _) = certificate(other_dir.path());
    let leader = Server::start(&[
        ("TORTOISE_ADMIN_TOKEN", ADMIN),
        ("TORTOISE_TLS_CERT", &cert),
        ("TORTOISE_TLS_KEY", &key),
    ]);
    let port = leader.resp_address.rsplit_once(':').unwrap().1;
    let address = format!("tortoises://localhost:{port}");
    let by_number = format!("tortoises://127.0.0.1:{port}");
    let plain = format!("tortoise://localhost:{port}");
    let wrong = "another-admin-token-for-tests";
    for (address, ca, token, reason) in [
        (&address, &cert, wrong, "WRONGPASS"),
        (&address, &other_cert, ADMIN, "certificate verify failed"),
        // The certificate is only for the name.
        (&by_number, &cert, ADMIN, "certificate verify failed"),
        (&plain, &cert, ADMIN, "trying again"),
    ] {
        let mut settings = vec![
            ("TORTOISE_ADMIN_TOKEN", ADMIN),
            ("TORTOISE_FOLLOW", address.as_str()),
            ("TORTOISE_FOLLOW_TOKEN", token),
        ];
        if address.starts_with("tortoises") {
            settings.push(("TORTOISE_FOLLOW_CA", ca));
        }
        let copy = Server::start(&settings);
        let start = Instant::now();
        loop {
            let log = copy.log.lock().unwrap().join("\n");
            if log.contains(reason) {
                assert!(!log.contains(token), "the token is in the log: {log}");
                break;
            }
            assert!(start.elapsed() < Duration::from_secs(20), "{reason}: {log}");
            std::thread::sleep(Duration::from_millis(20));
        }
        let answers = copy.commands(&[&["AUTH", ADMIN], &["PING"], &["INFO"]]);
        assert!(answers.contains("+PONG"));
        assert!(answers.contains("master_link_status:down"), "{answers}");
    }
}
