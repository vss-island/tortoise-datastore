//! Runs the real server and checks how it reports on itself and how it stops.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use openssl::ssl::{SslConnector, SslMethod};
use tempfile::TempDir;

fn command(dir: &Path) -> Command {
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
        let mut process = command(dir.path())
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

    fn request(&self, method: &str, path: &str, body: &str) -> String {
        let length = body.len();
        read(self.send(&format!(
            "{method} {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\
             Content-Length: {length}\r\n\r\n{body}"
        )))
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
const HALF_A_WRITE: &str = "PUT /kv/slow HTTP/1.1\r\nHost: test\r\nContent-Length: 2\r\n\
                            Connection: close\r\n\r\na";

#[test]
fn metrics_describe_requests_without_naming_keys_or_branches() {
    let server = Server::start(&[]);
    assert!(server.get("/health").starts_with("HTTP/1.1 200"));
    read(server.send(
        "PUT /branches/secret-branch HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\
         Content-Length: 0\r\n\r\n",
    ));
    server.get("/branches/secret-branch/kv/secret-key");
    server.get("/secret-path");
    let mut resp =
        server.send_resp("*2\r\n$3\r\nget\r\n$10\r\nsecret-key\r\n*1\r\n$14\r\nsecret-command\r\n");
    let mut answers = String::new();
    while !answers.contains("-ERR") {
        answers += &read_some(&mut resp);
    }

    let metrics = server.get("/metrics");
    for line in [
        r#"tortoise_http_requests_total{method="GET",route="/health",status="200"} 1"#,
        r#"tortoise_http_requests_total{method="PUT",route="/branches/{branch}",status="201"} 1"#,
        r#"tortoise_http_requests_total{method="GET",route="none",status="404"} 1"#,
        r#"tortoise_resp_commands_total{command="GET",result="ok"} 1"#,
        r#"tortoise_resp_commands_total{command="unknown",result="ERR"} 1"#,
        r#"tortoise_resp_command_seconds_count{command="GET"} 1"#,
        "tortoise_resp_connections 1",
        "tortoise_branches 2",
        "tortoise_writable 1",
        "tortoise_log_write_seconds_count 1",
    ] {
        assert!(metrics.lines().any(|l| l == line), "no {line} in {metrics}");
    }
    assert!(!metrics.contains("secret"), "{metrics}");
}

#[test]
fn stopping_finishes_a_request_and_does_not_wait_for_idle_clients() {
    for signal in ["-TERM", "-INT"] {
        let mut server = Server::start(&[]);
        let mut idle = server.send("GET /health HTTP/1.1\r\nHost: test\r\n\r\n");
        assert!(read_some(&mut idle).starts_with("HTTP/1.1 200"));
        let mut slow = server.send(HALF_A_WRITE);
        let mut idle_resp = server.send_resp(PING);
        assert_eq!(read_some(&mut idle_resp), "+PONG\r\n");
        let mut slow_resp = server.send_resp("*3\r\n$3\r\nSET\r\n$1\r\na\r\n$2\r\na");
        std::thread::sleep(Duration::from_millis(300));

        server.signal(signal);
        std::thread::sleep(Duration::from_millis(300));
        assert!(TcpStream::connect(&server.address).is_err());
        assert!(TcpStream::connect(&server.resp_address).is_err());
        assert_eq!(read(idle_resp), "");
        slow_resp.write_all(b"b\r\n").unwrap();
        assert_eq!(read(slow_resp), "+OK\r\n");
        slow.write_all(b"b").unwrap();
        let response = read(slow);
        assert!(response.starts_with("HTTP/1.1 204"), "{response}");

        let answered = Instant::now();
        assert!(server.wait());
        assert!(answered.elapsed() < Duration::from_secs(3));
    }
}

/// As with `server 2>&1 | tee log`, once `tee` is gone.
#[test]
fn stops_even_if_nobody_reads_its_output() {
    let dir = tempfile::tempdir().unwrap();
    let mut process = command(dir.path()).stderr(Stdio::piped()).spawn().unwrap();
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
    let _slow = server.send(HALF_A_WRITE);
    let _slow_resp = server.send_resp("*1\r\n");
    std::thread::sleep(Duration::from_millis(300));
    server.signal("-INT");
    std::thread::sleep(Duration::from_millis(300));
    let started = Instant::now();
    server.signal("-INT");
    server.wait();
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[test]
fn refuses_requests_above_the_limit_but_still_reports_its_health() {
    let server = Server::start(&[("TORTOISE_MAX_REQUESTS", "1")]);
    let mut slow = server.send(HALF_A_WRITE);
    std::thread::sleep(Duration::from_millis(300));

    let refused = server.get("/kv/a").to_lowercase();
    assert!(refused.starts_with("http/1.1 503"), "{refused}");
    assert!(refused.contains("retry-after: 1"), "{refused}");
    assert!(server.get("/health").starts_with("HTTP/1.1 200"));
    assert!(server
        .get("/metrics")
        .contains(r#"method="GET",route="/kv/{key:.+}",status="503"} 1"#));

    slow.write_all(b"b").unwrap();
    assert!(read(slow).starts_with("HTTP/1.1 204"));
    assert!(server.get("/kv/slow").ends_with("ab"));
}

#[test]
fn requests_without_a_token_take_no_place_and_health_stays_open() {
    let server = Server::start(&[
        ("TORTOISE_ADMIN_TOKEN", "an-admin-token-for-tests"),
        ("TORTOISE_MAX_REQUESTS", "1"),
    ]);
    // Answered without waiting for the rest of the body.
    let mut slow = server.send(HALF_A_WRITE);
    assert!(read_some(&mut slow).starts_with("HTTP/1.1 401"));
    // The paths that need no token don't wait for a body either.
    let open = ["/", "/health"].map(|path| {
        let request = HALF_A_WRITE.replace("PUT /kv/slow", &format!("POST {path}"));
        let mut slow = server.send(&request);
        assert!(!read_some(&mut slow).starts_with("HTTP/1.1 408"), "{path}");
        slow
    });
    let admin = "GET /kv HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\
                 Authorization: Bearer an-admin-token-for-tests\r\n\r\n";
    assert!(read(server.send(admin)).starts_with("HTTP/1.1 200"));
    drop(open);
    assert!(server.get("/health").starts_with("HTTP/1.1 200"));
    for path in ["/metrics", "/kv/a", "/tokens", "/no-such-path"] {
        assert!(server.get(path).starts_with("HTTP/1.1 401"), "{path}");
    }
    let metrics = read(server.send(
        "GET /metrics HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\
         Authorization: Bearer an-admin-token-for-tests\r\n\r\n",
    ));
    assert!(metrics.starts_with("HTTP/1.1 200"), "{metrics}");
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
fn a_backup_can_be_checked_and_started() {
    let backups = tempfile::tempdir().unwrap();
    let setting = [("TORTOISE_BACKUP_DIR", backups.path().to_str().unwrap())];
    let server = Server::start(&setting);
    server.request("PUT", "/kv/a", "before");
    server.request("PUT", "/branches/b", "");
    server.request("PUT", "/branches/b/kv/a", "in b");
    let made = server.request("POST", "/backups", "");
    assert!(made.starts_with("HTTP/1.1 201"), "{made}");
    let made: serde_json::Value =
        serde_json::from_str(made.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(made["branches"], 2);
    server.request("PUT", "/kv/a", "after");
    let name = made["name"].as_str().unwrap();
    // As a crash would leave it.
    std::fs::create_dir(backups.path().join("unfinished.partial")).unwrap();
    let listed = server.request("GET", "/backups", "");
    assert!(listed.ends_with(&format!(r#"{{"items":[{{"name":"{name}"}}]}}"#)));

    let backup = backups.path().join(name);
    assert!(check(&backup));
    assert!(!check(server.dir.path()), "it is running");
    let copy = tempfile::tempdir().unwrap();
    std::fs::create_dir(copy.path().join("sst")).unwrap();
    for file in ["wal.log", "sst/00.sst"] {
        std::fs::copy(backup.join(file), copy.path().join(file)).unwrap();
    }
    let restored = Server::start_in(copy, &[]);
    assert!(restored.get("/kv/a").ends_with("before"));
    assert!(restored.get("/branches/b/kv/a").ends_with("in b"));
    assert!(server.get("/kv/a").ends_with("after"));

    let log = backup.join("wal.log");
    let mut bytes = std::fs::read(&log).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    std::fs::write(&log, bytes).unwrap();
    assert!(!check(&backup));
}

#[test]
fn backups_need_a_folder() {
    let server = Server::start(&[]);
    for method in ["GET", "POST"] {
        let response = server.request(method, "/backups", "");
        assert!(response.starts_with("HTTP/1.1 409"), "{response}");
        assert!(response.contains("TORTOISE_BACKUP_DIR"));
    }
}
