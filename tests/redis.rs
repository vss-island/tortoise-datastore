//! Sends the same random commands to Tortoise and to a real Redis, and compares the answers byte
//! by byte. SQLite does this with other databases (its SQL Logic Test).
//!
//! Skipped if there is no `redis-server`, unless `TORTOISE_NEED_REDIS` is set, as it is in CI.
#![cfg(unix)]

use std::os::unix::net::UnixStream as StdUnixStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpStream, UnixStream};

mod client;

struct Redis {
    process: Child,
    dir: tempfile::TempDir,
}

impl Redis {
    fn start() -> Option<Redis> {
        let dir = tempfile::tempdir().unwrap();
        // A socket in a folder of its own, so that this can't meet any other Redis.
        let process = Command::new("redis-server")
            .args(["--port", "0", "--save", "", "--appendonly", "no"])
            .arg("--unixsocket")
            .arg(dir.path().join("socket"))
            .current_dir(dir.path())
            .stdout(Stdio::null())
            .spawn();
        let process = match process {
            Ok(process) => process,
            Err(e) => {
                let needed = std::env::var_os("TORTOISE_NEED_REDIS").is_some();
                assert!(!needed, "redis-server doesn't start: {e}");
                eprintln!("Skipped, because redis-server doesn't start: {e}");
                return None;
            }
        };
        let redis = Redis { process, dir };
        let deadline = Instant::now() + Duration::from_secs(20);
        while StdUnixStream::connect(redis.dir.path().join("socket")).is_err() {
            assert!(Instant::now() < deadline, "redis-server doesn't listen");
            std::thread::sleep(Duration::from_millis(10));
        }
        Some(redis)
    }
}

impl Drop for Redis {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Goes on after a login that failed, and says OK if a write after it worked.
#[tokio::test(flavor = "multi_thread")]
async fn redis_cli_never_writes_to_main_for_a_branch() {
    let server = client::Server::start(None).await;
    let mut main = server.connect().await;
    main.expect(&["BRANCH.CREATE", "try"], "OK").await;
    for (user, works) in [("try:x", true), ("try", false), ("gone:x", false)] {
        let address = format!("redis://{user}@{}", server.address);
        let ran = tokio::process::Command::new("redis-cli")
            .args(["-u", &address, "SET", "a", "1"])
            .env_remove("REDISCLI_AUTH")
            .output();
        let output = match ran.await {
            Ok(output) => output,
            Err(e) => {
                let needed = std::env::var_os("TORTOISE_NEED_REDIS").is_some();
                assert!(!needed, "redis-cli doesn't start: {e}");
                eprintln!("Skipped, because redis-cli doesn't start: {e}");
                return;
            }
        };
        let answer = String::from_utf8_lossy(&output.stdout);
        let expected = if works { "OK" } else { "NOAUTH" };
        assert!(answer.contains(expected), "{address}: {output:?}");
        main.expect(&["GET", "a"], "nil").await;
    }
}

trait Stream: AsyncRead + AsyncWrite + Unpin {}
impl<T: AsyncRead + AsyncWrite + Unpin> Stream for T {}

struct Connection(BufReader<Box<dyn Stream>>);

impl Connection {
    async fn send(&mut self, parts: &[Vec<u8>]) {
        let mut bytes = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            bytes.extend(format!("${}\r\n", part.len()).bytes());
            bytes.extend(part);
            bytes.extend(b"\r\n");
        }
        self.0.write_all(&bytes).await.unwrap();
    }

    /// The next answer as it was sent, but only the code of an error.
    async fn read(&mut self) -> Vec<u8> {
        let mut answer = Vec::new();
        self.0.read_until(b'\n', &mut answer).await.unwrap();
        let line = String::from_utf8_lossy(&answer).trim_end().to_string();
        let Some((kind, rest)) = line.split_at_checked(1) else {
            panic!("the connection was closed");
        };
        match kind {
            "-" => return line.split(' ').next().unwrap().into(),
            "$" if rest != "-1" => {
                let start = answer.len();
                answer.resize(start + rest.parse::<usize>().unwrap() + 2, 0);
                self.0.read_exact(&mut answer[start..]).await.unwrap();
            }
            "*" if rest != "-1" => {
                for _ in 0..rest.parse::<usize>().unwrap() {
                    answer.extend(Box::pin(self.read()).await);
                }
            }
            _ => {}
        }
        answer
    }
}

fn key(rng: &mut StdRng) -> Vec<u8> {
    ["a", "b", "c", "k\r\n", "é", "long key with spaces"]
        .choose(rng)
        .unwrap()
        .as_bytes()
        .to_vec()
}

fn value(rng: &mut StdRng) -> Vec<u8> {
    match rng.gen_range(0..5) {
        0 => Vec::new(),
        1 => vec![0, 0xff, b'\r', b'\n'],
        2 => vec![b'v'; rng.gen_range(0..20_000)],
        _ => rng.gen_range(0..10).to_string().into_bytes(),
    }
}

fn some(of: fn(&mut StdRng) -> Vec<u8>, rng: &mut StdRng) -> Vec<Vec<u8>> {
    // Now and then none, which is an error.
    let count = [0, 1, 1, 2, 3, 5][rng.gen_range(0..6)];
    (0..count).map(|_| of(rng)).collect()
}

/// Commands of which docs/commands.md says that they do the same in Redis.
fn random_command(rng: &mut StdRng) -> Vec<Vec<u8>> {
    let names = [
        "GET", "SET", "SET", "SET", "MGET", "MSET", "DEL", "EXISTS", "MULTI", "EXEC", "EXEC",
        "DISCARD", "WATCH", "UNWATCH", "PING", "ECHO", "NOSUCH",
    ];
    let name = *names.choose(rng).unwrap();
    let mut parts = match name {
        "GET" => vec![key(rng)],
        "SET" => {
            let mut parts = vec![key(rng), value(rng)];
            if rng.gen_bool(0.4) {
                parts.push(["NX", "xx"].choose(rng).unwrap().as_bytes().to_vec());
            }
            parts
        }
        "MSET" => some(key, rng)
            .into_iter()
            .flat_map(|key| [key, value(rng)])
            .collect(),
        "MGET" | "DEL" | "EXISTS" | "WATCH" => some(key, rng),
        "PING" => some(value, rng).into_iter().take(1).collect(),
        "ECHO" => vec![value(rng)],
        _ => Vec::new(),
    };
    // Now and then the wrong number of arguments.
    match rng.gen_range(0..60) {
        // Redis only notices an unknown option once the transaction runs, and does the rest.
        0 if name != "SET" => parts.push(b"more".to_vec()),
        1 => drop(parts.pop()),
        _ => {}
    }
    let name = match rng.gen_bool(0.2) {
        true => name.to_lowercase(),
        false => name.to_string(),
    };
    parts.insert(0, name.into_bytes());
    parts
}

#[tokio::test]
async fn answers_are_those_of_redis() {
    let Some(redis) = Redis::start() else { return };
    let tortoise = client::Server::start(None).await;
    let seed = std::env::var("TORTOISE_REDIS_SEED")
        .map_or_else(|_| rand::random(), |seed| seed.parse().unwrap());
    println!("TORTOISE_REDIS_SEED={seed}");
    let mut rng = StdRng::seed_from_u64(seed);
    let mut pairs = Vec::new();
    for protocol in ["2", "3", "2"] {
        let socket = UnixStream::connect(redis.dir.path().join("socket")).await;
        let tcp = TcpStream::connect(&tortoise.address).await;
        let mut expected = Connection(BufReader::new(Box::new(socket.unwrap())));
        let mut found = Connection(BufReader::new(Box::new(tcp.unwrap())));
        if protocol == "3" {
            for connection in [&mut expected, &mut found] {
                connection.send(&[b"HELLO".to_vec(), b"3".to_vec()]).await;
                let answer = connection.0.fill_buf().await.unwrap();
                assert!(answer.starts_with(b"%"));
                // Each describes itself, so this is not compared.
                connection
                    .0
                    .read_until(b'\n', &mut Vec::new())
                    .await
                    .unwrap();
                connection
                    .send(&[b"PING".to_vec(), b"end of hello".to_vec()])
                    .await;
                while !connection.read().await.ends_with(b"end of hello\r\n") {}
            }
        }
        pairs.push((expected, found));
    }
    let mut last: Vec<String> = Vec::new();
    let mut in_transaction = [false; 3];
    let mut watching = [false; 3];
    let mut will_delete = [false; 3];
    let mut changed_transactions = 0;
    for step in 0..30_000 {
        let i = rng.gen_range(0..pairs.len());
        let (redis, tortoise) = &mut pairs[i];
        // Several at once are answered in their order.
        let mut commands = Vec::new();
        while commands.len() < [1, 1, 1, 6][rng.gen_range(0..4)] {
            let command = random_command(&mut rng);
            let name = String::from_utf8_lossy(&command[0]).to_uppercase();
            match name.as_str() {
                // Tortoise says that these can't be used there. It then never runs the transaction,
                // while Redis does after WATCH and MULTI.
                "PING" | "ECHO" | "UNWATCH" | "WATCH" | "MULTI" if in_transaction[i] => continue,
                // Redis gives up the transaction, and Tortoise lets the client correct it.
                "EXEC" | "DISCARD" if command.len() > 1 => continue,
                // The same as for an unknown option.
                "MSET" if in_transaction[i] && command.len().is_multiple_of(2) => continue,
                // A watched key that didn't exist, and doesn't again, has changed for Redis and
                // is as it was for Tortoise.
                "DEL" if watching.contains(&true) => continue,
                "WATCH" if will_delete.contains(&true) => continue,
                "DEL" => will_delete[i] = in_transaction[i],
                "WATCH" => watching[i] = true,
                "MULTI" => in_transaction[i] = command.len() == 1,
                "UNWATCH" if command.len() == 1 => watching[i] = false,
                "EXEC" | "DISCARD" if in_transaction[i] => {
                    in_transaction[i] = false;
                    watching[i] = false;
                    will_delete[i] = false;
                }
                _ => {}
            }
            commands.push(command);
        }
        for command in &commands {
            redis.send(command).await;
            tortoise.send(command).await;
        }
        for command in &commands {
            let (expected, found) = (redis.read().await, tortoise.read().await);
            let text = |bytes: &[u8]| {
                let text: String = String::from_utf8_lossy(bytes).chars().take(80).collect();
                format!("{text:?}")
            };
            let shown: Vec<String> = command.iter().map(|part| text(part)).collect();
            last.push(format!(
                "client {i}: {} -> {}",
                shown.join(" "),
                text(&expected)
            ));
            assert!(
                expected == found,
                "seed {seed}, step {step}: got {}\nafter\n{}",
                text(&found),
                last[last.len().saturating_sub(25)..].join("\n")
            );
            let nothing = [&b"*-1\r\n"[..], b"_\r\n"].contains(&&expected[..]);
            let is_exec = command[0].eq_ignore_ascii_case(b"EXEC");
            changed_transactions += usize::from(is_exec && nothing);
        }
    }
    assert!(changed_transactions > 20, "too few watched keys changed");
}
