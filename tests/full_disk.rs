//! The real server with files that can't grow any more, as on a full disk or over a quota.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};

use tokio::net::TcpStream;

mod client;

use client::Client;

struct Server {
    process: Child,
    address: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// With `max_file`, writes fail once a file would get larger than this many blocks of 512 bytes,
/// or 1024 in some shells.
fn start(dir: &Path, max_file: Option<usize>) -> Server {
    let limit = max_file.map_or(String::new(), |blocks| {
        // Without the first part, the system would end the process instead.
        format!("trap '' XFSZ; ulimit -f {blocks};")
    });
    let mut process = Command::new("sh")
        .arg("-c")
        .arg(format!("{limit} exec '{}'", env!("CARGO_BIN_EXE_server")))
        .env("TORTOISE_MONITORING_ADDR", "127.0.0.1:0")
        .env("TORTOISE_ADDR", "127.0.0.1:0")
        .env("TORTOISE_DATA_DIR", dir)
        .env("NO_COLOR", "1")
        .env_remove("RUST_LOG")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut log = BufReader::new(process.stdout.take().unwrap()).lines();
    let mut address = || {
        log.find_map(|line| Some(line.unwrap().split_once("://")?.1.to_string()))
            .expect("the server says where it listens")
    };
    address();
    let address = address();
    std::thread::spawn(move || log.for_each(drop));
    Server { process, address }
}

async fn connect(server: &Server) -> Client {
    let stream = TcpStream::connect(&server.address).await.unwrap();
    Client(tokio::io::BufReader::new(stream))
}

#[tokio::test]
async fn a_full_disk_loses_nothing_and_the_server_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let mut confirmed: BTreeMap<String, String> = BTreeMap::new();
    let mut refused = 0;
    for round in 0..3 {
        let server = start(dir.path(), Some(1500));
        let mut client = connect(&server).await;
        for i in 0..400 {
            let key = format!("k{}", (i * 7 + round) % 300);
            let value = format!("{round}-{i}-{}", "v".repeat(5000));
            let answer = client.call(&["SET", &key, &value]).await;
            if answer == "OK" {
                confirmed.insert(key, value);
            } else {
                assert!(answer.starts_with("-FAILED"), "{answer}");
                refused += 1;
                // Nothing of it shows, and reads go on.
                let expected = confirmed.get(&key).map_or("nil", String::as_str);
                assert!(client.call(&["GET", &key]).await == expected, "{key}");
            }
        }
        for (key, value) in &confirmed {
            assert!(client.call(&["GET", key]).await == *value, "{key}");
        }
    }
    assert!(refused > 0, "the limit was never met");

    // With space again, everything is there and can be written.
    let server = start(dir.path(), None);
    let mut client = connect(&server).await;
    for (key, value) in &confirmed {
        assert!(client.call(&["GET", key]).await == *value, "{key}");
    }
    client.expect(&["SET", "after", "v"], "OK").await;
    println!("{} confirmed, {refused} refused", confirmed.len());
}
