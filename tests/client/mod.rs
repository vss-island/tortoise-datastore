//! A server, and a client that speaks the protocol of Redis over real connections.

// Not every test uses all of it.
#![allow(dead_code)]

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tortoise_datastore::{AccessControl, Limits, LsmEngine, Server as RealServer, Store};

pub const ADMIN: &str = "an-admin-token-for-tests";

pub struct Server {
    pub address: String,
    pub engine: LsmEngine,
    /// The server stops once this is dropped.
    _stop: watch::Sender<bool>,
    _dir: Option<tempfile::TempDir>,
}

impl Server {
    pub async fn start(admin_token: Option<&str>) -> Server {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        let access = AccessControl::open(dir.path(), admin_token).unwrap();
        Server {
            _dir: Some(dir),
            ..Server::start_with(engine, access).await
        }
    }

    pub async fn start_with(engine: LsmEngine, access: AccessControl) -> Server {
        let store = Store {
            engine: engine.clone(),
            access,
            limits: Limits::new(1000),
            metrics: Arc::default(),
            backups: None,
        };
        let server = RealServer::bind("127.0.0.1:0", None, 1000).await.unwrap();
        let address = server.addrs().unwrap()[0].to_string();
        let (stop, stopped) = watch::channel(false);
        tokio::spawn(server.run(store, stopped, Duration::from_secs(5)));
        Server {
            address,
            engine,
            _stop: stop,
            _dir: None,
        }
    }

    pub async fn connect(&self) -> Client {
        let stream = TcpStream::connect(&self.address).await.unwrap();
        Client(BufReader::new(stream))
    }

    /// A client for Tortoise's own protocol.
    pub async fn native(
        &self,
        branch: &str,
        token: Option<&str>,
    ) -> Result<tortoise_datastore::Client, tortoise_datastore::ClientError> {
        let address = format!("tortoise://{}/{branch}", self.address);
        tortoise_datastore::Client::connect(&address.parse().unwrap(), None, token).await
    }

    /// A client that has sent a token, and the name of a branch if there is one.
    pub async fn log_in(&self, login: &[&str]) -> Client {
        let mut client = self.connect().await;
        client.expect(&[&["AUTH"], login].concat(), "OK").await;
        client
    }
}

pub struct Client(pub BufReader<TcpStream>);

pub fn command(parts: &[&str]) -> String {
    let mut text = format!("*{}\r\n", parts.len());
    for part in parts {
        text += &format!("${}\r\n{part}\r\n", part.len());
    }
    text
}

/// The next answer in a short form: `[a 1 nil]` for a list, and `-CODE message` for an error.
pub async fn read(from: &mut (impl AsyncBufRead + Unpin)) -> String {
    let mut line = String::new();
    from.read_line(&mut line).await.unwrap();
    let line = line.trim_end();
    if line.is_empty() {
        return "closed".to_string();
    }
    let (kind, rest) = line.split_at(1);
    match kind {
        "+" | ":" => rest.to_string(),
        "_" => "nil".to_string(),
        "$" | "*" if rest == "-1" => "nil".to_string(),
        "$" => {
            let mut text = vec![0; rest.parse::<usize>().unwrap() + 2];
            from.read_exact(&mut text).await.unwrap();
            text.truncate(text.len() - 2);
            // The numbers of vectors, for example, aren't text.
            String::from_utf8_lossy(&text).into_owned()
        }
        "*" | "%" => {
            let each = if kind == "%" { 2 } else { 1 };
            let mut items = Vec::new();
            for _ in 0..rest.parse::<usize>().unwrap() * each {
                items.push(Box::pin(read(&mut *from)).await);
            }
            let (open, close) = if kind == "%" { ('{', '}') } else { ('[', ']') };
            format!("{open}{}{close}", items.join(" "))
        }
        _ => line.to_string(),
    }
}

impl Client {
    pub async fn send(&mut self, text: &str) {
        self.0.write_all(text.as_bytes()).await.unwrap();
    }

    /// The next answer, see `read`.
    pub async fn read(&mut self) -> String {
        read(&mut self.0).await
    }

    pub async fn call(&mut self, parts: &[&str]) -> String {
        self.send(&command(parts)).await;
        self.read().await
    }

    #[track_caller]
    pub fn expect<'a>(
        &'a mut self,
        parts: &'a [&'a str],
        expected: &'a str,
    ) -> impl std::future::Future<Output = ()> + 'a {
        let caller = std::panic::Location::caller();
        async move {
            let answer = self.call(parts).await;
            assert_eq!(answer, expected, "{parts:?} at {caller}");
        }
    }

    #[track_caller]
    pub fn expect_error<'a>(
        &'a mut self,
        parts: &'a [&'a str],
        code: &'a str,
    ) -> impl std::future::Future<Output = ()> + 'a {
        let caller = std::panic::Location::caller();
        async move {
            let answer = self.call(parts).await;
            let found = answer.split(' ').next().unwrap();
            assert_eq!(found, format!("-{code}"), "{parts:?} at {caller}: {answer}");
        }
    }
}
