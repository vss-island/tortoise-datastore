//! Talks to the server in the protocol of Redis, over real connections.

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tortoise_datastore::{AccessControl, Limits, LsmEngine, RespServer, RespStore};

const ADMIN: &str = "an-admin-token-for-tests";

struct Server {
    address: String,
    /// The server stops once this is dropped.
    _stop: watch::Sender<bool>,
    _dir: tempfile::TempDir,
}

impl Server {
    async fn start(admin_token: Option<&str>) -> Server {
        let dir = tempfile::tempdir().unwrap();
        let store = RespStore {
            engine: LsmEngine::open(dir.path()).unwrap(),
            access: AccessControl::open(dir.path(), admin_token).unwrap(),
            limits: Arc::new(Limits::new(1000)),
            metrics: Arc::default(),
            backups: None,
        };
        let server = RespServer::bind("127.0.0.1:0", None, 1000).await.unwrap();
        let address = server.addrs().unwrap()[0].to_string();
        let (stop, stopped) = watch::channel(false);
        tokio::spawn(server.run(store, stopped, Duration::from_secs(5)));
        Server {
            address,
            _stop: stop,
            _dir: dir,
        }
    }

    async fn connect(&self) -> Client {
        let stream = TcpStream::connect(&self.address).await.unwrap();
        Client(BufReader::new(stream))
    }

    /// A client that has sent a token, and the name of a branch if there is one.
    async fn log_in(&self, login: &[&str]) -> Client {
        let mut client = self.connect().await;
        client.expect(&[&["AUTH"], login].concat(), "OK").await;
        client
    }
}

struct Client(BufReader<TcpStream>);

fn command(parts: &[&str]) -> String {
    let mut text = format!("*{}\r\n", parts.len());
    for part in parts {
        text += &format!("${}\r\n{part}\r\n", part.len());
    }
    text
}

impl Client {
    async fn send(&mut self, text: &str) {
        self.0.write_all(text.as_bytes()).await.unwrap();
    }

    /// The next answer in a short form: `[a 1 nil]` for a list, and `-CODE message` for an error.
    async fn read(&mut self) -> String {
        let mut line = String::new();
        self.0.read_line(&mut line).await.unwrap();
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
                self.0.read_exact(&mut text).await.unwrap();
                text.truncate(text.len() - 2);
                String::from_utf8(text).unwrap()
            }
            "*" | "%" => {
                let each = if kind == "%" { 2 } else { 1 };
                let mut items = Vec::new();
                for _ in 0..rest.parse::<usize>().unwrap() * each {
                    items.push(Box::pin(self.read()).await);
                }
                let (open, close) = if kind == "%" { ('{', '}') } else { ('[', ']') };
                format!("{open}{}{close}", items.join(" "))
            }
            _ => line.to_string(),
        }
    }

    async fn call(&mut self, parts: &[&str]) -> String {
        self.send(&command(parts)).await;
        self.read().await
    }

    #[track_caller]
    fn expect<'a>(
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
    fn expect_error<'a>(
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

#[tokio::test]
async fn standard_commands_do_what_they_do_in_redis() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    client.expect(&["ping"], "PONG").await;
    client.expect(&["PING", "hi"], "hi").await;
    client.expect(&["SET", "a", "1"], "OK").await;
    client.expect(&["get", "a"], "1").await;
    client.expect(&["GET", "none"], "nil").await;
    client.expect(&["SET", "a", "2", "NX"], "nil").await;
    client.expect(&["SET", "b", "2", "xx"], "nil").await;
    client.expect(&["SET", "a", "2", "XX"], "OK").await;
    client.expect(&["SET", "b", "", "NX"], "OK").await;
    client
        .expect(&["MGET", "a", "none", "b", "a"], "[2 nil  2]")
        .await;
    client.expect(&["EXISTS", "a", "a", "none"], "2").await;
    client
        .expect(&["MSET", "x", "1", "y", "2", "x", "3"], "OK")
        .await;
    client.expect(&["MGET", "x", "y"], "[3 2]").await;
    client.expect(&["DEL", "x", "x", "y", "none"], "2").await;
    client.expect(&["SELECT", "0"], "OK").await;

    // What can't be done must not be ignored.
    for refused in [
        &["SET", "a", "3", "EX", "10"][..],
        &["SET", "a", "3", "NX", "XX"],
        &["SET", "a"],
        &["SET", "", "3"],
        &["GET", "a", "b"],
        &["MSET", "a", "3", "b"],
        &["DEL"],
        &["SELECT", "1"],
        &["EXPIRE", "a", "1"],
        &["SCAN", "0"],
        &["EXEC"],
        &["DISCARD"],
    ] {
        client.expect_error(refused, "ERR").await;
    }
    client
        .send("*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n\u{0}\r\n")
        .await;
    assert_eq!(client.read().await, "OK");
    client
        .0
        .write_all(b"*3\r\n$3\r\nSET\r\n$1\r\n\xff\r\n$1\r\na\r\n")
        .await
        .unwrap();
    assert!(client.read().await.contains("UTF-8"));
    client.expect(&["GET", "a"], "\0").await;
    let value = b"$6\r\n\xff\0\r\n\t\x80\r\n";
    let set = [b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n", &value[..]].concat();
    client.0.write_all(&set).await.unwrap();
    assert_eq!(client.read().await, "OK");
    client.send(&command(&["GET", "a"])).await;
    let mut answer = vec![0; value.len()];
    client.0.read_exact(&mut answer).await.unwrap();
    assert_eq!(answer, value);
    client.expect(&["QUIT"], "OK").await;
    assert_eq!(client.read().await, "closed");
}

#[tokio::test]
async fn both_versions_of_the_protocol_work() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let hello = client.call(&["HELLO"]).await;
    assert!(hello.starts_with("[server tortoise version "), "{hello}");
    let hello = client.call(&["HELLO", "3", "SETNAME", "test"]).await;
    assert!(hello.starts_with("{server tortoise version "), "{hello}");
    assert!(hello.contains(" proto 3 "), "{hello}");
    client.send(&command(&["GET", "none"])).await;
    let mut line = String::new();
    client.0.read_line(&mut line).await.unwrap();
    assert_eq!(line, "_\r\n");
    client.expect_error(&["HELLO", "4"], "NOPROTO").await;
    client.expect(&["RESET"], "RESET").await;
    assert!(client.call(&["HELLO"]).await.starts_with('['));
}

#[tokio::test]
async fn versions_protect_keys_that_others_changed() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let v1 = client.call(&["KV.SET", "a", "1"]).await;
    client.expect(&["KV.GET", "a"], &format!("[1 {v1}]")).await;
    client.expect(&["KV.GET", "none"], "nil").await;
    let v2 = client.call(&["KV.SET", "a", "2", "IFVERSION", &v1]).await;
    assert_ne!(v1, v2);
    client
        .expect(&["KV.SET", "a", "3", "IFVERSION", &v1], "nil")
        .await;
    client.expect(&["KV.SET", "a", "3", "NX"], "nil").await;
    client.expect(&["KV.SET", "b", "3", "XX"], "nil").await;
    client
        .expect(&["KV.DEL", "a", "IFVERSION", &v1], "nil")
        .await;
    client.expect(&["KV.DEL", "none"], "0").await;

    let refused = &[
        "KV.UPDATE",
        "IFMISSING",
        "a",
        "IFEXISTS",
        "b",
        "SET",
        "c",
        "1",
    ];
    client
        .expect(refused, &format!("[REFUSED [[a {v2}] [b nil]]]"))
        .await;
    client.expect(&["GET", "c"], "nil").await;
    let update = &[
        "KV.UPDATE",
        "IFVERSION",
        "a",
        &v2,
        "IFMISSING",
        "b",
        "SET",
        "b",
        "1",
        "DEL",
        "a",
    ];
    let updated = client.call(update).await;
    let b = client.call(&["KV.GET", "b"]).await;
    let version = b.trim_matches(['[', ']']).split_once(' ').unwrap().1;
    assert_eq!(updated, format!("[UPDATED [{version} nil]]"));
    client
        .expect(&["KV.DEL", "b", "IFVERSION", version], "1")
        .await;

    // A condition that isn't understood must not turn into no condition.
    for refused in [
        &["KV.SET", "a", "1", "IFVERSION"][..],
        &["KV.SET", "a", "1", "IFVERSION", "1"],
        &["KV.SET", "a", "1", "IFVERSON", &v2],
        &["KV.SET", "a", "1", "NX", "XX"],
        &["KV.DEL", "a", "NX"],
        &["KV.UPDATE", "IFMISSING", "a"],
        &["KV.UPDATE", "IF", "a", "SET", "a", "1"],
        &["KV.UPDATE", "SET", "a", "1", "DEL", "a"],
    ] {
        client.expect_error(refused, "ERR").await;
    }
    client.expect(&["EXISTS", "a"], "0").await;
}

#[tokio::test]
async fn keys_are_listed_in_order_and_in_pages() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let mut version = String::new();
    for key in ["b:2", "a", "b:1", "c", "b:3"] {
        version = client.call(&["KV.SET", key, "v"]).await;
    }
    let page = client
        .call(&["KV.SCAN", "PREFIX", "b:", "LIMIT", "2"])
        .await;
    assert!(page.starts_with("[b:3 [[b:1 v "), "{page}");
    let last = format!("[nil [[b:3 v {version}]]]");
    client
        .expect(&["KV.SCAN", "PREFIX", "b:", "START", "b:3"], &last)
        .await;
    client
        .expect(&["KV.SCAN", "START", "b:3", "END", "c"], &last)
        .await;
    client
        .expect(&["KV.SCAN", "START", "x", "END", "b"], "[nil []]")
        .await;
    client.expect_error(&["KV.SCAN", "LIMIT", "0"], "ERR").await;
    client
        .expect_error(&["KV.SCAN", "MATCH", "b*"], "ERR")
        .await;
}

#[tokio::test]
async fn a_transaction_takes_effect_as_a_whole() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let mut other = server.connect().await;
    for queued in [
        &["SET", "a", "1"][..],
        &["GET", "a"],
        &["SET", "a", "2", "NX"],
        &["DEL", "a", "none"],
        &["EXISTS", "a"],
        &["MSET", "a", "3", "b", "4"],
        &["MGET", "a", "b"],
    ] {
        if queued[1..] == ["a", "1"] {
            client.expect(&["MULTI"], "OK").await;
        }
        client.expect(queued, "QUEUED").await;
    }
    other.expect(&["EXISTS", "a", "b"], "0").await;
    client.expect(&["EXEC"], "[OK 1 nil 1 0 OK [3 4]]").await;
    other.expect(&["MGET", "a", "b"], "[3 4]").await;

    client.expect(&["MULTI"], "OK").await;
    client.expect(&["SET", "a", "5"], "QUEUED").await;
    client.expect(&["DISCARD"], "OK").await;
    client.expect(&["GET", "a"], "3").await;

    // One bad command stops all of them.
    for bad in [
        &["SET", "a"][..],
        &["NONSENSE"],
        &["MULTI"],
        &["WATCH", "a"],
        &["BRANCH.USE", "main"],
        &["KV.SCAN"],
    ] {
        client.expect(&["MULTI"], "OK").await;
        client.expect(&["SET", "a", "5"], "QUEUED").await;
        client.expect_error(bad, "ERR").await;
        client.expect_error(&["EXEC"], "EXECABORT").await;
        client.expect(&["GET", "a"], "3").await;
    }

    // Several ranges from the same moment.
    client.expect(&["MULTI"], "OK").await;
    client.expect(&["KV.SCAN", "PREFIX", "x"], "QUEUED").await;
    client.expect(&["GET", "b"], "QUEUED").await;
    client.expect(&["EXEC"], "[[nil []] 4]").await;
}

#[tokio::test]
async fn a_transaction_does_nothing_if_a_watched_key_changed() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let mut other = server.connect().await;
    let changes: [(&str, &[&str]); 3] = [
        ("changed", &["SET", "a", "1"]),
        ("made", &["SET", "new", "1"]),
        ("deleted", &["DEL", "a"]),
    ];
    other.expect(&["SET", "a", "1"], "OK").await;
    for (what, change) in changes {
        client.expect(&["WATCH", "a", "new"], "OK").await;
        assert!(!other.call(change).await.starts_with('-'));
        client.expect(&["MULTI"], "OK").await;
        client.expect(&["SET", "result", what], "QUEUED").await;
        client.expect(&["EXEC"], "nil").await;
    }
    client.expect(&["EXISTS", "result"], "0").await;

    // The end of a transaction ends watching too.
    client.expect(&["MULTI"], "OK").await;
    client.expect(&["SET", "result", "1"], "QUEUED").await;
    client.expect(&["EXEC"], "[OK]").await;
    client.expect(&["WATCH", "a"], "OK").await;
    client.expect(&["UNWATCH"], "OK").await;
    other.expect(&["SET", "a", "2"], "OK").await;
    client.expect(&["MULTI"], "OK").await;
    client.expect(&["GET", "a"], "QUEUED").await;
    client.expect(&["EXEC"], "[2]").await;

    // Else the branch could change without the watched keys.
    client.expect(&["WATCH", "a"], "OK").await;
    client.expect(&["BRANCH.CREATE", "b"], "OK").await;
    client.expect_error(&["BRANCH.USE", "b"], "ERR").await;
}

/// Moves amounts between two keys, while others check that the sum never changes.
#[tokio::test(flavor = "multi_thread")]
async fn nobody_sees_or_loses_half_a_transaction() {
    let server = Arc::new(Server::start(None).await);
    let mut client = server.connect().await;
    client
        .expect(&["MSET", "a", "1000", "b", "1000"], "OK")
        .await;
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let (mover, reader) = (server.clone(), server.clone());
        tasks.spawn(async move {
            let mut client = mover.connect().await;
            let mut done = 0;
            while done < 25 {
                client.expect(&["WATCH", "a", "b"], "OK").await;
                let a: i32 = client.call(&["GET", "a"]).await.parse().unwrap();
                let b: i32 = client.call(&["GET", "b"]).await.parse().unwrap();
                client.expect(&["MULTI"], "OK").await;
                client
                    .expect(&["SET", "a", &(a - 1).to_string()], "QUEUED")
                    .await;
                client
                    .expect(&["SET", "b", &(b + 1).to_string()], "QUEUED")
                    .await;
                done += i32::from(client.call(&["EXEC"]).await == "[OK OK]");
            }
        });
        tasks.spawn(async move {
            let mut client = reader.connect().await;
            for _ in 0..200 {
                let both = client.call(&["MGET", "a", "b"]).await;
                let both = both.trim_matches(['[', ']']);
                let sum: i32 = both.split(' ').map(|n| n.parse::<i32>().unwrap()).sum();
                assert_eq!(sum, 2000);
            }
        });
    }
    while let Some(done) = tasks.join_next().await {
        done.unwrap();
    }
    client.expect(&["MGET", "a", "b"], "[900 1100]").await;
}

#[tokio::test]
async fn pipelined_commands_run_in_their_order() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let mut commands = String::new();
    for i in 0..500 {
        commands += &command(&["SET", "a", &i.to_string()]);
        if i % 100 == 99 {
            commands += &command(&["GET", "a"]);
            commands += &command(&["SET", "a"]);
        }
    }
    client.send(&commands).await;
    for i in 0..500 {
        assert_eq!(client.read().await, "OK");
        if i % 100 == 99 {
            assert_eq!(client.read().await, i.to_string());
            assert!(client.read().await.starts_with("-ERR wrong number"));
        }
    }
    // The answers so far arrive even if the client then stops following the protocol.
    client
        .send(&(command(&["SET", "a", "x"]) + "nonsense\r\n"))
        .await;
    assert_eq!(client.read().await, "OK");
    assert!(client.read().await.starts_with("-ERR Protocol error"));
    assert_eq!(client.read().await, "closed");
}

#[tokio::test]
async fn branches_can_be_compared_merged_refreshed_and_dropped() {
    let server = Server::start(None).await;
    let mut main = server.connect().await;
    let mut agent = server.connect().await;
    main.expect(&["MSET", "a", "1", "b", "1"], "OK").await;
    main.expect(&["BRANCH.CREATE", "try"], "OK").await;
    main.expect_error(&["BRANCH.CREATE", "try"], "BRANCHEXISTS")
        .await;
    main.expect_error(&["BRANCH.CREATE", "no spaces"], "ERR")
        .await;
    main.expect_error(&["BRANCH.CREATE", "x", "FROM", "none"], "NOBRANCH")
        .await;
    agent
        .expect_error(&["BRANCH.USE", "none"], "NOBRANCH")
        .await;
    agent.expect(&["BRANCH.USE", "try"], "OK").await;
    // A new branch is made from the one in use.
    agent.expect(&["BRANCH.CREATE", "deeper"], "OK").await;
    main.expect(&["BRANCH.LIST"], "[[deeper try] [main nil] [try main]]")
        .await;

    agent.expect(&["SET", "a", "2"], "OK").await;
    agent.expect(&["DEL", "b"], "1").await;
    main.expect(&["GET", "a"], "1").await;
    agent
        .expect(&["BRANCH.CHANGES", "try", "LIMIT", "1"], "[b [[a 1 2]]]")
        .await;
    agent
        .expect(
            &["BRANCH.CHANGES", "try", "START", "b"],
            "[nil [[b 1 nil]]]",
        )
        .await;

    main.expect(&["MSET", "a", "3", "c", "3"], "OK").await;
    let conflict = "[CONFLICTS 1 [[a 1 2 3]]]";
    main.expect(&["BRANCH.MERGE", "try"], conflict).await;
    main.expect(&["BRANCH.REFRESH", "try"], conflict).await;
    main.expect(
        &["BRANCH.REFRESH", "try", "ONCONFLICT", "branch"],
        "[REFRESHED 2]",
    )
    .await;
    agent.expect(&["MGET", "a", "b", "c"], "[2 nil 3]").await;
    main.expect(&["MGET", "a", "b", "c"], "[3 1 3]").await;
    main.expect_error(&["BRANCH.MERGE", "try", "ONCONFLICT", "x"], "ERR")
        .await;
    main.expect(&["BRANCH.MERGE", "try"], "[MERGED 2]").await;
    main.expect(&["MGET", "a", "b", "c"], "[2 nil 3]").await;
    main.expect_error(&["BRANCH.MERGE", "main"], "ERR").await;

    main.expect(&["BRANCH.DROP", "try"], "OK").await;
    agent.expect_error(&["GET", "a"], "NOBRANCH").await;
    main.expect_error(&["BRANCH.MERGE", "deeper"], "NOPARENT")
        .await;
    // Without tokens, the user of the address still chooses the branch.
    agent.expect(&["AUTH", "deeper", ""], "OK").await;
    agent.expect(&["GET", "a"], "1").await;
    agent.expect_error(&["AUTH", "none", ""], "NOBRANCH").await;
    main.expect_error(&["TOKEN.LIST"], "ERR").await;
    main.expect_error(&["BACKUP.CREATE"], "ERR").await;
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Needs {
    /// On the branch "mine".
    Read,
    Write,
    ReadAll,
    WriteAll,
    Admin,
}

/// Every command that uses data, on the branch "mine", and the least that a token has to allow
/// for it. The last ones are about another branch.
const COMMANDS: [(&[&str], Needs); 28] = [
    (&["GET", "a"], Needs::Read),
    (&["MGET", "a"], Needs::Read),
    (&["EXISTS", "a"], Needs::Read),
    (&["WATCH", "a"], Needs::Read),
    (&["UNWATCH"], Needs::Read),
    (&["KV.GET", "a"], Needs::Read),
    (&["KV.SCAN"], Needs::Read),
    (&["SET", "a", "1"], Needs::Write),
    (&["MSET", "a", "1"], Needs::Write),
    (&["DEL", "a"], Needs::Write),
    (&["KV.SET", "a", "1"], Needs::Write),
    (&["KV.DEL", "a"], Needs::Write),
    (&["KV.UPDATE", "SET", "a", "1"], Needs::Write),
    (&["BRANCH.USE", "mine"], Needs::Read),
    (&["BRANCH.CHANGES", "mine"], Needs::Read),
    (&["BRANCH.LIST"], Needs::ReadAll),
    (&["BRANCH.CREATE", "new"], Needs::WriteAll),
    (&["BRANCH.MERGE", "mine"], Needs::WriteAll),
    (&["BRANCH.REFRESH", "mine"], Needs::WriteAll),
    (&["BRANCH.DROP", "new"], Needs::WriteAll),
    (&["BACKUP.LIST"], Needs::ReadAll),
    (&["BACKUP.CREATE"], Needs::WriteAll),
    (&["TOKEN.CREATE", "*", "WRITE"], Needs::Admin),
    (&["TOKEN.LIST"], Needs::Admin),
    (&["TOKEN.REVOKE", "none"], Needs::Admin),
    (&["BRANCH.CHANGES", "other"], Needs::ReadAll),
    (&["BRANCH.USE", "other"], Needs::ReadAll),
    (&["BRANCH.USE", "main"], Needs::ReadAll),
];

#[tokio::test]
async fn every_command_checks_the_token() {
    use Needs::*;
    let server = Server::start(Some(ADMIN)).await;
    let mut admin = server.log_in(&[ADMIN]).await;
    for branch in ["mine", "other"] {
        admin.expect(&["BRANCH.CREATE", branch], "OK").await;
    }
    let holders: [(&str, &str, &[Needs]); 4] = [
        ("mine", "read", &[Read]),
        ("mine", "write", &[Read, Write]),
        ("*", "read", &[Read, ReadAll]),
        ("*", "write", &[Read, Write, ReadAll, WriteAll]),
    ];
    for (branch, access, allowed) in holders {
        let token = new_token(&mut admin, branch, access).await;
        for (parts, needs) in COMMANDS {
            let mut client = server.log_in(&["mine", &token.0]).await;
            let answer = client.call(parts).await;
            let refused = answer.starts_with("-NOPERM");
            assert_eq!(
                refused,
                !allowed.contains(&needs),
                "{parts:?} with {access} on {branch}: {answer}"
            );
        }
        // A transaction needs what its commands need.
        let mut client = server.log_in(&["mine", &token.0]).await;
        client.expect(&["MULTI"], "OK").await;
        client.expect(&["GET", "a"], "QUEUED").await;
        assert!(client.call(&["EXEC"]).await.starts_with('['));
        client.expect(&["MULTI"], "OK").await;
        client.expect(&["SET", "a", "1"], "QUEUED").await;
        match access {
            "write" => client.expect(&["EXEC"], "[OK]").await,
            _ => client.expect_error(&["EXEC"], "NOPERM").await,
        }
    }
    let mut stranger = server.connect().await;
    for (parts, _) in COMMANDS {
        stranger.expect_error(parts, "NOAUTH").await;
    }
    for parts in [
        &["PING"][..],
        &["INFO"],
        &["HELLO", "3"],
        &["MULTI"],
        &["NONSENSE"],
    ] {
        stranger.expect_error(parts, "NOAUTH").await;
    }
    for login in [
        &["AUTH", "wrong"][..],
        &["AUTH", "mine", "wrong"],
        &["AUTH", ""],
    ] {
        stranger.expect_error(login, "WRONGPASS").await;
    }
    stranger.expect_error(&["GET", "a"], "NOAUTH").await;
}

/// Returns the token and its id.
async fn new_token(admin: &mut Client, branch: &str, access: &str) -> (String, String) {
    let made = admin
        .call(&["TOKEN.CREATE", branch, access, "EXPIRESIN", "60"])
        .await;
    let mut parts = made.split(' ').skip(1).step_by(2);
    let token = parts.next().unwrap().to_string();
    (token, parts.next().unwrap().to_string())
}

#[tokio::test]
async fn a_token_leads_to_its_branch_and_stops_working_at_once() {
    let server = Server::start(Some(ADMIN)).await;
    let mut admin = server.log_in(&["default", ADMIN]).await;
    admin.expect(&["SET", "a", "main"], "OK").await;
    admin.expect(&["BRANCH.CREATE", "mine"], "OK").await;
    admin.expect(&["BRANCH.CREATE", "other"], "OK").await;
    let (token, id) = new_token(&mut admin, "mine", "write").await;
    for login in [
        &[token.as_str()][..],
        &["default", &token],
        &["mine", &token],
    ] {
        let mut agent = server.log_in(login).await;
        agent.expect(&["SET", "a", "mine"], "OK").await;
        agent
            .expect_error(&["AUTH", "other", &token], "NOPERM")
            .await;
        // A failed attempt changes nothing.
        agent.expect_error(&["AUTH", "wrong"], "WRONGPASS").await;
        agent.expect(&["GET", "a"], "mine").await;
    }
    admin.expect(&["GET", "a"], "main").await;
    let mut agent = server.connect().await;
    let hello = agent.call(&["HELLO", "3", "AUTH", "mine", &token]).await;
    assert!(hello.starts_with("{server tortoise"), "{hello}");

    agent.expect(&["MULTI"], "OK").await;
    agent.expect(&["SET", "a", "late"], "QUEUED").await;
    admin.expect(&["TOKEN.REVOKE", &id], "1").await;
    agent.expect_error(&["EXEC"], "NOAUTH").await;
    agent.expect_error(&["PING"], "NOAUTH").await;
    admin.expect(&["TOKEN.REVOKE", &id], "0").await;

    // Deleting a branch takes away its tokens.
    let (token, _) = new_token(&mut admin, "mine", "write").await;
    let mut agent = server.log_in(&[&token]).await;
    admin.expect(&["BRANCH.DROP", "mine"], "OK").await;
    agent.expect_error(&["SET", "a", "late"], "NOAUTH").await;
}

#[tokio::test]
async fn large_values_work_and_too_large_ones_are_skipped() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let largest = "v".repeat(4 * 1024 * 1024);
    for key in ["a", "b", "c"] {
        client.expect(&["SET", key, &largest], "OK").await;
    }
    assert!(client.call(&["GET", "a"]).await == largest);
    let page = client.call(&["KV.SCAN"]).await;
    assert!(page.starts_with("[b [[a vvv"));
    assert_eq!(
        client.call(&["MGET", "a", "b"]).await.len(),
        2 * largest.len() + 3
    );
    client.expect_error(&["MGET", "a", "b", "c"], "ERR").await;

    for too_large in [largest.clone() + "v", largest.repeat(2)] {
        client.expect_error(&["SET", "a", &too_large], "ERR").await;
        client.expect(&["EXISTS", "a"], "1").await;
    }
    client.expect(&["MULTI"], "OK").await;
    client.expect(&["SET", "x", &largest], "QUEUED").await;
    client.expect_error(&["SET", "y", &largest], "ERR").await;
    client.expect_error(&["EXEC"], "EXECABORT").await;

    let keys: Vec<_> = (0..1001).map(|i| i.to_string()).collect();
    let mut many = vec!["DEL"];
    many.extend(keys.iter().map(String::as_str));
    client.expect_error(&many, "ERR").await;
    client.expect(&many[..1001], "0").await;
}
