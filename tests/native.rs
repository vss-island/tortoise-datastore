//! Tortoise's own protocol over real connections.

mod client;

use std::collections::HashSet;
use std::time::Duration;

use client::{Server, ADMIN};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tortoise_datastore::{Answer, Client, ClientError, Refused};

const LONG: Duration = Duration::from_secs(20);

fn bytes(text: &str) -> Answer {
    Answer::Bytes(text.as_bytes().to_vec())
}

fn text(text: &str) -> Answer {
    Answer::Text(text.to_string())
}

fn refused(answer: Result<Answer, ClientError>) -> Refused {
    match answer {
        Err(ClientError::Refused(refused)) => refused,
        other => panic!("not refused: {other:?}"),
    }
}

/// The answer as a client of Redis gets it, in the form of `client::read`.
fn without_names(answer: &Answer) -> String {
    let list = |items: Vec<String>| format!("[{}]", items.join(" "));
    match answer {
        Answer::Null => "nil".to_string(),
        // The shortest form, without the `.0` of JSON.
        Answer::Decimal(number) => number.to_string(),
        Answer::Flag(flag) => u8::from(*flag).to_string(),
        Answer::List(items) => list(items.iter().map(without_names).collect()),
        // What a search finds, if only the names were asked for.
        Answer::Map(entries) if entries.len() == 1 && entries[0].0 == "element" => {
            without_names(&entries[0].1)
        }
        Answer::Map(entries) => list(entries.iter().map(|(_, v)| without_names(v)).collect()),
        other => other.to_string(),
    }
}

/// Versions and positions are never the same on two servers.
fn without_versions(answer: String) -> String {
    let is_version = |word: &str| {
        word.split_once('-').is_some_and(|(a, b)| {
            a.len() > 8
                && [a, b]
                    .concat()
                    .chars()
                    .all(|c| c.is_ascii_hexdigit() || c == '-')
        })
    };
    let words = answer.split(' ').map(|word| {
        let trimmed = word.trim_matches(['[', ']']);
        match is_version(trimmed) {
            true => word.replace(trimmed, "V"),
            false => word.to_string(),
        }
    });
    words.collect::<Vec<_>>().join(" ")
}

#[tokio::test]
async fn both_protocols_give_the_same_answers() {
    let servers = [Server::start(None).await, Server::start(None).await];
    let mut native = servers[0].native("", None).await.unwrap();
    let mut redis = servers[1].connect().await;
    for line in [
        "SET a 1",
        "SET a 2 NX",
        "GET a",
        "GET none",
        "MSET b {\"t\":\"x\"} c 3",
        "MGET a none b",
        "EXISTS a b none",
        "DEL c none",
        "KV.GET a",
        "KV.GET none",
        "KV.SET a 3",
        "KV.SET a 3 NX",
        "KV.DEL none",
        "KV.UPDATE IFMISSING a SET a 1",
        "KV.UPDATE IFEXISTS a SET a 1 DEL b",
        "KV.SCAN",
        "KV.SCAN LIMIT 1",
        "KV.SCAN NONSENSE",
        "INDEX.CREATE t",
        "INDEX.LIST",
        "INDEX.DROP t",
        "BRANCH.CREATE try",
        "BRANCH.CREATE try",
        "BRANCH.CREATE default",
        "BRANCH.LIST",
        "SET a 5",
        "BRANCH.MERGE try PREVIEW",
        "BRANCH.REFRESH try",
        "BRANCH.CHANGES try",
        "BRANCH.MERGE try",
        "BRANCH.EXPIRE try NEVER",
        "BRANCH.DROP try",
        "BRANCH.DROP try",
        "VEC.CREATE s 2",
        "VADD s VALUES 2 1 0 x SETATTR {\"t\":\"word\"}",
        "VADD s VALUES 2 0 1 y",
        "VADD s VALUES 1 0 z",
        "VCARD s",
        "VDIM s",
        "VDIM none",
        "VEMB s x",
        "VGETATTR s x",
        "VISMEMBER s x",
        "VRANGE s - +",
        "VSIM s VALUES 2 1 0",
        "VEC.SEARCH s TEXT t word",
        "VEC.LIST",
        "VSETATTR s y {}",
        "VREM s y",
        "VEC.DROP s",
        "BACKUP.LIST",
        "TOKEN.LIST",
        "NONSENSE a",
        "GET",
        "PING",
    ] {
        let parts: Vec<&str> = line.split(' ').collect();
        let expected = without_versions(redis.call(&parts).await);
        let answer = match native.call(&parts).await {
            Ok(answer) => without_versions(without_names(&answer)),
            Err(ClientError::Refused(refused)) => format!("-{refused}"),
            Err(e) => panic!("{line}: {e}"),
        };
        assert_eq!(answer, expected, "{line}");
    }
}

#[tokio::test]
async fn answers_have_names() {
    let server = Server::start(None).await;
    let mut client = server.native("", None).await.unwrap();
    let version = client.call(&["KV.SET", "a", "1"]).await.unwrap();
    let found = client.call(&["KV.GET", "a"]).await.unwrap();
    assert_eq!(found.get("value"), Some(&bytes("1")));
    assert_eq!(found.get("version"), Some(&version));
    assert_eq!(found.get("nothing"), None);
    let update = ["KV.UPDATE", "IFMISSING", "a", "SET", "a", "2"];
    let update = client.call(&update).await.unwrap();
    assert_eq!(update.get("status"), Some(&text("REFUSED")));
    client
        .call(&["VADD", "s", "VALUES", "2", "1", "0", "x"])
        .await
        .unwrap();
    let search = ["VSIM", "s", "ELE", "x", "WITHSCORES", "WITHATTRIBS"];
    let found = client.call(&search).await.unwrap();
    assert_eq!(
        found.to_string(),
        r#"[{"element":"x","score":1.0,"attributes":null}]"#
    );
}

/// The branch comes with each request, so that nothing gets to another one by accident.
#[tokio::test]
async fn one_connection_works_on_many_branches() {
    let server = Server::start(None).await;
    let mut client = server.native("", None).await.unwrap();
    let mut wanted = HashSet::new();
    for branch in ["one", "two"] {
        client.call(&["BRANCH.CREATE", branch]).await.unwrap();
    }
    for branch in ["one", "two"] {
        wanted.insert(client.send(branch, &[&["SET", "a", branch]]).await.unwrap());
    }
    while !wanted.is_empty() {
        let (id, answer) = client.receive().await.unwrap();
        assert!(wanted.remove(&id));
        assert_eq!(answer, text("OK"));
    }
    assert_eq!(client.call(&["GET", "a"]).await.unwrap(), Answer::Null);
    for branch in ["one", "two"] {
        let mut other = server.native(branch, None).await.unwrap();
        assert_eq!(other.call(&["GET", "a"]).await.unwrap(), bytes(branch));
    }
    for gone in ["three", "not a name"] {
        let mut lost = Client::connect(
            &format!("tortoise://{}", server.address)
                .parse::<tortoise_datastore::Address>()
                .unwrap()
                .with_branch(gone),
            None,
            None,
        )
        .await
        .unwrap();
        let refused = refused(lost.call(&["SET", "a", "lost"]).await);
        assert_eq!(
            (refused.code.as_str(), refused.unchanged),
            ("NOBRANCH", true)
        );
    }
    assert_eq!(client.call(&["GET", "a"]).await.unwrap(), Answer::Null);
}

#[tokio::test]
async fn waiting_holds_up_nothing_on_the_same_connection() {
    let server = Server::start(None).await;
    let mut client = server.native("", None).await.unwrap();
    let start = client.call(&["KV.CHANGES"]).await.unwrap();
    let position = start.get("position").unwrap().to_string();
    let wait = ["KV.CHANGES", "SINCE", &position, "WAIT", "60000"];
    let mut waiting = HashSet::new();
    for _ in 0..100 {
        waiting.insert(client.send("", &[&wait]).await.unwrap());
    }
    assert_eq!(client.call(&["PING"]).await.unwrap(), text("PONG"));
    assert_eq!(refused(client.call(&wait).await).code, "ERR");
    let set = client.send("", &[&["SET", "a", "1"]]).await.unwrap();
    while !waiting.is_empty() {
        let (id, answer) = timeout(LONG, client.receive()).await.unwrap().unwrap();
        if id == set {
            assert_eq!(answer, text("OK"));
        } else {
            assert!(waiting.remove(&id));
            assert_eq!(answer.get("keys"), Some(&Answer::List(vec![text("a")])));
        }
    }
}

#[tokio::test]
async fn commands_in_one_request_take_effect_together() {
    let server = Server::start(None).await;
    let mut client = server.native("", None).await.unwrap();
    let vector = ["VADD", "s", "VALUES", "1", "1", "x"];
    let commands = [&["SET", "a", "1"][..], &vector, &["GET", "a"]];
    let expected = Answer::List(vec![text("OK"), Answer::Flag(true), bytes("1")]);
    assert_eq!(client.transact(&commands).await.unwrap(), expected);

    for wrong in [
        [&["SET", "a", "2"][..], &["GET"]],
        [
            &["SET", "a", "2"],
            &["VADD", "s", "VALUES", "2", "1", "1", "y"],
        ],
        [&["SET", "a", "2"], &["KV.SCAN"]],
        [&["SET", "a", "2"], &["BRANCH.LIST"]],
        [&["SET", "a", "2"], &["PING"]],
        [&["SET", "a", "2"], &["NONSENSE"]],
    ] {
        let refused = refused(client.transact(&wrong).await);
        assert_eq!(
            (refused.code.as_str(), refused.unchanged),
            ("ERR", true),
            "{wrong:?}"
        );
    }
    assert_eq!(client.call(&["GET", "a"]).await.unwrap(), bytes("1"));
}

/// Two clients add to the same number, which only works if nothing comes between read and write.
#[tokio::test]
async fn transactions_do_not_mix() {
    let server = Server::start(None).await;
    let append = |mark: &'static str| {
        let client = server.native("", None);
        async move {
            let mut client = client.await.unwrap();
            for i in 0..100 {
                let value = format!("{mark}{i}");
                let commands = [&["MSET", "a", &value, "b", &value][..], &["MGET", "a", "b"]];
                let answer = client.transact(&commands).await.unwrap();
                let both = Answer::List(vec![bytes(&value), bytes(&value)]);
                assert_eq!(answer, Answer::List(vec![text("OK"), both]));
            }
        }
    };
    tokio::join!(append("x"), append("y"));
}

#[tokio::test]
async fn every_one_of_many_requests_is_answered() {
    let server = Server::start(None).await;
    let mut client = server.native("", None).await.unwrap();
    let large = "v".repeat(100_000);
    let mut ids = Vec::new();
    for i in 0..3000 {
        let value = if i % 100 == 0 { &large } else { "small" };
        ids.push(
            client
                .send("", &[&["SET", &format!("k{i}"), value]])
                .await
                .unwrap(),
        );
    }
    let mut left: HashSet<u32> = ids.into_iter().collect();
    while !left.is_empty() {
        let (id, answer) = timeout(LONG, client.receive()).await.unwrap().unwrap();
        assert!(left.remove(&id));
        assert_eq!(answer, text("OK"));
    }
    let mut sent = Vec::new();
    for i in 0..3000 {
        sent.push(
            client
                .send("", &[&["GET", &format!("k{i}")]])
                .await
                .unwrap(),
        );
    }
    let first = sent[0];
    let mut left: HashSet<u32> = sent.into_iter().collect();
    while !left.is_empty() {
        let (id, answer) = timeout(LONG, client.receive()).await.unwrap().unwrap();
        assert!(left.remove(&id));
        let is_large = (id - first) % 100 == 0;
        assert_eq!(answer, bytes(if is_large { &large } else { "small" }));
    }
}

/// All bytes until the server ends the connection.
async fn rest(stream: &mut TcpStream) -> Vec<u8> {
    let mut all = Vec::new();
    timeout(LONG, stream.read_to_end(&mut all))
        .await
        .unwrap()
        .unwrap();
    all
}

#[tokio::test]
async fn says_why_it_ends_a_connection() {
    let server = Server::start(None).await;
    // A version that isn't there yet.
    let mut stream = TcpStream::connect(&server.address).await.unwrap();
    stream.write_all(b"tortoise/2\n").await.unwrap();
    let answer = rest(&mut stream).await;
    assert!(answer.starts_with(b"tortoise/1\n"));
    assert!(String::from_utf8_lossy(&answer).contains("NOPROTO"));

    // What came before the mistake was done, and that is answered first.
    let mut stream = TcpStream::connect(&server.address).await.unwrap();
    let set = b"\x1d\0\0\0\x05\0\0\0\0\0\0\0\x01\0\0\0\x03\0\0\0\x03\0\0\0SET\x01\0\0\0a\x01\0\0\0";
    let mut sent = [b"tortoise/1\n", &set[..], b"1"].concat();
    sent[11] = (sent.len() - 11 - 4) as u8;
    sent.extend(b"\x05\0\0\0\0\0\0\0?");
    stream.write_all(&sent).await.unwrap();
    let answer = rest(&mut stream).await;
    let ok = b"\x0b\0\0\0\x05\0\0\0S\x02\0\0\0OK";
    let after = answer
        .strip_prefix(b"tortoise/1\n")
        .and_then(|a| a.strip_prefix(ok));
    let after = after.unwrap_or_else(|| panic!("{answer:?}"));
    assert_eq!(after[4..9], *b"\0\0\0\0E");
    assert!(String::from_utf8_lossy(after).contains("Protocol error"));

    // Clients of something else get an answer that they understand, or at least one to read.
    let mut stream = TcpStream::connect(&server.address).await.unwrap();
    stream.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
    assert!(rest(&mut stream).await.starts_with(b"-ERR Protocol error"));
}

#[tokio::test]
async fn writes_of_a_client_that_leaves_are_still_made() {
    let server = Server::start(None).await;
    for i in 0..20 {
        let mut client = server.native("", None).await.unwrap();
        for part in 0..5 {
            let key = format!("{i}-{part}");
            client.send("", &[&["SET", &key, "1"]]).await.unwrap();
        }
    }
    let mut client = server.native("", None).await.unwrap();
    let keys: Vec<String> = (0..100).map(|i| format!("{}-{}", i / 5, i % 5)).collect();
    let exists: Vec<&str> = std::iter::once("EXISTS")
        .chain(keys.iter().map(String::as_str))
        .collect();
    let started = std::time::Instant::now();
    while client.call(&exists).await.unwrap() != Answer::Number(100) {
        assert!(started.elapsed() < LONG);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn a_server_that_stops_says_so() {
    let server = Server::start(None).await;
    let mut client = server.native("", None).await.unwrap();
    let start = client.call(&["KV.CHANGES"]).await.unwrap();
    let position = start.get("position").unwrap().to_string();
    let wait = ["KV.CHANGES", "SINCE", &position, "WAIT", "60000"];
    let id = client.send("", &[&wait]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(server);
    match timeout(LONG, client.receive()).await.unwrap().unwrap() {
        (answered, Answer::Error(e)) => assert_eq!((answered, e.code.as_str()), (id, "CLOSED")),
        other => panic!("{other:?}"),
    }
    match timeout(LONG, client.receive()).await.unwrap() {
        Err(ClientError::Ended(e)) => assert_eq!(e.code, "STOPPING"),
        other => panic!("{other:?}"),
    }
}

/// Values that are in memory are answered at once, but no faster than the client reads them.
#[tokio::test]
async fn many_quick_answers_are_sent_in_parts() {
    let server = Server::start(None).await;
    let mut client = server.native("", None).await.unwrap();
    let value = "v".repeat(10_000);
    client.call(&["SET", "a", &value]).await.unwrap();
    for _ in 0..500 {
        client.send("", &[&["GET", "a"]]).await.unwrap();
    }
    for _ in 0..500 {
        let (_, answer) = timeout(LONG, client.receive()).await.unwrap().unwrap();
        assert_eq!(answer, bytes(&value));
    }
}

/// Asks for several large values, and for something else before each. Reads no answer.
async fn ask_without_reading(client: &mut Client, others: &[Vec<String>]) {
    for other in others {
        client.send("", &[other]).await.unwrap();
        client.send("", &[&["GET", "large"]]).await.unwrap();
    }
}

#[tokio::test]
async fn a_client_that_does_not_read_holds_up_no_search() {
    let server = Server::start(None).await;
    let mut client = server.native("", None).await.unwrap();
    client
        .call(&["SET", "large", &"v".repeat(4_000_000)])
        .await
        .unwrap();
    // Enough that the searches take longer than the first answer.
    for part in 0..20 {
        let adds: Vec<Vec<String>> = (0..500)
            .map(|i| {
                let numbers = (0..64).map(|n| ((part * 500 + i) * (n + 7) % 101).to_string());
                let start = ["VADD", "s", "VALUES", "64"].map(String::from);
                let end = [format!("{part}-{i}")];
                start.into_iter().chain(numbers).chain(end).collect()
            })
            .collect();
        for adds in adds.chunks(100) {
            let adds: Vec<&[String]> = adds.iter().map(Vec::as_slice).collect();
            client.transact(&adds).await.unwrap();
        }
    }
    let search = ["VSIM", "s", "ELE", "0-1"].map(String::from).to_vec();
    let mut silent = server.native("", None).await.unwrap();
    // As many as there can be at once for one client.
    ask_without_reading(&mut silent, &vec![search.clone(); 8]).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let found = timeout(Duration::from_secs(10), client.call(&search));
    assert!(matches!(found.await.unwrap().unwrap(), Answer::List(_)));
}

#[tokio::test]
async fn a_client_that_does_not_read_can_not_keep_its_token() {
    let server = Server::start(Some(ADMIN)).await;
    let mut admin = server.native("", Some(ADMIN)).await.unwrap();
    admin
        .call(&["SET", "large", &"v".repeat(4_000_000)])
        .await
        .unwrap();
    let made = admin
        .call(&["TOKEN.CREATE", "main", "WRITE"])
        .await
        .unwrap();
    let [token, id] = ["token", "id"].map(|name| made.get(name).unwrap().to_string());
    let mut silent = server.native("", Some(&token)).await.unwrap();
    let writes: Vec<_> = (0..6)
        .map(|i| ["SET", &format!("k{i}"), "v"].map(String::from).to_vec())
        .collect();
    ask_without_reading(&mut silent, &writes).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let revoke = ["TOKEN.REVOKE", &id];
    let revoked = timeout(Duration::from_secs(10), admin.call(&revoke));
    assert_eq!(revoked.await.unwrap().unwrap(), Answer::Flag(true));
}
