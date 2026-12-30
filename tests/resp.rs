//! The commands, as a client sees them.

mod client;

use std::sync::Arc;
use std::time::{Duration, Instant};

use client::{command, Client, Server};
use tokio::io::{
    AsyncBufReadExt, {AsyncReadExt, AsyncWriteExt},
};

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
    let get = command(&["GET", "a"]).into_bytes();
    let echo = [b"*2\r\n$4\r\nECHO\r\n", &value[..]].concat();
    for request in [get, echo] {
        client.0.write_all(&request).await.unwrap();
        let mut answer = vec![0; value.len()];
        client.0.read_exact(&mut answer).await.unwrap();
        assert_eq!(answer, value);
    }
    client.expect(&["QUIT"], "OK").await;
    assert_eq!(client.read().await, "closed");
}

#[tokio::test]
async fn invalid_keys_are_refused_wherever_a_command_has_one() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let longest = "k".repeat(16 * 1024);
    let too_long = format!("{longest}k");
    client.expect(&["SET", &longest, "1"], "OK").await;
    client.expect(&["GET", &longest], "1").await;
    for (key, reason) in [
        ("", "Keys must have 1 to 16384 bytes"),
        (&too_long, "Keys must have 1 to 16384 bytes"),
        ("\0k", "Keys can't start with a NUL character"),
    ] {
        for refused in [
            &["GET", key][..],
            &["MGET", "a", key],
            &["DEL", "a", key],
            &["MSET", "a", "1", key, "1"],
            &["WATCH", key],
            &["KV.GET", key],
            &["KV.SET", key, "1"],
            &["KV.DEL", key],
            &["KV.UPDATE", "IFMISSING", key, "SET", "a", "1"],
            &["KV.UPDATE", "SET", "a", "1", "DEL", key],
        ] {
            let answer = client.call(refused).await;
            assert!(answer.contains(reason), "{answer}");
        }
    }
    // Nothing was changed by the commands that also had a valid key.
    client.expect(&["GET", "a"], "nil").await;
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
async fn keys_are_listed_by_what_is_in_their_values() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    for (key, value) in [
        ("b:1", r#"{"tags":["x","y"]}"#),
        ("b:2", r#"{"tags":["y"]}"#),
        ("b:3", r#"{"tags":"x"}"#),
        ("c", r#"{"tags":["x"],"size":12}"#),
        ("d", "x"),
    ] {
        client.call(&["KV.SET", key, value]).await;
    }
    let scan = ["KV.SCAN", "WHERE", "tags", "x"];
    let page = client.call(&[&scan[..], &["LIMIT", "2"]].concat()).await;
    assert!(
        page.starts_with(r#"[c [[b:1 {"tags":["x","y"]} "#),
        "{page}"
    );
    assert!(page.contains("[b:3 ") && !page.contains("b:2"), "{page}");
    let page = client.call(&[&scan[..], &["START", "c"]].concat()).await;
    assert!(page.starts_with("[nil [[c "), "{page}");
    let page = client.call(&["KV.SCAN", "WHERE", "size", "12"]).await;
    assert!(page.starts_with("[nil [[c "), "{page}");
    let none = [&scan[..], &["PREFIX", "d"]].concat();
    client.expect(&none, "[nil []]").await;

    // In a branch, and after a merge that overrides what the parent has.
    client.expect(&["BRANCH.CREATE", "b"], "OK").await;
    client
        .expect(&["SET", "c", r#"{"tags":["z"]}"#], "OK")
        .await;
    client.expect(&["BRANCH.USE", "b"], "OK").await;
    client
        .expect(&["SET", "c", r#"{"tags":["y"]}"#], "OK")
        .await;
    let of_c = |text| ["KV.SCAN", "PREFIX", "c", "WHERE", "tags", text];
    client.expect(&of_c("x"), "[nil []]").await;
    client.expect(&["BRANCH.USE", "main"], "OK").await;
    let merge = ["BRANCH.MERGE", "b", "ONCONFLICT", "BRANCH"];
    client.expect(&merge, "[MERGED 1]").await;
    client.expect(&of_c("z"), "[nil []]").await;
    let page = client.call(&of_c("y")).await;
    assert!(page.starts_with("[nil [[c "), "{page}");

    client.expect(&["MULTI"], "OK").await;
    client.expect(&none, "QUEUED").await;
    client.expect(&["EXEC"], "[[nil []]]").await;
    for wrong in [
        &["KV.SCAN", "WHERE"][..],
        &["KV.SCAN", "WHERE", "tags"],
        &["KV.SCAN", "WHERE", "a", "b", "WHERE", "a", "c"],
    ] {
        client.expect_error(wrong, "ERR").await;
    }
}

#[tokio::test]
async fn indexes_are_made_listed_and_dropped() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    client.expect(&["SET", "a:1", r#"{"t":"x"}"#], "OK").await;
    let create = ["INDEX.CREATE", "t", "PREFIX", "a:"];
    client.expect(&["INDEX.DROP", "t"], "0").await;
    client.expect(&create, "1").await;
    client.expect(&create, "0").await;
    client.expect(&["INDEX.CREATE", "t"], "1").await;
    client.expect(&["BRANCH.CREATE", "b"], "OK").await;
    let both = "[[t a: READY] [t  READY]]";
    client.expect(&["INDEX.LIST"], both).await;
    client.expect(&["INDEX.DROP", "t"], "1").await;
    client.expect(&["INDEX.LIST"], "[[t a: READY]]").await;
    client.expect(&["BRANCH.CHANGES", "b"], "[nil []]").await;
    client.expect(&["BRANCH.USE", "b"], "OK").await;
    client.expect(&["INDEX.LIST"], both).await;
    client.expect(&["SET", "a:2", r#"{"t":"x"}"#], "OK").await;
    let scan = ["KV.SCAN", "PREFIX", "a:", "WHERE", "t", "x"];
    let page = client.call(&scan).await;
    assert!(page.contains("a:1") && page.contains("a:2"), "{page}");
    client.expect(&["BRANCH.MERGE", "b"], "[MERGED 1]").await;

    client.expect(&["BRANCH.USE", "main"], "OK").await;
    for i in 1..16 {
        client
            .expect(&["INDEX.CREATE", &format!("t{i}")], "1")
            .await;
    }
    client.expect_error(&["INDEX.CREATE", "t16"], "ERR").await;
    for wrong in [
        &["INDEX.CREATE"][..],
        &["INDEX.CREATE", "t", "PREFIX"],
        &["INDEX.CREATE", "t", "PREFIX", "\0v"],
        &["INDEX.CREATE", "t", "ON", "a"],
        &["INDEX.CREATE", &"t".repeat(2000)],
        &["INDEX.LIST", "t"],
    ] {
        client.expect_error(wrong, "ERR").await;
    }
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

/// Reads that arrive together are answered together, from memory or from files, but in their order
/// and none before the writes in front of it.
#[tokio::test]
async fn pipelined_reads_are_answered_like_single_ones() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let mut other = server.connect().await;
    let mut commands = String::new();
    // Enough that most of them go to data files, and answers of several MB.
    let value = |i: usize| format!("{i}-{}", "x".repeat(i % 7 * 3000));
    for i in 0..1500 {
        commands += &command(&["SET", &format!("k{i:04}"), &value(i)]);
    }
    client.send(&commands).await;
    for _ in 0..1500 {
        assert_eq!(client.read().await, "OK");
    }
    client
        .expect(&["VADD", "set", "VALUES", "1", "1", "e"], "1")
        .await;

    let (mut commands, mut expected) = (String::new(), Vec::new());
    for i in 0..1500 {
        let (key, next) = (format!("k{i:04}"), format!("k{:04}", i + 1));
        commands += &command(&["GET", &key]);
        expected.push(value(i));
        match i % 300 {
            // As many as are answered together, and more, come before each of these.
            10 => {
                commands += &command(&["SET", &key, "new"]);
                commands += &command(&["GET", &key]);
                expected.extend(["OK".to_string(), "new".to_string()]);
            }
            20 => {
                commands += &command(&["GET"]);
                expected.push("-ERR".to_string());
            }
            30 => {
                commands += &command(&["VSIM", "set", "ELE", "e"]);
                expected.push("[e]".to_string());
            }
            40 => {
                commands += &command(&["EXISTS", &key, "none", &next]);
                commands += &command(&["MGET", &key, "none"]);
                commands += &command(&["KV.GET", "none"]);
                commands += &command(&["PING"]);
                let both = format!("[{} nil]", value(i));
                expected.extend(["2", &both, "nil", "PONG"].map(String::from));
            }
            50 => {
                commands += &command(&["MULTI"]);
                commands += &command(&["GET", &key]);
                commands += &command(&["EXEC"]);
                let all = format!("[{}]", value(i));
                expected.extend(["OK", "QUEUED", &all].map(String::from));
            }
            _ => {}
        }
    }
    commands += "nonsense\r\n";
    expected.push("-ERR Protocol error".to_string());
    // At the same time, because the server stops reading while nobody takes its answers.
    let (reader, mut writer) = client.0.into_inner().into_split();
    let sending = tokio::spawn(async move {
        writer.write_all(commands.as_bytes()).await.unwrap();
        writer
    });
    let mut reader = tokio::io::BufReader::new(reader);
    for (i, expected) in expected.iter().enumerate() {
        let answer = client::read(&mut reader).await;
        match expected.starts_with('-') {
            true => assert!(answer.starts_with(expected), "{i}: {answer}"),
            false => assert!(answer == *expected, "{i}: {:.50} {:.50}", answer, expected),
        }
    }
    assert_eq!(client::read(&mut reader).await, "closed");
    sending.await.unwrap();
    other.expect(&["GET", "k0010"], "new").await;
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
    main.expect(
        &["BRANCH.LIST"],
        "[[deeper try nil] [main nil nil] [try main nil]]",
    )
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
    let version = version_of(&mut main, "a").await;
    let conflict = format!("[CONFLICTS 1 [[a 1 2 3 {version}]]]");
    main.expect(&["BRANCH.MERGE", "try"], &conflict).await;
    main.expect(&["BRANCH.REFRESH", "try"], &conflict).await;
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

async fn version_of(client: &mut Client, key: &str) -> String {
    let held = client.call(&["KV.GET", key]).await;
    held.trim_end_matches(']')
        .rsplit(' ')
        .next()
        .unwrap()
        .to_string()
}

#[tokio::test]
async fn merges_can_combine_fields() {
    let server = Server::start(None).await;
    let mut main = server.connect().await;
    let mut agent = server.connect().await;
    let ticket = r#"{"priority":null,"assignee":null}"#;
    main.expect(&["MSET", "t:1", ticket, "t:2", ticket], "OK")
        .await;
    main.expect(&["BRANCH.CREATE", "try"], "OK").await;
    agent.expect(&["BRANCH.USE", "try"], "OK").await;
    let high = r#"{"priority":"high","assignee":null}"#;
    agent
        .expect(&["MSET", "t:1", high, "t:2", high], "OK")
        .await;
    let ana = r#"{"priority":null,"assignee":"ana"}"#;
    let low = r#"{"priority":"low","assignee":"ana"}"#;
    main.expect(&["MSET", "t:1", ana, "t:2", low], "OK").await;

    let refused = main.call(&["BRANCH.MERGE", "try"]).await;
    assert!(refused.starts_with("[CONFLICTS 2 "), "{refused}");
    let refused = main.call(&["BRANCH.MERGE", "try", "FIELDS"]).await;
    assert!(refused.starts_with("[CONFLICTS 1 [[t:2 "), "{refused}");
    main.expect(&["GET", "t:1"], ana).await;

    // The branch gets a mix of both, and its parent then gets the same.
    let both = r#"{"priority":"high","assignee":"ana"}"#;
    let refresh = ["BRANCH.REFRESH", "try", "FIELDS", "ONCONFLICT", "PARENT"];
    main.expect(&refresh, "[REFRESHED 1]").await;
    agent
        .expect(&["MGET", "t:1", "t:2"], &format!("[{both} {low}]"))
        .await;
    main.expect(&["BRANCH.MERGE", "try", "IFCURRENT"], "[MERGED 1]")
        .await;
    main.expect(&["GET", "t:1"], both).await;
}

#[tokio::test]
async fn merges_and_refreshes_can_be_previewed() {
    let server = Server::start(None).await;
    let mut main = server.connect().await;
    let mut agent = server.connect().await;
    let (old, high) = (r#"{"p":1,"who":null}"#, r#"{"p":2,"who":null}"#);
    main.expect(&["MSET", "a", "1", "b", "1", "t", old], "OK")
        .await;
    main.expect(&["BRANCH.CREATE", "try"], "OK").await;
    agent.expect(&["BRANCH.USE", "try"], "OK").await;
    agent.expect(&["MSET", "a", "2", "t", high], "OK").await;
    agent.expect(&["DEL", "b"], "1").await;
    let ana = r#"{"p":1,"who":"ana"}"#;
    main.expect(&["MSET", "t", ana, "new", "1"], "OK").await;

    let refused = main.call(&["BRANCH.MERGE", "try", "PREVIEW"]).await;
    let real = main.call(&["BRANCH.MERGE", "try"]).await;
    assert!(refused.starts_with("[CONFLICTS 1 [[t "), "{refused}");
    assert_eq!(refused, real);
    let outdated = ["BRANCH.MERGE", "try", "IFCURRENT", "PREVIEW"];
    main.expect(&outdated, "[OUTDATED]").await;

    let both = r#"{"p":2,"who":"ana"}"#;
    let shown = format!("[PREVIEW nil [[a 1 2] [b 1 nil] [t {ana} {both}]]]");
    let merge = ["BRANCH.MERGE", "try", "FIELDS", "PREVIEW"];
    main.expect(&merge, &shown).await;
    let first = [&merge[..], &["LIMIT", "2"]].concat();
    main.expect(&first, "[PREVIEW t [[a 1 2] [b 1 nil]]]").await;
    let rest = [&merge[..], &["START", "t"]].concat();
    let shown = format!("[PREVIEW nil [[t {ana} {both}]]]");
    main.expect(&rest, &shown).await;
    // For the branch, other things are new.
    let refresh = ["BRANCH.REFRESH", "try", "PREVIEW", "FIELDS"];
    let shown = format!("[PREVIEW nil [[new nil 1] [t {high} {both}]]]");
    main.expect(&refresh, &shown).await;

    // Nothing has changed so far.
    main.expect(&["MGET", "a", "b", "t"], &format!("[1 1 {ana}]"))
        .await;
    agent
        .expect(
            &["MGET", "a", "b", "t", "new"],
            &format!("[2 nil {high} nil]"),
        )
        .await;
    main.expect(&["BRANCH.MERGE", "try", "FIELDS"], "[MERGED 3]")
        .await;
    main.expect(&merge, "[PREVIEW nil []]").await;

    for wrong in [
        &["LIMIT", "2"][..],
        &["START", "a"],
        &["PREVIEW", "LIMIT", "0"],
        &["PREVIEW", "START"],
    ] {
        let command = [&["BRANCH.MERGE", "try"], wrong].concat();
        main.expect_error(&command, "ERR").await;
    }
    main.expect_error(&["BRANCH.MERGE", "main", "PREVIEW"], "ERR")
        .await;
    main.expect_error(&["BRANCH.MERGE", "none", "PREVIEW"], "NOBRANCH")
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn comparing_branches_stops_when_the_client_leaves() {
    let server = Server::start(None).await;
    let mut main = server.connect().await;
    let mut agent = server.connect().await;
    main.expect(&["BRANCH.CREATE", "try"], "OK").await;
    agent.expect(&["BRANCH.USE", "try"], "OK").await;
    for i in 0..60 {
        let keys: Vec<_> = (0..1000).map(|j| format!("k{i}-{j}")).collect();
        let pairs = keys.iter().flat_map(|key| [key.as_str(), "1"]);
        let set: Vec<_> = std::iter::once("MSET").chain(pairs).collect();
        agent.expect(&set, "OK").await;
    }
    for compare in [
        &["BRANCH.CHANGES", "try", "LIMIT", "1"][..],
        &["BRANCH.MERGE", "try", "PREVIEW", "LIMIT", "1"],
        &["BRANCH.REFRESH", "try", "PREVIEW", "LIMIT", "1"],
    ] {
        let started = Instant::now();
        assert!(!main.call(compare).await.starts_with('-'));
        let one = started.elapsed();
        for _ in 0..200 {
            let mut leaving = server.connect().await;
            leaving.send(&command(compare)).await;
        }
        let started = Instant::now();
        // This has to wait for its turn, behind all those that are still there.
        while main.call(compare).await.starts_with("-BUSY") {
            assert!(started.elapsed() < Duration::from_secs(60));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Allows half the time that they would take on all cores.
        let took = started.elapsed();
        let cores = std::thread::available_parallelism().unwrap().get() as u32;
        let limit = one * (100 / cores).max(4);
        assert!(took < limit, "{compare:?}: {took:?}, and one takes {one:?}");
    }

    // A merge isn't a preview only because a key has that name, so it is still made.
    let merge = [
        "BRANCH.MERGE",
        "try",
        "RESOLVE",
        "PREVIEW",
        "MISSING",
        "BRANCH",
    ];
    let mut leaving = server.connect().await;
    leaving.send(&command(&merge)).await;
    drop(leaving);
    let started = Instant::now();
    while main.call(&["GET", "k0-0"]).await != "1" {
        assert!(started.elapsed() < Duration::from_secs(60));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn conflicts_can_be_resolved_one_by_one() {
    let server = Server::start(None).await;
    let mut main = server.connect().await;
    let mut agent = server.connect().await;
    main.expect(&["MSET", "a", "1", "b", "1", "c", "1"], "OK")
        .await;
    main.expect(&["BRANCH.CREATE", "try"], "OK").await;
    agent.expect(&["BRANCH.USE", "try"], "OK").await;
    agent
        .expect(&["MSET", "a", "2", "b", "2", "c", "2"], "OK")
        .await;
    main.expect(&["MSET", "a", "3", "b", "3"], "OK").await;
    main.expect(&["DEL", "c"], "1").await;
    let a = version_of(&mut main, "a").await;
    let b = version_of(&mut main, "b").await;
    let conflicts = format!("[CONFLICTS 3 [[a 1 2 3 {a}] [b 1 2 3 {b}] [c 1 2 nil nil]]]");
    main.expect(&["BRANCH.MERGE", "try"], &conflicts).await;

    // Another write in between, which the agent hasn't seen, is not overwritten.
    agent.expect(&["SET", "a", "2+3"], "OK").await;
    main.expect(&["SET", "a", "4"], "OK").await;
    let merge = |a: String| {
        let options = ["RESOLVE", "a", &a, "BRANCH", "RESOLVE", "b", &b, "PARENT"];
        let last = ["RESOLVE", "c", "missing", "BRANCH"];
        let all = ["BRANCH.MERGE", "try"].iter().chain(&options).chain(&last);
        all.map(|text| text.to_string()).collect::<Vec<_>>()
    };
    let now = version_of(&mut main, "a").await;
    let old: Vec<String> = merge(a);
    let old: Vec<&str> = old.iter().map(String::as_str).collect();
    main.expect(&old, &format!("[CONFLICTS 1 [[a 1 2+3 4 {now}]]]"))
        .await;
    main.expect(&["MGET", "a", "b", "c"], "[4 3 nil]").await;
    // No other option takes over then, and it doesn't matter that this is no conflict any more.
    let last = ["FIELDS", "ONCONFLICT", "BRANCH"];
    let stale = [&old[..], &last].concat();
    let refused = main.call(&stale).await;
    assert!(refused.starts_with("[CONFLICTS 1 [[a "), "{refused}");
    main.expect(&["SET", "a", "1"], "OK").await;
    let refused = main.call(&old).await;
    assert!(
        refused.starts_with("[CONFLICTS 1 [[a 1 2+3 1 "),
        "{refused}"
    );
    main.expect(&["SET", "a", "4"], "OK").await;
    let now = version_of(&mut main, "a").await;
    let new: Vec<String> = merge(now);
    let new: Vec<&str> = new.iter().map(String::as_str).collect();
    main.expect(&new, "[MERGED 2]").await;
    main.expect(&["MGET", "a", "b", "c"], "[2+3 3 2]").await;

    // This can also leave out a change that is no conflict.
    main.expect(&["BRANCH.REFRESH", "try"], "[REFRESHED 0]")
        .await;
    agent.expect(&["MSET", "a", "5", "b", "5"], "OK").await;
    let b = version_of(&mut main, "b").await;
    let merge = ["BRANCH.MERGE", "try", "RESOLVE", "b", &b, "PARENT"];
    main.expect(&merge, "[MERGED 1]").await;
    main.expect(&["MGET", "a", "b"], "[5 3]").await;

    for wrong in [
        &["RESOLVE", "\0v", "MISSING", "BRANCH"][..],
        &["RESOLVE", "a", "x", "BRANCH"],
        &["RESOLVE", "a", "MISSING", "FAIL"],
        &["RESOLVE", "a", "MISSING"],
        &[
            "RESOLVE", "a", "MISSING", "BRANCH", "RESOLVE", "a", "MISSING", "PARENT",
        ],
        &["FIELD"],
    ] {
        let command = [&["BRANCH.MERGE", "try"], wrong].concat();
        main.expect_error(&command, "ERR").await;
    }
}

#[tokio::test]
async fn a_merge_can_depend_on_a_parent_without_news() {
    let server = Server::start(None).await;
    let mut main = server.connect().await;
    let mut agent = server.connect().await;
    main.expect(&["SET", "open", "5"], "OK").await;
    for branch in ["one", "two"] {
        main.expect(&["BRANCH.CREATE", branch], "OK").await;
        agent.expect(&["BRANCH.USE", branch], "OK").await;
        agent
            .expect(&["MSET", "open", "4", branch, "closed"], "OK")
            .await;
    }
    main.expect(&["BRANCH.MERGE", "one", "IFCURRENT"], "[MERGED 2]")
        .await;
    // Without the option this would merge, because both wrote the same number.
    main.expect(&["BRANCH.MERGE", "two", "IFCURRENT"], "[OUTDATED]")
        .await;
    main.expect(&["GET", "two"], "nil").await;
    main.expect(&["BRANCH.REFRESH", "two"], "[REFRESHED 1]")
        .await;
    agent.expect(&["SET", "open", "3"], "OK").await;
    main.expect(&["BRANCH.MERGE", "two", "IFCURRENT"], "[MERGED 2]")
        .await;
    main.expect(&["GET", "open"], "3").await;
    main.expect_error(&["BRANCH.REFRESH", "two", "IFCURRENT"], "ERR")
        .await;
}

#[tokio::test]
async fn branches_can_expire() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let create = |name| ["BRANCH.CREATE", name, "EXPIRESIN", "3600", "FROM", "main"];
    client.expect(&create("a"), "OK").await;
    client.expect(&create("b"), "OK").await;
    client.expect(&["BRANCH.EXPIRE", "b", "never"], "OK").await;
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs();
    let list = client.call(&["BRANCH.LIST"]).await;
    let at = list.strip_prefix("[[a main ").unwrap();
    let (at, rest) = at.split_once(']').unwrap();
    assert!((now + 3590..=now + 3600).contains(&at.parse().unwrap()));
    assert_eq!(rest, " [b main nil] [main nil nil]]");

    for time in [
        "0",
        "-1",
        "soon",
        "18446744073709551615",
        "9223372036854775807",
    ] {
        for parts in [
            &["BRANCH.EXPIRE", "a", time][..],
            &["BRANCH.CREATE", "c", "EXPIRESIN", time],
        ] {
            client.expect_error(parts, "ERR").await;
        }
    }
    client.expect_error(&["BRANCH.EXPIRE", "a"], "ERR").await;
    client
        .expect_error(&["BRANCH.EXPIRE", "main", "9"], "ERR")
        .await;
    client
        .expect_error(&["BRANCH.EXPIRE", "c", "9"], "NOBRANCH")
        .await;
    assert_eq!(client.call(&["BRANCH.LIST"]).await, list);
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

#[tokio::test]
async fn pages_of_large_values_end_early_and_lose_nothing() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let keys: Vec<String> = (10..50).map(|i| format!("k{i}")).collect();
    let mut fill = async |letter: &str| {
        for key in &keys {
            let value = letter.repeat(256 * 1024);
            client.expect(&["SET", key, &value], "OK").await;
        }
        if letter == "a" {
            client.expect(&["BRANCH.CREATE", "b"], "OK").await;
            client.expect(&["BRANCH.USE", "b"], "OK").await;
        }
    };
    fill("a").await;
    fill("b").await;

    // 4 MiB is 16 of these values, less the size of the keys. A change has two values.
    for (list, page_len) in [(&["KV.SCAN"][..], 15), (&["BRANCH.CHANGES", "b"], 7)] {
        let mut found = Vec::new();
        let mut start = "k".to_string();
        while start != "nil" {
            let page = [list, &["LIMIT", "1000", "START", &start]].concat();
            let page = client.call(&page).await;
            let (next, items) = page[1..].split_once(' ').unwrap();
            let keys = items.split('[').skip(2);
            let keys: Vec<_> = keys.map(|item| item[..3].to_string()).collect();
            assert!(keys.len() == page_len || next == "nil");
            found.extend(keys);
            start = next.to_string();
        }
        assert_eq!(found, keys);
    }
}

#[tokio::test]
async fn invalid_branch_names_are_like_missing_branches() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    for name in ["none", "a b", ".", ""] {
        for missing in [
            &["BRANCH.USE", name][..],
            &["BRANCH.CHANGES", name],
            &["BRANCH.MERGE", name],
            &["BRANCH.REFRESH", name],
            &["BRANCH.DROP", name],
            &["BRANCH.CREATE", "new", "FROM", name],
        ] {
            client.expect_error(missing, "NOBRANCH").await;
        }
    }
    client.expect(&["BRANCH.LIST"], "[[main nil nil]]").await;
}

/// The position and the keys in an answer to KV.CHANGES.
fn position_and_keys(answer: &str) -> (String, String) {
    let inside = answer.strip_prefix('[').and_then(|a| a.strip_suffix(']'));
    let (position, keys) = inside.expect(answer).split_once(' ').expect(answer);
    (position.to_string(), keys.to_string())
}

#[tokio::test]
async fn clients_hear_which_keys_changed() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let mut other = server.connect().await;
    client.expect(&["MSET", "a", "1", "b", "1"], "OK").await;
    let (start, keys) = position_and_keys(&client.call(&["KV.CHANGES"]).await);
    assert_eq!(keys, "[]");

    other.expect(&["MSET", "a", "2", "c", "1"], "OK").await;
    other.expect(&["DEL", "b", "none"], "1").await;
    other.expect(&["SET", "a", "3"], "OK").await;
    let since = ["KV.CHANGES", "SINCE", &start];
    let (now, keys) = position_and_keys(&client.call(&since).await);
    assert_eq!(keys, "[a c b]");
    let page = client.call(&[&since[..], &["LIMIT", "1"]].concat()).await;
    let (next, keys) = position_and_keys(&page);
    assert_eq!(keys, "[a]");
    let rest = client.call(&["KV.CHANGES", "SINCE", &next]).await;
    assert_eq!(rest, format!("[{now} [c b a]]"));
    let only_c = client.call(&[&since[..], &["PREFIX", "c"]].concat()).await;
    assert_eq!(only_c, format!("[{now} [c]]"));

    // An index is not something that anybody changed.
    other.expect(&["INDEX.CREATE", "t"], "1").await;
    other.expect(&["SET", "j", r#"{"t":"x"}"#], "OK").await;
    let vector = ["VADD", "s", "VALUES", "1", "1", "e"];
    other.expect(&vector, "1").await;
    let changed = client.call(&["KV.CHANGES", "SINCE", &now]).await;
    let (now, keys) = position_and_keys(&changed);
    assert!(
        keys.starts_with("[j [s") && keys.contains("[s e]"),
        "{keys}"
    );

    // Nothing comes, and then something does.
    let started = std::time::Instant::now();
    let wait = ["KV.CHANGES", "SINCE", &now, "PREFIX", "w"];
    let nothing = [&wait[..], &["WAIT", "50"]].concat();
    client.expect(&nothing, &format!("[{now} []]")).await;
    assert!(started.elapsed().as_millis() >= 50);
    let long = command(&[&wait[..], &["wait", "3600000"]].concat());
    // Both in one go, and the answer before doesn't wait for the one after.
    client
        .send(&(command(&["GET", "a"]) + &long + &command(&["PING"])))
        .await;
    assert_eq!(client.read().await, "3");
    other.expect(&["SET", "x", "1"], "OK").await;
    other.expect(&["SET", "w1", "1"], "OK").await;
    assert!(client.read().await.ends_with(" [w1]]"));
    assert_eq!(client.read().await, "PONG");

    for refused in [
        &["KV.CHANGES", "SINCE"][..],
        &["KV.CHANGES", "SINCE", "1"],
        &["KV.CHANGES", "SINCE", &now, "WAIT", "3600001"],
        &["KV.CHANGES", "SINCE", &now, "WAIT", "-1"],
        &["KV.CHANGES", "LIMIT", "0"],
        &["KV.CHANGES", "BLOCK", "1"],
        &["KV.CHANGES", "PREFIX", &"p".repeat(16 * 1024 + 1)],
    ] {
        client.expect_error(refused, "ERR").await;
    }
    client
        .expect_error(&["KV.CHANGES", "SINCE", "0123-1"], "OLDPOSITION")
        .await;
    client.expect(&["MULTI"], "OK").await;
    client.expect_error(&["KV.CHANGES"], "ERR").await;
}

#[tokio::test]
async fn each_branch_tells_its_own_changes() {
    let server = Server::start(None).await;
    let mut main = server.connect().await;
    let mut agent = server.connect().await;
    let mut listener = server.connect().await;
    let (before, _) = position_and_keys(&main.call(&["KV.CHANGES"]).await);
    main.expect(&["BRANCH.CREATE", "try"], "OK").await;
    agent.expect(&["BRANCH.USE", "try"], "OK").await;
    // Nobody could tell what the branch looked like then.
    let since_before = ["KV.CHANGES", "SINCE", &before];
    agent.expect_error(&since_before, "OLDPOSITION").await;
    let (start, _) = position_and_keys(&agent.call(&["KV.CHANGES"]).await);

    listener
        .send(&command(&["KV.CHANGES", "SINCE", &start, "WAIT", "60000"]))
        .await;
    agent.expect(&["MSET", "a", "1", "b", "1"], "OK").await;
    main.expect(&["BRANCH.MERGE", "try"], "[MERGED 2]").await;
    let heard = listener.read().await;
    assert!(heard.ends_with(" [a b]]"), "{heard}");
    let (now, keys) = position_and_keys(&agent.call(&["KV.CHANGES", "SINCE", &start]).await);
    assert_eq!(keys, "[a b]");

    // Everything can be different after a refresh, and nothing is left after a drop.
    let wait = command(&["KV.CHANGES", "SINCE", &now, "WAIT", "60000"]);
    agent.send(&wait).await;
    main.expect(&["BRANCH.REFRESH", "try"], "[REFRESHED 0]")
        .await;
    assert!(agent.read().await.starts_with("-OLDPOSITION"));
    let (now, _) = position_and_keys(&agent.call(&["KV.CHANGES"]).await);
    let wait = command(&["KV.CHANGES", "SINCE", &now, "WAIT", "60000"]);
    agent.send(&wait).await;
    main.expect(&["BRANCH.DROP", "try"], "OK").await;
    assert!(agent.read().await.starts_with("-NOBRANCH"));
    agent.expect_error(&["KV.CHANGES"], "NOBRANCH").await;
}

/// Clients like redis-cli go on after a login that failed, and must not change `main` then.
#[tokio::test]
async fn a_failed_login_does_not_lead_to_main() {
    let server = Server::start(None).await;
    let mut main = server.connect().await;
    main.expect(&["BRANCH.CREATE", "try"], "OK").await;
    for (login, error) in [
        // What redis-cli makes of redis://try@host.
        (&["AUTH", "try"][..], "ERR"),
        (&["AUTH", "gone", "x"], "NOBRANCH"),
        (&["HELLO", "3", "AUTH", "gone", "x"], "NOBRANCH"),
        (&["HELLO", "9", "AUTH", "try", "x"], "NOPROTO"),
        (&["AUTH", "try", "x", "more"], "ERR"),
    ] {
        let mut client = server.connect().await;
        client.expect_error(login, error).await;
        client.expect_error(&["SET", "a", "1"], "NOAUTH").await;
        let large = "v".repeat(10_000);
        client.expect_error(&["SET", "a", &large], "NOAUTH").await;
        // It can still log in, and a mistake after that changes nothing.
        client.expect(&["AUTH", "try", "x"], "OK").await;
        client.expect_error(login, error).await;
        client.expect(&["SET", "a", "1"], "OK").await;
    }
    main.expect(&["GET", "a"], "nil").await;
    main.expect_error(&["BRANCH.CREATE", "default"], "ERR")
        .await;
    // As clients send a password without a user in RESP 3.
    main.expect(&["AUTH", "default", "x"], "OK").await;
    main.expect(&["GET", "a"], "nil").await;
}
