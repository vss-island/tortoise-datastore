//! Every limit that clients can meet, just within it and just beyond it.

mod client;

use client::{command, Client, Server, ADMIN};

const MAX_KEY: usize = 16 * 1024;
const MAX_VALUE: usize = 4 * 1024 * 1024;
const MAX_KEYS: usize = 1000;

/// Checks that `count` works and one more doesn't. `parts` makes the command.
async fn limit(client: &mut Client, count: usize, message: &str, parts: impl Fn(usize) -> String) {
    client.send(&parts(count)).await;
    let answer = client.read().await;
    assert!(!answer.starts_with('-'), "{count}: {answer}");
    client.send(&parts(count + 1)).await;
    let answer = client.read().await;
    assert!(answer.starts_with('-'), "{}: accepted", count + 1);
    assert!(answer.contains(message), "{}: {answer}", count + 1);
    client.expect(&["PING"], "PONG").await;
}

#[tokio::test]
async fn keys_and_values_have_a_largest_size() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    limit(&mut client, MAX_KEY, "Keys must have", |len| {
        command(&["SET", &"k".repeat(len), "v"])
    })
    .await;
    client.expect(&["GET", &"k".repeat(MAX_KEY)], "v").await;
    client.expect_error(&["SET", "", "v"], "ERR").await;
    client.expect_error(&["GET", ""], "ERR").await;

    limit(&mut client, MAX_VALUE, "Values can have", |len| {
        command(&["SET", "k", &"v".repeat(len)])
    })
    .await;
    assert_eq!(client.call(&["GET", "k"]).await.len(), MAX_VALUE);
    client.expect(&["SET", "k", ""], "OK").await;
    client.expect(&["GET", "k"], "").await;
    client.expect(&["EXISTS", "k"], "1").await;
}

#[tokio::test]
async fn commands_and_transactions_have_a_largest_number_of_keys() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let keys = |count: usize| (0..count).map(|i| format!("k{i}")).collect::<Vec<_>>();
    let with_keys = |name: &str, count: usize| {
        let keys = keys(count);
        let mut parts = vec![name];
        parts.extend(keys.iter().map(String::as_str));
        command(&parts)
    };
    for name in ["MGET", "EXISTS", "DEL", "WATCH"] {
        limit(&mut client, MAX_KEYS, "1000 keys", |count| {
            with_keys(name, count)
        })
        .await;
    }
    client.expect(&["UNWATCH"], "OK").await;

    limit(&mut client, MAX_KEYS, "1000 keys", |count| {
        let keys = keys(count);
        let mut parts = vec!["MSET"];
        parts.extend(keys.iter().flat_map(|key| [key.as_str(), "v"]));
        command(&parts)
    })
    .await;
    for option in ["IFEXISTS", "DEL"] {
        limit(&mut client, MAX_KEYS, "1000 conditions", |count| {
            let keys = keys(count);
            let mut parts = vec!["KV.UPDATE", "SET", "other", "v"];
            // The other change counts as well.
            let count = keys.len() - usize::from(option == "DEL");
            parts.extend(keys[..count].iter().flat_map(|key| [option, key]));
            command(&parts)
        })
        .await;
    }

    client.expect(&["MULTI"], "OK").await;
    for key in keys(MAX_KEYS) {
        client.expect(&["GET", &key], "QUEUED").await;
    }
    client.expect_error(&["GET", "k"], "ERR").await;
    client.expect_error(&["EXEC"], "EXECABORT").await;
}

#[tokio::test]
async fn pages_and_names_have_limits() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    limit(&mut client, MAX_KEYS, "limit must be", |count| {
        command(&["KV.SCAN", "LIMIT", &count.to_string()])
    })
    .await;
    for wrong in ["0", "-1", "x", "18446744073709551616"] {
        client
            .expect_error(&["KV.SCAN", "LIMIT", wrong], "ERR")
            .await;
    }
    limit(&mut client, 100, "Branch names have", |len| {
        command(&["BRANCH.CREATE", &"b".repeat(len)])
    })
    .await;
    client.expect_error(&["BRANCH.CREATE", ""], "ERR").await;

    // A page that is exactly full doesn't promise another one.
    for i in 0..3 {
        client.expect(&["SET", &format!("p{i}"), "v"], "OK").await;
    }
    for (parts, next, keys) in [
        (["PREFIX", "p", "LIMIT", "3"], "nil", 3),
        (["PREFIX", "p", "LIMIT", "2"], "p2", 2),
        // Bounds that leave nothing.
        (["START", "p1", "END", "p1"], "nil", 0),
        (["START", "p2", "END", "p1"], "nil", 0),
    ] {
        let answer = client.call(&[&["KV.SCAN"], &parts[..]].concat()).await;
        assert!(answer.starts_with(&format!("[{next} [")), "{answer}");
        assert_eq!(answer.matches(" v ").count(), keys, "{answer}");
    }
}

/// Without a token, there is only room for one.
#[tokio::test]
async fn clients_without_a_token_can_send_little() {
    let server = Server::start(Some(ADMIN)).await;
    for (len, closed) in [(4096 - 4, false), (4096 - 3, true)] {
        let mut client = server.connect().await;
        let answer = client.call(&["AUTH", &"x".repeat(len)]).await;
        assert_eq!(answer.contains("Protocol error"), closed, "{len}: {answer}");
        assert!(answer.starts_with('-'));
    }
}
