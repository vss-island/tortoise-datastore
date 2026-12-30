//! What each token allows, and when it stops.

mod client;

use std::time::Duration;

use client::{command, Client, Server, ADMIN};
use tortoise_datastore::{AccessControl, ClientError, LsmEngine};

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
const COMMANDS: [(&[&str], Needs); 49] = [
    (&["GET", "a"], Needs::Read),
    (&["MGET", "a"], Needs::Read),
    (&["EXISTS", "a"], Needs::Read),
    (&["WATCH", "a"], Needs::Read),
    (&["UNWATCH"], Needs::Read),
    (&["KV.GET", "a"], Needs::Read),
    (&["KV.SCAN"], Needs::Read),
    (&["KV.CHANGES"], Needs::Read),
    (&["INDEX.LIST"], Needs::Read),
    (&["INDEX.CREATE", "t"], Needs::Write),
    (&["INDEX.DROP", "t"], Needs::Write),
    (&["SET", "a", "1"], Needs::Write),
    (&["MSET", "a", "1"], Needs::Write),
    (&["DEL", "a"], Needs::Write),
    (&["KV.SET", "a", "1"], Needs::Write),
    (&["KV.DEL", "a"], Needs::Write),
    (&["KV.UPDATE", "SET", "a", "1"], Needs::Write),
    (&["VSIM", "s", "ELE", "a"], Needs::Read),
    (&["VCARD", "s"], Needs::Read),
    (&["VDIM", "s"], Needs::Read),
    (&["VEMB", "s", "a"], Needs::Read),
    (&["VGETATTR", "s", "a"], Needs::Read),
    (&["VINFO", "s"], Needs::Read),
    (&["VISMEMBER", "s", "a"], Needs::Read),
    (&["VRANGE", "s", "-", "+"], Needs::Read),
    (&["VEC.LIST"], Needs::Read),
    (&["VADD", "s", "VALUES", "1", "1", "a"], Needs::Write),
    (&["VSETATTR", "s", "a", "{}"], Needs::Write),
    (&["VREM", "s", "a"], Needs::Write),
    (&["VEC.CREATE", "s", "2"], Needs::Write),
    (&["VEC.DROP", "s"], Needs::Write),
    (&["BRANCH.USE", "mine"], Needs::Read),
    (&["BRANCH.CHANGES", "mine"], Needs::Read),
    (&["BRANCH.LIST"], Needs::ReadAll),
    (&["BRANCH.MERGE", "mine", "PREVIEW"], Needs::ReadAll),
    (&["BRANCH.REFRESH", "mine", "PREVIEW"], Needs::ReadAll),
    (&["BRANCH.CREATE", "new"], Needs::WriteAll),
    (&["BRANCH.EXPIRE", "mine", "NEVER"], Needs::WriteAll),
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

/// These are about what a connection remembers, and in Tortoise's own protocol it doesn't.
const ONLY_REDIS: [&str; 3] = ["WATCH", "UNWATCH", "BRANCH.USE"];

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
        let own = (&["COPY.FOLLOW", "1"][..], Admin);
        for (parts, needs) in COMMANDS.into_iter().chain([own]) {
            if ONLY_REDIS.contains(&parts[0]) {
                continue;
            }
            let mut client = server.native("mine", Some(&token.0)).await.unwrap();
            let answer = client.call(parts).await;
            let refused = matches!(&answer, Err(ClientError::Refused(e)) if e.code == "NOPERM");
            assert_eq!(
                refused,
                !allowed.contains(&needs),
                "{parts:?} with {access} on {branch}: {answer:?}"
            );
        }
        // Several commands need what each of them needs.
        let mut client = server.native("mine", Some(&token.0)).await.unwrap();
        let read = [&["GET", "a"][..], &["GET", "b"]];
        assert!(client.transact(&read).await.is_ok());
        let write = [&["GET", "a"][..], &["SET", "a", "1"]];
        assert_eq!(client.transact(&write).await.is_ok(), access == "write");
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
    let mut stranger = server.native("mine", None).await.unwrap();
    for parts in COMMANDS
        .map(|(parts, _)| parts)
        .iter()
        .chain([&&["PING"][..], &&["NONSENSE"][..]])
    {
        match stranger.call(parts).await {
            Err(ClientError::Refused(e)) => assert_eq!(e.code, "NOAUTH", "{parts:?}"),
            other => panic!("{parts:?}: {other:?}"),
        }
    }
    assert!(server.native("mine", Some("wrong")).await.is_err());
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
async fn tokens_survive_a_restart_until_revoked() {
    let dir = tempfile::tempdir().unwrap();
    let engine = LsmEngine::open(dir.path()).unwrap();
    let restart = || async {
        let access = AccessControl::open(dir.path(), Some(ADMIN)).unwrap();
        Server::start_with(engine.clone(), access).await
    };
    let server = restart().await;
    let mut admin = server.log_in(&[ADMIN]).await;
    let (token, id) = new_token(&mut admin, "main", "read").await;
    let secret = token.rsplit('_').next().unwrap();
    let file = dir.path().join("tokens.json");
    assert!(!std::fs::read_to_string(&file).unwrap().contains(secret));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&file).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    // The tokens limit access, so the server must not start without checking them.
    assert!(AccessControl::open(dir.path(), None).is_err());

    let server = restart().await;
    server.log_in(&[&token]).await;
    let mut admin = server.log_in(&[ADMIN]).await;
    let list = admin.call(&["TOKEN.LIST"]).await;
    let expected = format!("[[id {id} branch main access read created_at ");
    assert!(list.starts_with(&expected), "{list}");
    assert!(!list.contains(secret) && !list.contains("hash"));
    admin.expect(&["TOKEN.REVOKE", &id], "1").await;

    let server = restart().await;
    let mut stranger = server.connect().await;
    stranger.expect_error(&["AUTH", &token], "WRONGPASS").await;
}

#[tokio::test]
async fn dropping_a_branch_only_revokes_its_own_tokens() {
    let server = Server::start(Some(ADMIN)).await;
    let mut admin = server.log_in(&[ADMIN]).await;
    admin.expect(&["BRANCH.CREATE", "try"], "OK").await;
    let (reader, _) = new_token(&mut admin, "*", "read").await;
    let (main, _) = new_token(&mut admin, "main", "read").await;
    // Main can't be dropped. `*` means every branch in a token, but here it is only a name that
    // no branch has.
    admin.expect_error(&["BRANCH.DROP", "main"], "ERR").await;
    admin.expect_error(&["BRANCH.DROP", "*"], "NOBRANCH").await;
    admin.expect(&["BRANCH.DROP", "try"], "OK").await;
    for token in [reader, main] {
        let mut client = server.log_in(&[&token]).await;
        client.expect(&["EXISTS", "a"], "0").await;
    }
}

#[tokio::test]
async fn rejects_wrong_token_requests() {
    let server = Server::start(Some(ADMIN)).await;
    let mut admin = server.log_in(&[ADMIN]).await;
    for wrong in [
        &["TOKEN.CREATE"][..],
        &["TOKEN.CREATE", "main"],
        &["TOKEN.CREATE", "main", "all"],
        // A misspelt limit must not turn into no limit.
        &["TOKEN.CREATE", "main", "read", "EXPIRES", "5"],
        &["TOKEN.CREATE", "main", "read", "EXPIRESIN"],
        &["TOKEN.CREATE", "main", "read", "EXPIRESIN", "0"],
        &["TOKEN.CREATE", "main", "read", "EXPIRESIN", "-1"],
        &[
            "TOKEN.CREATE",
            "main",
            "read",
            "EXPIRESIN",
            "18446744073709551615",
        ],
    ] {
        admin.expect_error(wrong, "ERR").await;
    }
    for name in ["none", "a b"] {
        let request = ["TOKEN.CREATE", name, "read"];
        admin.expect_error(&request, "NOBRANCH").await;
    }
    admin.expect(&["TOKEN.LIST"], "[]").await;
}

#[test]
fn unusable_settings_stop_the_server() {
    let dir = tempfile::tempdir().unwrap();
    for weak in ["short", "has spaces in the middle of it"] {
        assert!(AccessControl::open(dir.path(), Some(weak)).is_err());
    }
    std::fs::write(dir.path().join("tokens.json"), "{\"half").unwrap();
    assert!(AccessControl::open(dir.path(), Some(ADMIN)).is_err());
}

#[tokio::test]
async fn a_value_that_arrives_after_the_token_is_gone_is_not_stored() {
    let server = Server::start(Some(ADMIN)).await;
    let mut admin = server.log_in(&[ADMIN]).await;
    let set = command(&["SET", "a", "late"]);
    let (start, end) = set.split_at(set.len() - 4);

    let (token, id) = new_token(&mut admin, "main", "write").await;
    let mut revoked = server.log_in(&[&token]).await;
    revoked.send(start).await;
    admin.expect(&["TOKEN.REVOKE", &id], "1").await;
    revoked.send(end).await;
    assert!(revoked.read().await.starts_with("-NOAUTH"));

    let made = ["TOKEN.CREATE", "main", "write", "EXPIRESIN", "3"];
    let made = admin.call(&made).await;
    let mut expired = server.log_in(&[made.split(' ').nth(1).unwrap()]).await;
    expired.send(start).await;
    tokio::time::sleep(Duration::from_millis(3100)).await;
    expired.send(end).await;
    assert!(expired.read().await.starts_with("-NOAUTH"));
    admin.expect(&["EXISTS", "a"], "0").await;
    admin.expect(&["TOKEN.LIST"], "[]").await;
}
