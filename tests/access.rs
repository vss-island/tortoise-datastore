use std::net::SocketAddr;
use std::ops::Bound;
use std::path::Path;
use std::time::Duration;

use actix_web::{
    body::to_bytes,
    dev::ServiceResponse,
    http::{header, Method, StatusCode},
    test::{call_service, init_service, TestRequest},
    web::Data,
    App, HttpServer,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tortoise_datastore::{configure, AccessControl, LsmEngine};

const ADMIN: &str = "an-admin-token-for-tests";

async fn call(
    engine: &LsmEngine,
    access: &AccessControl,
    authorization: Option<&str>,
    (method, uri, body): (&str, &str, &str),
) -> ServiceResponse {
    let app = init_service(
        App::new()
            .app_data(Data::new(engine.clone()))
            .app_data(Data::new(access.clone()))
            .configure(configure),
    )
    .await;
    let mut request = TestRequest::default()
        .method(Method::from_bytes(method.as_bytes()).unwrap())
        .uri(uri)
        .set_payload(body.to_string());
    if let Some(value) = authorization {
        request = request.insert_header((header::AUTHORIZATION, value));
    }
    call_service(&app, request.to_request())
        .await
        .map_into_boxed_body()
}

async fn main_is_empty(engine: &LsmEngine) -> bool {
    let all = engine.scan(Bound::Unbounded, Bound::Unbounded, 1).await;
    all.unwrap().is_empty()
}

struct Store {
    engine: LsmEngine,
    access: AccessControl,
}

impl Store {
    fn open(dir: &Path) -> Store {
        Store {
            engine: LsmEngine::open(dir).unwrap(),
            access: AccessControl::open(dir, Some(ADMIN)).unwrap(),
        }
    }

    /// What a restart does to the tokens. The engine stays open, because `call` returns a
    /// response that outlives its app, and actix then never drops the app's data.
    fn reload_tokens(&mut self, dir: &Path) {
        self.access = AccessControl::open(dir, Some(ADMIN)).unwrap();
    }

    async fn status(&self, token: &str, method: &str, uri: &str, body: &str) -> u16 {
        let authorization = format!("Bearer {token}");
        let request = (method, uri, body);
        call(&self.engine, &self.access, Some(&authorization), request)
            .await
            .status()
            .as_u16()
    }

    async fn json(&self, method: &str, uri: &str, body: &str) -> Value {
        let authorization = format!("Bearer {ADMIN}");
        let request = (method, uri, body);
        let response = call(&self.engine, &self.access, Some(&authorization), request).await;
        assert!(response.status().is_success(), "{method} {uri}");
        let body = to_bytes(response.into_body()).await.unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    /// Makes a token and returns it with its id.
    async fn token(&self, request: Value) -> (String, String) {
        let made = self.json("POST", "/tokens", &request.to_string()).await;
        let text = |name: &str| made[name].as_str().unwrap().to_string();
        (text("token"), text("id"))
    }
}

const UPDATE: &str = r#"{"changes": [{"key": "b", "value": "v"}]}"#;

/// Every request of the API, and the least that a token has to allow for it.
const REQUESTS: [(&str, &str, &str, Needs); 30] = [
    ("GET", "/kv", "", Needs::ReadMain),
    ("GET", "/kv/a", "", Needs::ReadMain),
    ("PUT", "/kv/a", "v", Needs::WriteMain),
    ("DELETE", "/kv/a", "", Needs::WriteMain),
    ("POST", "/kv", UPDATE, Needs::WriteMain),
    ("GET", "/branches/main/kv", "", Needs::ReadMain),
    ("PUT", "/branches/main/kv/a", "v", Needs::WriteMain),
    ("GET", "/branches/mine/kv", "", Needs::ReadMine),
    ("GET", "/branches/mine/kv/a", "", Needs::ReadMine),
    ("PUT", "/branches/mine/kv/a", "v", Needs::WriteMine),
    ("DELETE", "/branches/mine/kv/a", "", Needs::WriteMine),
    ("POST", "/branches/mine/kv", UPDATE, Needs::WriteMine),
    ("GET", "/branches/mine/changes", "", Needs::ReadMine),
    ("GET", "/branches/other/kv", "", Needs::ReadAll),
    ("GET", "/branches/other/kv/a", "", Needs::ReadAll),
    ("GET", "/branches/other/changes", "", Needs::ReadAll),
    ("PUT", "/branches/other/kv/a", "v", Needs::WriteAll),
    ("DELETE", "/branches/other/kv/a", "", Needs::WriteAll),
    ("POST", "/branches/other/kv", UPDATE, Needs::WriteAll),
    ("GET", "/branches", "", Needs::ReadAll),
    ("PUT", "/branches/new?from=mine", "", Needs::WriteAll),
    ("POST", "/branches/mine/merge", "", Needs::WriteAll),
    ("POST", "/branches/mine/refresh", "", Needs::WriteAll),
    ("DELETE", "/branches/new", "", Needs::WriteAll),
    ("GET", "/metrics", "", Needs::ReadAll),
    ("GET", "/backups", "", Needs::ReadAll),
    ("POST", "/backups", "", Needs::WriteAll),
    ("GET", "/tokens", "", Needs::Admin),
    (
        "POST",
        "/tokens",
        r#"{"branch": "*", "access": "write"}"#,
        Needs::Admin,
    ),
    ("DELETE", "/tokens/none", "", Needs::Admin),
];

#[derive(Clone, Copy, Debug, PartialEq)]
enum Needs {
    ReadMain,
    WriteMain,
    ReadMine,
    WriteMine,
    ReadAll,
    WriteAll,
    Admin,
}

/// The access was fine, even if there was nothing to do.
fn got_through(status: u16, uri: &str) -> bool {
    // Without a backup folder, that is a conflict.
    status < 300 || status == 404 || (uri == "/backups" && status == 409)
}

#[actix_web::test]
async fn every_request_checks_the_token() {
    use Needs::*;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path());
    for branch in ["mine", "other"] {
        store.json("PUT", &format!("/branches/{branch}"), "").await;
    }
    let holders: [(&str, &str, &[Needs]); 6] = [
        ("main", "read", &[ReadMain]),
        ("main", "write", &[ReadMain, WriteMain]),
        ("mine", "read", &[ReadMine]),
        ("mine", "write", &[ReadMine, WriteMine]),
        ("*", "read", &[ReadMain, ReadMine, ReadAll]),
        (
            "*",
            "write",
            &[ReadMain, WriteMain, ReadMine, WriteMine, ReadAll, WriteAll],
        ),
    ];
    for (branch, access, allowed) in holders {
        let (token, _) = store
            .token(json!({"branch": branch, "access": access}))
            .await;
        for (method, uri, body, needs) in REQUESTS {
            let status = store.status(&token, method, uri, body).await;
            let what = format!("{method} {uri} with {access} on {branch}: {status}");
            if allowed.contains(&needs) {
                assert!(got_through(status, uri), "{what}");
            } else {
                assert_eq!(status, 403, "{what}");
            }
        }
    }
    for (method, uri, body, _) in REQUESTS {
        let status = store.status(ADMIN, method, uri, body).await;
        assert!(got_through(status, uri), "{method} {uri}: {status}");
    }
}

#[actix_web::test]
async fn requests_without_a_valid_token_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path());
    let (token, id) = store
        .token(json!({"branch": "main", "access": "write"}))
        .await;
    let wrong_secret = format!("Bearer tortoise_{id}_{}", "0".repeat(64));
    let cut_short = format!("Bearer {}", &token[..token.len() - 1]);
    let wrong_scheme = format!("Basic {token}");
    let no_scheme = token.clone();
    for authorization in [
        None,
        Some(""),
        Some("Bearer"),
        Some("Bearer "),
        Some("Bearer wrong"),
        Some("Bearer tortoise_"),
        Some("Bearer tortoise__"),
        Some(wrong_secret.as_str()),
        Some(cut_short.as_str()),
        Some(wrong_scheme.as_str()),
        Some(no_scheme.as_str()),
    ] {
        for (method, uri, body, _) in REQUESTS {
            let request = (method, uri, body);
            let response = call(&store.engine, &store.access, authorization, request).await;
            assert_eq!(
                response.status(),
                StatusCode::UNAUTHORIZED,
                "{method} {uri} with {authorization:?}"
            );
            assert_eq!(
                response.headers().get(header::WWW_AUTHENTICATE).unwrap(),
                "Bearer"
            );
        }
    }
    assert!(main_is_empty(&store.engine).await);
    // The scheme's case doesn't matter.
    let lower = format!("bearer {token}");
    let response = call(
        &store.engine,
        &store.access,
        Some(&lower),
        ("GET", "/kv", ""),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

/// Other spellings of a path must not get past the check that the usual one meets.
#[actix_web::test]
async fn odd_paths_do_not_reach_other_branches() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path());
    store.json("PUT", "/branches/mine", "").await;
    store.json("PUT", "/branches/other", "").await;
    let (token, _) = store
        .token(json!({"branch": "mine", "access": "write"}))
        .await;
    for uri in [
        "/branches/%6Fther/kv/a",
        "/branches/%6Dain/kv/a",
        "/branches/mine%2Fkv%2Fx/kv/a",
        "/branches/mine/../other/kv/a",
        "/branches/mine%2F..%2Fother/kv/a",
        "/branches/mine/kv/../../other/kv/a",
        "/branches//kv/a",
        "/branches/*/kv/a",
        "//kv/a",
        "/kv/branches/mine/kv/a",
    ] {
        store.status(&token, "PUT", uri, "v").await;
        store.status(&token, "GET", uri, "").await;
    }
    assert!(main_is_empty(&store.engine).await);
    let other = store.json("GET", "/branches/other/kv", "").await;
    assert_eq!(other["items"], json!([]));
    // A different spelling of its own branch is still its own branch.
    let status = store.status(&token, "PUT", "/branches/%6Dine/kv/a", "v");
    assert_eq!(status.await, 204);
}

#[actix_web::test]
async fn tokens_survive_a_restart_until_revoked() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(dir.path());
    let (token, id) = store
        .token(json!({"branch": "main", "access": "read"}))
        .await;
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

    store.reload_tokens(dir.path());
    assert_eq!(store.status(&token, "GET", "/kv", "").await, 200);
    let list = store.json("GET", "/tokens", "").await;
    assert_eq!(list["items"][0]["id"], json!(id));
    assert_eq!(list["items"][0]["branch"], "main");
    assert_eq!(list["items"][0]["access"], "read");
    assert!(!list.to_string().contains("hash"));

    let uri = format!("/tokens/{id}");
    assert_eq!(store.status(ADMIN, "DELETE", &uri, "").await, 204);
    assert_eq!(store.status(ADMIN, "DELETE", &uri, "").await, 404);
    assert_eq!(store.status(&token, "GET", "/kv", "").await, 401);
    store.reload_tokens(dir.path());
    assert_eq!(store.status(&token, "GET", "/kv", "").await, 401);
}

#[actix_web::test]
async fn deleting_a_branch_revokes_its_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path());
    store.json("PUT", "/branches/try", "").await;
    let (token, _) = store
        .token(json!({"branch": "try", "access": "write"}))
        .await;
    let (reader, _) = store.token(json!({"branch": "*", "access": "read"})).await;
    let (main, _) = store
        .token(json!({"branch": "main", "access": "read"}))
        .await;

    // Main can't be deleted, so trying to must not revoke its tokens.
    assert_eq!(
        store.status(ADMIN, "DELETE", "/branches/main", "").await,
        400
    );
    assert_eq!(store.status(&main, "GET", "/kv", "").await, 200);

    assert_eq!(
        store.status(ADMIN, "DELETE", "/branches/try", "").await,
        204
    );
    store.json("PUT", "/branches/try", "").await;
    let uri = "/branches/try/kv";
    assert_eq!(store.status(&token, "GET", uri, "").await, 401);
    assert_eq!(store.status(&reader, "GET", uri, "").await, 200);
}

/// `*` in a token means every branch, but in a path it is only a name that no branch has.
#[actix_web::test]
async fn deleting_a_branch_named_like_every_branch_revokes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path());
    let (token, _) = store.token(json!({"branch": "*", "access": "write"})).await;
    assert_eq!(store.status(ADMIN, "DELETE", "/branches/*", "").await, 404);
    assert_eq!(store.status(&token, "GET", "/branches", "").await, 200);
}

#[actix_web::test]
async fn invalid_branch_names_are_like_missing_branches() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path());
    let new_token = r#"{"branch": "a b", "access": "read"}"#;
    for (method, uri, body, expected) in [
        ("GET", "/branches/a%20b/kv", "", 404),
        ("GET", "/branches/a%20b/kv/k", "", 404),
        ("PUT", "/branches/a%20b/kv/k", "v", 404),
        ("DELETE", "/branches/a%20b/kv/k", "", 404),
        ("POST", "/branches/a%20b/kv", UPDATE, 404),
        ("GET", "/branches/a%20b/changes", "", 404),
        ("POST", "/branches/a%20b/merge", "", 404),
        ("POST", "/branches/a%20b/refresh", "", 404),
        ("DELETE", "/branches/a%20b", "", 404),
        ("PUT", "/branches/new?from=a%20b", "", 404),
        ("POST", "/tokens", new_token, 404),
        ("PUT", "/branches/a%20b", "", 400),
        // The same name, whether or not it is escaped.
        ("GET", "/branches/m%61in/kv", "", 200),
        ("PUT", "/branches/m%61in/kv/k", "v", 204),
    ] {
        let status = store.status(ADMIN, method, uri, body).await;
        assert_eq!(status, expected, "{method} {uri}");
    }
}

#[actix_web::test]
async fn tokens_expire() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path());
    let (token, _) = store
        .token(json!({"branch": "main", "access": "read", "expires_in": 5}))
        .await;
    assert_eq!(store.status(&token, "GET", "/kv", "").await, 200);
    tokio::time::sleep(Duration::from_millis(5100)).await;
    assert_eq!(store.status(&token, "GET", "/kv", "").await, 401);
    let list = store.json("GET", "/tokens", "").await;
    assert_eq!(list["items"], json!([]));
}

#[actix_web::test]
async fn rejects_wrong_token_requests() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path());
    for (body, status) in [
        ("", 400),
        (r#"{"branch": "main"}"#, 400),
        (r#"{"access": "read"}"#, 400),
        (r#"{"branch": "main", "access": "all"}"#, 400),
        // A misspelt limit must not turn into no limit.
        (r#"{"branch": "main", "access": "read", "expires": 5}"#, 400),
        (
            r#"{"branch": "main", "access": "read", "expires_in": 0}"#,
            400,
        ),
        (
            r#"{"branch": "main", "access": "read", "expires_in": 18446744073709551615}"#,
            400,
        ),
        (r#"{"branch": "none", "access": "read"}"#, 404),
    ] {
        assert_eq!(
            store.status(ADMIN, "POST", "/tokens", body).await,
            status,
            "{body}"
        );
    }
    let list = store.json("GET", "/tokens", "").await;
    assert_eq!(list["items"], json!([]));

    let open = AccessControl::disabled();
    let body = r#"{"branch": "main", "access": "read"}"#;
    let response = call(&store.engine, &open, None, ("POST", "/tokens", body)).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
}

#[actix_web::test]
async fn unusable_settings_stop_the_server() {
    let dir = tempfile::tempdir().unwrap();
    for weak in ["short", "has spaces in the middle of it"] {
        assert!(AccessControl::open(dir.path(), Some(weak)).is_err());
    }
    std::fs::write(dir.path().join("tokens.json"), "{\"half").unwrap();
    assert!(AccessControl::open(dir.path(), Some(ADMIN)).is_err());

    // Without access settings nothing is served, rather than everything.
    let engine = LsmEngine::open(dir.path()).unwrap();
    let app = init_service(
        App::new()
            .app_data(Data::new(engine.clone()))
            .configure(configure),
    )
    .await;
    let response = call_service(&app, TestRequest::get().uri("/kv").to_request()).await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

/// Sends the headers and half the body, and returns once the server has the headers.
async fn start_put(addr: SocketAddr, token: &str) -> TcpStream {
    let mut client = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "PUT /branches/try/kv/a HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\n\
         Expect: 100-continue\r\nContent-Length: 4\r\n\r\n"
    );
    client.write_all(head.as_bytes()).await.unwrap();
    // The server asks for the body when it starts to read it, after it checked the token.
    let mut reply = [0; 25];
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"HTTP/1.1 100 Continue\r\n\r\n");
    client.write_all(b"la").await.unwrap();
    client
}

/// Sends the rest of the body and returns the status.
async fn finish_put(mut client: TcpStream) -> String {
    client.write_all(b"te").await.unwrap();
    let mut reply = [0; 12];
    client.read_exact(&mut reply).await.unwrap();
    String::from_utf8(reply[9..].to_vec()).unwrap()
}

#[actix_web::test]
async fn a_body_that_arrives_after_the_token_is_gone_is_not_stored() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path());
    store.json("PUT", "/branches/try", "").await;
    let (engine, access) = (store.engine.clone(), store.access.clone());
    let server = HttpServer::new(move || {
        App::new()
            .app_data(Data::new(engine.clone()))
            .app_data(Data::new(access.clone()))
            .configure(configure)
    })
    .workers(1)
    .bind("127.0.0.1:0")
    .unwrap();
    let addr = server.addrs()[0];
    let server = server.run();
    let handle = server.handle();
    actix_web::rt::spawn(server);
    let value = || async {
        let uri = "/branches/try/kv/a";
        store.status(ADMIN, "GET", uri, "").await
    };

    let limited = json!({"branch": "try", "access": "write"});
    let (token, _) = store.token(limited.clone()).await;
    let put = start_put(addr, &token).await;
    assert_eq!(finish_put(put).await, "204");
    store
        .status(ADMIN, "DELETE", "/branches/try/kv/a", "")
        .await;

    let (token, id) = store.token(limited.clone()).await;
    let put = start_put(addr, &token).await;
    let uri = format!("/tokens/{id}");
    assert_eq!(store.status(ADMIN, "DELETE", &uri, "").await, 204);
    assert_eq!(finish_put(put).await, "401");
    assert_eq!(value().await, 404);

    let expiring = json!({"branch": "try", "access": "write", "expires_in": 5});
    let (token, _) = store.token(expiring).await;
    let put = start_put(addr, &token).await;
    tokio::time::sleep(Duration::from_millis(5100)).await;
    assert_eq!(finish_put(put).await, "401");
    assert_eq!(value().await, 404);

    let (token, _) = store.token(limited).await;
    let put = start_put(addr, &token).await;
    assert_eq!(
        store.status(ADMIN, "DELETE", "/branches/try", "").await,
        204
    );
    store.json("PUT", "/branches/try", "").await;
    assert_eq!(finish_put(put).await, "401");
    assert_eq!(value().await, 404);
    handle.stop(false).await;
}
