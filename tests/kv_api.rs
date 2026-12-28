use actix_web::{
    http::StatusCode,
    test::{call_service, init_service, read_body, read_body_json, TestRequest},
    web::Data,
    App,
};
use serde_json::Value;
use tempfile::TempDir;
use tortoise_datastore::{delete_key, get_key, put_key, scan_keys, LsmEngine};

fn new_store() -> (TempDir, LsmEngine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = LsmEngine::open(dir.path()).unwrap();
    (dir, engine)
}

macro_rules! app {
    ($engine:expr) => {
        init_service(
            App::new()
                .app_data(Data::new($engine.clone()))
                .service(scan_keys)
                .service(get_key)
                .service(put_key)
                .service(delete_key),
        )
        .await
    };
}

macro_rules! send {
    ($app:expr, $method:ident, $uri:expr) => {
        call_service(&$app, TestRequest::$method().uri($uri).to_request()).await
    };
    ($app:expr, $method:ident, $uri:expr, $body:expr) => {
        call_service(
            &$app,
            TestRequest::$method()
                .uri($uri)
                .set_payload($body)
                .to_request(),
        )
        .await
    };
}

macro_rules! scan {
    ($app:expr, $uri:expr) => {{
        let response = send!($app, get, $uri);
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = read_body_json(response).await;
        let keys: Vec<String> = body["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["key"].as_str().unwrap().to_string())
            .collect();
        (keys, body["next"].as_str().map(str::to_string))
    }};
}

#[actix_web::test]
async fn put_get_overwrite_and_delete() {
    let (_dir, engine) = new_store();
    let app = app!(engine);

    assert_eq!(send!(app, get, "/kv/a").status(), StatusCode::NOT_FOUND);
    assert_eq!(send!(app, delete, "/kv/a").status(), StatusCode::NOT_FOUND);

    assert_eq!(
        send!(app, put, "/kv/a", "one").status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        send!(app, put, "/kv/a", "two").status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(read_body(send!(app, get, "/kv/a")).await, "two");

    assert_eq!(send!(app, delete, "/kv/a").status(), StatusCode::NO_CONTENT);
    assert_eq!(send!(app, get, "/kv/a").status(), StatusCode::NOT_FOUND);
    assert_eq!(send!(app, delete, "/kv/a").status(), StatusCode::NOT_FOUND);

    send!(app, put, "/kv/a", "");
    let response = send!(app, get, "/kv/a");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(read_body(response).await, "");
}

#[actix_web::test]
async fn keys_can_hold_slashes_and_encoded_characters() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    for uri in [
        "/kv/a/b",
        "/kv/a%2Bb+c",
        "/kv/50%25%20off%3F",
        "/kv/caf%C3%A9",
    ] {
        send!(app, put, uri, uri);
        assert_eq!(read_body(send!(app, get, uri)).await, uri);
    }
    let (keys, _) = scan!(app, "/kv");
    assert_eq!(keys, ["50% off?", "a+b+c", "a/b", "café"]);
}

#[actix_web::test]
async fn rejects_values_that_are_not_text() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    let response = send!(app, put, "/kv/a", vec![0xff, 0xfe]);
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[actix_web::test]
async fn scans_by_range_prefix_and_page() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    for key in ["user:3", "order:1", "user:1", "user:2", "user:4", "zebra"] {
        send!(app, put, &format!("/kv/{}", key), "v");
    }
    send!(app, delete, "/kv/user:2");

    let (keys, next) = scan!(app, "/kv");
    assert_eq!(keys, ["order:1", "user:1", "user:3", "user:4", "zebra"]);
    assert_eq!(next, None);

    let (keys, _) = scan!(app, "/kv?start=user:1&end=user:4");
    assert_eq!(keys, ["user:1", "user:3"]);

    let (keys, next) = scan!(app, "/kv?prefix=user:&limit=2");
    assert_eq!(keys, ["user:1", "user:3"]);
    assert_eq!(next.as_deref(), Some("user:4"));

    let (keys, next) = scan!(app, "/kv?prefix=user:&limit=2&start=user:4");
    assert_eq!(keys, ["user:4"]);
    assert_eq!(next, None);

    let (keys, _) = scan!(app, "/kv?start=z&end=a");
    assert!(keys.is_empty());

    for limit in ["0", "1001", "x"] {
        let response = send!(app, get, &format!("/kv?limit={}", limit));
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}

#[actix_web::test]
async fn rejects_keys_that_are_not_text() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    // What invalid bytes turn into if they are replaced instead of rejected.
    let replaced = "/kv/a%EF%BF%BD";
    send!(app, put, replaced, "kept");
    for uri in ["/kv/a%FF", "/kv/a%FE", "/kv/a%C3"] {
        for response in [
            send!(app, put, uri, "v"),
            send!(app, get, uri),
            send!(app, delete, uri),
        ] {
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{}", uri);
        }
    }
    assert_eq!(read_body(send!(app, get, replaced)).await, "kept");
}

#[actix_web::test]
async fn limits_the_size_of_a_value() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    let largest = 256 * 1024;
    let response = send!(app, put, "/kv/a", "v".repeat(largest));
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = send!(app, put, "/kv/b", "v".repeat(largest + 1));
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}
