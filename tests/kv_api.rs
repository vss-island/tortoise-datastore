use actix_web::{
    http::StatusCode,
    test::{call_service, init_service, read_body, read_body_json, TestRequest},
    web::Data,
    App,
};
use serde_json::{json, Value};
use tempfile::TempDir;
use tortoise_datastore::{configure, AccessControl, LsmEngine};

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
                .app_data(Data::new(AccessControl::disabled()))
                .configure(configure),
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
async fn values_can_be_any_bytes() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    let response = send!(app, put, "/kv/a", vec![0xff, 0xfe]);
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(read_body(send!(app, get, "/kv/a")).await, vec![0xff, 0xfe]);
    let page: Value = read_body_json(send!(app, get, "/kv")).await;
    assert_eq!(page["items"][0]["value"], json!({"base64": "//4="}));

    let update = json!({"changes": [{"key": "b", "value": {"base64": "/w=="}}]});
    let response = send!(app, post, "/kv", update.to_string());
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(read_body(send!(app, get, "/kv/b")).await, vec![0xff]);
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
    let response = send!(app, get, "/branches/none/kv?start=z&end=a");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    for limit in ["0", "1001", "x"] {
        let response = send!(app, get, &format!("/kv?limit={}", limit));
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}

/// What an agent does: try something in branches, compare, keep one and drop the rest.
#[actix_web::test]
async fn try_changes_in_branches_then_merge_or_drop() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    for key in ["a", "b", "c"] {
        send!(app, put, &format!("/kv/{}", key), "old");
    }
    let response = send!(app, put, "/branches/try-1");
    assert_eq!(response.status(), StatusCode::CREATED);
    let body: Value = read_body_json(response).await;
    assert_eq!(body, json!({"name": "try-1", "parent": "main"}));
    assert_eq!(
        send!(app, put, "/branches/try-1").status(),
        StatusCode::CONFLICT
    );
    send!(app, put, "/branches/try-2?from=try-1");

    send!(app, put, "/branches/try-1/kv/a", "new");
    send!(app, delete, "/branches/try-1/kv/b");
    send!(app, put, "/branches/try-1/kv/x/y%20z", "added");
    assert_eq!(
        read_body(send!(app, get, "/branches/try-1/kv/x/y%20z")).await,
        "added"
    );
    // Neither main nor the other branch sees any of it.
    for uri in ["/kv", "/branches/main/kv", "/branches/try-2/kv"] {
        assert_eq!(scan!(app, uri).0, ["a", "b", "c"], "{}", uri);
    }
    assert_eq!(scan!(app, "/branches/try-1/kv").0, ["a", "c", "x/y z"]);

    let changes: Value = read_body_json(send!(app, get, "/branches/try-1/changes?limit=2")).await;
    assert_eq!(
        changes,
        json!({
            "items": [
                {"key": "a", "before": "old", "after": "new"},
                {"key": "b", "before": "old", "after": null},
            ],
            "next": "x/y z",
        })
    );
    let changes: Value =
        read_body_json(send!(app, get, "/branches/try-1/changes?start=x/y%20z")).await;
    assert_eq!(changes["items"][0]["after"], "added");
    assert_eq!(changes["next"], Value::Null);

    // Main changed too. Only the key that both changed is in the way.
    send!(app, put, "/kv/a", "other");
    send!(app, put, "/kv/c", "kept");
    let response = send!(app, post, "/branches/try-1/merge");
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let body: Value = read_body_json(response).await;
    assert_eq!(
        body,
        json!({"conflicts": [{"key": "a", "base": "old", "branch": "new", "parent": "other"}], "total": 1})
    );
    assert_eq!(scan!(app, "/kv").0, ["a", "b", "c"]);

    let response = send!(app, post, "/branches/try-1/merge?on_conflict=branch");
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = read_body_json(response).await;
    assert_eq!(body, json!({"merged": 3}));
    assert_eq!(scan!(app, "/kv").0, ["a", "c", "x/y z"]);
    assert_eq!(read_body(send!(app, get, "/kv/a")).await, "new");
    assert_eq!(read_body(send!(app, get, "/kv/c")).await, "kept");

    assert_eq!(
        send!(app, delete, "/branches/try-1").status(),
        StatusCode::NO_CONTENT
    );
    let list: Value = read_body_json(send!(app, get, "/branches")).await;
    assert_eq!(
        list["items"],
        json!([{"name": "main", "parent": null}, {"name": "try-2", "parent": null}])
    );
    assert_eq!(scan!(app, "/branches/try-2/kv").0, ["a", "b", "c"]);
    assert_eq!(
        send!(app, post, "/branches/try-2/merge").status(),
        StatusCode::CONFLICT
    );
}

#[actix_web::test]
async fn refreshes_a_branch() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    send!(app, put, "/kv/a", "old");
    send!(app, put, "/branches/try-1");
    send!(app, put, "/branches/try-1/kv/a", "new");
    send!(app, put, "/branches/try-1/kv/b", "added");
    send!(app, put, "/kv/a", "other");
    send!(app, put, "/kv/c", "later");

    let response = send!(app, post, "/branches/try-1/refresh");
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let body: Value = read_body_json(response).await;
    assert_eq!(
        body,
        json!({"conflicts": [{"key": "a", "base": "old", "branch": "new", "parent": "other"}], "total": 1})
    );
    assert_eq!(scan!(app, "/branches/try-1/kv").0, ["a", "b"]);

    let response = send!(app, post, "/branches/try-1/refresh?on_conflict=parent");
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = read_body_json(response).await;
    assert_eq!(body, json!({"changes": 1}));
    assert_eq!(scan!(app, "/branches/try-1/kv").0, ["a", "b", "c"]);
    let a = send!(app, get, "/branches/try-1/kv/a");
    assert_eq!(read_body(a).await, "other");
    assert_eq!(scan!(app, "/kv").0, ["a", "c"]);
}

#[actix_web::test]
async fn reports_wrong_uses_of_branches() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    for uri in [
        "/branches/no/kv",
        "/branches/no/kv/a",
        "/branches/no/changes",
    ] {
        let response = send!(app, get, uri);
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(read_body(response).await, "There is no branch named no");
    }
    for response in [
        send!(app, put, "/branches/no/kv/a", "v"),
        send!(app, delete, "/branches/no"),
        send!(app, post, "/branches/no/merge"),
        send!(app, post, "/branches/no/refresh"),
        send!(app, put, "/branches/b?from=no"),
    ] {
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    for response in [
        send!(app, put, "/branches/a%20b"),
        send!(app, delete, "/branches/main"),
        send!(app, post, "/branches/main/merge"),
        send!(app, post, "/branches/main/merge?on_conflict=x"),
    ] {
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
    for uri in ["/kv/a%FF", "/kv/a%FE", "/branches/main/kv/a%C3"] {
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

/// Sends a request with headers, and returns its status and ETag.
macro_rules! send_if {
    ($app:expr, $method:ident, $uri:expr, $headers:expr) => {{
        let mut request = TestRequest::$method().uri($uri).set_payload("new");
        for (name, value) in $headers {
            request = request.append_header((name, value.to_string()));
        }
        let response = call_service(&$app, request.to_request()).await;
        let etag = response.headers().get("ETag");
        let etag = etag.map(|value| value.to_str().unwrap().to_string());
        (response.status().as_u16(), etag)
    }};
}

const NO_HEADERS: [(&str, &str); 0] = [];

#[actix_web::test]
async fn single_changes_can_depend_on_what_the_key_holds() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    send!(app, put, "/branches/b");
    for uri in ["/kv/a", "/branches/b/kv/a"] {
        let only_new = [("If-None-Match", "*")];
        let only_existing = [("If-Match", "*")];
        assert_eq!(send_if!(app, put, uri, only_existing).0, 412);
        assert_eq!(send_if!(app, delete, uri, only_existing).0, 412);
        assert_eq!(send!(app, get, uri).status(), StatusCode::NOT_FOUND);

        let (status, first) = send_if!(app, put, uri, only_new);
        assert_eq!(status, 204);
        let first = first.unwrap();
        assert_eq!(send_if!(app, put, uri, only_new), (412, None));
        assert_eq!(
            send_if!(app, get, uri, NO_HEADERS),
            (200, Some(first.clone()))
        );

        let (status, second) = send_if!(app, put, uri, [("If-Match", &first)]);
        assert_eq!(status, 204);
        let second = second.unwrap();
        assert_ne!(first, second);
        for method_status in [
            send_if!(app, put, uri, [("If-Match", &first)]).0,
            send_if!(app, delete, uri, [("If-Match", &first)]).0,
        ] {
            assert_eq!(method_status, 412);
        }

        // Nothing that can't be checked is ignored.
        let unquoted = second.trim_matches('"');
        let bad = [
            vec![("If-Match", "")],
            vec![("If-Match", "\"other\"")],
            vec![("If-Match", "W/\"1-00000000\"")],
            vec![("If-Match", &second), ("If-Match", &first)],
            vec![("If-Match", &second), ("If-None-Match", "*")],
            vec![("If-None-Match", &first)],
        ];
        for headers in bad {
            assert_eq!(send_if!(app, put, uri, headers.clone()).0, 400);
            assert_eq!(send_if!(app, delete, uri, headers).0, 400);
        }
        assert_eq!(
            send_if!(app, get, uri, NO_HEADERS),
            (200, Some(second.clone()))
        );
        assert_eq!(send_if!(app, delete, uri, [("If-Match", unquoted)]).0, 204);
        assert_eq!(send_if!(app, delete, uri, [("If-Match", unquoted)]).0, 412);
    }
}

#[actix_web::test]
async fn updates_several_keys_or_none() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    send!(app, put, "/branches/b");
    for uri in ["/kv", "/branches/b/kv"] {
        send!(app, put, &format!("{uri}/stock"), "3");
        send!(app, put, &format!("{uri}/cart"), "1");
        let list: Value = read_body_json(send!(app, get, uri)).await;
        let stock = &list["items"][1]["version"];
        assert!(stock.is_string());
        let update = json!({
            "if": [{"key": "stock", "version": stock}, {"key": "order", "version": null}],
            "changes": [
                {"key": "stock", "value": "2"},
                {"key": "order", "value": "1 item"},
                {"key": "cart", "value": null},
                {"key": "nothing", "value": null},
            ],
        })
        .to_string();

        let response = send!(app, post, uri, update.clone());
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = read_body_json(response).await;
        let list: Value = read_body_json(send!(app, get, uri)).await;
        let (order, stock) = (&list["items"][0], &list["items"][1]);
        assert_eq!(list["items"].as_array().unwrap().len(), 2);
        assert_eq!(
            (&order["value"], &stock["value"]),
            (&json!("1 item"), &json!("2"))
        );
        assert_eq!(
            body,
            json!({"items": [
                {"key": "stock", "version": stock["version"]},
                {"key": "order", "version": order["version"]},
                {"key": "cart", "version": null},
                {"key": "nothing", "version": null},
            ]})
        );

        let response = send!(app, post, uri, update);
        assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
        let body: Value = read_body_json(response).await;
        assert_eq!(
            body,
            json!({"refused": [
                {"key": "stock", "version": stock["version"]},
                {"key": "order", "version": order["version"]},
            ]})
        );
        let after: Value = read_body_json(send!(app, get, uri)).await;
        assert_eq!(after, list);
    }
}

#[actix_web::test]
async fn rejects_updates_that_are_not_clear() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    let change = |key: &str| json!({"key": key, "value": "v"});
    let many: Vec<Value> = (0..1001).map(|i| change(&i.to_string())).collect();
    let check = json!({"key": "a", "version": null});
    for body in [
        json!(null),
        json!({}),
        json!({"if": []}),
        json!({"changes": [{"key": "a"}]}),
        json!({"changes": [{"key": "a", "value": 1}]}),
        json!({"changes": [change("a"), change("b"), change("a")]}),
        json!({"changes": [change("a"), change("")]}),
        json!({"changes": [change("a"), change(&"k".repeat(16 * 1024 + 1))]}),
        json!({"changes": many}),
        json!({"changes": [change("a")], "if": vec![&check; 1001]}),
        // A misspelt condition must not turn into no condition.
        json!({"changes": [change("a")], "iff": [check]}),
        json!({"changes": [change("a")], "if": [{"key": "a"}]}),
        json!({"changes": [change("a")], "if": [{"key": "a", "version": "1"}]}),
        json!({"changes": [change("a")], "if": [{"key": "a", "version": null, "x": 1}]}),
    ] {
        let response = send!(app, post, "/kv", body.to_string());
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{body}");
    }
    let largest = json!({"changes": many[..1000], "if": vec![&check; 1000]});
    let missing = send!(app, post, "/branches/no/kv", largest.to_string());
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert!(scan!(app, "/kv").0.is_empty());
    let response = send!(app, post, "/kv", largest.to_string());
    assert_eq!(response.status(), StatusCode::OK);

    let too_large = json!({"changes": [{"key": "a", "value": "v".repeat(256 * 1024)}]});
    let response = send!(app, post, "/kv", too_large.to_string());
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[actix_web::test]
async fn pages_of_large_values_end_early_and_lose_nothing() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    let expected: Vec<String> = (10..50).map(|i| format!("k{i}")).collect();
    let put_all = |branch: &'static str, letter: &'static str| {
        let (app, expected) = (&app, &expected);
        async move {
            for key in expected {
                let uri = format!("/branches/{branch}/kv/{key}");
                let response = send!(app, put, &uri, letter.repeat(256 * 1024));
                assert_eq!(response.status(), StatusCode::NO_CONTENT);
            }
        }
    };
    put_all("main", "a").await;
    send!(app, put, "/branches/b");
    put_all("b", "b").await;

    // 4 MiB is 16 of these values, less the size of the keys. A change has two values.
    for (uri, page_len) in [("/kv", 15), ("/branches/b/changes", 7)] {
        let mut found = Vec::new();
        let mut start = Some(String::new());
        while let Some(from) = start {
            let (keys, next) = scan!(app, &format!("{uri}?limit=1000&start={from}"));
            assert!(keys.len() == page_len || next.is_none());
            found.extend(keys);
            start = next;
        }
        assert_eq!(found, expected);
    }
}

#[actix_web::test]
async fn every_listed_item_has_its_version_however_a_page_ends() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    send!(app, put, "/branches/b");
    for i in 10..30 {
        let uri = format!("/branches/b/kv/k{i}");
        send!(app, put, &uri, "v".repeat(256 * 1024));
    }
    // The first ends by the number of items, the second by their size.
    for (limit, page_len) in [(3, 3), (1000, 15)] {
        let mut count = 0;
        let mut start = Some(String::new());
        while let Some(from) = start {
            let uri = format!("/branches/b/kv?limit={limit}&start={from}");
            let page: Value = read_body_json(send!(app, get, &uri)).await;
            let items = page["items"].as_array().unwrap();
            start = page["next"].as_str().map(str::to_string);
            assert!(items.len() == page_len || start.is_none());
            for item in items {
                let uri = format!("/branches/b/kv/{}", item["key"].as_str().unwrap());
                let (_, etag) = send_if!(app, get, &uri, NO_HEADERS);
                let version = item["version"].as_str().unwrap();
                assert_eq!(etag.unwrap(), format!("\"{version}\""));
            }
            count += items.len();
        }
        assert_eq!(count, 20);
    }
}
