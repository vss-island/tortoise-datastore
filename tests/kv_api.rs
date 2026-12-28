use actix_web::{
    http::StatusCode,
    test::{call_service, init_service, read_body, read_body_json, TestRequest},
    web::Data,
    App,
};
use serde_json::{json, Value};
use std::fs::{self, File};
use tempfile::TempDir;
use tortoise_datastore::{
    delete_key, get_key, get_probe, put_key, scan_keys, update_probe, LsmEngine,
};

fn new_store() -> (TempDir, LsmEngine) {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("sst")).unwrap();
    File::create(dir.path().join("wal.log")).unwrap();
    let engine = LsmEngine::open(dir.path()).unwrap();
    (dir, engine)
}

macro_rules! app {
    ($engine:expr) => {
        init_service(
            App::new()
                .app_data(Data::new($engine.clone()))
                .service(update_probe)
                .service(get_probe)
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
    for uri in ["/kv/a/b", "/kv/50%25%20off%3F", "/kv/caf%C3%A9"] {
        send!(app, put, uri, uri);
        assert_eq!(read_body(send!(app, get, uri)).await, uri);
    }
    let (keys, _) = scan!(app, "/kv");
    assert_eq!(keys, ["50% off?", "a/b", "café"]);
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
async fn delete_wins_over_a_timestamp_ahead_of_the_clock() {
    let (_dir, engine) = new_store();
    let far_future = 99_999_999_999_999;
    engine
        .set("k".into(), "v".into(), far_future)
        .await
        .unwrap();

    assert!(engine.delete("k".into()).await.unwrap());
    assert!(engine.get("k".into()).await.unwrap().is_none());

    // A write that is older than the delete arrives late.
    engine
        .set("k".into(), "late".into(), far_future)
        .await
        .unwrap();
    assert!(engine.get("k".into()).await.unwrap().is_none());

    engine.put("k".into(), "new".into()).await.unwrap();
    let record = engine.get("k".into()).await.unwrap().unwrap();
    assert_eq!(record.value.as_deref(), Some("new"));
}

#[actix_web::test]
async fn probe_routes_still_work_and_probes_can_be_deleted() {
    let (_dir, engine) = new_store();
    let app = app!(engine);
    let payload = json!({
        "probeId": "p1", "eventId": "e1", "messageType": "spaceCartography",
        "eventTransmissionTime": 1000,
        "messageData": [{
            "measureName": "n", "measureCode": "SCSED", "measureUnit": "u", "measureValue": "1",
            "measureValueDescription": "d", "measureType": "t", "componentReading": "2"
        }]
    });
    let request = TestRequest::put()
        .uri("/probe/p1/event/e1")
        .set_json(&payload)
        .to_request();
    assert_eq!(call_service(&app, request).await.status(), StatusCode::OK);

    // The probe route answers before its write is applied.
    let mut response = send!(app, get, "/probe/p1/latest");
    for _ in 0..100 {
        if response.status() == StatusCode::OK {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        response = send!(app, get, "/probe/p1/latest");
    }
    let body: Value = read_body_json(response).await;
    assert_eq!(body["eventId"], "e1");
    assert_eq!(body["eventTransmissionTime"], 1000);

    assert_eq!(
        send!(app, delete, "/kv/p1").status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        send!(app, get, "/probe/p1/latest").status(),
        StatusCode::NOT_FOUND
    );

    send!(app, put, "/kv/p2", "not a probe");
    assert_eq!(
        send!(app, get, "/probe/p2/latest").status(),
        StatusCode::NOT_FOUND
    );
}
