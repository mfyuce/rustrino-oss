//! Server-level e2e: OpenAPI connector + spec auto-register + HTTP /query
//! roundtrip.
//!
//! Senaryo:
//! 1. mockito server kur — `/openapi.json` (V2-a parametersiz GET) ve
//!    keşfedilen `/users` endpoint'ini serve eder.
//! 2. Tempdir'e openapi connector config (`oa.json`) yaz; spec_url +
//!    base url mockito'ya bakar.
//! 3. `Harness::start_with_connector_dir(tempdir)` ile rustrino
//!    alt-process'i bu config'le başlat.
//! 4. HTTP `POST /query` ile `SELECT count(*) FROM oa.default.list_users`
//!    çek; arrow-json yanıtı parse edip satır sayısını doğrula.
//!
//! Bu test mevcut `server_e2e.rs` paritesinde — fakat dış connector
//! (mockito) ile e2e flow doğruluyor (spec fetch + register + scan).

use std::fs;

mod common;
use common::Harness;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn openapi_connector_register_and_query_via_http() {
    let mut server = mockito::Server::new_async().await;
    let spec_body = serde_json::json!({
        "openapi": "3.0.0",
        "info": {"title": "test", "version": "1"},
        "paths": {
            "/users": {"get": {
                "operationId": "listUsers",
                "responses": {"200": {"description": "ok"}}
            }}
        }
    })
    .to_string();
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(spec_body)
        .create_async()
        .await;
    let _users = server
        .mock("GET", "/users")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"name":"alpha"},{"id":2,"name":"beta"},{"id":3,"name":"carol"}]"#)
        .expect_at_least(1)
        .create_async()
        .await;

    let conn_dir = tempfile::tempdir().expect("tempdir");
    let url = server.url();
    let oa_cfg = serde_json::json!({
        "kind": "openapi",
        "catalog": "oa",
        "options": {
            "url": url,
            "spec_url": format!("{}/openapi.json", url),
        }
    });
    fs::write(
        conn_dir.path().join("oa.json"),
        serde_json::to_vec_pretty(&oa_cfg).unwrap(),
    )
    .expect("write oa.json");

    let harness = Harness::start_with_connector_dir(conn_dir).await;

    // POST /query ile arrow-json döner — satır sayısını count(*) ile
    // çekip doğrula. Body düz SQL string.
    let client = reqwest::Client::new();
    let resp = client
        .post(harness.http_url("/query"))
        .body(r#"SELECT count(*) AS c FROM oa."default".list_users"#)
        .send()
        .await
        .expect("send /query");
    assert!(
        resp.status().is_success(),
        "POST /query başarısız: {:?}",
        resp.status()
    );
    let body: serde_json::Value = resp.json().await.expect("arrow-json parse");
    // arrow-json bir array of objects döner — ilk satırın `c` alanı.
    let rows = body.as_array().expect("response array bekleniyor");
    assert_eq!(rows.len(), 1, "tek satır bekleniyor: {body:?}");
    let count = rows[0]
        .get("c")
        .and_then(|v| v.as_i64())
        .expect("c alanı integer");
    assert_eq!(count, 3, "list_users 3 satır vermeli: {body:?}");
}
