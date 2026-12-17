//! R08h: write support (SQL `INSERT INTO` → HTTP POST) end-to-end.
//!
//! Üç savunma katmanı test edilir:
//!
//! 1. `writable: true` connector config (default false) — yoksa salt-okunur.
//! 2. Build-time auth guard — writable connector auth'suz reddedilir.
//! 3. Runtime kill-switch — `RUSTRINO_ALLOW_WRITES` env truthy olmalı.
//!
//! Ayrıca multi-connector pattern: aynı URL'e api_ro (read) + api_rw (write).
//!
//! `RUSTRINO_ALLOW_WRITES` process-global olduğundan, env'e dokunan testler
//! ortak bir `Mutex` ile serileştirilir (paralel koşumda flake önlenir).

use std::sync::{Arc, OnceLock};

use datafusion::prelude::SessionContext;
use rustrino_connector_openapi::OpenApiBuilder;
use rustrino_core::{ConnectorBuilder, ConnectorConfig};
use tokio::sync::Mutex;

/// `RUSTRINO_ALLOW_WRITES` env'ine dokunan testleri serileştiren global kilit.
/// `tokio::sync::Mutex` — guard `.await` noktaları boyunca tutulabilir (Send).
fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn cfg(catalog: &str, options: serde_json::Value) -> ConnectorConfig {
    serde_json::from_value(serde_json::json!({
        "kind": "openapi",
        "catalog": catalog,
        "options": options,
    }))
    .unwrap()
}

/// GET (tablo/şema için) + POST (yazma) aynı `/orders` path'inde.
fn spec_orders_collection() -> String {
    serde_json::json!({
        "openapi": "3.0.0",
        "info": {"title": "t", "version": "1"},
        "paths": {"/orders": {
            "get": {
                "operationId": "listOrders",
                "responses": {"200": {"description": "ok", "content": {"application/json": {"schema": {
                    "type": "array",
                    "items": {"type": "object", "properties": {
                        "id": {"type": "integer"},
                        "item": {"type": "string"}
                    }}
                }}}}}
            },
            "post": {"operationId": "createOrder", "responses": {"201": {"description": "created"}}}
        }}
    })
    .to_string()
}

async fn build_and_register(catalog: &str, options: serde_json::Value) -> SessionContext {
    let conn = OpenApiBuilder.build(&cfg(catalog, options)).unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();
    ctx
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_insert_flow_with_auth_and_killswitch() {
    let _guard = env_lock().lock().await;
    std::env::set_var("RUSTRINO_ALLOW_WRITES", "1");
    std::env::set_var("RUSTRINO_TEST_WRITE_TOKEN", "sekret");

    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_orders_collection())
        .create_async()
        .await;
    let post = server
        .mock("POST", "/orders")
        .match_header("authorization", "Bearer sekret")
        .match_body(mockito::Matcher::Regex(r#""item""#.into()))
        .with_status(201)
        .with_body("{}")
        .expect(2)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let ctx = build_and_register(
        "api",
        serde_json::json!({
            "url": url, "spec_url": spec_url,
            "writable": true,
            "auth_bearer_env": "RUSTRINO_TEST_WRITE_TOKEN"
        }),
    )
    .await;

    ctx.sql("INSERT INTO api.\"default\".list_orders (id, item) VALUES (1, 'a'), (2, 'b')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    post.assert_async().await;

    std::env::remove_var("RUSTRINO_ALLOW_WRITES");
    std::env::remove_var("RUSTRINO_TEST_WRITE_TOKEN");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn insert_rejected_when_not_writable() {
    let _guard = env_lock().lock().await;
    std::env::set_var("RUSTRINO_ALLOW_WRITES", "1");

    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_orders_collection())
        .create_async()
        .await;
    // writable yok → parametresiz endpoint eager-probe yolundan
    // `ReadOnlyTable(MemTable)` olarak register edilir; bunun için register
    // sırasında GET /orders probe'u cevaplanmalı.
    let _get = server
        .mock("GET", "/orders")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"item":"x"}]"#)
        .expect_at_least(1)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    // writable belirtilmedi → default false → salt-okunur.
    let ctx =
        build_and_register("api", serde_json::json!({"url": url, "spec_url": spec_url})).await;

    let res = ctx
        .sql("INSERT INTO api.\"default\".list_orders (id, item) VALUES (1, 'a')")
        .await;
    // INSERT planlanırken (ya da execute'ta) salt-okunur hatası.
    let err = match res {
        Err(e) => format!("{e:#}"),
        Ok(df) => match df.collect().await {
            Err(e) => format!("{e:#}"),
            Ok(_) => panic!("salt-okunur tabloya INSERT başarılı olmamalı"),
        },
    };
    assert!(
        err.contains("salt-okunur") || err.to_lowercase().contains("writable"),
        "beklenen salt-okunur hatası, alınan: {err}"
    );

    std::env::remove_var("RUSTRINO_ALLOW_WRITES");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn insert_rejected_when_killswitch_off() {
    let _guard = env_lock().lock().await;
    std::env::remove_var("RUSTRINO_ALLOW_WRITES"); // global yazma KAPALI
    std::env::set_var("RUSTRINO_TEST_WRITE_TOKEN", "sekret");

    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_orders_collection())
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let ctx = build_and_register(
        "api",
        serde_json::json!({
            "url": url, "spec_url": spec_url,
            "writable": true,
            "auth_bearer_env": "RUSTRINO_TEST_WRITE_TOKEN"
        }),
    )
    .await;

    let res = ctx
        .sql("INSERT INTO api.\"default\".list_orders (id, item) VALUES (1, 'a')")
        .await;
    let err = match res {
        Err(e) => format!("{e:#}"),
        Ok(df) => match df.collect().await {
            Err(e) => format!("{e:#}"),
            Ok(_) => panic!("kill-switch kapalıyken INSERT başarılı olmamalı"),
        },
    };
    assert!(
        err.contains("RUSTRINO_ALLOW_WRITES"),
        "beklenen kill-switch hatası, alınan: {err}"
    );

    std::env::remove_var("RUSTRINO_TEST_WRITE_TOKEN");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writable_without_auth_rejected_at_build_time() {
    // Build-time guard: writable=true + auth yok → connector build hatası.
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_orders_collection())
        .create_async()
        .await;
    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);

    let res = OpenApiBuilder.build(&cfg(
        "api",
        serde_json::json!({"url": url, "spec_url": spec_url, "writable": true}),
    ));
    assert!(res.is_err(), "auth'suz writable connector reddedilmeli");
    let msg = format!("{:#}", res.err().unwrap());
    assert!(
        msg.contains("writable") && msg.to_lowercase().contains("auth"),
        "beklenen auth-gerekli hatası, alınan: {msg}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_connector_same_url_ro_and_rw() {
    // Aynı URL'e iki connector: api_ro (salt-okunur) + api_rw (yazılabilir,
    // yetkili token). Read api_ro'dan, write api_rw'ye gider.
    let _guard = env_lock().lock().await;
    std::env::set_var("RUSTRINO_ALLOW_WRITES", "1");
    std::env::set_var("RUSTRINO_TEST_RW_TOKEN", "rw-token");

    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_orders_collection())
        .expect_at_least(1)
        .create_async()
        .await;
    // Okuma (api_ro): GET /orders → 2 satır. Auth header YOK (read-only token).
    let get = server
        .mock("GET", "/orders")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"item":"x"},{"id":2,"item":"y"}]"#)
        .expect_at_least(1)
        .create_async()
        .await;
    // Yazma (api_rw): POST /orders, elevated token.
    let post = server
        .mock("POST", "/orders")
        .match_header("authorization", "Bearer rw-token")
        .with_status(201)
        .with_body("{}")
        .expect(1)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);

    // api_ro — writable yok, auth yok (salt-okunur).
    let ro = OpenApiBuilder
        .build(&cfg(
            "api_ro",
            serde_json::json!({"url": url, "spec_url": spec_url}),
        ))
        .unwrap();
    // api_rw — writable + elevated auth.
    let rw = OpenApiBuilder
        .build(&cfg(
            "api_rw",
            serde_json::json!({
                "url": url, "spec_url": spec_url,
                "writable": true, "auth_bearer_env": "RUSTRINO_TEST_RW_TOKEN"
            }),
        ))
        .unwrap();

    let ctx = SessionContext::new();
    Arc::clone(&ro).register(&ctx).await.unwrap();
    Arc::clone(&rw).register(&ctx).await.unwrap();

    // Read from api_ro
    let df = ctx
        .sql("SELECT count(*) AS c FROM api_ro.\"default\".list_orders")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let c = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(c, 2);

    // Write to api_rw
    ctx.sql("INSERT INTO api_rw.\"default\".list_orders (id, item) VALUES (3, 'z')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    get.assert_async().await;
    post.assert_async().await;

    std::env::remove_var("RUSTRINO_ALLOW_WRITES");
    std::env::remove_var("RUSTRINO_TEST_RW_TOKEN");
}

// ─── R08h-2: DELETE / UPDATE / write_methods allowlist ─────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_maps_filter_to_query_and_sends_http_delete() {
    let _guard = env_lock().lock().await;
    std::env::set_var("RUSTRINO_ALLOW_WRITES", "1");
    std::env::set_var("RUSTRINO_TEST_WRITE_TOKEN", "sekret");

    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_orders_collection())
        .create_async()
        .await;
    // DataFusion DELETE/UPDATE'i `Dml(Filter(scan))` olarak planlar → tablo
    // önce TARANIR (WHERE değerlendirmesi için), sonra delete_from/update
    // çağrılır. Bu yüzden GET /orders de mock'lanmalı (HTTP connector için
    // gerçek-dünya notu: DELETE/UPDATE önce bir okuma maliyeti getirir).
    let _get = server
        .mock("GET", "/orders")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"item":"x"}]"#)
        .expect_at_least(1)
        .create_async()
        .await;
    // DELETE FROM ... WHERE item='x' → HTTP DELETE /orders
    let del = server
        .mock("DELETE", mockito::Matcher::Any)
        .match_header("authorization", "Bearer sekret")
        .with_status(204)
        .expect(1)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let ctx = build_and_register(
        "api",
        serde_json::json!({
            "url": url, "spec_url": spec_url,
            "writable": true, "write_methods": ["POST", "DELETE"],
            "auth_bearer_env": "RUSTRINO_TEST_WRITE_TOKEN"
        }),
    )
    .await;

    ctx.sql("DELETE FROM api.\"default\".list_orders WHERE item = 'x'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    del.assert_async().await;

    std::env::remove_var("RUSTRINO_ALLOW_WRITES");
    std::env::remove_var("RUSTRINO_TEST_WRITE_TOKEN");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_sends_put_with_assignments_body() {
    let _guard = env_lock().lock().await;
    std::env::set_var("RUSTRINO_ALLOW_WRITES", "1");
    std::env::set_var("RUSTRINO_TEST_WRITE_TOKEN", "sekret");

    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_orders_collection())
        .create_async()
        .await;
    // DELETE/UPDATE önce tablo tarar (bkz. delete testi notu) → GET /orders mock.
    let _get = server
        .mock("GET", "/orders")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"item":"x"}]"#)
        .expect_at_least(1)
        .create_async()
        .await;
    // UPDATE ... SET item='y' → HTTP PUT /orders, body içinde "item":"y"
    let put = server
        .mock("PUT", mockito::Matcher::Any)
        .match_header("authorization", "Bearer sekret")
        .match_body(mockito::Matcher::Regex(r#""item""#.into()))
        .with_status(200)
        .with_body("{}")
        .expect(1)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let ctx = build_and_register(
        "api",
        serde_json::json!({
            "url": url, "spec_url": spec_url,
            "writable": true, "write_methods": ["PUT"],
            "auth_bearer_env": "RUSTRINO_TEST_WRITE_TOKEN"
        }),
    )
    .await;

    ctx.sql("UPDATE api.\"default\".list_orders SET item = 'y' WHERE id = 1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    put.assert_async().await;

    std::env::remove_var("RUSTRINO_ALLOW_WRITES");
    std::env::remove_var("RUSTRINO_TEST_WRITE_TOKEN");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_rejected_when_not_in_write_methods_allowlist() {
    let _guard = env_lock().lock().await;
    std::env::set_var("RUSTRINO_ALLOW_WRITES", "1");
    std::env::set_var("RUSTRINO_TEST_WRITE_TOKEN", "sekret");

    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_orders_collection())
        .create_async()
        .await;
    // DELETE planlanırken tablo taranır (GET) ama allowlist guard'ı
    // delete_from içinde reddeder → GET olabilir, DELETE olmamalı.
    let _get = server
        .mock("GET", "/orders")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"item":"x"}]"#)
        .expect_at_least(0)
        .create_async()
        .await;
    // write_methods sadece POST → DELETE allowlist'te değil → reddedilmeli.
    // Hiç DELETE isteği gitmemeli.
    let del = server
        .mock("DELETE", mockito::Matcher::Any)
        .with_status(204)
        .expect(0)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let ctx = build_and_register(
        "api",
        serde_json::json!({
            "url": url, "spec_url": spec_url,
            "writable": true, "write_methods": ["POST"],
            "auth_bearer_env": "RUSTRINO_TEST_WRITE_TOKEN"
        }),
    )
    .await;

    let res = ctx
        .sql("DELETE FROM api.\"default\".list_orders WHERE id = 1")
        .await;
    let err = match res {
        Err(e) => format!("{e:#}"),
        Ok(df) => match df.collect().await {
            Err(e) => format!("{e:#}"),
            Ok(_) => panic!("DELETE allowlist'te yokken başarılı olmamalı"),
        },
    };
    assert!(
        err.contains("write_methods") || err.contains("allowlist") || err.contains("Delete"),
        "beklenen allowlist hatası, alınan: {err}"
    );
    del.assert_async().await;

    std::env::remove_var("RUSTRINO_ALLOW_WRITES");
    std::env::remove_var("RUSTRINO_TEST_WRITE_TOKEN");
}
