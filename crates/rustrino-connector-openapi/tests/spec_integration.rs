//! V2-a: spec-driven `register_table` end-to-end testi (mockito).
//!
//! Mock HTTP sunucusunda hem OpenAPI 3.x spec'i hem de keşfedilen
//! endpoint'leri serve ediyoruz; `OpenApiBuilder` → `Connector::register`
//! akışıyla `<catalog>.default.<table>` 3-parça path SQL üzerinden
//! sorgulanabilir hale geliyor.

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use rustrino_connector_openapi::OpenApiBuilder;
use rustrino_core::{ConnectorBuilder, ConnectorConfig};

fn cfg(catalog: &str, options: serde_json::Value) -> ConnectorConfig {
    serde_json::from_value(serde_json::json!({
        "kind": "openapi",
        "catalog": catalog,
        "options": options,
    }))
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spec_url_registers_parametersiz_endpoints_as_tables() {
    let mut server = mockito::Server::new_async().await;

    // 1) Spec endpoint
    let spec_body = serde_json::json!({
        "openapi": "3.0.0",
        "info": {"title": "test", "version": "1"},
        "paths": {
            "/posts":   {"get": {"operationId": "listPosts", "responses": {"200": {"description": "ok"}}}},
            "/users":   {"get": {"operationId": "listUsers", "responses": {"200": {"description": "ok"}}}},
            "/posts/{id}": {"get": {"operationId": "getPost", "parameters": [{"name": "id", "in": "path", "required": true, "schema": {"type": "integer"}}], "responses": {"200": {"description": "ok"}}}}
        }
    })
    .to_string();
    let _spec_mock = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(spec_body)
        .create_async()
        .await;

    // 2) Keşfedilecek endpoint'ler
    let _posts_mock = server
        .mock("GET", "/posts")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"title":"a"},{"id":2,"title":"b"}]"#)
        .expect_at_least(1)
        .create_async()
        .await;
    let _users_mock = server
        .mock("GET", "/users")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"name":"alice"},{"id":2,"name":"bob"},{"id":3,"name":"carol"}]"#)
        .expect_at_least(1)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", server.url());
    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({
                "url": url,
                "spec_url": spec_url,
            }),
        ))
        .unwrap();

    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    // operationId `listPosts` → `list_posts`; `listUsers` → `list_users`.
    // Path-param'lı `getPost` atlanmalı.
    let posts = ctx
        .sql("SELECT count(*) AS c FROM oa.\"default\".list_posts")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(posts.len(), 1);
    let arr = posts[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(arr.value(0), 2);

    let users = ctx
        .sql("SELECT count(*) AS c FROM oa.\"default\".list_users")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let arr = users[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(arr.value(0), 3);

    // Path-param'lı endpoint atlanmalı: getPost → register edilmedi
    let bad = ctx.sql("SELECT * FROM oa.\"default\".get_post").await;
    assert!(
        bad.is_err(),
        "path-param endpoint table olarak register edilmemeli"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compat_true_coerces_all_columns_to_utf8() {
    // V2-a parametersiz path: response int + string. compat=true →
    // her iki kolon da Utf8'a coerce edilir.
    let mut server = mockito::Server::new_async().await;
    let spec_body = serde_json::json!({
        "openapi": "3.0.0",
        "info": {"title": "t", "version": "1"},
        "paths": {
            "/items": {"get": {
                "operationId": "listItems",
                "responses": {"200": {"description": "ok", "content": {"application/json": {"schema": {
                    "type": "array",
                    "items": {"type": "object", "properties": {
                        "id":   {"type": "integer"},
                        "name": {"type": "string"}
                    }}
                }}}}}
            }}
        }
    })
    .to_string();
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_body)
        .create_async()
        .await;
    let _items = server
        .mock("GET", "/items")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"name":"alpha"},{"id":2,"name":"beta"}]"#)
        .expect_at_least(1)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({
                "url": url,
                "spec_url": spec_url,
                "compat": true,
            }),
        ))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    // String concat'ı yalnızca Utf8 kabul eder; id Int64 olsaydı plan
    // hata verirdi. compat=true → id Utf8 → concat çalışmalı.
    let df = ctx
        .sql(
            "SELECT id || '-' || name AS combo FROM oa.\"default\".list_items \
             ORDER BY combo",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(df.len(), 1);
    let arr = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap();
    assert_eq!(arr.value(0), "1-alpha");
    assert_eq!(arr.value(1), "2-beta");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_spec_keeps_v1_tvf_only() {
    // Spec verilmediğinde V2 register'a girmez; V1 TVF (`oa_get`) hâlâ
    // çalışır, catalog ise default DataFusion catalog'unda yer almaz.
    let mut server = mockito::Server::new_async().await;
    let _ = server
        .mock("GET", "/anything")
        .with_status(200)
        .with_body(r#"[{"k":1}]"#)
        .create_async()
        .await;

    let conn = OpenApiBuilder
        .build(&cfg("oa", serde_json::json!({"url": server.url()})))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    // V1 TVF çalışıyor
    let df = ctx
        .sql("SELECT count(*) FROM oa_get('/anything')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(df.len(), 1);

    // V2 catalog yok
    let bad = ctx.sql("SELECT * FROM oa.\"default\".anything").await;
    assert!(bad.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oa_get_tvf_compat_true_coerces_to_utf8() {
    // V1 oa_get TVF'nin 3. argümanı `compat` (Java connector parite,
    // qw_raw'la aynı). compat=true → response flatten sonrası tüm
    // kolonlar Utf8'a coerce; default (false) → typed inference.
    let mut server = mockito::Server::new_async().await;
    let _items = server
        .mock("GET", "/items")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"name":"alpha"},{"id":2,"name":"beta"}]"#)
        .expect_at_least(1)
        .create_async()
        .await;

    let conn = OpenApiBuilder
        .build(&cfg("oa", serde_json::json!({"url": server.url()})))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    // compat=true ile id Utf8 → string concat çalışır.
    let df = ctx
        .sql("SELECT id || '-' || name AS combo FROM oa_get('/items', NULL, true) ORDER BY combo")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(df.len(), 1);
    let arr = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap();
    assert_eq!(arr.value(0), "1-alpha");
    assert_eq!(arr.value(1), "2-beta");
}
