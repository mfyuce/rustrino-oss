//! V2-b: path-param'lı endpoint için `OpenApiTableProvider` end-to-end.
//!
//! Senaryolar:
//! - WHERE eq filter ile path-template doldur, fetch + flatten,
//!   `<catalog>.default.<table>` 3-parça SELECT round-trip.
//! - Required path-param için WHERE eksik → plan-time error.

use std::sync::Arc;

use datafusion::arrow::array::Array;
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

fn spec_body() -> String {
    serde_json::json!({
        "openapi": "3.0.0",
        "info": {"title": "test", "version": "1"},
        "paths": {
            "/users/{id}": {"get": {
                "operationId": "getUser",
                "parameters": [
                    {"name": "id", "in": "path", "required": true, "schema": {"type": "integer"}}
                ],
                "responses": {"200": {"description": "ok", "content": {"application/json": {"schema": {
                    "type": "object",
                    "required": ["id"],
                    "properties": {
                        "id": {"type": "integer"},
                        "name": {"type": "string"}
                    }
                }}}}}
            }}
        }
    })
    .to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn path_param_eq_filter_substitutes_url_and_fetches() {
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(spec_body())
        .create_async()
        .await;
    let resource = server
        .mock("GET", "/users/5")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"id":5,"name":"alice"}"#)
        .expect(1)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": url, "spec_url": spec_url}),
        ))
        .unwrap();

    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    let df = ctx
        .sql("SELECT name FROM oa.\"default\".get_user WHERE id = 5")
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
    assert_eq!(arr.value(0), "alice");
    resource.assert_async().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn response_with_missing_and_extra_columns_aligns_to_declared_schema() {
    // Spec: id (int) + name (string). Response: id + extra (drop) +
    // name eksik → name null kolonu olarak gelir.
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_body())
        .create_async()
        .await;
    let _resource = server
        .mock("GET", "/users/9")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"id":9,"extra":"ignored-by-align"}"#)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": url, "spec_url": spec_url}),
        ))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    let df = ctx
        .sql("SELECT id, name FROM oa.\"default\".get_user WHERE id = 9")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(df.len(), 1);
    let id = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(id.value(0), 9);
    let name = df[0]
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap();
    assert!(name.is_null(0), "spec'te name var ama response yok → null");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_cast_fails_on_unparseable_value() {
    // Spec id=integer; response id="abc" (parse fail). Default safe
    // cast `id` null'a düşürür ve sorgu yeşil tamamlanır; `strict_cast=
    // true` config'i ise External error olarak bubble up etmeli.
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_body())
        .create_async()
        .await;
    let _resource = server
        .mock("GET", "/users/7")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"id":"abc","name":"alice"}"#)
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
                "strict_cast": true,
            }),
        ))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    let res = ctx
        .sql("SELECT id, name FROM oa.\"default\".get_user WHERE id = 7")
        .await
        .unwrap()
        .collect()
        .await;
    assert!(res.is_err(), "strict_cast=true unparseable id → error");
    let msg = format!("{:#}", res.unwrap_err());
    assert!(
        msg.contains("strict=true") || msg.contains("cast"),
        "msg={msg}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compat_true_coerces_path_param_provider_schema_to_utf8() {
    // V2-b/c path-param yolu: spec id=integer + name=string. compat=true
    // → her iki kolon da Utf8'a indirgenmeli (Java connector parite).
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_body())
        .create_async()
        .await;
    let _resource = server
        .mock("GET", "/users/3")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"id":3,"name":"alice"}"#)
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

    // compat → id Utf8, '-' string ile concat çalışır.
    let df = ctx
        .sql("SELECT id || '-' || name AS combo FROM oa.\"default\".get_user WHERE id = '3'")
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
    assert_eq!(arr.value(0), "3-alice");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_required_path_filter_errors_at_plan_time() {
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_body())
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": url, "spec_url": spec_url}),
        ))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    // WHERE id = N yok → fill_path Plan error.
    let res = ctx
        .sql("SELECT name FROM oa.\"default\".get_user")
        .await
        .unwrap()
        .collect()
        .await;
    assert!(res.is_err(), "WHERE eq filter olmadan path-param error");
    let msg = format!("{:#}", res.unwrap_err());
    assert!(
        msg.contains("required path param") || msg.contains("path param"),
        "msg={msg}"
    );
}
