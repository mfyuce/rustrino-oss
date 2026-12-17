//! V2-c: query-param'lı endpoint için `OpenApiTableProvider` end-to-end.
//!
//! - Required query-param eq filter ile fetch (`?status=open`)
//! - Optional query-param eksik → query string boş, sadece path
//! - Required query-param için missing filter → plan-time error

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

fn spec_with_required_query() -> String {
    serde_json::json!({
        "openapi": "3.0.0",
        "info": {"title": "test", "version": "1"},
        "paths": {
            "/orders": {"get": {
                "operationId": "listOrders",
                "parameters": [
                    {"name": "status", "in": "query", "required": true, "schema": {"type": "string"}},
                    {"name": "limit",  "in": "query", "required": false, "schema": {"type": "integer"}}
                ],
                "responses": {"200": {"description": "ok", "content": {"application/json": {"schema": {
                    "type": "array",
                    "items": {"type": "object", "required": ["id"], "properties": {
                        "id": {"type": "integer"},
                        "status": {"type": "string"}
                    }}
                }}}}}
            }}
        }
    })
    .to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn required_query_param_pushed_down() {
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_with_required_query())
        .create_async()
        .await;
    let resource = server
        .mock("GET", mockito::Matcher::Any)
        .match_query(mockito::Matcher::UrlEncoded("status".into(), "open".into()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"status":"open"},{"id":2,"status":"open"}]"#)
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
        .sql("SELECT count(id) AS c FROM oa.\"default\".list_orders WHERE status = 'open'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let arr = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(arr.value(0), 2);
    resource.assert_async().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_required_query_filter_errors() {
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_with_required_query())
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

    let res = ctx
        .sql("SELECT * FROM oa.\"default\".list_orders")
        .await
        .unwrap()
        .collect()
        .await;
    assert!(
        res.is_err(),
        "WHERE eq filter olmadan required query → error"
    );
    let msg = format!("{:#}", res.unwrap_err());
    assert!(
        msg.contains("required query param") || msg.contains("query param"),
        "msg={msg}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn special_chars_in_query_value_are_percent_encoded() {
    // Özel karakter (`a&b c`) → `a%26b%20c`. mockito `match_query`
    // decoded değerle eşleştirir, yani `match_query("status", "a&b c")`
    // ile yakalama anlamlı (decode edilmiş halde gelmesi beklenir).
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_with_required_query())
        .create_async()
        .await;
    let resource = server
        .mock("GET", "/orders")
        .match_query(mockito::Matcher::UrlEncoded(
            "status".into(),
            "a&b c".into(),
        ))
        .with_status(200)
        .with_body(r#"[{"id":1,"status":"a&b c"}]"#)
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

    let _ = ctx
        .sql("SELECT id FROM oa.\"default\".list_orders WHERE status = 'a&b c'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    resource.assert_async().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_list_query_param_emits_repeated_keys() {
    // `WHERE status IN ('open', 'closed')` → `?status=open&status=closed`
    // (OpenAPI 3 form/explode=true paritesi).
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_with_required_query())
        .create_async()
        .await;
    // mockito `UrlEncoded` aynı key'in tekrar etmesinde son değeri saklar;
    // repeated-key encoding'i regex ile doğrula.
    let resource = server
        .mock("GET", "/orders")
        .match_query(mockito::Matcher::Regex(
            "status=open.*status=closed|status=closed.*status=open".into(),
        ))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"status":"open"},{"id":2,"status":"closed"}]"#)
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
        .sql("SELECT count(id) AS c FROM oa.\"default\".list_orders WHERE status IN ('open', 'closed')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let arr = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(arr.value(0), 2);
    resource.assert_async().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn optional_query_param_omitted_when_no_filter() {
    // status=required, limit=optional. WHERE'de yalnızca status verirsek
    // query string sadece status'ü içermeli (limit yok).
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_with_required_query())
        .create_async()
        .await;
    let resource = server
        .mock("GET", "/orders")
        .match_query(mockito::Matcher::AllOf(vec![mockito::Matcher::UrlEncoded(
            "status".into(),
            "open".into(),
        )]))
        .with_status(200)
        .with_body(r#"[{"id":7,"status":"open"}]"#)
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

    let _ = ctx
        .sql("SELECT id FROM oa.\"default\".list_orders WHERE status = 'open'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    resource.assert_async().await;
}
