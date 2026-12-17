//! R08f: pagination end-to-end (mockito).
//!
//! Üç stil × üç fetch yolu kapsanır:
//! - `link_header` → `oa_get` TVF + `max_pages` tavanı
//! - `cursor` → `oa_get` TVF (body token + `start_token`)
//! - `page` → V2-a eager probe (registered table) + V2-c lazy provider
//!   (required-query pushdown ile birlikte)

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use mockito::Matcher;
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

async fn count_star(ctx: &SessionContext, sql: &str) -> i64 {
    let df = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn link_header_follows_next_across_pages() {
    let mut server = mockito::Server::new_async().await;
    let url = server.url();
    // 3 sayfa, RFC 8288 `Link` header zinciri (mutlak URL).
    let p1 = server
        .mock("GET", "/items")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_header("link", &format!("<{}/items2>; rel=\"next\"", url))
        .with_body(r#"[{"id":1},{"id":2}]"#)
        .expect(1)
        .create_async()
        .await;
    let p2 = server
        .mock("GET", "/items2")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_header("link", &format!("<{}/items3>; rel=\"next\"", url))
        .with_body(r#"[{"id":3},{"id":4}]"#)
        .expect(1)
        .create_async()
        .await;
    let p3 = server
        .mock("GET", "/items3")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":5}]"#)
        .expect(1)
        .create_async()
        .await;

    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": url, "pagination": {"style": "link_header"}}),
        ))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    let c = count_star(&ctx, "SELECT count(*) AS c FROM oa_get('/items')").await;
    assert_eq!(c, 5, "3 sayfanın tüm satırları birleşmeli");
    p1.assert_async().await;
    p2.assert_async().await;
    p3.assert_async().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn link_header_respects_max_pages_cap() {
    let mut server = mockito::Server::new_async().await;
    let url = server.url();
    let p1 = server
        .mock("GET", "/items")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_header("link", &format!("<{}/items2>; rel=\"next\"", url))
        .with_body(r#"[{"id":1},{"id":2}]"#)
        .expect(1)
        .create_async()
        .await;
    let p2 = server
        .mock("GET", "/items2")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_header("link", &format!("<{}/items3>; rel=\"next\"", url))
        .with_body(r#"[{"id":3},{"id":4}]"#)
        .expect(1)
        .create_async()
        .await;
    // max_pages=2 → 3. sayfa hiç istenmemeli.
    let p3 = server
        .mock("GET", "/items3")
        .with_status(200)
        .with_body(r#"[{"id":5}]"#)
        .expect(0)
        .create_async()
        .await;

    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": url, "pagination": {"style": "link_header", "max_pages": 2}}),
        ))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    let c = count_star(&ctx, "SELECT count(*) AS c FROM oa_get('/items')").await;
    assert_eq!(c, 4, "max_pages=2 → sadece ilk iki sayfa");
    p1.assert_async().await;
    p2.assert_async().await;
    p3.assert_async().await; // expect(0) → çağrılmadığını doğrula
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cursor_follows_body_token() {
    let mut server = mockito::Server::new_async().await;
    let url = server.url();
    // start_token=c1 → her istek ?cursor=cN; son sayfada `next` yok.
    let p1 = server
        .mock("GET", "/items")
        .match_query(Matcher::UrlEncoded("cursor".into(), "c1".into()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"data":[{"id":1},{"id":2}],"next":"c2"}"#)
        .expect(1)
        .create_async()
        .await;
    let p2 = server
        .mock("GET", "/items")
        .match_query(Matcher::UrlEncoded("cursor".into(), "c2".into()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"data":[{"id":3}],"next":"c3"}"#)
        .expect(1)
        .create_async()
        .await;
    let p3 = server
        .mock("GET", "/items")
        .match_query(Matcher::UrlEncoded("cursor".into(), "c3".into()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"data":[{"id":4}]}"#) // next yok → dur
        .expect(1)
        .create_async()
        .await;

    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": url, "pagination": {
                "style": "cursor", "next_field": "next",
                "token_param": "cursor", "start_token": "c1"
            }}),
        ))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    let c = count_star(&ctx, "SELECT count(*) AS c FROM oa_get('/items')").await;
    assert_eq!(c, 4);
    p1.assert_async().await;
    p2.assert_async().await;
    p3.assert_async().await;
}

fn spec_items_array() -> String {
    // operationId yok → table adı path'ten: `items` (parametersiz GET).
    serde_json::json!({
        "openapi": "3.0.0",
        "info": {"title": "t", "version": "1"},
        "paths": {"/items": {"get": {"responses": {"200": {"description": "ok",
            "content": {"application/json": {"schema": {
                "type": "array",
                "items": {"type": "object", "properties": {"id": {"type": "integer"}}}
            }}}}}}}}
    })
    .to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn page_style_eager_probe_registered_table() {
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_items_array())
        .create_async()
        .await;
    // size=2 → satır < 2 olan sayfa son sayfa. p3 = 1 satır → dur.
    let p1 = server
        .mock("GET", "/items")
        .match_query(Matcher::UrlEncoded("page".into(), "1".into()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1},{"id":2}]"#)
        .expect(1)
        .create_async()
        .await;
    let p2 = server
        .mock("GET", "/items")
        .match_query(Matcher::UrlEncoded("page".into(), "2".into()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":3},{"id":4}]"#)
        .expect(1)
        .create_async()
        .await;
    let p3 = server
        .mock("GET", "/items")
        .match_query(Matcher::UrlEncoded("page".into(), "3".into()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":5}]"#)
        .expect(1)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": url, "spec_url": spec_url, "pagination": {
                "style": "page", "page_param": "page", "size": 2
            }}),
        ))
        .unwrap();
    let ctx = SessionContext::new();
    // Eager probe register sırasında 3 sayfayı çeker → MemTable (5 satır).
    Arc::clone(&conn).register(&ctx).await.unwrap();

    let c = count_star(&ctx, "SELECT count(*) AS c FROM oa.\"default\".items").await;
    assert_eq!(c, 5);
    p1.assert_async().await;
    p2.assert_async().await;
    p3.assert_async().await;
}

fn spec_orders_required_query() -> String {
    serde_json::json!({
        "openapi": "3.0.0",
        "info": {"title": "t", "version": "1"},
        "paths": {"/orders": {"get": {
            "operationId": "listOrders",
            "parameters": [
                {"name": "status", "in": "query", "required": true, "schema": {"type": "string"}}
            ],
            "responses": {"200": {"description": "ok", "content": {"application/json": {"schema": {
                "type": "array",
                "items": {"type": "object", "properties": {
                    "id": {"type": "integer"},
                    "status": {"type": "string"}
                }}
            }}}}}
        }}}
    })
    .to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn page_style_lazy_provider_with_required_query() {
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_orders_required_query())
        .create_async()
        .await;
    // required-query pushdown (status=open) + page pagination birlikte:
    // her istek ?status=open&page=N. size=2 → p3 (1 satır) son sayfa.
    let q = |page: &str| {
        Matcher::AllOf(vec![
            Matcher::UrlEncoded("status".into(), "open".into()),
            Matcher::UrlEncoded("page".into(), page.into()),
        ])
    };
    let p1 = server
        .mock("GET", "/orders")
        .match_query(q("1"))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"status":"open"},{"id":2,"status":"open"}]"#)
        .expect(1)
        .create_async()
        .await;
    let p2 = server
        .mock("GET", "/orders")
        .match_query(q("2"))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":3,"status":"open"},{"id":4,"status":"open"}]"#)
        .expect(1)
        .create_async()
        .await;
    let p3 = server
        .mock("GET", "/orders")
        .match_query(q("3"))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":5,"status":"open"}]"#)
        .expect(1)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": url, "spec_url": spec_url, "pagination": {
                "style": "page", "page_param": "page", "size": 2
            }}),
        ))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    let c = count_star(
        &ctx,
        "SELECT count(*) AS c FROM oa.\"default\".list_orders WHERE status = 'open'",
    )
    .await;
    assert_eq!(c, 5);
    p1.assert_async().await;
    p2.assert_async().await;
    p3.assert_async().await;
}
