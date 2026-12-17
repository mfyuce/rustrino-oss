//! R08g: range pushdown end-to-end (mockito).
//!
//! `range_params` config bir kolonun `>=`/`<=`/`>`/`<` sınırlarını query
//! param adlarına map'ler. Range pushdown — query-param pushdown gibi —
//! yalnızca **lazy provider**'da çalışır (parameter-free olmayan endpoint).
//! Bu yüzden testler required-query (`status`) + range kolonu (`created`)
//! kombinasyonu kullanır; mevcut query-param testlerinin desenini izler.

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
                    "status": {"type": "string"},
                    "created": {"type": "string"}
                }}
            }}}}}
        }}}
    })
    .to_string()
}

async fn count_id(ctx: &SessionContext, sql: &str) -> i64 {
    let df = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_gte_lte_pushed_down_as_mapped_query_params() {
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_orders_required_query())
        .create_async()
        .await;
    // WHERE status='open' AND created >= '2024-01-01' AND created <= '2024-12-31'
    // → ?status=open&created_from=2024-01-01&created_to=2024-12-31
    let resource = server
        .mock("GET", "/orders")
        .match_query(Matcher::AllOf(vec![
            Matcher::UrlEncoded("status".into(), "open".into()),
            Matcher::UrlEncoded("created_from".into(), "2024-01-01".into()),
            Matcher::UrlEncoded("created_to".into(), "2024-12-31".into()),
        ]))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"status":"open","created":"2024-06-01"}]"#)
        .expect(1)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": url, "spec_url": spec_url, "range_params": {
                "created": { "gte": "created_from", "lte": "created_to" }
            }}),
        ))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    let c = count_id(
        &ctx,
        "SELECT count(id) AS c FROM oa.\"default\".list_orders \
         WHERE status = 'open' AND created >= '2024-01-01' AND created <= '2024-12-31'",
    )
    .await;
    assert_eq!(c, 1);
    resource.assert_async().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unmapped_bound_is_not_pushed_but_query_still_succeeds() {
    // `created` sadece `gte` map'li; `created <= …` (lte) map'siz → server'a
    // gönderilmez. Sorgu yine de çalışır (downstream DataFusion re-apply).
    let mut server = mockito::Server::new_async().await;
    let _spec = server
        .mock("GET", "/openapi.json")
        .with_status(200)
        .with_body(spec_orders_required_query())
        .create_async()
        .await;
    // Beklenen istek: status + created_from var; created_to YOK.
    let resource = server
        .mock("GET", "/orders")
        .match_query(Matcher::AllOf(vec![
            Matcher::UrlEncoded("status".into(), "open".into()),
            Matcher::UrlEncoded("created_from".into(), "2024-01-01".into()),
        ]))
        .with_status(200)
        .with_header("content-type", "application/json")
        // İki satır döndür; biri lte sınırının dışında. DataFusion lte'yi
        // downstream uygular → sonuç 1 satır olur.
        .with_body(
            r#"[{"id":1,"status":"open","created":"2024-06-01"},
                {"id":2,"status":"open","created":"2025-06-01"}]"#,
        )
        .expect(1)
        .create_async()
        .await;

    let url = server.url();
    let spec_url = format!("{}/openapi.json", url);
    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": url, "spec_url": spec_url, "range_params": {
                "created": { "gte": "created_from" }
            }}),
        ))
        .unwrap();
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.unwrap();

    let c = count_id(
        &ctx,
        "SELECT count(id) AS c FROM oa.\"default\".list_orders \
         WHERE status = 'open' AND created >= '2024-01-01' AND created <= '2024-12-31'",
    )
    .await;
    // created_to push edilmedi ama DataFusion lte'yi re-apply etti → 1 satır.
    assert_eq!(c, 1);
    resource.assert_async().await;
}
