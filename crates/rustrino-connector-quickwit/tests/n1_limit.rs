//! N1: `LIMIT n` over a Quickwit relation must return at most `n` rows.
//!
//! Upstream DataFusion 53.1 drops the `fetch` of a memory source when the
//! second `ProjectionPushdown` swaps an alias-free, *reordering* projection
//! into it (`MemorySourceConfig::try_swapping_with_projection` rebuilds the
//! source with `fetch: None`). The `GlobalLimitExec` was already removed by
//! `LimitPushdown`, so nothing enforces the limit any more. All three Quickwit
//! providers materialize a `MemTable`, so they apply the scan `limit`
//! themselves. The mocks always answer with 10 hits / 10 buckets and do not
//! evaluate requests.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::prelude::SessionContext;
use rustrino_connector_quickwit::client::CacheBackendKind;
use rustrino_connector_quickwit::{QuickwitClient, QwAggTvf, QwIndexProvider, QwRawTvf};

fn client(url: String) -> Arc<QuickwitClient> {
    Arc::new(
        QuickwitClient::new(
            url,
            Duration::from_secs(2),
            Duration::from_secs(5),
            None,
            0,
            CacheBackendKind::Moka,
        )
        .expect("qw client"),
    )
}

fn ten_hits() -> Vec<u8> {
    let hits: Vec<serde_json::Value> = (0..10)
        .map(|i| {
            serde_json::json!({
                "ts": format!("2026-09-30T10:00:{i:02}Z"),
                "host": format!("h{i:02}"),
                "bytes": i
            })
        })
        .collect();
    serde_json::json!({"num_hits": 10, "elapsed_time_micros": 1, "hits": hits})
        .to_string()
        .into_bytes()
}

/// Logs every search request body; answers with `body`.
async fn search_mock(
    server: &mut mockito::ServerGuard,
    index: &str,
    body: fn() -> Vec<u8>,
) -> Arc<Mutex<Vec<serde_json::Value>>> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = log.clone();
    server
        .mock("POST", format!("/api/v1/{index}/search").as_str())
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body_from_request(move |req| {
            let sent: serde_json::Value =
                serde_json::from_slice(req.body().expect("request body")).expect("JSON body");
            sink.lock().unwrap().push(sent);
            body()
        })
        .create_async()
        .await;
    log
}

async fn row_count(ctx: &SessionContext, sql: &str) -> usize {
    ctx.sql(sql)
        .await
        .unwrap_or_else(|e| panic!("plan `{sql}`: {e}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("run `{sql}`: {e}"))
        .iter()
        .map(|b| b.num_rows())
        .sum()
}

/// Catalog path (`qw.default."<index>"`): the losing shape returns 2 rows,
/// and Quickwit is asked for 2 hits instead of the 10k cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n1_catalog_limit_with_reordering_projection() {
    let mut server = mockito::Server::new_async().await;
    let bodies = search_mock(&mut server, "big", ten_hits).await;
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
            true,
        ),
        Field::new("host", DataType::Utf8, true),
        Field::new("bytes", DataType::Int64, true),
    ]));
    let ctx = SessionContext::new();
    ctx.register_table(
        "big",
        Arc::new(QwIndexProvider::new(
            client(server.url()),
            "big".into(),
            schema,
        )),
    )
    .unwrap();

    assert_eq!(row_count(&ctx, "SELECT host, ts FROM big LIMIT 2").await, 2);
    assert_eq!(
        bodies.lock().unwrap().last().unwrap()["max_hits"],
        serde_json::json!(2),
        "catalog scan should request only `limit` hits"
    );
    // Controls that were already right keep working.
    assert_eq!(row_count(&ctx, "SELECT * FROM big LIMIT 2").await, 2);
    assert_eq!(
        row_count(&ctx, "SELECT bytes, host FROM big LIMIT 2 OFFSET 1").await,
        2
    );
    assert_eq!(row_count(&ctx, "SELECT host, ts FROM big").await, 10);
}

/// `qw_raw` path: the `max_hits` argument is the user's contract and is sent
/// unchanged; the provider only cuts the materialized batch to `limit`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n1_qw_raw_limit_with_reordering_projection() {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("GET", "/api/v1/indexes/big")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            serde_json::json!({"index_config": {"doc_mapping": {"mode": "strict", "field_mappings": [
                {"name": "ts", "type": "datetime"},
                {"name": "host", "type": "text"},
                {"name": "bytes", "type": "u64"}
            ]}}})
            .to_string(),
        )
        .create_async()
        .await;
    let bodies = search_mock(&mut server, "big", ten_hits).await;
    let ctx = SessionContext::new();
    ctx.register_udtf(
        "qw_raw",
        Arc::new(QwRawTvf::new(client(server.url()), None, false, None, None)),
    );

    let sql = "SELECT host, ts FROM qw_raw('big', '*', 1000, 0, 2000000000) LIMIT 2";
    assert_eq!(row_count(&ctx, sql).await, 2);
    assert_eq!(
        bodies.lock().unwrap().last().unwrap()["max_hits"],
        serde_json::json!(1000)
    );
    let all = "SELECT host, ts FROM qw_raw('big', '*', 1000, 0, 2000000000)";
    assert_eq!(row_count(&ctx, all).await, 10);
}

fn ten_buckets() -> Vec<u8> {
    let buckets: Vec<serde_json::Value> = (0..10)
        .map(|i| serde_json::json!({"key": format!("h{i:02}"), "doc_count": 10 - i, "2": {"value": 1.0}}))
        .collect();
    serde_json::json!({
        "num_hits": 55, "elapsed_time_micros": 1, "hits": [],
        "aggregations": {"1": {"buckets": buckets, "sum_other_doc_count": 0}}
    })
    .to_string()
    .into_bytes()
}

/// `qw_agg` path (also the provider the aggregation pushdown builds).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n1_qw_agg_limit_with_reordering_projection() {
    let mut server = mockito::Server::new_async().await;
    let _bodies = search_mock(&mut server, "big", ten_buckets).await;
    let ctx = SessionContext::new();
    ctx.register_udtf(
        "qw_agg",
        Arc::new(QwAggTvf::new(client(server.url()), None, false, None, None)),
    );

    let dsl = "'[terms(field=host, size=10, id=1), max(field=bytes, id=2)]'";
    let sql = format!(r#"SELECT "2", "1" FROM qw_agg('big', {dsl}, 0, 2000000000) LIMIT 1"#);
    assert_eq!(row_count(&ctx, &sql).await, 1);
    let all = format!(r#"SELECT "2", "1" FROM qw_agg('big', {dsl}, 0, 2000000000)"#);
    assert_eq!(row_count(&ctx, &all).await, 10);
}
