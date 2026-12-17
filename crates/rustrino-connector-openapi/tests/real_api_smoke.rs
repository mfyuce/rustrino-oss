//! R08e: gerçek public API üzerinde end-to-end smoke (#[ignore]).
//!
//! Network erişimi gerektirir → CI default'ta skip; lokal manuel:
//!
//! ```bash
//! cargo test -p rustrino-connector-openapi --test real_api_smoke -- --ignored
//! ```
//!
//! Hedef: `https://jsonplaceholder.typicode.com` (free public mock API).
//! V1 `oa_get` TVF'sinin gerçek HTTPS + JSON shape ile uyumunu
//! doğrular — mockito ile kapanan test'lere dış-dünya kanıtı ekler.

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Network required — public API jsonplaceholder.typicode.com"]
async fn jsonplaceholder_oa_get_posts_count() {
    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": "https://jsonplaceholder.typicode.com"}),
        ))
        .expect("build");
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.expect("register");

    let df = ctx
        .sql("SELECT count(*) AS c FROM oa_get('/posts')")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("collect");
    let arr = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("Int64Array");
    assert_eq!(arr.value(0), 100, "/posts → 100 satır");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Network required — public API jsonplaceholder.typicode.com"]
async fn jsonplaceholder_users_join_posts() {
    let conn = OpenApiBuilder
        .build(&cfg(
            "oa",
            serde_json::json!({"url": "https://jsonplaceholder.typicode.com"}),
        ))
        .expect("build");
    let ctx = SessionContext::new();
    Arc::clone(&conn).register(&ctx).await.expect("register");

    // Public smoke: 10 user × her biri 10 post → 100 satır.
    // camelCase `userId` JSON alanı quoted ident gerek.
    let df = ctx
        .sql(
            r#"SELECT u.name, count(p.id)::BIGINT AS post_count
               FROM oa_get('/users') u
               JOIN oa_get('/posts') p ON p."userId" = u.id
               GROUP BY u.name
               ORDER BY u.name"#,
        )
        .await
        .expect("plan join")
        .collect()
        .await
        .expect("collect join");
    let total: usize = df.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 10, "10 ayrı user satırı (her biri 10 post)");
    let names = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("name Utf8");
    let counts = df[0]
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("count Int64");
    for i in 0..df[0].num_rows() {
        assert_eq!(
            counts.value(i),
            10,
            "her user için 10 post bekleniyor: {}",
            names.value(i)
        );
    }
}
