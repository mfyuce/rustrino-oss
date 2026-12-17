//! Postgres connector integration testleri — testcontainers ile gerçek pg.
//!
//! Docker daemon gerektirir; testler `#[ignore]` ile işaretli. CI ayrı
//! adımda `cargo test -- --ignored` ile çalıştırır (ubuntu-latest runner
//! Docker'ı hazır gelir). Lokal dev'de:
//!
//! ```bash
//! cargo test -p rustrino-connector-postgres -- --ignored
//! ```
//!
//! Doğrulanan davranış:
//! - `PostgresBuilder` → pool init → `DatabaseCatalogProvider::try_new` →
//!   `SessionContext::register_catalog` zinciri.
//! - 3-parça path (`<catalog>.<schema>.<table>`) DataFusion tarafında
//!   görünür ve sorgulanabilir.
//! - WHERE predicate'i ve JOIN cross-table çalışır.
//! - `password_env` build sırasında env'den okunup `params["pass"]`'a yazılır.
//!
//! NOT: `count(*)` `datafusion-table-providers` 0.11 + DataFusion 53
//! kombinasyonunda "Physical/logical schema mismatch — 0 fields"
//! internal hatası veriyor. Workaround: `count(<col>)`. Issue R10c
//! kapsamında upstream'e açılacak.

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use rustrino_connector_postgres::PostgresBuilder;
use rustrino_core::{ConnectorBuilder, ConnectorConfig};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::ContainerAsync;
use tokio_postgres::NoTls;

/// Bir testcontainers Postgres'i ayağa kaldırır ve seed eder. Connector
/// kurulumu çağıran tarafta — env-var senaryoları aynı container'ı yeniden
/// kullanabilsin diye ayrı tutuldu. Container handle çağırana döner; drop
/// edildiğinde container durur.
async fn start_pg_seed() -> (ContainerAsync<Postgres>, String, u16) {
    let container = Postgres::default()
        .start()
        .await
        .expect("postgres container start");
    let host = container.get_host().await.expect("host").to_string();
    let port = container.get_host_port_ipv4(5432).await.expect("host port");

    let dsn = format!("host={host} port={port} user=postgres password=postgres dbname=postgres");
    let (client, conn) = tokio_postgres::connect(&dsn, NoTls)
        .await
        .expect("seed pg connect");
    let conn_handle = tokio::spawn(async move {
        let _ = conn.await;
    });
    client
        .batch_execute(
            r"
            CREATE TABLE users (
                id   INT PRIMARY KEY,
                name TEXT NOT NULL,
                active BOOLEAN NOT NULL
            );
            INSERT INTO users (id, name, active) VALUES
                (1, 'alice', TRUE),
                (2, 'bob',   FALSE),
                (3, 'carol', TRUE);

            CREATE TABLE orders (
                id      INT PRIMARY KEY,
                user_id INT NOT NULL REFERENCES users(id),
                amount  BIGINT NOT NULL
            );
            INSERT INTO orders (id, user_id, amount) VALUES
                (10, 1, 100),
                (11, 1, 200),
                (12, 2, 50);
            ",
        )
        .await
        .expect("seed batch_execute");
    drop(client);
    let _ = conn_handle.await;

    (container, host, port)
}

/// `host`, `port` (ve opsiyonel `password_env`) verilince rustrino'nun
/// `PostgresConnector`'ını "pg" katalog adıyla `SessionContext`'e bağlar.
async fn build_ctx(host: &str, port: u16, password_env: Option<&str>) -> SessionContext {
    let mut options = serde_json::json!({
        "params": {
            "host": host,
            "port": port.to_string(),
            "user": "postgres",
            "db":   "postgres",
            "sslmode": "disable",
        }
    });
    if let Some(env) = password_env {
        options["password_env"] = serde_json::json!(env);
    } else {
        options["params"]["pass"] = serde_json::json!("postgres");
    }

    let cfg = ConnectorConfig {
        critical: false,
        kind: "postgres".to_string(),
        catalog: "pg".to_string(),
        options,
        source_path: None,
    };
    let connector: Arc<dyn rustrino_core::Connector> =
        PostgresBuilder.build(&cfg).expect("build connector");
    let ctx = SessionContext::new();
    connector.register(&ctx).await.expect("register catalog");
    ctx
}

/// Tek kolonlu tek satır → `i64` (Int32/Int64 cast'i destekli).
async fn fetch_i64(ctx: &SessionContext, sql: &str) -> i64 {
    let df = ctx.sql(sql).await.expect("plan");
    let batches = df.collect().await.expect("collect");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 1, "{sql} → tek satır beklenir, {total} bulundu");
    let arr = batches[0].column(0).clone();
    if let Some(a) = arr
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
    {
        return a.value(0);
    }
    if let Some(a) = arr
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int32Array>()
    {
        return a.value(0) as i64;
    }
    panic!("{sql} → Int32/Int64 beklenir, tip: {:?}", arr.data_type())
}

#[tokio::test]
#[ignore = "Docker required (testcontainers postgres)"]
async fn pg_register_catalog_lists_seeded_tables() {
    let (_container, host, port) = start_pg_seed().await;
    let ctx = build_ctx(&host, port, None).await;

    let count = fetch_i64(&ctx, "SELECT count(id)::BIGINT AS c FROM pg.public.users").await;
    assert_eq!(count, 3, "users tablosu 3 satır seed edildi");

    let count = fetch_i64(&ctx, "SELECT count(id)::BIGINT AS c FROM pg.public.orders").await;
    assert_eq!(count, 3, "orders tablosu 3 satır seed edildi");
}

#[tokio::test]
#[ignore = "Docker required (testcontainers postgres)"]
async fn pg_where_predicate_returns_filtered_rows() {
    let (_container, host, port) = start_pg_seed().await;
    let ctx = build_ctx(&host, port, None).await;
    let active = fetch_i64(
        &ctx,
        "SELECT count(id)::BIGINT FROM pg.public.users WHERE active = TRUE",
    )
    .await;
    assert_eq!(active, 2, "active=TRUE 2 satır olmalı (alice, carol)");
}

#[tokio::test]
#[ignore = "Docker required (testcontainers postgres)"]
async fn pg_join_on_user_id_aggregates() {
    let (_container, host, port) = start_pg_seed().await;
    let ctx = build_ctx(&host, port, None).await;
    // alice id=1 → 100+200=300, bob id=2 → 50, carol id=3 → 0 (NULL → 0).
    let df = ctx
        .sql(
            "SELECT u.name, COALESCE(SUM(o.amount), 0)::BIGINT AS total \
             FROM pg.public.users u \
             LEFT JOIN pg.public.orders o ON o.user_id = u.id \
             GROUP BY u.name \
             ORDER BY u.name",
        )
        .await
        .expect("plan join");
    let batches = df.collect().await.expect("collect join");
    let mut rows: Vec<(String, i64)> = Vec::new();
    for b in &batches {
        let names = b
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("name Utf8");
        let totals = b
            .column(1)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("total Int64");
        for i in 0..b.num_rows() {
            rows.push((names.value(i).to_string(), totals.value(i)));
        }
    }
    assert_eq!(
        rows,
        vec![
            ("alice".to_string(), 300),
            ("bob".to_string(), 50),
            ("carol".to_string(), 0),
        ]
    );
}

#[tokio::test]
#[ignore = "Docker required (testcontainers postgres)"]
async fn cross_source_union_all_pg_with_memory_works() {
    // R10c bulgusu: DataFusion 53 + datafusion-table-providers 0.11
    // **pg + MemTable** cross-source UNION ALL **çalışıyor**. internal notes
    // notunun aksine, "logical/physical schema mismatch" hatası bu
    // kombinasyonda görülmedi — bug muhtemelen pg + qw_agg/qw_raw'a
    // özgü (TVF dönüşü olan provider'lar). Bu test pg + MemTable
    // pozitif yolunu sabitliyor; bir regresyon olursa fail eder.
    use datafusion::arrow::array::{BooleanArray, Int32Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;

    let (_container, host, port) = start_pg_seed().await;
    let ctx = build_ctx(&host, port, None).await;

    let mem_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("active", DataType::Boolean, false),
    ]));
    let mem_batch = RecordBatch::try_new(
        mem_schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![100, 101])) as _,
            Arc::new(StringArray::from(vec!["dave", "eve"])) as _,
            Arc::new(BooleanArray::from(vec![true, false])) as _,
        ],
    )
    .expect("memtable batch");
    let mem = MemTable::try_new(mem_schema, vec![vec![mem_batch]]).expect("memtable");
    ctx.register_table("mem_users", Arc::new(mem))
        .expect("register mem_users");

    // 3 pg satır + 2 mem satır → 5 toplam.
    let count = fetch_i64(
        &ctx,
        "SELECT count(id)::BIGINT FROM (
             SELECT id FROM pg.public.users
             UNION ALL
             SELECT id FROM mem_users
         ) AS u",
    )
    .await;
    assert_eq!(
        count, 5,
        "pg.public.users (3) + mem_users (2) UNION ALL → 5 satır"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Docker required (testcontainers postgres) — R10c TVF tarafı keşif"]
async fn cross_source_union_all_pg_with_prom_tvf_via_mockito() {
    // R10c TVF tarafı: PostgresTableProvider + PromInstantProvider
    // (lazy TVF dönüşü) UNION ALL davranışı. internal notes eski notu
    // "TVF dönüşü olan provider'larda bug var" şüphesini test eder.
    use rustrino_connector_prometheus::{PromInstantTvf, PrometheusClient};
    use std::time::Duration;

    let mut prom_server = mockito::Server::new_async().await;
    let _prom_mock = prom_server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::Any)
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{"status":"success","data":{"resultType":"vector","result":[
                {"metric":{"__name__":"up","job":"a"},"value":[1700000000.0,"1"]},
                {"metric":{"__name__":"up","job":"b"},"value":[1700000000.0,"1"]}
            ]}}"#,
        )
        .expect_at_least(1)
        .create_async()
        .await;

    let (_container, host, port) = start_pg_seed().await;
    let ctx = build_ctx(&host, port, None).await;

    let prom_client = PrometheusClient::new(
        &prom_server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .expect("prom client");
    ctx.register_udtf(
        "prom_instant",
        Arc::new(PromInstantTvf::new(Arc::new(prom_client))),
    );

    // pg.public.users.name (Utf8) + prom_instant(...).metric_name (Utf8).
    // Iki tarafı aynı kolon listesi olarak hizala. Beklenen toplam:
    // 3 pg + 2 prom = 5 satır.
    let sql = r#"
        SELECT name AS x FROM pg.public.users
        UNION ALL
        SELECT metric_name AS x FROM prom_instant('up')
    "#;
    let res = ctx.sql(sql).await.expect("plan").collect().await;

    match res {
        Ok(batches) => {
            let total: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(
                total, 5,
                "pg(3) + prom(2) UNION ALL → 5 satır beklenir; got {total}. \
                 Bu durumda internal notes TVF-bug notu da daraltılabilir."
            );
        }
        Err(e) => {
            // R10c TVF tarafı bug'ı hâlâ var → error pattern'ini kayda
            // geçir, upstream issue açılırken referans olsun.
            let msg = format!("{:#}", e);
            panic!(
                "pg + prom_instant UNION ALL fail (DataFusion 53 TVF bug \
                 muhtemelen): {msg}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Docker required (testcontainers postgres) — R10c qw_raw repro (sync block_in_place + MemTable)"]
async fn cross_source_union_all_pg_with_qw_raw_via_mockito() {
    // R10c son nokta: pg + qw_raw — qw_raw TVF sync block_in_place ile
    // MemTable döner. Eski smoke "pg + qw_agg/qw_raw UNION ALL DataFusion
    // 53 logical/physical schema mismatch" şüphesinin son spesifik
    // hedefi. Test passt ediyorsa internal notes'deki not tamamen kaldırılır.
    use rustrino_connector_quickwit::{QuickwitClient, QwRawTvf};
    use std::time::Duration;

    let mut qw_server = mockito::Server::new_async().await;
    // Lazy provider migration: TVF call'da doc-mapping schema discovery
    // (`describe_index`) yapılıyor → mockito mock şart.
    let _qw_describe = qw_server
        .mock("GET", "/api/v1/indexes/users")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{
                "index_config": {
                    "doc_mapping": {
                        "field_mappings": [
                            {"name": "id",   "type": "u64"},
                            {"name": "name", "type": "text"}
                        ]
                    }
                }
            }"#,
        )
        .expect_at_least(1)
        .create_async()
        .await;
    let _qw_search = qw_server
        .mock("POST", "/api/v1/users/search")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{
                "num_hits": 2,
                "elapsed_time_micros": 100,
                "hits": [
                    {"id": 100, "name": "dave"},
                    {"id": 101, "name": "eve"}
                ]
            }"#,
        )
        .expect_at_least(1)
        .create_async()
        .await;

    let (_container, host, port) = start_pg_seed().await;
    let ctx = build_ctx(&host, port, None).await;

    let qw_client = QuickwitClient::new(
        qw_server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
        None, // cache devre dışı
        0,
        rustrino_connector_quickwit::client::CacheBackendKind::Moka,
    )
    .expect("qw client");
    ctx.register_udtf(
        "qw_raw",
        Arc::new(QwRawTvf::new(Arc::new(qw_client), None, false, None, None)),
    );

    // qw_raw signature: (qwindex, query, max_hits, start_ts, end_ts,
    // compat, cache). compat=true → tüm kolonlar Utf8 → pg.name (Utf8)
    // ile UNION ALL uyumlu. cache=false bypass.
    let sql = r#"
        SELECT name AS x FROM pg.public.users
        UNION ALL
        SELECT name AS x FROM qw_raw('users', '*', 100, 0, 9999999999, true, false)
    "#;
    let res = ctx.sql(sql).await.expect("plan").collect().await;

    match res {
        Ok(batches) => {
            let total: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(
                total, 5,
                "pg(3) + qw_raw(2) UNION ALL → 5 satır beklenir; got {total}. \
                 Bu kanıtla internal notes cross-source UNION ALL bug notu \
                 tamamen kaldırılabilir."
            );
        }
        Err(e) => {
            // Bug hâlâ var mı? Error pattern'i kayda geç.
            let msg = format!("{:#}", e);
            panic!(
                "pg + qw_raw UNION ALL fail (DataFusion 53 + datafusion-\
                 table-providers 0.11 logical/physical schema mismatch \
                 muhtemelen): {msg}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Docker required (testcontainers postgres) — R10d schema refresh"]
async fn schema_refresh_picks_up_new_table_after_interval() {
    // R10d: PostgresConnector schema_refresh_secs=2 → arka planda
    // her 2sn'de register_catalog overwrite. Pg seed'inden 1sn sonra
    // yeni tablo CREATE et; 4sn bekle; SELECT FROM pg.public.<new>
    // çalışmalı (refresh tick yetişip catalog'u yeniledi).
    use rustrino_core::ConnectorRegistry;
    use std::time::Duration;
    use tokio::sync::Notify;

    let (_container, host, port) = start_pg_seed().await;

    // Connector'ı registry üzerinden kur (refresh task ConnectorRegistry'ye
    // bağlı). build_ctx mevcut helper farklı kod yolunu kullanıyor; burada
    // direkt builder + registry kullanırız.
    let cfg = ConnectorConfig {
        critical: false,
        kind: "postgres".to_string(),
        catalog: "pg".to_string(),
        options: serde_json::json!({
            "params": {
                "host": host,
                "port": port.to_string(),
                "user": "postgres",
                "db":   "postgres",
                "sslmode": "disable",
                "pass": "postgres",
            },
            "schema_refresh_secs": 2,
        }),
        source_path: None,
    };
    let mut registry = ConnectorRegistry::new();
    registry.add_builder(Box::new(PostgresBuilder));
    registry.instantiate(&[cfg]).expect("instantiate");

    let session_cfg = datafusion::execution::context::SessionConfig::new()
        .with_information_schema(true)
        .with_default_catalog_and_schema("rustrino", "public");
    let ctx = Arc::new(datafusion::prelude::SessionContext::new_with_config(
        session_cfg,
    ));
    registry.register_all(&ctx).await.expect("register_all");

    let shutdown = Arc::new(Notify::new());
    let handles = registry.start_refresh_tasks(ctx.clone(), shutdown.clone());
    assert_eq!(handles.len(), 1, "tek refresh task spawn edilmeli");

    // İlk register'da `late_arrivals` tablosu yok; SELECT plan-error verir.
    let early = ctx
        .sql("SELECT count(id)::BIGINT FROM pg.public.late_arrivals")
        .await;
    assert!(
        early.is_err(),
        "refresh öncesi late_arrivals tablosu görünmemeli"
    );

    // 1 sn sonra Postgres'e yeni tablo CREATE et.
    tokio::time::sleep(Duration::from_secs(1)).await;
    {
        use tokio_postgres::NoTls;
        let dsn =
            format!("host={host} port={port} user=postgres password=postgres dbname=postgres");
        let (client, conn) = tokio_postgres::connect(&dsn, NoTls)
            .await
            .expect("late connect");
        let conn_handle = tokio::spawn(async move {
            let _ = conn.await;
        });
        client
            .batch_execute(
                "CREATE TABLE late_arrivals (id INT PRIMARY KEY, label TEXT NOT NULL); \
                 INSERT INTO late_arrivals VALUES (1, 'late-x'), (2, 'late-y');",
            )
            .await
            .expect("CREATE late_arrivals");
        drop(client);
        let _ = conn_handle.await;
    }

    // Refresh interval=2sn; create'ten sonra 4sn bekle → en az 2 tick
    // geçmiş olmalı. (1sn create + 4sn = 5sn toplam, 2 tam tick kesin.)
    tokio::time::sleep(Duration::from_secs(4)).await;

    let count = fetch_i64(
        &ctx,
        "SELECT count(id)::BIGINT FROM pg.public.late_arrivals",
    )
    .await;
    assert_eq!(
        count, 2,
        "refresh sonrası late_arrivals 2 satır olarak görünmeli"
    );

    // Task'ı temiz kapat.
    shutdown.notify_waiters();
    for h in handles {
        let _ = h.await;
    }
}

#[tokio::test]
#[ignore = "Docker required (testcontainers postgres) — R10b LIKE pushdown"]
async fn pg_like_filter_pushdown_returns_matching_rows() {
    // R10b: LIKE predicate should be pushed down to Postgres rather than
    // being evaluated in DataFusion. Verify semantic correctness: the
    // result is the same regardless of where filtering happens.
    let (_container, host, port) = start_pg_seed().await;
    let ctx = build_ctx(&host, port, None).await;

    // `alice` and `carol` match `%l%`; `bob` does not.
    let count = fetch_i64(
        &ctx,
        "SELECT count(id)::BIGINT FROM pg.public.users WHERE name LIKE '%l%'",
    )
    .await;
    assert_eq!(count, 2, "LIKE '%l%' → alice + carol = 2 satır");

    // Negated: NOT LIKE — only `bob` doesn't contain 'l'.
    let count = fetch_i64(
        &ctx,
        "SELECT count(id)::BIGINT FROM pg.public.users WHERE name NOT LIKE '%l%'",
    )
    .await;
    assert_eq!(count, 1, "NOT LIKE '%l%' → sadece bob = 1 satır");
}

#[tokio::test]
#[ignore = "Docker required (testcontainers postgres) — R10b function call pushdown"]
async fn pg_lower_function_filter_pushdown_returns_matching_rows() {
    // R10b: scalar function calls in WHERE (e.g. lower(col) = 'alice')
    // should be pushed down correctly. DataFusion calls lower() on the
    // pushed-down column list; Postgres re-evaluates if pushdown works.
    let (_container, host, port) = start_pg_seed().await;
    let ctx = build_ctx(&host, port, None).await;

    // Case-insensitive match via lower() function call.
    let count = fetch_i64(
        &ctx,
        "SELECT count(id)::BIGINT FROM pg.public.users WHERE lower(name) = 'alice'",
    )
    .await;
    assert_eq!(count, 1, "lower(name) = 'alice' → 1 satır (alice)");

    // Ensure no rows match a nonexistent value.
    let count = fetch_i64(
        &ctx,
        "SELECT count(id)::BIGINT FROM pg.public.users WHERE lower(name) = 'nobody'",
    )
    .await;
    assert_eq!(count, 0, "lower(name) = 'nobody' → 0 satır");
}

#[tokio::test]
#[ignore = "Docker required (testcontainers postgres)"]
async fn pg_password_env_is_resolved_at_build_time() {
    // PostgresBuilder, options.password_env set ise env'den okuyup
    // params["pass"]'a yazıyor. Burada pass alanı olmadan, sadece
    // password_env vererek build → register → query zincirinin tüm
    // halkalarının çalıştığını doğrularız.
    let (_container, host, port) = start_pg_seed().await;

    // SAFETY: per-test unique name; aynı runner içinde başka test
    // okumaz. Test bitiminde unset edilir.
    unsafe {
        std::env::set_var("RUSTRINO_TEST_PG_PASS", "postgres");
    }
    let ctx = build_ctx(&host, port, Some("RUSTRINO_TEST_PG_PASS")).await;

    let count = fetch_i64(&ctx, "SELECT count(id)::BIGINT FROM pg.public.users").await;
    assert_eq!(count, 3, "password_env yoluyla bağlanıp seed users okudu");

    unsafe {
        std::env::remove_var("RUSTRINO_TEST_PG_PASS");
    }
}
