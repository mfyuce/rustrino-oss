//! SQL guard end-to-end tests (TBD-39 R09, generalised): the shared engine is
//! read-only for unauthenticated clients by default.
//!
//! Three transports share one `SessionContext`: HTTP `POST /query`,
//! HTTP `POST /api/explain`, and pgwire (simple and extended protocol). Before
//! the guard, every one of them accepted `CREATE VIEW` / `CREATE EXTERNAL
//! TABLE ... LOCATION '<local file>'` / `COPY ... TO '<path>'` /
//! `SET datafusion.*` (process-global) / `DROP ...` / `EXPLAIN ANALYZE COPY`
//! (executes the COPY). These tests spawn the real binary (see
//! `common::Harness`) and assert the rejection on each transport, that nothing
//! was persisted or written to disk, that plain queries keep working, and
//! that the two opt-out env vars restore the old behaviour.
//!
//! Same harness as `server_e2e.rs`: empty connector dir, no external services.

mod common;

use common::Harness;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, NoTls};

/// Every rejection message must tell the operator how to opt out.
const ENV_HINT: &str = "RUSTRINO_ALLOW_WRITE_SQL";

// ---- helpers --------------------------------------------------------------

async fn post(h: &Harness, path: &str, sql: &str) -> (reqwest::StatusCode, String) {
    let resp = reqwest::Client::new()
        .post(h.http_url(path))
        .body(sql.to_string())
        .send()
        .await
        .expect("send");
    let status = resp.status();
    let body = resp.text().await.expect("text");
    (status, body)
}

async fn http_query(h: &Harness, sql: &str) -> (reqwest::StatusCode, String) {
    post(h, "/query", sql).await
}

/// `SHOW <key>` over HTTP → the `value` column of the single row ("" when NULL).
async fn http_show(h: &Harness, key: &str) -> String {
    let (status, body) = http_query(h, &format!("SHOW {key}")).await;
    assert_eq!(status, 200, "SHOW {key}: {body}");
    let json: serde_json::Value = serde_json::from_str(&body).expect("json");
    json[0]["value"].as_str().unwrap_or("").to_string()
}

async fn assert_http_denied(h: &Harness, path: &str, sql: &str) {
    let (status, body) = post(h, path, sql).await;
    assert_eq!(
        status,
        reqwest::StatusCode::FORBIDDEN,
        "{path} should reject {sql:?} with 403, got {status}: {body}"
    );
    assert!(
        body.contains(ENV_HINT),
        "{path} rejection for {sql:?} must name {ENV_HINT}: {body}"
    );
}

async fn assert_http_ok(h: &Harness, sql: &str) -> String {
    let (status, body) = http_query(h, sql).await;
    assert_eq!(status, 200, "{sql:?} should succeed, got {status}: {body}");
    body
}

async fn pg_connect(h: &Harness) -> (Client, tokio::task::JoinHandle<()>) {
    let (client, conn) = tokio_postgres::connect(&h.pg_conn_str(), NoTls)
        .await
        .expect("pgwire connect");
    let handle = tokio::spawn(async move {
        let _ = conn.await;
    });
    (client, handle)
}

fn assert_pg_denied(err: &tokio_postgres::Error, what: &str) {
    assert_eq!(
        err.code(),
        Some(&SqlState::INSUFFICIENT_PRIVILEGE),
        "{what}: expected SQLSTATE 42501, got {err:?}"
    );
    let msg = err
        .as_db_error()
        .map(|e| e.message().to_string())
        .unwrap_or_default();
    assert!(
        msg.contains(ENV_HINT),
        "{what}: rejection must name {ENV_HINT}: {msg}"
    );
}

/// Simple-protocol statement must be rejected by the guard (42501).
async fn assert_simple_denied(client: &Client, sql: &str) {
    let err = client
        .simple_query(sql)
        .await
        .err()
        .unwrap_or_else(|| panic!("simple_query({sql:?}) should fail"));
    assert_pg_denied(&err, &format!("simple_query({sql:?})"));
}

/// Extended-protocol: the Parse message itself must fail (guard runs at
/// `handle_extended_parse_query`), and a direct execute must fail too.
async fn assert_extended_denied(client: &Client, sql: &str) {
    let err = client
        .prepare(sql)
        .await
        .err()
        .unwrap_or_else(|| panic!("prepare({sql:?}) should fail at Parse"));
    assert_pg_denied(&err, &format!("prepare({sql:?})"));
    let err = client
        .execute(sql, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("execute({sql:?}) should fail"));
    assert_pg_denied(&err, &format!("execute({sql:?})"));
}

fn secret_file(dir: &tempfile::TempDir) -> std::path::PathBuf {
    let path = dir.path().join("secret.csv");
    std::fs::write(&path, "secret-line-1,AAA\nsecret-line-2,BBB\n").expect("write secret");
    path
}

// ---- HTTP /query, default (read-only) mode ---------------------------------

#[tokio::test]
async fn http_guard_rejects_create_view() {
    let h = Harness::start().await;
    assert_http_denied(&h, "/query", "CREATE VIEW guard_v AS SELECT 42 AS x").await;
    // Nothing persisted in the shared catalog.
    let (status, body) = http_query(&h, "SELECT * FROM guard_v").await;
    assert_ne!(status, 200, "view must not exist after rejection: {body}");
    assert!(!body.contains("42"), "view content leaked: {body}");
    // Plain queries still work on the same instance.
    let body = assert_http_ok(&h, "SELECT 1 AS n").await;
    assert!(body.contains("\"n\":1"), "{body}");
}

#[tokio::test]
async fn http_guard_rejects_create_external_table_reading_local_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let secret = secret_file(&dir);
    let h = Harness::start().await;
    let ddl = format!(
        "CREATE EXTERNAL TABLE guard_ext (a VARCHAR, b VARCHAR) STORED AS CSV LOCATION '{}'",
        secret.display()
    );
    assert_http_denied(&h, "/query", &ddl).await;
    let (status, body) = http_query(&h, "SELECT * FROM guard_ext").await;
    assert_ne!(status, 200, "external table must not exist: {body}");
    assert!(
        !body.contains("secret-line"),
        "local file content leaked: {body}"
    );
}

#[tokio::test]
async fn http_guard_rejects_copy_to_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("guard_copy.csv");
    let h = Harness::start().await;
    let sql = format!("COPY (SELECT 1 AS x) TO '{}' STORED AS CSV", out.display());
    assert_http_denied(&h, "/query", &sql).await;
    assert!(
        !out.exists(),
        "rejected COPY must not write {}",
        out.display()
    );
}

#[tokio::test]
async fn http_guard_rejects_explain_analyze_copy() {
    // EXPLAIN ANALYZE executes its input: the plan check must look through
    // the Analyze node, not only at the root.
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("guard_explain_copy.csv");
    let h = Harness::start().await;
    let sql = format!(
        "EXPLAIN ANALYZE COPY (SELECT 5 AS x) TO '{}' STORED AS CSV",
        out.display()
    );
    assert_http_denied(&h, "/query", &sql).await;
    assert!(
        !out.exists(),
        "EXPLAIN ANALYZE COPY must not write {}",
        out.display()
    );
}

#[tokio::test]
async fn http_guard_rejects_engine_set() {
    let h = Harness::start().await;
    assert_http_denied(&h, "/query", "SET datafusion.execution.batch_size = 7").await;
    assert_eq!(
        http_show(&h, "datafusion.execution.batch_size").await,
        "8192",
        "engine config must be untouched"
    );
    // SHOW itself (read-only) keeps working — asserted above via 200.
}

#[tokio::test]
async fn http_guard_rejects_drop_ctas_select_into_prepare_and_dml() {
    let h = Harness::start().await;
    for sql in [
        "DROP VIEW IF EXISTS guard_nonexistent",
        "DROP TABLE IF EXISTS guard_nonexistent",
        "CREATE TABLE guard_ctas AS SELECT 1 AS a",
        "SELECT 1 AS a INTO guard_into",
        "PREPARE guard_p AS SELECT 1",
        // DML by default (RUSTRINO_ALLOW_DML unset). information_schema has a
        // real table source so the planner reaches the Dml node.
        "INSERT INTO information_schema.tables VALUES ('a', 'b', 'c', 'd')",
        "DELETE FROM information_schema.tables",
        "UPDATE information_schema.tables SET table_name = 'x'",
    ] {
        assert_http_denied(&h, "/query", sql).await;
    }
    // `WITH ... INSERT` (a data-modifying set expression) is refused by the
    // DataFusion planner itself on HTTP ("not implemented", pre-existing,
    // before the guard runs); the guard rejects it at the statement level on
    // pgwire. Either way it must not succeed.
    let (status, body) = http_query(
        &h,
        "WITH src AS (SELECT 'a' AS a, 'b' AS b, 'c' AS c, 'd' AS d) \
         INSERT INTO information_schema.tables SELECT * FROM src",
    )
    .await;
    assert_ne!(status, 200, "WITH ... INSERT must not succeed: {body}");
    for sql in ["SELECT * FROM guard_ctas", "SELECT * FROM guard_into"] {
        let (status, body) = http_query(&h, sql).await;
        assert_ne!(status, 200, "{sql}: table must not exist: {body}");
    }
}

#[tokio::test]
async fn http_api_explain_rejects_create_view() {
    let h = Harness::start().await;
    assert_http_denied(
        &h,
        "/api/explain",
        "CREATE VIEW guard_explain_v AS SELECT 42 AS x",
    )
    .await;
    let (status, body) = http_query(&h, "SELECT * FROM guard_explain_v").await;
    assert_ne!(status, 200, "/api/explain must not create the view: {body}");
    // /api/explain still explains plain queries.
    let (status, body) = post(&h, "/api/explain", "SELECT 1 AS n").await;
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("logical_plan"), "{body}");
}

/// Non-regression: the read-only surface used by dashboards and tools.
#[tokio::test]
async fn http_guard_allows_read_only_statements() {
    let h = Harness::start().await;
    for sql in [
        "SELECT 1 AS n",
        "  \n\t SELECT 2 AS n ;",
        "-- leading comment\nSELECT 3 AS n /* trailing */",
        "WITH x AS (SELECT 1 AS a) SELECT a FROM x",
        "SELECT 1 AS n UNION ALL SELECT 2 AS n",
        "SELECT CAST('7' AS INT)::BIGINT AS n",
        "SELECT * FROM (SELECT 1 AS n) sub WHERE n IN (SELECT 1)",
        "SHOW TABLES",
        "SHOW datafusion.execution.batch_size",
        "SELECT table_name FROM information_schema.tables LIMIT 3",
        "EXPLAIN SELECT 1",
        "EXPLAIN ANALYZE SELECT 1",
        "DESCRIBE SELECT 1",
    ] {
        assert_http_ok(&h, sql).await;
    }
}

// ---- pgwire simple protocol, default mode --------------------------------

#[tokio::test]
async fn pgwire_simple_guard_rejects_write_sql() {
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("guard_pg_copy.csv");
    let h = Harness::start().await;
    // target_partitions defaults to the CPU count: compare before/after.
    let partitions_before = http_show(&h, "datafusion.execution.target_partitions").await;
    let (client, conn) = pg_connect(&h).await;

    assert_simple_denied(&client, "CREATE VIEW guard_pg_v AS SELECT 42 AS x").await;
    assert_simple_denied(
        &client,
        &format!("COPY (SELECT 3 AS x) TO '{}'", out.display()),
    )
    .await;
    assert!(
        !out.exists(),
        "rejected COPY must not write {}",
        out.display()
    );
    assert_simple_denied(
        &client,
        &format!(
            "EXPLAIN ANALYZE COPY (SELECT 5 AS x) TO '{}'",
            out.display()
        ),
    )
    .await;
    assert!(
        !out.exists(),
        "EXPLAIN ANALYZE COPY must not write {}",
        out.display()
    );
    assert_simple_denied(&client, "SET datafusion.execution.batch_size = 11").await;
    assert_simple_denied(&client, "set DATAFUSION.execution.target_partitions = 1").await;
    // `datafusion.runtime.memory_limit = '1K'` used to make every later query
    // on the shared engine fail for every client (HTTP answered `[` only).
    assert_simple_denied(&client, "SET datafusion.runtime.memory_limit = '1K'").await;
    let body = assert_http_ok(&h, "SELECT 1 AS n").await;
    assert!(
        body.contains("\"n\":1"),
        "engine still answers after the rejected runtime SET: {body}"
    );
    assert_simple_denied(&client, "SELECT 1 AS a INTO guard_pg_into").await;
    assert_simple_denied(&client, "DROP VIEW IF EXISTS guard_pg_v").await;
    assert_simple_denied(&client, "CREATE TABLE guard_pg_t AS SELECT 1 AS a").await;
    assert_simple_denied(&client, "PREPARE guard_pg_p AS SELECT 1").await;
    assert_simple_denied(
        &client,
        "INSERT INTO information_schema.tables VALUES ('a', 'b', 'c', 'd')",
    )
    .await;
    // Multi-statement string: the second statement must be rejected and must
    // not have run.
    assert_simple_denied(
        &client,
        "SELECT 1; CREATE VIEW guard_pg_v2 AS SELECT 42 AS x",
    )
    .await;
    assert!(
        client
            .simple_query("SELECT * FROM guard_pg_v2")
            .await
            .is_err(),
        "view from the rejected second statement must not exist"
    );

    // Engine config untouched, process-wide (checked over HTTP).
    assert_eq!(
        http_show(&h, "datafusion.execution.batch_size").await,
        "8192"
    );
    assert_eq!(
        http_show(&h, "datafusion.execution.target_partitions").await,
        partitions_before
    );

    // Plain query still works on the same connection.
    let rows = client
        .simple_query("SELECT 1 AS n")
        .await
        .expect("SELECT 1");
    assert!(rows.len() >= 2, "{rows:?}");

    drop(client);
    let _ = conn.await;
}

#[tokio::test]
async fn pgwire_simple_set_timezone_alias_stays_session_local() {
    // `SET timezone = ...` is planned by DataFusion as the global
    // `datafusion.execution.time_zone`; the guard must keep it session-local.
    let h = Harness::start().await;
    let before = http_show(&h, "datafusion.execution.time_zone").await;
    let (client, conn) = pg_connect(&h).await;
    client
        .simple_query("SET timezone = 'Asia/Tokyo'")
        .await
        .expect("SET timezone is a session-local alias of SET TIME ZONE");
    client
        .simple_query("SET timezone TO 'Europe/Istanbul'")
        .await
        .expect("SET timezone TO");
    let after = http_show(&h, "datafusion.execution.time_zone").await;
    assert_eq!(
        after, before,
        "SET timezone over pgwire must not change the engine time zone"
    );
    drop(client);
    let _ = conn.await;
}

/// Non-regression over the simple protocol (psql-style clients).
#[tokio::test]
async fn pgwire_simple_guard_allows_read_only_statements() {
    let h = Harness::start().await;
    let (client, conn) = pg_connect(&h).await;
    for sql in [
        "SELECT 1 AS n",
        "SHOW TABLES",
        "SELECT count(*) FROM information_schema.tables",
        "EXPLAIN SELECT 1",
        "WITH x AS (SELECT 1 AS a) SELECT a FROM x",
        "BEGIN",
        "COMMIT",
        "BEGIN",
        "ROLLBACK",
        "SET statement_timeout = 5000",
        "SET application_name = 'guard-test'",
        "SET extra_float_digits = 3",
        "SET TIME ZONE 'UTC'",
        "SET client_encoding = 'UTF8'",
        "SET standard_conforming_strings = on",
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
        "SHOW statement_timeout",
        "SHOW TIME ZONE",
    ] {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql:?} must keep working: {e:?}"));
    }
    drop(client);
    let _ = conn.await;
}

// ---- pgwire extended protocol, default mode -------------------------------

#[tokio::test]
async fn pgwire_extended_guard_rejects_write_sql_at_parse() {
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("guard_pgx_copy.csv");
    let h = Harness::start().await;
    let (client, conn) = pg_connect(&h).await;

    assert_extended_denied(&client, "CREATE VIEW guard_pgx_v AS SELECT 42 AS x").await;
    assert_extended_denied(
        &client,
        &format!("COPY (SELECT 3 AS x) TO '{}'", out.display()),
    )
    .await;
    assert!(
        !out.exists(),
        "rejected COPY must not write {}",
        out.display()
    );
    assert_extended_denied(&client, "SET datafusion.execution.batch_size = 11").await;
    assert_extended_denied(&client, "SELECT 1 AS a INTO guard_pgx_into").await;
    assert_extended_denied(&client, "DROP VIEW IF EXISTS guard_pgx_v").await;
    assert_extended_denied(&client, "CREATE TABLE guard_pgx_t AS SELECT 1 AS a").await;
    assert_extended_denied(
        &client,
        "EXPLAIN ANALYZE CREATE TABLE guard_pgx_t2 AS SELECT 1 AS a",
    )
    .await;
    assert_extended_denied(
        &client,
        "INSERT INTO information_schema.tables VALUES ('a', 'b', 'c', 'd')",
    )
    .await;

    assert_eq!(
        http_show(&h, "datafusion.execution.batch_size").await,
        "8192"
    );
    assert!(
        client
            .query("SELECT * FROM guard_pgx_v", &[])
            .await
            .is_err(),
        "view must not exist"
    );
    let row = client
        .query_one("SELECT 1::BIGINT AS n", &[])
        .await
        .expect("SELECT 1");
    let n: i64 = row.get("n");
    assert_eq!(n, 1);

    drop(client);
    let _ = conn.await;
}

/// Non-regression over the extended protocol (Grafana / tokio_postgres path).
#[tokio::test]
async fn pgwire_extended_guard_allows_read_only_statements() {
    let h = Harness::start().await;
    let (client, conn) = pg_connect(&h).await;
    for sql in [
        "SHOW TABLES",
        "SELECT count(*)::BIGINT AS c FROM information_schema.tables",
        "EXPLAIN SELECT 1",
        "WITH x AS (SELECT 1::BIGINT AS a) SELECT a FROM x",
    ] {
        client
            .query(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("query({sql:?}) must keep working: {e:?}"));
    }
    for sql in [
        "BEGIN",
        "COMMIT",
        "SET statement_timeout = 5000",
        "SET application_name = 'guard-test'",
        "SET extra_float_digits = 3",
        "SET TIME ZONE 'UTC'",
        "SET client_encoding = 'UTF8'",
        "SET standard_conforming_strings = on",
    ] {
        client
            .execute(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("execute({sql:?}) must keep working: {e:?}"));
    }
    drop(client);
    let _ = conn.await;
}

// ---- opt-out: RUSTRINO_ALLOW_WRITE_SQL=1 restores the old behaviour ------

#[tokio::test]
async fn allow_write_sql_restores_old_behaviour_on_all_transports() {
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("allowed_copy.csv");
    let conn_dir = tempfile::tempdir().expect("tempdir");
    let h = Harness::start_with_env(conn_dir, &[("RUSTRINO_ALLOW_WRITE_SQL", "1")]).await;

    // HTTP
    assert_http_ok(&h, "CREATE VIEW allow_v AS SELECT 42 AS x").await;
    let body = assert_http_ok(&h, "SELECT * FROM allow_v").await;
    assert!(body.contains("42"), "{body}");
    assert_http_ok(
        &h,
        &format!("COPY (SELECT 1 AS x) TO '{}' STORED AS CSV", out.display()),
    )
    .await;
    assert!(out.exists(), "COPY must write when writes are allowed");
    assert_http_ok(&h, "SET datafusion.execution.batch_size = 7").await;
    assert_eq!(http_show(&h, "datafusion.execution.batch_size").await, "7");
    let (status, body) = post(
        &h,
        "/api/explain",
        "CREATE VIEW allow_explain_v AS SELECT 1 AS x",
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_http_ok(&h, "SELECT * FROM allow_explain_v").await;
    assert_http_ok(&h, "DROP VIEW allow_v").await;

    // pgwire simple + extended, including the process-global SET (old behaviour)
    let (client, conn) = pg_connect(&h).await;
    client
        .simple_query("CREATE VIEW allow_pg_v AS SELECT 42 AS x")
        .await
        .expect("simple CREATE VIEW allowed");
    client
        .simple_query("DROP VIEW allow_pg_v")
        .await
        .expect("simple DROP VIEW allowed");
    client
        .simple_query("SET datafusion.execution.batch_size = 11")
        .await
        .expect("simple engine SET allowed");
    assert_eq!(http_show(&h, "datafusion.execution.batch_size").await, "11");
    client
        .execute("CREATE VIEW allow_pgx_v AS SELECT 42 AS x", &[])
        .await
        .expect("extended CREATE VIEW allowed");
    client
        .execute("DROP VIEW allow_pgx_v", &[])
        .await
        .expect("extended DROP VIEW allowed");
    drop(client);
    let _ = conn.await;
}

// ---- opt-out: RUSTRINO_ALLOW_DML=1 re-enables only INSERT/UPDATE/DELETE --

#[tokio::test]
async fn allow_dml_enables_only_insert_update_delete() {
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("dml_copy.csv");
    let conn_dir = tempfile::tempdir().expect("tempdir");
    let h = Harness::start_with_env(conn_dir, &[("RUSTRINO_ALLOW_DML", "1")]).await;

    // DML passes the guard (it then fails inside the engine because
    // information_schema is not writable — but not with the guard's 403).
    for sql in [
        "INSERT INTO information_schema.tables VALUES ('a', 'b', 'c', 'd')",
        "DELETE FROM information_schema.tables",
        "UPDATE information_schema.tables SET table_name = 'x'",
    ] {
        let (status, body) = http_query(&h, sql).await;
        assert_ne!(
            status,
            reqwest::StatusCode::FORBIDDEN,
            "{sql}: DML must pass the guard: {body}"
        );
        assert!(
            !body.contains(ENV_HINT),
            "{sql}: not a guard rejection: {body}"
        );
    }
    // Everything else stays blocked, COPY included (it is not DML here).
    assert_http_denied(&h, "/query", "CREATE VIEW dml_v AS SELECT 42 AS x").await;
    assert_http_denied(
        &h,
        "/query",
        &format!("COPY (SELECT 1 AS x) TO '{}' STORED AS CSV", out.display()),
    )
    .await;
    assert!(!out.exists());
    assert_http_denied(&h, "/query", "SET datafusion.execution.batch_size = 7").await;

    let (client, conn) = pg_connect(&h).await;
    let err = client
        .simple_query("INSERT INTO information_schema.tables VALUES ('a', 'b', 'c', 'd')")
        .await
        .expect_err("information_schema is not writable, engine error expected");
    assert_ne!(
        err.code(),
        Some(&SqlState::INSUFFICIENT_PRIVILEGE),
        "DML must pass the pgwire guard: {err:?}"
    );
    assert_simple_denied(&client, "CREATE VIEW dml_pg_v AS SELECT 42 AS x").await;
    assert_simple_denied(
        &client,
        &format!("COPY (SELECT 3 AS x) TO '{}'", out.display()),
    )
    .await;
    assert!(!out.exists());
    let err = client
        .prepare("INSERT INTO information_schema.tables VALUES ('a', 'b', 'c', 'd')")
        .await
        .err();
    if let Some(err) = err {
        assert_ne!(
            err.code(),
            Some(&SqlState::INSUFFICIENT_PRIVILEGE),
            "extended DML must pass the guard: {err:?}"
        );
    }
    assert_extended_denied(&client, "CREATE VIEW dml_pgx_v AS SELECT 42 AS x").await;
    drop(client);
    let _ = conn.await;
}

// ---- /metrics ------------------------------------------------------------

/// Every guard rejection — HTTP `/query` and `/api/explain` 403s, pgwire
/// 42501s from the simple protocol and from Parse — increments one counter,
/// `rustrino_sql_guard_rejected_total`, so an operator can see unauthenticated
/// write attempts without grepping logs.
#[tokio::test]
async fn guard_rejections_are_counted_in_metrics() {
    let h = Harness::start().await;
    assert_http_denied(&h, "/query", "CREATE VIEW metric_v AS SELECT 1 AS x").await;
    assert_http_denied(&h, "/query", "SET datafusion.execution.batch_size = 7").await;
    assert_http_denied(&h, "/api/explain", "DROP VIEW IF EXISTS metric_v").await;
    let (client, conn) = pg_connect(&h).await;
    assert_simple_denied(&client, "CREATE VIEW metric_pg_v AS SELECT 1 AS x").await;
    // `assert_extended_denied` sends the statement twice (`prepare()`, then
    // `execute()`, each a rejected Parse): 3 HTTP + 1 + 2 = 6 rejections.
    assert_extended_denied(&client, "COPY (SELECT 1 AS x) TO '/tmp/metric_copy.csv'").await;
    // Allowed statements must not count.
    assert_http_ok(&h, "SELECT 1 AS n").await;
    let rows = client
        .simple_query("SELECT 1 AS n")
        .await
        .expect("SELECT 1");
    assert!(rows.len() >= 2, "{rows:?}");
    drop(client);
    let _ = conn.await;

    let body = reqwest::get(h.http_url("/metrics"))
        .await
        .expect("GET /metrics")
        .text()
        .await
        .expect("text");
    assert!(
        body.contains("# TYPE rustrino_sql_guard_rejected_total counter"),
        "metric must be declared: {body}"
    );
    assert!(
        body.contains("rustrino_sql_guard_rejected_total 6\n"),
        "3 HTTP + 3 pgwire rejections expected: {body}"
    );
}
