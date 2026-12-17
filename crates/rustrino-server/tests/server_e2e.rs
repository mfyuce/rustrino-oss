//! Server-level end-to-end integration testleri.
//!
//! `cargo test`, `CARGO_BIN_EXE_rustrino` ortam değişkeniyle binary yolunu
//! sağlıyor; her test bir alt-process spawn eder, `/healthz` polling ile
//! hazır olduğunu doğrular, sonra HTTP veya pgwire üzerinden round-trip yapar.
//!
//! Bağımsızlık: `RUSTRINO_CONN_DIR` boş bir tempdir'e yönlendiriliyor →
//! Postgres / Quickwit / Prometheus erişimi gerektirmez. SessionContext +
//! axum + datafusion-postgres init yolu test edilir.

mod common;

use common::{spawn_blackhole_listener, Harness};
use std::time::{Duration, Instant};
use tokio_postgres::error::SqlState;
use tokio_postgres::NoTls;

// ---- HTTP testleri --------------------------------------------------------

#[tokio::test]
async fn http_healthz_ok() {
    let h = Harness::start().await;
    let body = reqwest::get(h.http_url("/healthz"))
        .await
        .expect("send")
        .text()
        .await
        .expect("text");
    assert_eq!(body.trim(), "ok");
}

/// 2026-11-03: a database that is unreachable while the pod starts made the
/// connector's registration fail, `/healthz` answered 500 for *any* failed
/// connector and the liveness probe killed the pod. A non-critical failure
/// is degraded: `/healthz` stays 200 (so no restart; the registry retries the
/// registration) and `/info` names the failed connector.
#[tokio::test]
async fn http_healthz_stays_200_when_a_non_critical_connector_failed_at_startup() {
    let conn_dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        conn_dir.path().join("down.json"),
        r#"{"kind":"postgres","catalog":"down","options":{"params":{"host":"127.0.0.1","user":"u","db":"d","port":"1","sslmode":"disable"}}}"#,
    )
    .expect("write connector config");
    // `start` itself waits for `/healthz` 200: it never returned before the fix.
    let h = Harness::start_with_connector_dir(conn_dir).await;
    let resp = reqwest::get(h.http_url("/healthz")).await.expect("send");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("text");
    assert!(body.starts_with("ok (degraded: 1 non-critical"), "{body}");
    let info: serde_json::Value = reqwest::get(h.http_url("/info"))
        .await
        .expect("send")
        .json()
        .await
        .expect("json");
    let failed = info["failed_connectors"]
        .as_array()
        .expect("failed_connectors listed");
    assert_eq!(failed[0]["catalog"], "down", "{failed:?}");
}

#[tokio::test]
async fn http_version_starts_with_rustrino() {
    let h = Harness::start().await;
    let body = reqwest::get(h.http_url("/version"))
        .await
        .expect("send")
        .text()
        .await
        .expect("text");
    assert!(body.starts_with("rustrino "), "version body: {body:?}");
}

#[tokio::test]
async fn http_info_shape() {
    // Connector dir boş → connectors=[] beklenir; default rustrino katalog'u
    // information_schema kapsamında görünür. TVF/UDF listesi connector
    // dir boş olsa bile boş değil — geoip MMDB env'i set edilmediyse UDF
    // skip edildiği için udfs=[] olabilir (env'e bağlı).
    let h = Harness::start().await;
    let resp = reqwest::get(h.http_url("/info")).await.expect("send");
    assert!(resp.status().is_success(), "status: {}", resp.status());
    let body: serde_json::Value = resp.json().await.expect("json");
    assert!(
        body.get("version").and_then(|v| v.as_str()).is_some(),
        "version field missing: {body}"
    );
    let connectors = body.get("connectors").and_then(|v| v.as_array()).unwrap();
    assert!(connectors.is_empty(), "no conn dir → empty connectors");
    let catalogs = body.get("catalogs").and_then(|v| v.as_object()).unwrap();
    assert!(
        catalogs.contains_key("rustrino"),
        "default rustrino catalog yok: {catalogs:?}"
    );
    // query_timeout_secs unset → null
    assert!(body.get("query_timeout_secs").unwrap().is_null());
    // tvfs/udfs alanları array olmalı (connector dir boş → connector-defined
    // TVF kaydı yok ama field structure mevcut).
    assert!(
        body.get("tvfs").and_then(|v| v.as_array()).is_some(),
        "tvfs array bekleniyor: {body}"
    );
    assert!(
        body.get("udfs").and_then(|v| v.as_array()).is_some(),
        "udfs array bekleniyor: {body}"
    );
}

#[tokio::test]
async fn http_metrics_prometheus_format() {
    let h = Harness::start().await;
    // Birkaç query at — counter'ları artır.
    let client = reqwest::Client::new();
    for _ in 0..3 {
        let _ = client
            .post(h.http_url("/query"))
            .body("SELECT 1 AS n")
            .send()
            .await
            .expect("send");
    }
    // Ardından bir başarısız query (plan error → 400, fail_total
    // artmamalı çünkü 4xx client-side).
    let _ = client
        .post(h.http_url("/query"))
        .body("NOT SQL")
        .send()
        .await
        .expect("send");

    let resp = reqwest::get(h.http_url("/metrics"))
        .await
        .expect("send metrics");
    assert!(resp.status().is_success(), "status: {}", resp.status());
    let ct = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(ct.starts_with("text/plain"), "content-type: {ct}");
    let body = resp.text().await.expect("text");
    assert!(
        body.contains("# HELP rustrino_query_total"),
        "HELP missing: {body}"
    );
    assert!(
        body.contains("rustrino_query_total 4"),
        "expected 4 total queries: {body}"
    );
    // fail_total: 4xx client error sayılmaz → 0.
    assert!(
        body.contains("rustrino_query_fail_total 0"),
        "fail_total mismatch: {body}"
    );
    assert!(body.contains("rustrino_query_in_flight 0"));
    assert!(body.contains("rustrino_connectors 0"));
}

#[tokio::test]
async fn http_query_returns_x_request_id_header() {
    let h = Harness::start().await;
    let resp = reqwest::Client::new()
        .post(h.http_url("/query"))
        .body("SELECT 1 AS n")
        .send()
        .await
        .expect("send");
    assert!(resp.status().is_success(), "status: {}", resp.status());
    let rid = resp
        .headers()
        .get("x-request-id")
        .expect("x-request-id header missing")
        .to_str()
        .unwrap()
        .to_string();
    assert!(rid.starts_with("r-"), "generated id: {rid}");
}

#[tokio::test]
async fn http_query_propagates_client_x_request_id() {
    let h = Harness::start().await;
    let resp = reqwest::Client::new()
        .post(h.http_url("/query"))
        .header("x-request-id", "client-trace-abc-123")
        .body("SELECT 1 AS n")
        .send()
        .await
        .expect("send");
    assert!(resp.status().is_success(), "status: {}", resp.status());
    let rid = resp
        .headers()
        .get("x-request-id")
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(rid, "client-trace-abc-123");
}

#[tokio::test]
async fn http_query_select_1() {
    let h = Harness::start().await;
    let resp = reqwest::Client::new()
        .post(h.http_url("/query"))
        .body("SELECT 1 AS n")
        .send()
        .await
        .expect("send");
    assert!(resp.status().is_success(), "status: {}", resp.status());
    let json: serde_json::Value = resp.json().await.expect("json");
    let arr = json.as_array().expect("array");
    assert_eq!(arr.len(), 1, "row count");
    let row = &arr[0];
    assert_eq!(row.get("n").and_then(|v| v.as_i64()), Some(1));
}

#[tokio::test]
async fn http_query_json_get_str_udf() {
    let h = Harness::start().await;
    let resp = reqwest::Client::new()
        .post(h.http_url("/query"))
        .body(r#"SELECT json_get_str('{"engine":"rustrino"}', 'engine') AS val"#)
        .send()
        .await
        .expect("send");
    assert!(resp.status().is_success(), "status: {}", resp.status());
    let json: serde_json::Value = resp.json().await.expect("json");
    let arr = json.as_array().expect("array");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0].get("val").and_then(|v| v.as_str()), Some("rustrino"));
}

#[tokio::test]
async fn http_query_json_get_int_udf() {
    let h = Harness::start().await;
    let resp = reqwest::Client::new()
        .post(h.http_url("/query"))
        .body(r#"SELECT json_get_int('{"count":42}', 'count') AS n"#)
        .send()
        .await
        .expect("send");
    assert!(resp.status().is_success(), "status: {}", resp.status());
    let json: serde_json::Value = resp.json().await.expect("json");
    let arr = json.as_array().expect("array");
    assert_eq!(arr[0].get("n").and_then(|v| v.as_i64()), Some(42));
}

#[tokio::test]
async fn http_query_empty_body_400() {
    let h = Harness::start().await;
    let resp = reqwest::Client::new()
        .post(h.http_url("/query"))
        .body("")
        .send()
        .await
        .expect("send");
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn http_query_invalid_sql_400() {
    let h = Harness::start().await;
    let resp = reqwest::Client::new()
        .post(h.http_url("/query"))
        .body("NOT A SQL STATEMENT")
        .send()
        .await
        .expect("send");
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
}

/// A table that does not exist is the client's mistake: 400 with the
/// planner's message. DataFusion wraps this planning error in
/// `Diagnostic`/`Context`, which the status mapping used to miss (500).
#[tokio::test]
async fn http_query_missing_table_400() {
    let h = Harness::start().await;
    let resp = reqwest::Client::new()
        .post(h.http_url("/query"))
        .body("SELECT * FROM nonexistent_tbl")
        .send()
        .await
        .expect("send");
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let body = resp.text().await.expect("text");
    assert!(
        body.contains("nonexistent_tbl") && body.contains("not found"),
        "{body}"
    );
}

/// An execution error before the first row is produced reaches the client as
/// a 500 with the message. The body used to start (`200` + `[`) before the
/// first batch was polled, so the same error showed up as an aborted
/// transfer with no message (pgwire always reported it properly).
#[tokio::test]
async fn http_query_error_before_the_first_row_is_a_500_with_the_message() {
    let h = Harness::start().await;
    let resp = reqwest::Client::new()
        .post(h.http_url("/query"))
        .body("SELECT 1/(a-a) AS x FROM (VALUES (1)) t(a)")
        .send()
        .await
        .expect("send");
    assert_eq!(resp.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);
    let body = resp
        .text()
        .await
        .expect("the error must arrive as a normal body, not as an aborted transfer");
    assert!(body.contains("Divide by zero"), "{body}");

    let metrics = reqwest::get(h.http_url("/metrics"))
        .await
        .expect("GET /metrics")
        .text()
        .await
        .expect("text");
    assert!(
        metrics.contains("rustrino_query_fail_total 1\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains("rustrino_query_in_flight 0\n"),
        "{metrics}"
    );
}

/// Once the first batch is out the status line is gone: an error in a LATER
/// batch still aborts the chunked body (the client sees a transfer error,
/// never a well-formed truncated array).
#[tokio::test]
async fn http_query_error_after_the_first_batch_still_aborts_the_body() {
    let h = Harness::start().await;
    let resp = reqwest::Client::new()
        .post(h.http_url("/query"))
        .body("SELECT 1/(value - 1000000) AS x FROM generate_series(1, 2000000)")
        .send()
        .await
        .expect("send");
    assert_eq!(
        resp.status(),
        200,
        "the first batch is fine, so the status line is already sent"
    );
    match resp.bytes().await {
        Ok(bytes) => panic!(
            "a failed stream ended as a well-formed body ({} bytes, tail {:?})",
            bytes.len(),
            String::from_utf8_lossy(&bytes[bytes.len().saturating_sub(40)..])
        ),
        Err(e) => assert!(
            e.is_body() || e.is_decode(),
            "expected a transfer error, got {e:?}"
        ),
    }
}

// ---- pgwire testleri ------------------------------------------------------

#[tokio::test]
async fn pgwire_select_one_round_trip() {
    let h = Harness::start().await;
    let (client, conn) = tokio_postgres::connect(&h.pg_conn_str(), NoTls)
        .await
        .expect("pgwire connect");
    let conn_handle = tokio::spawn(async move {
        let _ = conn.await;
    });

    let row = client
        .query_one("SELECT 1::BIGINT AS n", &[])
        .await
        .expect("query_one");
    let n: i64 = row.get("n");
    assert_eq!(n, 1);

    drop(client);
    let _ = conn_handle.await;
}

// ---- pgwire extended-protocol wrap testleri (internal notes 2026-09-13 "4th fix")
// -----------------------------------------------------------------------
//
// `tokio_postgres`'in `.query()`/`.query_one()`'i her zaman extended
// protocol (Parse/Bind/Describe/Execute) kullanır — bu 3 test doğrudan
// `RustrinoExtendedHandler`'ın normalize/timeout/cancel/QueryStore wrap'ini
// egzersiz eder, simple-query yolunu değil.

/// `RustrinoExtendedHandler::on_parse` gerçekten `normalize_grafana_sql`'i
/// pre-parse text'e uyguluyor mu — izole bir unit test değil, gerçek bir
/// pgwire round-trip ile kanıtlıyor. D-16 (`rewrite_empty_in`,
/// `sql_normalize.rs`) seçildi çünkü sonucu bu protokol katmanında
/// doğrudan gözlemlenebilir: `IN (-)` sqlparser için geçersiz syntax
/// (unary `-` operandsız), normalize edilmezse Parse aşamasında hard-error
/// vermesi beklenir; `IN (NULL)`'a çevrilince valid SQL olur.
///
/// Not: bu dosyaya eklenen ilk taslak, internal notes'nin ayrıca dokümante
/// ettiği "nested `WITH <cte> AS (WITH <inner> SELECT ...)` extended
/// protokolde hard-error verir" iddiasını hedefliyordu — ama bu ortamdaki
/// `datafusion-postgres 0.16.0`/`sqlparser 0.61.0` ile normalizasyon
/// tamamen devre dışıyken bile 3 farklı nested-WITH şekli de hata vermedi
/// (regression-check'te doğrulandı, bkz. internal notes'nin bu fix'e ait notu).
/// O iddia muhtemelen dependency-version'a bağlıydı ve şu an stale —
/// D-16 şekli hem gerçekten reprodüklenebilir hem de aynı
/// `normalize_grafana_sql` çağrısının kapsamında.
#[tokio::test]
async fn pgwire_extended_query_applies_grafana_sql_normalization() {
    let h = Harness::start().await;
    let (client, conn) = tokio_postgres::connect(&h.pg_conn_str(), NoTls)
        .await
        .expect("pgwire connect");
    let conn_handle = tokio::spawn(async move {
        let _ = conn.await;
    });

    let rows = client
        .query("SELECT 1::BIGINT AS n WHERE 1 IN (-)", &[])
        .await
        .expect(
            "D-16 empty IN-list artifact should be rewritten to IN (NULL) pre-parse, \
             not hard-error, over extended protocol",
        );
    // `IN (-)` -> `IN (NULL)`: 3-valued IN-with-NULL semantics make the
    // WHERE always non-matching (this is D-16's intended behavior, a
    // deliberate no-op, not a bug) — the row count itself isn't the point,
    // completing *without an error* is.
    assert_eq!(rows.len(), 0);

    drop(client);
    let _ = conn_handle.await;
}

/// `do_query`'nin QueryStore wrap'i: extended-protocol bir sorgu
/// tamamlandıktan sonra `/api/queries`'in history'sinde `source: "pgwire"`,
/// doğru `row_count` ve `status: "ok"` ile görünmeli — simple path'in zaten
/// sahip olduğu tracking artık extended path'te de var.
#[tokio::test]
async fn pgwire_extended_query_tracked_in_query_store_history() {
    let h = Harness::start().await;
    let (client, conn) = tokio_postgres::connect(&h.pg_conn_str(), NoTls)
        .await
        .expect("pgwire connect");
    let conn_handle = tokio::spawn(async move {
        let _ = conn.await;
    });

    let rows = client
        .query(
            "SELECT 1 AS n UNION ALL SELECT 2 AS n UNION ALL SELECT 3 AS n",
            &[],
        )
        .await
        .expect("query");
    assert_eq!(rows.len(), 3, "3 satır bekleniyor");

    drop(client);
    let _ = conn_handle.await;

    let resp = reqwest::get(h.http_url("/api/queries"))
        .await
        .expect("send /api/queries");
    assert!(resp.status().is_success(), "status: {}", resp.status());
    let body: serde_json::Value = resp.json().await.expect("json");
    let history = body
        .get("history")
        .and_then(|v| v.as_array())
        .expect("history array");
    let entry = history
        .iter()
        .find(|e| {
            e.get("source").and_then(|s| s.as_str()) == Some("pgwire")
                && e.get("row_count").and_then(|n| n.as_u64()) == Some(3)
        })
        .unwrap_or_else(|| panic!("no pgwire history entry with row_count=3 found in {history:?}"));
    assert_eq!(entry.get("status").and_then(|s| s.as_str()), Some("ok"));
}

/// `do_query`'nin timeout/cancellation race'i: `RUSTRINO_QUERY_TIMEOUT_SECS`
/// aktifken sonsuza dek asılı kalan bir extended-protocol sorgu, simple
/// path'teki `http_query_504_when_timeout_exceeds` ile aynı mekanizma
/// (blackhole prometheus upstream) üzerinden makul sürede iptal edilmeli —
/// önceden bu path'te hiçbir timeout/cancel uygulanmıyordu (sonsuza dek
/// asılı kalırdı).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_extended_query_times_out_and_cancels() {
    let (port, _accept_thread) = spawn_blackhole_listener();
    let conn_dir = tempfile::tempdir().expect("tempdir");
    let prom_cfg = serde_json::json!({
        "kind": "prometheus",
        "catalog": "prom",
        "options": {
            "url": format!("http://127.0.0.1:{}", port),
            "read_timeout_ms": 30_000u64,
        }
    });
    std::fs::write(
        conn_dir.path().join("prom.json"),
        serde_json::to_vec_pretty(&prom_cfg).unwrap(),
    )
    .expect("write prom.json");

    let h = Harness::start_with_env(conn_dir, &[("RUSTRINO_QUERY_TIMEOUT_SECS", "1")]).await;
    let (client, conn) = tokio_postgres::connect(&h.pg_conn_str(), NoTls)
        .await
        .expect("pgwire connect");
    let conn_handle = tokio::spawn(async move {
        let _ = conn.await;
    });

    let started = Instant::now();
    // `value`/`timestamp` only, not `SELECT *`: `prom_instant`'s schema also
    // has a `labels_map` (Arrow `Map`) column that pgwire's DESCRIBE can't
    // encode as a wire type — selecting around it keeps this test isolated
    // to the timeout/cancel wrap, not that unrelated, pre-existing gap.
    let err = client
        .query("SELECT value, timestamp FROM prom_instant('up')", &[])
        .await
        .expect_err(
            "extended-protocol query should be cancelled by query_timeout, not hang forever",
        );
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_secs(5),
        "1s timeout makul sürede ateşlenmeli, elapsed: {elapsed:?}"
    );
    assert_eq!(
        err.code(),
        Some(&SqlState::QUERY_CANCELED),
        "query_canceled sqlstate bekleniyor, got: {err:?}"
    );

    drop(client);
    let _ = conn_handle.await;
}

#[tokio::test]
async fn pgwire_information_schema_default_catalog_visible() {
    // datafusion-postgres + with_information_schema → information_schema
    // sorgulanabilir olmalı; "rustrino" varsayılan katalog adı (main.rs).
    let h = Harness::start().await;
    let (client, conn) = tokio_postgres::connect(&h.pg_conn_str(), NoTls)
        .await
        .expect("pgwire connect");
    let conn_handle = tokio::spawn(async move {
        let _ = conn.await;
    });

    let row = client
        .query_one(
            "SELECT count(*)::BIGINT AS c \
             FROM information_schema.schemata \
             WHERE catalog_name = 'rustrino'",
            &[],
        )
        .await
        .expect("information_schema sorgusu");
    let c: i64 = row.get("c");
    assert!(
        c >= 1,
        "rustrino kataloğu altında en az 1 schema beklenir, c={c}"
    );

    drop(client);
    let _ = conn_handle.await;
}
