//! `RUSTRINO_QUERY_TIMEOUT_SECS` env'i ile HTTP `/query` per-request
//! timeout davranışı.
//!
//! 504 senaryosu: prometheus connector'ı "blackhole" bir TCP listener'a
//! yönlendiriyoruz — kernel TCP handshake'i tamamlar (backlog), HTTP
//! GET request kernel buffer'a yazılır, response asla dönmez. Lazy
//! `PromInstantProvider::scan()` async reqwest çağrısında takılır;
//! server `tokio::time::timeout` ile collect future'ı drop edip 504
//! GATEWAY_TIMEOUT döner. `read_timeout_ms` 30s'e set — reqwest client
//! timeout'undan önce server timeout fire eder.
//!
//! Not: openapi V1 `oa_get` TVF `block_in_place` kullanıyor — task
//! cancellation'a duyarsız (worker thread bloke olur, aynı task'taki
//! timeout future poll edilemez). Bu yüzden test prom'un async lazy
//! scan yolunu kullanıyor.

use std::fs;
use std::time::{Duration, Instant};

mod common;
use common::{spawn_blackhole_listener, Harness};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_query_504_when_timeout_exceeds() {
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
    fs::write(
        conn_dir.path().join("prom.json"),
        serde_json::to_vec_pretty(&prom_cfg).unwrap(),
    )
    .expect("write prom.json");

    let harness = Harness::start_with_env(conn_dir, &[("RUSTRINO_QUERY_TIMEOUT_SECS", "1")]).await;

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("reqwest client");
    let started = Instant::now();
    let resp = client
        .post(harness.http_url("/query"))
        .body("SELECT * FROM prom_instant('up')")
        .send()
        .await
        .expect("send /query");
    let elapsed = started.elapsed();

    assert_eq!(
        resp.status(),
        reqwest::StatusCode::GATEWAY_TIMEOUT,
        "504 bekleniyor; status: {}",
        resp.status()
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "1s timeout makul sürede dönmeli, elapsed: {:?}",
        elapsed
    );
}

// ---- R05 / R07 (wave-1 ingress findings): one absolute budget that also
// covers planning and the streaming body; a budget that expires after the
// first byte must abort the body, never close a well-formed array.

/// A budget that runs out while rows are already flowing: the status line is
/// gone, so the client must see a transfer error (hyper aborts the chunked
/// body on an `Err` item) and history must say `cancelled`. Before the fix
/// the body task closed the array and the client received a well-formed `[]`
/// with status 200 — indistinguishable from an empty result — while history
/// recorded `ok` with the setup duration. An aggregate that has produced no
/// row when the budget runs out is different: nothing was sent yet, so it is
/// a plain 504 with the reason (`http_query_aggregate_timeout_is_a_504_with_the_message`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_query_mid_stream_timeout_aborts_the_body() {
    let conn_dir = tempfile::tempdir().expect("tempdir");
    let harness = Harness::start_with_env(conn_dir, &[("RUSTRINO_QUERY_TIMEOUT_SECS", "1")]).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("reqwest client");

    // Rows flow at once, so the status line is already out when the budget ends.
    let sql = "SELECT * FROM generate_series(1, 2000000000)";
    let started = Instant::now();
    let resp = client
        .post(harness.http_url("/query"))
        .body(sql)
        .send()
        .await
        .expect("send /query");
    let status = resp.status();
    let body = resp.bytes().await;
    let elapsed = started.elapsed();
    assert_eq!(
        status, 200,
        "{sql}: the status line is sent with the first chunk"
    );
    match body {
        Ok(bytes) => panic!(
            "{sql}: timed-out body ended as a well-formed array with status 200 ({} bytes, tail {:?})",
            bytes.len(),
            String::from_utf8_lossy(&bytes[bytes.len().saturating_sub(40)..])
        ),
        Err(e) => assert!(e.is_body() || e.is_decode(), "{sql}: expected a transfer error, got {e:?}"),
    }
    assert!(
        elapsed < Duration::from_secs(4),
        "{sql}: streaming must stop near the 1 s budget, elapsed {elapsed:?}"
    );

    let body: serde_json::Value = reqwest::get(harness.http_url("/api/queries"))
        .await
        .expect("GET /api/queries")
        .json()
        .await
        .expect("json");
    let history = body["history"].as_array().expect("history");
    let entries: Vec<&serde_json::Value> = history
        .iter()
        .filter(|e| {
            e["sql"]
                .as_str()
                .map(|s| s.contains("generate_series"))
                .unwrap_or(false)
        })
        .collect();
    assert_eq!(entries.len(), 1, "{body}");
    let entry = entries[0];
    assert_eq!(
        entry["status"], "cancelled",
        "history must reflect the mid-stream timeout: {entry}"
    );
    assert!(
        entry["duration_ms"].as_u64().unwrap_or(0) >= 900,
        "duration must cover the stream, not just setup: {entry}"
    );
}

/// An aggregate produces its only row after the whole scan, so when the 1 s
/// budget runs out nothing has been sent: the answer is a 504 with the reason
/// as a normal body (the body used to start with `[` at once and then be cut
/// off, a transfer error without a message). History says `cancelled` with
/// the real duration and the failure is counted once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_query_aggregate_timeout_is_a_504_with_the_message() {
    let conn_dir = tempfile::tempdir().expect("tempdir");
    let harness = Harness::start_with_env(conn_dir, &[("RUSTRINO_QUERY_TIMEOUT_SECS", "1")]).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("reqwest client");

    let sql = "SELECT count(*) AS c FROM generate_series(1, 20000000000)";
    let started = Instant::now();
    let resp = client
        .post(harness.http_url("/query"))
        .body(sql)
        .send()
        .await
        .expect("send /query");
    let status = resp.status();
    let body = resp
        .text()
        .await
        .expect("a 504 arrives as a normal body, not as an aborted transfer");
    let elapsed = started.elapsed();
    assert_eq!(status, 504, "{sql}: nothing was sent yet");
    assert!(body.contains("query timeout (1s)"), "{body}");
    assert!(
        elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(4),
        "the 504 must come at the 1 s budget, elapsed {elapsed:?}"
    );

    let hist: serde_json::Value = reqwest::get(harness.http_url("/api/queries"))
        .await
        .expect("GET /api/queries")
        .json()
        .await
        .expect("json");
    let entry = hist["history"]
        .as_array()
        .expect("history")
        .iter()
        .find(|e| {
            e["sql"]
                .as_str()
                .map(|s| s.contains("count(*)"))
                .unwrap_or(false)
        })
        .unwrap_or_else(|| panic!("no history entry for the aggregate: {hist}"));
    assert_eq!(entry["status"], "cancelled", "{entry}");
    assert!(entry["duration_ms"].as_u64().unwrap_or(0) >= 900, "{entry}");

    let metrics = reqwest::get(harness.http_url("/metrics"))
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

/// Planning is inside the budget too. `oa_get` resolves its table during
/// planning with a `block_in_place` HTTP GET; against a blackhole upstream
/// that blocks for the connector's 30 s read timeout. The request must still
/// get its 504 near the 1 s budget. Before the fix planning ran outside any
/// timeout and on the handler's own task, so the 504 arm could not even be
/// polled: the request hung until the connector gave up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_query_504_when_planning_exceeds_timeout() {
    let (port, _accept_thread) = spawn_blackhole_listener();
    let conn_dir = tempfile::tempdir().expect("tempdir");
    let oa_cfg = serde_json::json!({
        "kind": "openapi",
        "catalog": "oa",
        "options": {
            "url": format!("http://127.0.0.1:{}", port),
            "connect_timeout_ms": 30_000u64,
            "read_timeout_ms": 30_000u64,
        }
    });
    fs::write(
        conn_dir.path().join("oa.json"),
        serde_json::to_vec_pretty(&oa_cfg).unwrap(),
    )
    .expect("write oa.json");

    let harness = Harness::start_with_env(conn_dir, &[("RUSTRINO_QUERY_TIMEOUT_SECS", "1")]).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("reqwest client");
    let started = Instant::now();
    let resp = client
        .post(harness.http_url("/query"))
        .body("SELECT * FROM oa_get('things')")
        .send()
        .await
        .expect("planning must answer within the budget instead of blocking the request");
    let elapsed = started.elapsed();
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::GATEWAY_TIMEOUT,
        "504 expected for a planning timeout; status: {}",
        resp.status()
    );
    assert!(
        elapsed < Duration::from_secs(4),
        "1 s budget, elapsed {elapsed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_query_happy_path_when_within_timeout_budget() {
    // Timeout aktif ama `SELECT 1` budget içinde tamamlanır → 200.
    let conn_dir = tempfile::tempdir().expect("tempdir");
    let harness = Harness::start_with_env(conn_dir, &[("RUSTRINO_QUERY_TIMEOUT_SECS", "10")]).await;

    let resp = reqwest::Client::new()
        .post(harness.http_url("/query"))
        .body("SELECT 1 AS n")
        .send()
        .await
        .expect("send");
    assert!(resp.status().is_success(), "status: {}", resp.status());
}
