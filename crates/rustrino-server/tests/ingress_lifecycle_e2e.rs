//! Ingress lifecycle end-to-end tests (wave-1 ingress findings N1, R05, R06,
//! R08): per-connection pgwire cancel keys, a single absolute deadline that
//! also covers the row stream, HTTP query ids that never collide, and a
//! `QueryStore` history that reflects what the client actually received.
//!
//! Same harness as `server_e2e.rs` (real binary, empty connector dir, no
//! external services). The long-running queries are `generate_series` shapes
//! that need no connector: `count(*)` over 20 B rows never finishes inside
//! the test's bound, and the 2 B-row stream keeps rows flowing until the
//! server stops it. Every drain is bounded, so on a binary without the fix
//! the tests fail fast ("still flowing after N s") instead of hanging.

mod common;

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{pg_backend_key_data, Harness};
use futures::StreamExt;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls, RowStream};

const COUNT_FOREVER: &str = "SELECT count(*) AS c FROM generate_series(1, 20000000000)";
const STREAM_FOREVER: &str = "SELECT * FROM generate_series(1, 2000000000)";

// ---- helpers --------------------------------------------------------------

async fn pg_connect(h: &Harness) -> (Client, tokio::task::JoinHandle<()>) {
    let (client, conn) = tokio_postgres::connect(&h.pg_conn_str(), NoTls)
        .await
        .expect("pgwire connect");
    let handle = tokio::spawn(async move {
        let _ = conn.await;
    });
    (client, handle)
}

async fn query_stream(client: &Client, sql: &str) -> RowStream {
    client
        .query_raw(sql, std::iter::empty::<&(dyn ToSql + Sync)>())
        .await
        .expect("query_raw")
}

#[derive(Debug)]
enum DrainEnd {
    Completed,
    Error(tokio_postgres::Error),
    StillFlowingAfterBound,
}

/// Drains a row stream until it ends or errors, giving up after `bound`.
async fn drain(stream: &mut std::pin::Pin<Box<RowStream>>, bound: Duration) -> (u64, DrainEnd) {
    let rows = AtomicU64::new(0);
    let end = tokio::time::timeout(bound, async {
        loop {
            match stream.next().await {
                Some(Ok(_)) => {
                    rows.fetch_add(1, Ordering::Relaxed);
                }
                Some(Err(e)) => return DrainEnd::Error(e),
                None => return DrainEnd::Completed,
            }
        }
    })
    .await
    .unwrap_or(DrainEnd::StillFlowingAfterBound);
    (rows.load(Ordering::Relaxed), end)
}

fn assert_query_canceled(end: &DrainEnd, what: &str) {
    match end {
        DrainEnd::Error(e) => assert_eq!(
            e.code(),
            Some(&SqlState::QUERY_CANCELED),
            "{what}: expected SQLSTATE 57014, got {e:?}"
        ),
        other => panic!("{what}: expected a 57014 error mid-stream, got {other:?}"),
    }
}

async fn api_queries(h: &Harness) -> serde_json::Value {
    reqwest::get(h.http_url("/api/queries"))
        .await
        .expect("GET /api/queries")
        .json()
        .await
        .expect("json")
}

/// Latest history entry (the API returns newest first) whose SQL preview
/// starts with `sql_prefix`.
async fn history_entry(h: &Harness, sql_prefix: &str) -> serde_json::Value {
    let body = api_queries(h).await;
    body["history"]
        .as_array()
        .expect("history array")
        .iter()
        .find(|e| {
            e["sql"]
                .as_str()
                .map(|s| s.starts_with(sql_prefix))
                .unwrap_or(false)
        })
        .cloned()
        .unwrap_or_else(|| panic!("no history entry starting with {sql_prefix:?}: {body}"))
}

// ---- characterisation: the normal HTTP body must stay byte-for-byte ----------

/// Three batches (8192 + 8192 + 3616 rows at the default batch size) stitched
/// into one compact JSON array: `[` + first batch without its brackets +
/// `,`-prefixed later batches + `]`, no whitespace, no trailing newline.
#[tokio::test]
async fn http_query_body_is_one_compact_json_array_across_batches() {
    let h = Harness::start().await;
    let resp = reqwest::Client::new()
        .post(h.http_url("/query"))
        .body("SELECT * FROM generate_series(1, 20000)")
        .send()
        .await
        .expect("send");
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("application/json")
    );
    assert!(resp.headers().contains_key("x-request-id"));
    let body = resp.bytes().await.expect("body");
    let expected = format!(
        "[{}]",
        (1..=20000)
            .map(|i| format!("{{\"value\":{i}}}"))
            .collect::<Vec<_>>()
            .join(",")
    );
    assert_eq!(body.len(), expected.len(), "body length");
    assert!(
        body.as_ref() == expected.as_bytes(),
        "body bytes differ from the canonical format"
    );
}

#[tokio::test]
async fn http_query_body_single_row_and_empty_result_formats() {
    let h = Harness::start().await;
    let client = reqwest::Client::new();
    for (sql, expected) in [
        ("SELECT 1 AS n", "[{\"n\":1}]"),
        ("SELECT 1 AS n WHERE false", "[]"),
        (
            "SELECT 'a' AS s, 2.5 AS f, NULL AS z",
            "[{\"s\":\"a\",\"f\":2.5}]",
        ),
    ] {
        let resp = client
            .post(h.http_url("/query"))
            .body(sql)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200, "{sql}");
        let body = resp.text().await.expect("body");
        assert_eq!(body, expected, "{sql}");
    }
}

// ---- N1: per-connection cancel keys --------------------------------------

/// Every pgwire connection must advertise its own `BackendKeyData`: a
/// non-zero pid that differs between connections and a secret that is not a
/// constant. Before the fix every connection got `(0, 0)`.
#[tokio::test]
async fn pgwire_backend_key_data_is_per_connection_and_nonzero() {
    let h = Harness::start().await;
    let mut keys = Vec::new();
    for _ in 0..8 {
        keys.push(pg_backend_key_data(h.pg_port).await);
    }
    let pids: HashSet<i32> = keys.iter().map(|(pid, _)| *pid).collect();
    assert_eq!(
        pids.len(),
        keys.len(),
        "pids must be unique per connection: {keys:?}"
    );
    assert!(
        keys.iter().all(|(pid, _)| *pid > 0),
        "pid must be positive, never 0: {keys:?}"
    );
    let secrets: HashSet<i32> = keys.iter().map(|(_, s)| *s).collect();
    assert!(
        secrets.len() > 1,
        "secret keys must not be a constant across connections: {keys:?}"
    );
}

/// Connection A's cancel token must not cancel connection B's query; B's own
/// token must. Before the fix nothing cancelled anything: every connection
/// advertised `(0, 0)` and the server compared the incoming key in a
/// different `SecretKey` representation, so even the legitimate cancel was
/// dead (and the `pg_keys` map collapsed to one entry).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_cancel_request_is_scoped_to_its_own_connection() {
    let h = Harness::start().await;
    let (a, a_conn) = pg_connect(&h).await;
    let (b, b_conn) = pg_connect(&h).await;

    let mut rows = Box::pin(query_stream(&b, STREAM_FOREVER).await);
    // Make sure B's query is really running before anyone cancels.
    assert!(
        matches!(rows.next().await, Some(Ok(_))),
        "B should stream rows"
    );

    // Cross-cancel with A's token: B must keep flowing.
    a.cancel_token()
        .cancel_query(NoTls)
        .await
        .expect("send A's CancelRequest");
    let (n, end) = drain(&mut rows, Duration::from_millis(1500)).await;
    assert!(
        matches!(end, DrainEnd::StillFlowingAfterBound),
        "A's cancel token must not cancel B's query, but B's stream ended: {end:?} after {n} rows"
    );
    assert!(n > 0, "B must still be streaming after A's cancel");

    // B's own token: the stream must end with 57014 promptly.
    let started = Instant::now();
    b.cancel_token()
        .cancel_query(NoTls)
        .await
        .expect("send B's CancelRequest");
    let (_, end) = drain(&mut rows, Duration::from_secs(8)).await;
    assert_query_canceled(&end, "B's own CancelRequest");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "cancel took {:?}",
        started.elapsed()
    );

    // Both connections stay usable.
    let one: i64 = a
        .query_one("SELECT 1::BIGINT AS n", &[])
        .await
        .expect("A query")
        .get("n");
    assert_eq!(one, 1);
    drop(rows);
    let two: i64 = b
        .query_one("SELECT 2::BIGINT AS n", &[])
        .await
        .expect("B query")
        .get("n");
    assert_eq!(two, 2);

    drop(a);
    drop(b);
    let _ = a_conn.await;
    let _ = b_conn.await;
}

// ---- R06: the deadline and the cancel token cover the row stream ----------

/// Extended protocol: rows are already flowing when the 1 s budget expires;
/// the stream must end with 57014 and the history row must say so. Before
/// the fix the race only wrapped result setup, so the stream ran to the end
/// (2 B rows) and history recorded `ok` with the setup duration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_extended_stream_hits_query_timeout_mid_stream() {
    let conn_dir = tempfile::tempdir().expect("tempdir");
    let h = Harness::start_with_env(conn_dir, &[("RUSTRINO_QUERY_TIMEOUT_SECS", "1")]).await;
    let (client, conn) = pg_connect(&h).await;

    let started = Instant::now();
    let mut rows = Box::pin(query_stream(&client, STREAM_FOREVER).await);
    let (n, end) = drain(&mut rows, Duration::from_secs(8)).await;
    let elapsed = started.elapsed();
    assert!(n > 0, "rows must have been flowing before the timeout");
    assert_query_canceled(&end, "query timeout mid-stream");
    assert!(
        elapsed < Duration::from_secs(5),
        "1 s budget, elapsed {elapsed:?}"
    );

    // The connection is still usable after the error.
    drop(rows);
    let one: i64 = client
        .query_one("SELECT 1::BIGINT AS n", &[])
        .await
        .expect("next query")
        .get("n");
    assert_eq!(one, 1);
    drop(client);
    let _ = conn.await;

    let entry = history_entry(&h, "SELECT * FROM generate_series(1, 2000000000)").await;
    assert_eq!(
        entry["status"], "cancelled",
        "history must reflect the mid-stream timeout: {entry}"
    );
    assert_eq!(entry["source"], "pgwire");
    assert!(
        entry["row_count"].as_u64().unwrap_or(0) > 0,
        "row_count counts streamed rows: {entry}"
    );
    assert!(
        entry["duration_ms"].as_u64().unwrap_or(0) >= 900,
        "duration must cover the stream, not just setup: {entry}"
    );
}

/// Simple protocol: the aggregate runs inside the row stream's first poll;
/// the 1 s budget must still end it with 57014.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_simple_query_hits_query_timeout_mid_stream() {
    let conn_dir = tempfile::tempdir().expect("tempdir");
    let h = Harness::start_with_env(conn_dir, &[("RUSTRINO_QUERY_TIMEOUT_SECS", "1")]).await;
    let (client, conn) = pg_connect(&h).await;

    let started = Instant::now();
    let result =
        tokio::time::timeout(Duration::from_secs(8), client.simple_query(COUNT_FOREVER)).await;
    let elapsed = started.elapsed();
    match result {
        Ok(Err(e)) => assert_eq!(e.code(), Some(&SqlState::QUERY_CANCELED), "got {e:?}"),
        Ok(Ok(msgs)) => panic!("count(*) over 20 B rows completed under a 1 s budget: {msgs:?}"),
        Err(_) => {
            panic!("simple query still running after 8 s: the deadline is not enforced mid-stream")
        }
    }
    assert!(
        elapsed < Duration::from_secs(5),
        "1 s budget, elapsed {elapsed:?}"
    );

    let rows = client
        .simple_query("SELECT 1 AS n")
        .await
        .expect("next query");
    assert!(rows.len() >= 2, "{rows:?}");
    drop(client);
    let _ = conn.await;

    let entry = history_entry(&h, "SELECT count(*) AS c FROM generate_series").await;
    assert_eq!(entry["status"], "cancelled", "{entry}");
}

/// `CancelToken::cancel_query` while rows are flowing (no timeout configured)
/// must end the stream with 57014. Before the fix cancellation only raced
/// result setup and, on this pgwire version, never matched at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_cancel_query_mid_stream_yields_57014() {
    let h = Harness::start().await;
    let (client, conn) = pg_connect(&h).await;

    let mut rows = Box::pin(query_stream(&client, STREAM_FOREVER).await);
    assert!(
        matches!(rows.next().await, Some(Ok(_))),
        "stream should start"
    );
    let token = client.cancel_token();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        token.cancel_query(NoTls).await.expect("send CancelRequest");
    });
    let started = Instant::now();
    let (n, end) = drain(&mut rows, Duration::from_secs(8)).await;
    assert!(n > 0);
    assert_query_canceled(&end, "CancelRequest mid-stream");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "elapsed {:?}",
        started.elapsed()
    );

    drop(rows);
    drop(client);
    let _ = conn.await;
    let entry = history_entry(&h, "SELECT * FROM generate_series(1, 2000000000)").await;
    assert_eq!(entry["status"], "cancelled", "{entry}");
}

// ---- R05 / R08b over HTTP: cancel mid-stream, history reflects it ---------

/// Id of the HTTP query that is currently running (polls `/api/queries`).
async fn running_http_query_id(h: &Harness) -> String {
    for _ in 0..100 {
        let body = api_queries(h).await;
        if let Some(q) = body["running"]
            .as_array()
            .and_then(|r| r.iter().find(|q| q["source"] == "http"))
        {
            let id = q["id"].as_str().expect("id").to_string();
            assert!(id.starts_with("hq-"), "{id}");
            return id;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the HTTP query never showed up as running — QueryStore::finish ran before the body task ended (R08b)");
}

/// `DELETE /api/queries/:id` while the body is streaming rows: the client
/// must see a transfer error, never a well-formed `[]`/array with status 200,
/// and the history entry must say `cancelled`. Before the fix the body task
/// closed the array normally and `finish` had already recorded `ok`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_query_cancelled_mid_stream_aborts_the_body() {
    let h = Harness::start().await;
    let url = h.http_url("/query");
    let request = tokio::spawn(async move {
        let resp = reqwest::Client::new()
            .post(url)
            .body(STREAM_FOREVER)
            .send()
            .await
            .expect("send");
        let status = resp.status();
        (status, resp.bytes().await)
    });

    // Find the running query id, then cancel it.
    let id = running_http_query_id(&h).await;
    let del = reqwest::Client::new()
        .delete(h.http_url(&format!("/api/queries/{id}")))
        .send()
        .await
        .expect("DELETE");
    assert_eq!(del.status(), 200);

    let (status, body) = tokio::time::timeout(Duration::from_secs(8), request)
        .await
        .expect("request still running 8 s after the cancel")
        .expect("join");
    assert_eq!(status, 200, "the status line was sent before the cancel");
    match body {
        Ok(bytes) => panic!(
            "cancelled query ended as a well-formed body with status 200: {:?}",
            String::from_utf8_lossy(&bytes[..bytes.len().min(80)])
        ),
        Err(e) => assert!(
            e.is_body() || e.is_decode(),
            "expected a body transfer error, got {e:?}"
        ),
    }

    let entry = history_entry(&h, "SELECT * FROM generate_series").await;
    assert_eq!(entry["status"], "cancelled", "{entry}");
    assert_eq!(entry["id"], id.as_str());
    // `cancel_by_id` writes that history row itself; the body task's own
    // completion is only observable through the metrics: a cancelled stream
    // counts as a failed query (like the pre-stream 504), never as `ok`.
    let metrics = reqwest::get(h.http_url("/metrics"))
        .await
        .expect("GET /metrics")
        .text()
        .await
        .expect("text");
    assert!(
        metrics.contains("rustrino_query_fail_total 1\n"),
        "the aborted body must be completed as a failure, not as ok: {metrics}"
    );
    assert!(
        metrics.contains("rustrino_query_in_flight 0\n"),
        "{metrics}"
    );
}

/// The same cancel while the query has produced no row yet (an aggregate over
/// a huge range): the status line is only committed with the first batch, so
/// the client gets a 504 with the reason as a normal body, not a transfer
/// error. History says `cancelled` and the failure is counted once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_query_cancelled_before_the_first_row_is_a_504_with_the_message() {
    let h = Harness::start().await;
    let url = h.http_url("/query");
    let request = tokio::spawn(async move {
        let resp = reqwest::Client::new()
            .post(url)
            .body(COUNT_FOREVER)
            .send()
            .await
            .expect("send");
        let status = resp.status();
        (status, resp.text().await)
    });

    let id = running_http_query_id(&h).await;
    let del = reqwest::Client::new()
        .delete(h.http_url(&format!("/api/queries/{id}")))
        .send()
        .await
        .expect("DELETE");
    assert_eq!(del.status(), 200);

    let (status, body) = tokio::time::timeout(Duration::from_secs(8), request)
        .await
        .expect("request still running 8 s after the cancel")
        .expect("join");
    assert_eq!(
        status, 504,
        "nothing was sent yet, so the cancel is an HTTP status"
    );
    let body = body.expect("a 504 arrives as a normal body, not as an aborted transfer");
    assert!(body.contains("cancelled"), "{body}");

    let entry = history_entry(&h, "SELECT count(*) AS c FROM generate_series").await;
    assert_eq!(entry["status"], "cancelled", "{entry}");
    assert_eq!(entry["id"], id.as_str());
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

/// A client that hangs up while the server still waits for the first batch
/// must not leave the query running: the handler future is dropped and the
/// task that pulls the first batch is aborted with it (`AbortOnDrop`). The
/// store's running list empties and the in-flight gauge returns to 0 (both
/// are bookkeeping and would look fine with a leaked task), and the server
/// process stops burning CPU: a leaked `count(*)` over 20 B rows would keep
/// at least one core busy until it finished.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_query_client_hangup_before_the_first_row_stops_the_query() {
    let h = Harness::start().await;
    let url = h.http_url("/query");
    let request = tokio::spawn(async move {
        let _ = reqwest::Client::new()
            .post(url)
            .body(COUNT_FOREVER)
            .send()
            .await;
    });

    let _id = running_http_query_id(&h).await;
    request.abort();
    let _ = request.await;

    let mut stopped = false;
    for _ in 0..80 {
        let body = api_queries(&h).await;
        let running = body["running"]
            .as_array()
            .map(|r| r.len())
            .unwrap_or(usize::MAX);
        if running == 0 {
            stopped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        stopped,
        "the query kept running after the client hung up: {}",
        api_queries(&h).await
    );
    let metrics = reqwest::get(h.http_url("/metrics"))
        .await
        .expect("GET /metrics")
        .text()
        .await
        .expect("text");
    assert!(
        metrics.contains("rustrino_query_in_flight 0\n"),
        "{metrics}"
    );

    #[cfg(target_os = "linux")]
    {
        let pid = h.pid().expect("server pid");
        // Let the abort land, then watch the process for 1.5 s.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let before = common::process_cpu_ticks(pid).expect("cpu ticks");
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let after = common::process_cpu_ticks(pid).expect("cpu ticks");
        assert!(
            after - before <= 40,
            "the server kept burning CPU after the client hung up: {} ticks (1/100 s) in 1.5 s",
            after - before
        );
    }
}

// ---- R08: HTTP query ids never collide -----------------------------------

/// 200 concurrent requests in 4 waves of 50 (the API serves the latest 50
/// history rows), half of them with a client `x-request-id`: every wave must
/// leave 50 distinct `hq-` ids and all 50 statements in history. Before the
/// fix the id was `hq-<ms>-<request_seq.load()>`, and `request_seq` only moved
/// when no `x-request-id` was supplied, so same-millisecond requests shared
/// an id and overwrote each other in the running map (lost history rows).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_query_ids_are_unique_under_concurrency() {
    let h = Harness::start().await;
    let client = Arc::new(reqwest::Client::new());
    let mut all_ids = HashSet::new();
    for wave in 0..4u32 {
        let mut tasks = Vec::new();
        let mut expected_sql = HashSet::new();
        for k in 0..50u32 {
            let n = wave * 50 + k;
            let sql = format!("SELECT {n} AS k");
            expected_sql.insert(sql.clone());
            let client = client.clone();
            let url = h.http_url("/query");
            tasks.push(tokio::spawn(async move {
                let mut req = client.post(url).body(sql);
                if k % 2 == 0 {
                    req = req.header("x-request-id", format!("client-{n}"));
                }
                let resp = req.send().await.expect("send");
                assert_eq!(resp.status(), 200);
                let _ = resp.bytes().await.expect("body");
            }));
        }
        for t in tasks {
            t.await.expect("join");
        }
        let body = api_queries(&h).await;
        let history = body["history"].as_array().expect("history");
        let ids: HashSet<String> = history
            .iter()
            .filter_map(|e| e["id"].as_str().map(str::to_string))
            .collect();
        let sqls: HashSet<String> = history
            .iter()
            .filter_map(|e| e["sql"].as_str().map(str::to_string))
            .collect();
        // Colliding ids overwrite each other in `running`, so the loser never
        // reaches history: 50 requests must leave 50 rows (the API's page).
        assert_eq!(
            sqls, expected_sql,
            "wave {wave}: history rows lost to id collisions"
        );
        assert_eq!(
            history.len(),
            50,
            "wave {wave}: 50 requests must leave 50 history rows"
        );
        assert_eq!(
            ids.len(),
            50,
            "wave {wave}: duplicate query ids in history: {ids:?}"
        );
        assert!(ids.iter().all(|id| id.starts_with("hq-")), "{ids:?}");
        assert!(
            all_ids.is_disjoint(&ids),
            "wave {wave}: an id was reused across waves"
        );
        all_ids.extend(ids);
    }
    assert_eq!(all_ids.len(), 200);
}
