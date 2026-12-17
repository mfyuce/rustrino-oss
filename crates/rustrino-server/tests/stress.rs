//! Concurrent yük testleri (kısa-süre stress).
//!
//! Bu testler `#[ignore]` ile işaretli — `cargo test` default akışına
//! girmez. CI workflow'unun `--ignored` adımı çalıştırır; lokal dev'de:
//!
//! ```bash
//! cargo test -p rustrino-server --test stress -- --ignored --nocapture
//! ```
//!
//! Hedef: server'ın deadlock/panic/leak olmadan N concurrent client
//! yüküne dayandığını doğrulamak. Default N=100 (ölçü, CI runner'larında
//! da makul). Daha ağır run için:
//!
//! ```bash
//! RUSTRINO_STRESS_CONNS=1000 cargo test -- --ignored --nocapture stress_pgwire
//! ```
//!
//! 24h memory soak ayrı senaryodur (manuel — `RUSTRINO_STRESS_CONNS=...`
//! ile uzun run, ext mem profiler ile RSS izleme); bu dosyaya dahil değil.
//! Burada sadece "burst concurrency" test edilir.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::Harness;
use tokio::task::JoinSet;
use tokio_postgres::NoTls;

/// `RUSTRINO_STRESS_CONNS` env'i set ise onu kullan, yoksa default.
fn stress_count(default: usize) -> usize {
    std::env::var("RUSTRINO_STRESS_CONNS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "stress: 100 concurrent pgwire connections"]
async fn stress_pgwire_concurrent_select_1() {
    let h = Harness::start().await;
    let n = stress_count(100);
    let conn_str = h.pg_conn_str();

    let started = Instant::now();
    let errors = Arc::new(AtomicUsize::new(0));
    let mut set = JoinSet::new();
    for _ in 0..n {
        let dsn = conn_str.clone();
        let err = errors.clone();
        set.spawn(async move {
            match tokio_postgres::connect(&dsn, NoTls).await {
                Ok((client, conn)) => {
                    let conn_h = tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    let ok = match client.query_one("SELECT 1::BIGINT AS n", &[]).await {
                        Ok(row) => row.get::<_, i64>("n") == 1,
                        Err(_) => false,
                    };
                    if !ok {
                        err.fetch_add(1, Ordering::Relaxed);
                    }
                    drop(client);
                    let _ = conn_h.await;
                }
                Err(_) => {
                    err.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
    }
    while set.join_next().await.is_some() {}

    let elapsed = started.elapsed();
    let failed = errors.load(Ordering::Relaxed);
    eprintln!(
        "stress_pgwire: {n} concurrent conn → wall={}ms, hata={failed}",
        elapsed.as_millis()
    );
    assert_eq!(failed, 0, "{n} concurrent pgwire içinde {failed} hata");
    assert!(
        elapsed < Duration::from_secs(60),
        "wall {elapsed:?} > 60s — concurrent pgwire stalled"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "stress: 100 concurrent HTTP /query"]
async fn stress_http_concurrent_select_1() {
    let h = Harness::start().await;
    let n = stress_count(100);
    let url = h.http_url("/query");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .expect("reqwest client");

    let started = Instant::now();
    let errors = Arc::new(AtomicUsize::new(0));
    let mut set = JoinSet::new();
    for _ in 0..n {
        let c = client.clone();
        let u = url.clone();
        let err = errors.clone();
        set.spawn(async move {
            let ok = async {
                let resp = c.post(&u).body("SELECT 1 AS n").send().await.ok()?;
                if !resp.status().is_success() {
                    return None;
                }
                let json: serde_json::Value = resp.json().await.ok()?;
                let v = json
                    .as_array()?
                    .first()?
                    .get("n")
                    .and_then(|v| v.as_i64())?;
                Some(v == 1)
            }
            .await
            .unwrap_or(false);
            if !ok {
                err.fetch_add(1, Ordering::Relaxed);
            }
        });
    }
    while set.join_next().await.is_some() {}

    let elapsed = started.elapsed();
    let failed = errors.load(Ordering::Relaxed);
    eprintln!(
        "stress_http: {n} concurrent req → wall={}ms, hata={failed}",
        elapsed.as_millis()
    );
    assert_eq!(failed, 0, "{n} concurrent HTTP içinde {failed} hata");
    assert!(
        elapsed < Duration::from_secs(60),
        "wall {elapsed:?} > 60s — concurrent HTTP stalled"
    );
}
