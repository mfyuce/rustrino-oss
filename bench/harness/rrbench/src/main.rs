//! rrbench — burst-load + sustained-load harness with latency-percentile output.
//!
//! Burst modes:
//!   * `pgwire`     — N concurrent tokio-postgres connections, each runs one query.
//!   * `http`       — N concurrent HTTP POSTs against Rustrino's /query endpoint.
//!   * `trino-http` — N concurrent Trino /v1/statement queries, with nextUri polling.
//!
//! Sustained mode:
//!   * `sustained` — open-loop arrivals at a fixed QPS for `--duration` seconds,
//!                   followed by an optional `--cooldown` idle phase. The cooldown
//!                   phase is silent on the wire (no requests) so perf-monitor.sh
//!                   can record RSS decay / jemalloc retention / Redis quiescence
//!                   over a known-idle window. Protocol selected via `--protocol`.
//!
//! Output: stdout summary table (count, p50, p90, p99, max, errors) and,
//! if `--output` is given, a per-request CSV (`request_id,elapsed_us,ok`).
//! Sustained mode also emits a per-second phase log to stderr; pass
//! `--phase-log PATH` to also write `unix_ts,phase` rows (load/cooldown/done).
//!
//! Examples:
//!   rrbench pgwire --url "host=rustrino port=5433 user=postgres dbname=rustrino" \
//!                  --concurrency 1000 --query "SELECT 1::BIGINT AS n"
//!   rrbench http   --url "http://rustrino:8765/query" \
//!                  --concurrency 1000 --query "SELECT 1 AS n"
//!   rrbench trino-http --url "http://trino:8080" \
//!                      --user bench --catalog system --schema runtime \
//!                      --concurrency 1000 --query "SELECT 1 AS n"
//!   rrbench sustained --protocol http --url "http://rustrino:8765/query" \
//!                     --query "SELECT 1 AS n" --qps 200 --duration 120 \
//!                     --cooldown 60 --output sustained_rustrino.csv \
//!                     --phase-log sustained_rustrino.phase.log

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use tokio::sync::Mutex;
use tokio::task::JoinSet;

#[derive(Parser)]
#[command(name = "rrbench", about = "Rustrino latency-percentile burst-load harness")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Burst load over the pgwire endpoint.
    Pgwire {
        /// tokio-postgres connection string (DSN), e.g. "host=... port=5433 user=... dbname=..."
        #[arg(long)]
        url: String,
        /// Number of concurrent connections.
        #[arg(long, default_value_t = 1000)]
        concurrency: usize,
        /// SQL to run on each connection.
        #[arg(long, default_value = "SELECT 1::BIGINT AS n")]
        query: String,
        /// Per-request timeout (seconds).
        #[arg(long, default_value_t = 30)]
        timeout: u64,
        /// Optional CSV path for per-request output.
        #[arg(long)]
        output: Option<String>,
        /// Tag for stdout report header.
        #[arg(long, default_value = "rustrino-pgwire")]
        label: String,
    },
    /// Burst load over the HTTP `/query` endpoint.
    Http {
        /// Full URL of the /query endpoint.
        #[arg(long)]
        url: String,
        #[arg(long, default_value_t = 1000)]
        concurrency: usize,
        #[arg(long, default_value = "SELECT 1 AS n")]
        query: String,
        #[arg(long, default_value_t = 30)]
        timeout: u64,
        #[arg(long)]
        output: Option<String>,
        #[arg(long, default_value = "rustrino-http")]
        label: String,
    },
    /// Open-loop sustained QPS for a fixed duration, followed by an optional
    /// idle cooldown phase (no requests sent) so a sidecar monitor can record
    /// RSS decay / cache TTL expiry / Redis quiescence on an empty workload.
    Sustained {
        /// Protocol used by every request.
        #[arg(long, value_enum)]
        protocol: Protocol,
        /// Endpoint URL (pgwire DSN, Rustrino /query URL, or Trino base URL).
        #[arg(long)]
        url: String,
        /// SQL to run on each request.
        #[arg(long)]
        query: String,
        /// Sustained arrival rate (requests per second; open-loop).
        #[arg(long)]
        qps: u32,
        /// Load-phase duration in seconds.
        #[arg(long)]
        duration: u64,
        /// Post-load idle phase in seconds. No requests sent during this
        /// window; the harness still records timestamped phase markers so a
        /// sidecar monitor (perf-monitor.sh) can attribute observed decay.
        #[arg(long, default_value_t = 0)]
        cooldown: u64,
        /// Per-request timeout (seconds).
        #[arg(long, default_value_t = 30)]
        timeout: u64,
        /// Optional CSV path for per-request output.
        #[arg(long)]
        output: Option<String>,
        /// Optional phase-transition log (CSV: unix_ts,phase).
        #[arg(long)]
        phase_log: Option<String>,
        /// Tag for stdout report header.
        #[arg(long, default_value = "sustained")]
        label: String,
        /// Trino user (used only when --protocol trino-http).
        #[arg(long, default_value = "bench")]
        trino_user: String,
        /// Trino catalog (used only when --protocol trino-http).
        #[arg(long)]
        trino_catalog: Option<String>,
        /// Trino schema (used only when --protocol trino-http).
        #[arg(long)]
        trino_schema: Option<String>,
    },
    /// Burst load over Trino's REST API (POST /v1/statement + nextUri polling).
    TrinoHttp {
        /// Base URL of the Trino coordinator (e.g. http://trino:8080).
        #[arg(long)]
        url: String,
        /// Trino user header value (X-Trino-User).
        #[arg(long, default_value = "bench")]
        user: String,
        /// Trino catalog header (X-Trino-Catalog). Optional.
        #[arg(long)]
        catalog: Option<String>,
        /// Trino schema header (X-Trino-Schema). Optional.
        #[arg(long)]
        schema: Option<String>,
        #[arg(long, default_value_t = 1000)]
        concurrency: usize,
        #[arg(long, default_value = "SELECT 1 AS n")]
        query: String,
        #[arg(long, default_value_t = 30)]
        timeout: u64,
        #[arg(long)]
        output: Option<String>,
        #[arg(long, default_value = "trino-http")]
        label: String,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Protocol {
    Pgwire,
    Http,
    TrinoHttp,
}

#[derive(Clone, Copy)]
struct Sample {
    id: usize,
    elapsed_us: u64,
    ok: bool,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Pgwire { url, concurrency, query, timeout, output, label } => {
            let samples = run_pgwire(&url, concurrency, &query, Duration::from_secs(timeout)).await?;
            report(&label, concurrency, &samples)?;
            if let Some(path) = output {
                write_csv(&path, &samples)?;
            }
        }
        Cmd::Http { url, concurrency, query, timeout, output, label } => {
            let samples = run_http(&url, concurrency, &query, Duration::from_secs(timeout)).await?;
            report(&label, concurrency, &samples)?;
            if let Some(path) = output {
                write_csv(&path, &samples)?;
            }
        }
        Cmd::TrinoHttp { url, user, catalog, schema, concurrency, query, timeout, output, label } => {
            let cfg = TrinoCfg { base: url, user, catalog, schema };
            let samples = run_trino_http(&cfg, concurrency, &query, Duration::from_secs(timeout)).await?;
            report(&label, concurrency, &samples)?;
            if let Some(path) = output {
                write_csv(&path, &samples)?;
            }
        }
        Cmd::Sustained { protocol, url, query, qps, duration, cooldown, timeout, output, phase_log,
                         label, trino_user, trino_catalog, trino_schema } => {
            let cfg = SustainedCfg {
                protocol,
                url,
                query,
                qps,
                duration: Duration::from_secs(duration),
                cooldown: Duration::from_secs(cooldown),
                timeout: Duration::from_secs(timeout),
                phase_log,
                trino_user,
                trino_catalog,
                trino_schema,
            };
            let samples = run_sustained(&cfg).await?;
            report(&label, qps as usize, &samples)?;
            if let Some(path) = output {
                write_csv(&path, &samples)?;
            }
        }
    }
    Ok(())
}

struct TrinoCfg {
    base: String,
    user: String,
    catalog: Option<String>,
    schema: Option<String>,
}

async fn run_pgwire(
    dsn: &str,
    n: usize,
    query: &str,
    timeout: Duration,
) -> Result<Vec<Sample>> {
    let samples: Arc<Mutex<Vec<Sample>>> = Arc::new(Mutex::new(Vec::with_capacity(n)));
    let errors = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();

    let mut set = JoinSet::new();
    for id in 0..n {
        let dsn = dsn.to_string();
        let query = query.to_string();
        let samples = samples.clone();
        let errors = errors.clone();
        set.spawn(async move {
            let t0 = Instant::now();
            let ok = tokio::time::timeout(timeout, async {
                let (client, conn) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await?;
                let conn_h = tokio::spawn(async move {
                    let _ = conn.await;
                });
                let _row = client.query(&query, &[]).await?;
                drop(client);
                let _ = conn_h.await;
                Ok::<_, tokio_postgres::Error>(())
            })
            .await
            .map(|r| r.is_ok())
            .unwrap_or(false);
            let elapsed_us = t0.elapsed().as_micros() as u64;
            if !ok {
                errors.fetch_add(1, Ordering::Relaxed);
            }
            samples.lock().await.push(Sample { id, elapsed_us, ok });
        });
    }
    while set.join_next().await.is_some() {}

    let wall = started.elapsed();
    eprintln!("pgwire wall = {:?}", wall);
    let v = samples.lock().await.clone();
    Ok(v)
}

async fn run_http(
    url: &str,
    n: usize,
    query: &str,
    timeout: Duration,
) -> Result<Vec<Sample>> {
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .pool_max_idle_per_host(n) // allow many idle conns for burst
        .build()
        .context("reqwest client")?;
    let samples: Arc<Mutex<Vec<Sample>>> = Arc::new(Mutex::new(Vec::with_capacity(n)));
    let errors = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();

    let mut set = JoinSet::new();
    for id in 0..n {
        let url = url.to_string();
        let query = query.to_string();
        let client = client.clone();
        let samples = samples.clone();
        let errors = errors.clone();
        set.spawn(async move {
            let t0 = Instant::now();
            let ok = async {
                let resp = client.post(&url).body(query.clone()).send().await.ok()?;
                if !resp.status().is_success() {
                    return None;
                }
                let _bytes = resp.bytes().await.ok()?;
                Some(())
            }
            .await
            .is_some();
            let elapsed_us = t0.elapsed().as_micros() as u64;
            if !ok {
                errors.fetch_add(1, Ordering::Relaxed);
            }
            samples.lock().await.push(Sample { id, elapsed_us, ok });
        });
    }
    while set.join_next().await.is_some() {}

    let wall = started.elapsed();
    eprintln!("http wall = {:?}", wall);
    let v = samples.lock().await.clone();
    Ok(v)
}

/// Runs a Trino POST /v1/statement and follows nextUri until the query
/// reaches a terminal state (FINISHED, FAILED, or no nextUri left).
/// The full poll loop is one "request" for timing purposes.
async fn run_trino_http(
    cfg: &TrinoCfg,
    n: usize,
    query: &str,
    timeout: Duration,
) -> Result<Vec<Sample>> {
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .pool_max_idle_per_host(n.max(32))
        .build()
        .context("reqwest client")?;
    let samples: Arc<Mutex<Vec<Sample>>> = Arc::new(Mutex::new(Vec::with_capacity(n)));
    let errors = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();

    let post_url = format!("{}/v1/statement", cfg.base.trim_end_matches('/'));
    let user = cfg.user.clone();
    let catalog = cfg.catalog.clone();
    let schema = cfg.schema.clone();

    let mut set = JoinSet::new();
    for id in 0..n {
        let client = client.clone();
        let post_url = post_url.clone();
        let user = user.clone();
        let catalog = catalog.clone();
        let schema = schema.clone();
        let query = query.to_string();
        let samples = samples.clone();
        let errors = errors.clone();
        set.spawn(async move {
            let t0 = Instant::now();
            let ok = run_one_trino(&client, &post_url, &user, catalog.as_deref(), schema.as_deref(), &query, timeout)
                .await
                .is_ok();
            let elapsed_us = t0.elapsed().as_micros() as u64;
            if !ok {
                errors.fetch_add(1, Ordering::Relaxed);
            }
            samples.lock().await.push(Sample { id, elapsed_us, ok });
        });
    }
    while set.join_next().await.is_some() {}

    let wall = started.elapsed();
    eprintln!("trino-http wall = {:?}", wall);
    let v = samples.lock().await.clone();
    Ok(v)
}

async fn run_one_trino(
    client: &reqwest::Client,
    post_url: &str,
    user: &str,
    catalog: Option<&str>,
    schema: Option<&str>,
    query: &str,
    timeout: Duration,
) -> Result<()> {
    // Initial submission.
    let mut req = client.post(post_url)
        .header("X-Trino-User", user)
        .body(query.to_string());
    if let Some(c) = catalog {
        req = req.header("X-Trino-Catalog", c);
    }
    if let Some(s) = schema {
        req = req.header("X-Trino-Schema", s);
    }
    let resp = req.send().await.context("POST /v1/statement")?;
    if !resp.status().is_success() {
        anyhow::bail!("trino POST status: {}", resp.status());
    }
    let mut body: serde_json::Value = resp.json().await.context("POST body JSON")?;

    let deadline = Instant::now() + timeout;
    loop {
        if let Some(err) = body.get("error") {
            anyhow::bail!("trino error: {}", err);
        }
        match body.get("nextUri").and_then(|v| v.as_str()) {
            Some(next) => {
                if Instant::now() > deadline {
                    anyhow::bail!("trino poll exceeded timeout");
                }
                let mut req = client.get(next).header("X-Trino-User", user);
                if let Some(c) = catalog {
                    req = req.header("X-Trino-Catalog", c);
                }
                if let Some(s) = schema {
                    req = req.header("X-Trino-Schema", s);
                }
                let r = req.send().await.context("GET nextUri")?;
                if !r.status().is_success() {
                    anyhow::bail!("trino GET status: {}", r.status());
                }
                body = r.json().await.context("GET body JSON")?;
            }
            None => return Ok(()), // query complete
        }
    }
}

fn percentile(sorted: &[u64], q: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * q).round() as usize;
    sorted[idx]
}

fn report(label: &str, concurrency: usize, samples: &[Sample]) -> Result<()> {
    let mut lats: Vec<u64> = samples.iter().filter(|s| s.ok).map(|s| s.elapsed_us).collect();
    lats.sort_unstable();
    let errors = samples.iter().filter(|s| !s.ok).count();
    let n_ok = lats.len();

    let p50 = percentile(&lats, 0.50);
    let p90 = percentile(&lats, 0.90);
    let p99 = percentile(&lats, 0.99);
    let max = *lats.last().unwrap_or(&0);
    let sum: u64 = lats.iter().sum();
    let mean = if n_ok > 0 { sum / n_ok as u64 } else { 0 };

    println!();
    println!("================================================================");
    println!("  {label}");
    println!("----------------------------------------------------------------");
    println!("  concurrency       : {concurrency}");
    println!("  completed (ok)    : {n_ok}");
    println!("  errors            : {errors}");
    println!("  mean latency      : {:>10.3} ms", mean as f64 / 1000.0);
    println!("  p50               : {:>10.3} ms", p50 as f64 / 1000.0);
    println!("  p90               : {:>10.3} ms", p90 as f64 / 1000.0);
    println!("  p99               : {:>10.3} ms", p99 as f64 / 1000.0);
    println!("  max               : {:>10.3} ms", max as f64 / 1000.0);
    println!("================================================================");
    println!();
    Ok(())
}

fn write_csv(path: &str, samples: &[Sample]) -> Result<()> {
    use std::io::Write;
    let mut f = std::fs::File::create(path).with_context(|| format!("create {path}"))?;
    writeln!(f, "request_id,elapsed_us,ok")?;
    for s in samples {
        writeln!(f, "{},{},{}", s.id, s.elapsed_us, if s.ok { 1 } else { 0 })?;
    }
    Ok(())
}

// ---------------- Sustained (open-loop QPS) ----------------

struct SustainedCfg {
    protocol: Protocol,
    url: String,
    query: String,
    qps: u32,
    duration: Duration,
    cooldown: Duration,
    timeout: Duration,
    phase_log: Option<String>,
    trino_user: String,
    trino_catalog: Option<String>,
    trino_schema: Option<String>,
}

/// Open-loop arrivals at fixed QPS for cfg.duration, then idle for cfg.cooldown.
/// Spawned request tasks may outlive the load phase if their response is slow;
/// they are joined before the cooldown begins, so the cooldown window is truly
/// silent on the wire.
async fn run_sustained(cfg: &SustainedCfg) -> Result<Vec<Sample>> {
    use tokio::time::{interval, MissedTickBehavior};

    let phase_log = cfg
        .phase_log
        .as_ref()
        .map(|p| -> Result<std::fs::File> {
            use std::io::Write;
            let mut f = std::fs::File::create(p).with_context(|| format!("create {p}"))?;
            writeln!(f, "unix_ts,phase")?;
            Ok(f)
        })
        .transpose()?;
    let phase_log = Arc::new(Mutex::new(phase_log));

    let log_phase = |phase: &'static str, phase_log: &Arc<Mutex<Option<std::fs::File>>>| {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        eprintln!("[ts={ts}] sustained phase: {phase}");
        let f = phase_log.clone();
        tokio::spawn(async move {
            use std::io::Write;
            if let Some(ref mut fh) = *f.lock().await {
                let _ = writeln!(fh, "{ts},{phase}");
                let _ = fh.flush();
            }
        });
    };

    // Shared reqwest client for HTTP / Trino paths.
    let http_client = reqwest::Client::builder()
        .timeout(cfg.timeout)
        .pool_max_idle_per_host((cfg.qps as usize).max(32))
        .build()
        .context("reqwest client")?;

    let trino_post_url = format!("{}/v1/statement", cfg.url.trim_end_matches('/'));

    let samples: Arc<Mutex<Vec<Sample>>> = Arc::new(Mutex::new(
        Vec::with_capacity((cfg.qps as usize) * (cfg.duration.as_secs() as usize)),
    ));
    let errors = Arc::new(AtomicUsize::new(0));
    let id_counter = Arc::new(AtomicUsize::new(0));

    log_phase("load", &phase_log);
    let load_started = Instant::now();

    let mut ticker = interval(Duration::from_secs_f64(1.0 / f64::from(cfg.qps)));
    // Burst (the default is Burst already, but make it explicit) so that if the
    // event loop falls behind we still emit the right total count, not a steady
    // rate that lost ticks.
    ticker.set_missed_tick_behavior(MissedTickBehavior::Burst);

    let mut set = JoinSet::new();
    loop {
        if load_started.elapsed() >= cfg.duration {
            break;
        }
        ticker.tick().await;
        let id = id_counter.fetch_add(1, Ordering::Relaxed);
        let samples = samples.clone();
        let errors = errors.clone();
        let protocol = cfg.protocol;
        let url = cfg.url.clone();
        let query = cfg.query.clone();
        let timeout = cfg.timeout;
        let http_client = http_client.clone();
        let trino_post_url = trino_post_url.clone();
        let trino_user = cfg.trino_user.clone();
        let trino_catalog = cfg.trino_catalog.clone();
        let trino_schema = cfg.trino_schema.clone();

        set.spawn(async move {
            let t0 = Instant::now();
            let ok = match protocol {
                Protocol::Pgwire => one_pgwire(&url, &query, timeout).await,
                Protocol::Http => one_http(&http_client, &url, &query).await,
                Protocol::TrinoHttp => {
                    one_trino(
                        &http_client,
                        &trino_post_url,
                        &trino_user,
                        trino_catalog.as_deref(),
                        trino_schema.as_deref(),
                        &query,
                        timeout,
                    )
                    .await
                }
            };
            let elapsed_us = t0.elapsed().as_micros() as u64;
            if !ok {
                errors.fetch_add(1, Ordering::Relaxed);
            }
            samples.lock().await.push(Sample { id, elapsed_us, ok });
        });
    }

    // Drain outstanding requests before the cooldown so the cooldown is truly
    // silent on the wire (no in-flight responses bleeding into it).
    while set.join_next().await.is_some() {}
    let load_wall = load_started.elapsed();
    eprintln!("sustained load wall = {load_wall:?}");

    if cfg.cooldown > Duration::ZERO {
        log_phase("cooldown", &phase_log);
        tokio::time::sleep(cfg.cooldown).await;
    }
    log_phase("done", &phase_log);

    let v = samples.lock().await.clone();
    Ok(v)
}

async fn one_pgwire(dsn: &str, query: &str, timeout: Duration) -> bool {
    tokio::time::timeout(timeout, async {
        let (client, conn) = tokio_postgres::connect(dsn, tokio_postgres::NoTls).await?;
        let conn_h = tokio::spawn(async move {
            let _ = conn.await;
        });
        let _row = client.query(query, &[]).await?;
        drop(client);
        let _ = conn_h.await;
        Ok::<_, tokio_postgres::Error>(())
    })
    .await
    .map(|r| r.is_ok())
    .unwrap_or(false)
}

async fn one_http(client: &reqwest::Client, url: &str, query: &str) -> bool {
    async {
        let resp = client.post(url).body(query.to_string()).send().await.ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let _bytes = resp.bytes().await.ok()?;
        Some(())
    }
    .await
    .is_some()
}

async fn one_trino(
    client: &reqwest::Client,
    post_url: &str,
    user: &str,
    catalog: Option<&str>,
    schema: Option<&str>,
    query: &str,
    timeout: Duration,
) -> bool {
    run_one_trino(client, post_url, user, catalog, schema, query, timeout)
        .await
        .is_ok()
}
