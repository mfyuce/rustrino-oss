mod shell;
mod sql_guard;
mod sql_normalize;

use sql_guard::{GuardedSqlError, SqlGuard, SqlGuardHook};
use sql_normalize::normalize_grafana_sql;

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::IsTerminal;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};

// Global allocator: jemalloc unless a benchmark feature (TBD-33 #2 allocator
// comparison) picks another one. Production images build with no alloc-*
// feature, so this leaves the default (jemalloc) path unchanged.
#[cfg(all(
    not(target_arch = "wasm32"),
    not(feature = "alloc-mimalloc"),
    not(feature = "alloc-system")
))]
use tikv_jemalloc_ctl::{epoch, stats as jstats};

#[cfg(all(
    not(target_arch = "wasm32"),
    not(feature = "alloc-mimalloc"),
    not(feature = "alloc-system")
))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(all(not(target_arch = "wasm32"), feature = "alloc-mimalloc"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(all(not(target_arch = "wasm32"), feature = "alloc-system"))]
#[global_allocator]
static GLOBAL: std::alloc::System = std::alloc::System;

use anyhow::Result;
use async_trait::async_trait;
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Redirect},
    routing::{delete, get, post},
    Router,
};
use datafusion::arrow::json::ArrayWriter;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::context::SessionConfig;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::{LogicalPlan, TableScan};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::prelude::SessionContext;
use datafusion_postgres::pgwire::{
    api::{
        auth::{
            finish_authentication, protocol_negotiation, save_startup_parameters_to_metadata,
            DefaultServerParameterProvider, StartupHandler,
        },
        cancel::CancelHandler,
        portal::Portal,
        query::{ExtendedQueryHandler, SimpleQueryHandler},
        results::SendableRowStream,
        store::PortalStore,
        ClientInfo, ClientPortalStore, PgWireServerHandlers,
    },
    error::{ErrorInfo, PgWireError, PgWireResult},
    messages::{
        cancel::CancelRequest, data::DataRow, extendedquery::Parse, startup::SecretKey,
        PgWireBackendMessage, PgWireFrontendMessage,
    },
};
use datafusion_postgres::{
    hooks::{set_show::SetShowHook, transactions::TransactionStatementHook, QueryHook},
    pgwire::api::results::{QueryResponse, Response},
    serve_with_handlers, DfSessionService,
};
use futures::{Stream, StreamExt};
use rustrino_core::sync::{LockRecover, RwLockRecover};
use rustrino_core::{load_connectors_dir, ConnectorRegistry};
use tokio::sync::Notify;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tracing::{error, info, warn};

// ─── Panic accounting / core-task supervision ────────────────────────────────

/// Panics seen by the process-wide hook ([`install_panic_hook`]). Under
/// `panic = "abort"` the first one was also the last; under `"unwind"` each is
/// one failed request, connection or background-task run.
static PANICS_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Logs every panic (location, thread, payload) as an `error!` line operators
/// can alert on, counts it for `/metrics`, then runs the default hook (stderr
/// message and, per `RUST_BACKTRACE`, a backtrace). Server mode only.
fn install_panic_hook() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        PANICS_TOTAL.fetch_add(1, Ordering::Relaxed);
        let location = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
            .unwrap_or_else(|| "unknown".to_string());
        let message = rustrino_core::supervise::panic_message(info.payload());
        let thread = std::thread::current();
        error!(
            location = %location,
            thread = thread.name().unwrap_or("unnamed"),
            message = %message,
            "panic"
        );
        default_hook(info);
    }));
}

/// Why the server stops waiting.
#[derive(Debug, PartialEq, Eq)]
enum ShutdownCause {
    /// SIGINT (or the signal handler could not be installed, as before).
    Signal,
    /// An HTTP / pgwire server task finished before any shutdown was requested.
    ServerTaskEnded(String),
}

/// Waits for `signal` or for any task of `tracker` to finish, whichever comes
/// first. The HTTP and pgwire tasks must live until shutdown: if one ends
/// early (it returned, failed to serve, or panicked — `panic = "unwind"` keeps
/// the process alive after a task panic) the pod would stay "up" but half dead,
/// e.g. `/healthz` answering over HTTP while pgwire, Grafana's path, is gone.
/// The caller exits non-zero so Kubernetes restarts the pod, which is exactly
/// what `panic = "abort"` did for these two tasks.
async fn wait_for_shutdown_or_server_exit<S>(
    tracker: &mut tokio::task::JoinSet<()>,
    signal: S,
) -> ShutdownCause
where
    S: std::future::Future<Output = std::io::Result<()>>,
{
    tokio::select! {
        biased;
        r = signal => {
            if let Err(e) = r {
                warn!(error = %e, "signal handler failed; shutting down");
            }
            ShutdownCause::Signal
        }
        ended = tracker.join_next() => match ended {
            Some(Ok(())) => ShutdownCause::ServerTaskEnded("task returned".to_string()),
            Some(Err(e)) if e.is_panic() => ShutdownCause::ServerTaskEnded(format!("task panicked: {e}")),
            Some(Err(e)) => ShutdownCause::ServerTaskEnded(format!("task failed: {e}")),
            None => ShutdownCause::ServerTaskEnded("no server task is running".to_string()),
        },
    }
}

// ─── Query cancel / history types ────────────────────────────────────────────

/// `(pid, secret)` of a pgwire connection as advertised in its
/// `BackendKeyData`, canonicalised to plain integers. pgwire decodes an
/// incoming `CancelRequest` with the *cancel* connection's protocol version
/// — the 3.2 default of a fresh socket — i.e. as `SecretKey::Bytes`, while
/// the query connection holds the `SecretKey::I32` issued at startup. The
/// two never compare equal as `SecretKey` (so no `CancelRequest` matched
/// anything before this), hence both sides go through [`cancel_key`] before
/// they meet in `QueryStore::pg_keys`.
type CancelKey = (i32, i32);

/// Canonical cancel key for a `(pid, secret)` pair. `None` for a secret that
/// is not 32 bits wide: this server only ever issues 32-bit secrets, so such a
/// `CancelRequest` cannot match anything.
fn cancel_key(pid: i32, secret: &SecretKey) -> Option<CancelKey> {
    secret.as_i32().map(|s| (pid, s))
}

#[derive(Clone, Debug)]
enum QueryStatus {
    Ok,
    Error,
    Cancelled,
}

#[derive(Clone, Debug)]
struct QueryRecord {
    id: Arc<str>,
    sql: Arc<str>,
    started_ms: u64,
    duration_ms: Option<u64>,
    plan_ms: Arc<AtomicU64>, // ctx.sql() planning time; filled during run_query
    row_count: Arc<AtomicU64>, // incremented by streaming task
    exec_ms: Arc<AtomicU64>, // total streaming task time; set when stream done
    status: QueryStatus,
    source: &'static str, // "http" | "pgwire"
}

struct ActiveQuery {
    id: Arc<str>,
    sql: Arc<str>,
    started_ms: u64,
    source: &'static str,
    cancel_token: CancellationToken,
    plan_ms: Arc<AtomicU64>,
    row_count: Arc<AtomicU64>,
    exec_ms: Arc<AtomicU64>,
}

#[derive(Clone, Default)]
struct QueryStore {
    /// Currently executing queries: query_id → ActiveQuery
    running: Arc<std::sync::Mutex<HashMap<Arc<str>, ActiveQuery>>>,
    /// Completed queries ring buffer (last 200)
    history: Arc<std::sync::Mutex<VecDeque<QueryRecord>>>,
    /// pgwire connection → query_id (set when query starts, cleared when done)
    pg_keys: Arc<std::sync::Mutex<HashMap<CancelKey, String>>>,
}

impl QueryStore {
    #[allow(clippy::too_many_arguments)]
    fn start(
        &self,
        id: String,
        sql: String,
        started_ms: u64,
        source: &'static str,
        plan_ms: Arc<AtomicU64>,
        row_count: Arc<AtomicU64>,
        exec_ms: Arc<AtomicU64>,
    ) -> CancellationToken {
        let token = CancellationToken::new();
        let mut running = self.running.lock_recover();
        let id_arc: Arc<str> = id.into();
        running.insert(
            id_arc.clone(),
            ActiveQuery {
                id: id_arc,
                sql: sql.into(),
                started_ms,
                source,
                cancel_token: token.clone(),
                plan_ms,
                row_count,
                exec_ms,
            },
        );
        token
    }

    fn finish(&self, id: &str, duration_ms: u64, status: QueryStatus) {
        let removed = {
            let mut running = self.running.lock_recover();
            running.remove(id)
        };
        if let Some(aq) = removed {
            let record = QueryRecord {
                id: aq.id,
                sql: aq.sql,
                started_ms: aq.started_ms,
                duration_ms: Some(duration_ms),
                plan_ms: aq.plan_ms,
                row_count: aq.row_count,
                exec_ms: aq.exec_ms,
                status,
                source: aq.source,
            };
            let mut hist = self.history.lock_recover();
            if hist.len() >= 200 {
                hist.pop_front();
            }
            hist.push_back(record);
        }
    }

    fn cancel_by_id(&self, id: &str) -> bool {
        // Immediately remove from running and add to history as Cancelled.
        // This ensures the UI reflects the cancellation even when the underlying
        // DataFusion task is blocking (e.g. in-process aggregate with no yield points).
        // The CancellationToken is also fired so the select! arm fires when possible.
        let removed = {
            let mut running = self.running.lock_recover();
            running.remove(id)
        };
        if let Some(aq) = removed {
            aq.cancel_token.cancel();
            let duration_ms = unix_ms().saturating_sub(aq.started_ms);
            let record = QueryRecord {
                id: aq.id,
                sql: aq.sql,
                started_ms: aq.started_ms,
                duration_ms: Some(duration_ms),
                plan_ms: aq.plan_ms,
                row_count: aq.row_count,
                exec_ms: aq.exec_ms,
                status: QueryStatus::Cancelled,
                source: aq.source,
            };
            let mut hist = self.history.lock_recover();
            if hist.len() >= 200 {
                hist.pop_front();
            }
            hist.push_back(record);
            true
        } else {
            false
        }
    }

    fn register_pgwire(&self, key: CancelKey, id: String) {
        self.pg_keys.lock_recover().insert(key, id);
    }

    fn cancel_pgwire(&self, key: &CancelKey) -> bool {
        let query_id = {
            let keys = self.pg_keys.lock_recover();
            keys.get(key).cloned()
        };
        if let Some(id) = query_id {
            self.cancel_by_id(&id)
        } else {
            false
        }
    }

    /// Drops the connection → query mapping, but only while it still points
    /// at `id`: a later query on the same connection may already have
    /// replaced it (a suspended portal's stream can outlive the next
    /// `do_query`), and that mapping must survive.
    fn deregister_pgwire(&self, key: &CancelKey, id: &str) {
        let mut keys = self.pg_keys.lock_recover();
        if keys.get(key).map(String::as_str) == Some(id) {
            keys.remove(key);
        }
    }
}

// ─── pgwire handlers ─────────────────────────────────────────────────────────

struct RustrinoCancelHandler {
    store: QueryStore,
}

#[async_trait]
impl CancelHandler for RustrinoCancelHandler {
    async fn on_cancel_request(&self, req: CancelRequest) {
        let Some(key) = cancel_key(req.pid, &req.secret_key) else {
            return;
        };
        if self.store.cancel_pgwire(&key) {
            info!(pid = req.pid, "pgwire CancelRequest: query cancelled");
        }
    }
}

/// Startup handler: still no authentication, but every connection gets its
/// own `BackendKeyData` — a positive, per-process-unique pid and a secret
/// from the OS CSPRNG — set *before* `finish_authentication` sends it.
/// pgwire's `NoopStartupHandler` never calls `set_pid_and_secret_key`, so
/// every connection used to advertise `(0, 0)`: `QueryStore::pg_keys`
/// collapsed to one entry (one connection's `deregister` removed another's
/// mapping) and a `CancelRequest` could only ever be aimed at "whatever is
/// registered", never at the caller's own query.
struct RustrinoStartupHandler {
    next_pid: AtomicU32,
}

/// Next backend pid: positive, never 0, unique for the first 2^31 - 1
/// connections of a process and wrapping safely after that (real Postgres
/// pids wrap too; the secret carries the entropy).
fn next_backend_pid(counter: &AtomicU32) -> i32 {
    let n = counter.fetch_add(1, Ordering::Relaxed);
    (n % (i32::MAX as u32)) as i32 + 1
}

/// 32-bit cancel secret from the OS CSPRNG (`getrandom`). Fails closed: a
/// connection without an unpredictable secret is not accepted.
fn random_secret_key() -> PgWireResult<i32> {
    let mut bytes = [0u8; 4];
    getrandom::fill(&mut bytes).map_err(|e| {
        PgWireError::ApiError(Box::new(std::io::Error::other(format!(
            "OS random source unavailable for the pgwire cancel key: {e}"
        ))))
    })?;
    Ok(i32::from_ne_bytes(bytes))
}

#[async_trait]
impl StartupHandler for RustrinoStartupHandler {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + futures::Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        // Same steps as pgwire 0.38's `NoopStartupHandler::on_startup`
        // (api/auth/noop.rs), with the cancel key set before the
        // `BackendKeyData` message is produced by `finish_authentication`.
        if let PgWireFrontendMessage::Startup(ref startup) = message {
            protocol_negotiation(client, startup).await?;
            save_startup_parameters_to_metadata(client, startup);
            let pid = next_backend_pid(&self.next_pid);
            let secret = random_secret_key()?;
            client.set_pid_and_secret_key(pid, SecretKey::I32(secret));
            finish_authentication(client, &DefaultServerParameterProvider::default()).await?;
        }
        Ok(())
    }
}

/// SQLSTATE 57014 (`query_canceled`): what both the query timeout and a
/// `CancelRequest` surface to pgwire clients.
fn query_canceled(reason: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        "57014".to_string(),
        format!("canceling statement due to {reason}"),
    )))
}

fn status_of_pg_error(e: &PgWireError) -> QueryStatus {
    match e {
        PgWireError::UserError(info) if info.code == "57014" => QueryStatus::Cancelled,
        _ => QueryStatus::Error,
    }
}

/// Sleeps until `deadline`, or forever when no query timeout is configured.
async fn sleep_until_or_forever(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(dl) => tokio::time::sleep_until(dl).await,
        None => std::future::pending().await,
    }
}

/// Completes a pgwire query exactly once — when its row stream ends, fails,
/// hits the deadline / cancel token, or is dropped unconsumed (client gone,
/// portal closed) — with the real duration and status, and releases the
/// connection's cancel-key mapping. The handlers used to call `finish` as
/// soon as the delegate returned its *lazy* `QueryResponse`, so history
/// recorded the setup time and `ok` for queries that then streamed for 45 s
/// or were cut off (R08b).
struct PgQueryFinisher {
    store: QueryStore,
    query_id: String,
    pg_key: Option<CancelKey>,
    exec_start: Instant,
    exec_ms: Arc<AtomicU64>,
    done: AtomicBool,
}

impl PgQueryFinisher {
    fn finish(&self, status: QueryStatus) {
        if self.done.swap(true, Ordering::AcqRel) {
            return;
        }
        let elapsed_ms = self.exec_start.elapsed().as_millis() as u64;
        self.exec_ms.store(elapsed_ms, Ordering::Relaxed);
        self.store.finish(&self.query_id, elapsed_ms, status);
        if let Some(key) = &self.pg_key {
            self.store.deregister_pgwire(key, &self.query_id);
        }
    }
}

impl Drop for PgQueryFinisher {
    fn drop(&mut self) {
        // Only reached when a wrapped row stream was dropped before it ended.
        self.finish(QueryStatus::Cancelled);
    }
}

/// Row-stream adapter for the pgwire paths (R06). The delegate's
/// `QueryResponse` is lazy — batches are fetched, joined and encoded while
/// pgwire drains `data_rows`, *after* `do_query` has returned — so this is
/// where the single absolute deadline and the cancel token are enforced:
/// both are checked on every poll, the stream then yields exactly one
/// SQLSTATE 57014 error and ends (pgwire answers `ErrorResponse` +
/// `ReadyForQuery`; the connection stays usable). It also counts rows and
/// completes the query through [`PgQueryFinisher`] on end, error and drop.
/// Suspended-portal fetches (`Execute` with `max_rows > 0`) go through
/// pgwire's `send_partial_query_response` against this same stream, so they
/// are covered as well.
struct GuardedRowStream {
    inner: SendableRowStream,
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    cancelled: Pin<Box<WaitForCancellationFutureOwned>>,
    row_count: Arc<AtomicU64>,
    finisher: Arc<PgQueryFinisher>,
    /// Only the last row stream of a simple-protocol batch completes the
    /// query when it ends normally.
    finish_on_end: bool,
    done: bool,
}

impl Stream for GuardedRowStream {
    type Item = PgWireResult<DataRow>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        if this.cancelled.as_mut().poll(cx).is_ready() {
            this.done = true;
            this.finisher.finish(QueryStatus::Cancelled);
            return Poll::Ready(Some(Err(query_canceled("user request"))));
        }
        if let Some(deadline) = this.deadline.as_mut() {
            if deadline.as_mut().poll(cx).is_ready() {
                this.done = true;
                this.finisher.finish(QueryStatus::Cancelled);
                return Poll::Ready(Some(Err(query_canceled("query timeout"))));
            }
        }
        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(row))) => {
                this.row_count.fetch_add(1, Ordering::Relaxed);
                Poll::Ready(Some(Ok(row)))
            }
            Poll::Ready(Some(Err(e))) => {
                this.done = true;
                this.finisher.finish(QueryStatus::Error);
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(None) => {
                this.done = true;
                if this.finish_on_end {
                    this.finisher.finish(QueryStatus::Ok);
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Per-query bookkeeping shared by the simple and extended handlers: store
/// registration, ONE absolute deadline computed before parsing / planning
/// (R07), the cancel token and the finisher. [`Self::race`] covers the
/// delegate's setup phase (parse, plan, `execute_stream`); [`Self::settle_simple`]
/// / [`Self::settle_extended`] wrap the returned row stream(s) in
/// [`GuardedRowStream`] so the rest of the work runs under the same deadline
/// and token.
struct PgQueryScope {
    token: CancellationToken,
    deadline: Option<tokio::time::Instant>,
    row_count: Arc<AtomicU64>,
    finisher: Arc<PgQueryFinisher>,
}

impl PgQueryScope {
    fn begin(
        store: &QueryStore,
        seq: &AtomicU64,
        query_timeout: Option<Duration>,
        (pid, secret): (i32, SecretKey),
        sql_preview: String,
    ) -> Self {
        let deadline = query_timeout.map(|d| tokio::time::Instant::now() + d);
        let now_ms = unix_ms();
        let n = seq.fetch_add(1, Ordering::Relaxed);
        let query_id = format!("pq-{now_ms}-{n}");
        let plan_ms = Arc::new(AtomicU64::new(0));
        let exec_ms = Arc::new(AtomicU64::new(0));
        let row_count = Arc::new(AtomicU64::new(0));
        let token = store.start(
            query_id.clone(),
            sql_preview,
            now_ms,
            "pgwire",
            plan_ms,
            row_count.clone(),
            exec_ms.clone(),
        );
        let pg_key = cancel_key(pid, &secret);
        if let Some(key) = pg_key {
            store.register_pgwire(key, query_id.clone());
        }
        PgQueryScope {
            token,
            deadline,
            row_count,
            finisher: Arc::new(PgQueryFinisher {
                store: store.clone(),
                query_id,
                pg_key,
                exec_start: Instant::now(),
                exec_ms,
                done: AtomicBool::new(false),
            }),
        }
    }

    /// Setup phase: the delegate (parse → plan → `execute_stream`) raced
    /// against the cancel token and the deadline. A delegate that blocks its
    /// thread (a `block_in_place` TVF during planning) cannot be preempted
    /// here — it borrows the client, so unlike the HTTP path's planning it
    /// cannot run on its own task — but the deadline is checked the moment
    /// it returns, and on every row afterwards.
    async fn race<T>(&self, delegate: impl Future<Output = PgWireResult<T>>) -> PgWireResult<T> {
        tokio::pin!(delegate);
        tokio::select! {
            biased;
            _ = self.token.cancelled() => Err(query_canceled("user request")),
            _ = sleep_until_or_forever(self.deadline) => Err(query_canceled("query timeout")),
            r = &mut delegate => r,
        }
    }

    fn wrap(&self, qr: QueryResponse, finish_on_end: bool) -> Response {
        let guarded = GuardedRowStream {
            inner: qr.data_rows,
            deadline: self
                .deadline
                .map(|dl| Box::pin(tokio::time::sleep_until(dl))),
            cancelled: Box::pin(self.token.clone().cancelled_owned()),
            row_count: self.row_count.clone(),
            finisher: self.finisher.clone(),
            finish_on_end,
            done: false,
        };
        let mut resp = QueryResponse::new(qr.row_schema, guarded);
        resp.command_tag = qr.command_tag;
        Response::Query(resp)
    }

    fn settle_simple(self, result: PgWireResult<Vec<Response>>) -> PgWireResult<Vec<Response>> {
        let responses = match result {
            Ok(responses) => responses,
            Err(e) => {
                self.finisher.finish(status_of_pg_error(&e));
                return Err(e);
            }
        };
        // Only the last row stream completes the query on a normal end; an
        // earlier one that fails or is cut off completes it right there.
        let last_query = responses
            .iter()
            .rposition(|r| matches!(r, Response::Query(_)));
        let wrapped = responses
            .into_iter()
            .enumerate()
            .map(|(i, r)| match r {
                Response::Query(qr) => self.wrap(qr, Some(i) == last_query),
                other => other,
            })
            .collect();
        if last_query.is_none() {
            self.finisher.finish(QueryStatus::Ok);
        }
        Ok(wrapped)
    }

    fn settle_extended(self, result: PgWireResult<Response>) -> PgWireResult<Response> {
        match result {
            Ok(Response::Query(qr)) => Ok(self.wrap(qr, true)),
            Ok(other) => {
                self.finisher.finish(QueryStatus::Ok);
                Ok(other)
            }
            Err(e) => {
                self.finisher.finish(status_of_pg_error(&e));
                Err(e)
            }
        }
    }
}

/// Wraps `DfSessionService` to add per-query CancellationToken support and
/// plan_ms / exec_ms / row_count instrumentation for the operator UI.
struct RustrinoSimpleHandler {
    inner: Arc<DfSessionService>,
    store: QueryStore,
    seq: Arc<AtomicU64>,
    query_timeout: Option<Duration>,
}

#[async_trait]
impl SimpleQueryHandler for RustrinoSimpleHandler {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        let sql_preview = sql_preview(query.trim(), 200);

        // D-16: rewrite empty Grafana multi-value `IN (-)` artifacts to
        // `IN (NULL)` before parse. Preview above keeps the original text.
        let normalized = normalize_grafana_sql(query);
        let query = normalized.as_ref();

        // One deadline for parse + plan + setup + the row streams; the
        // scope's finisher completes the query when the last stream ends.
        let scope = PgQueryScope::begin(
            &self.store,
            &self.seq,
            self.query_timeout,
            client.pid_and_secret_key(),
            sql_preview,
        );
        let result = scope
            .race(SimpleQueryHandler::do_query(
                self.inner.as_ref(),
                client,
                query,
            ))
            .await;
        scope.settle_simple(result)
    }
}

/// Wraps `DfSessionService` to add the same `normalize_grafana_sql` /
/// `query_timeout` / `CancellationToken` / `QueryStore` coverage
/// `RustrinoSimpleHandler` gives simple-query clients, for the extended
/// (Parse/Bind/Describe/Execute) protocol — see the doc comment on
/// `RustrinoHandlers` below for the full rationale and known scope limit.
struct RustrinoExtendedHandler {
    inner: Arc<DfSessionService>,
    store: QueryStore,
    seq: Arc<AtomicU64>,
    query_timeout: Option<Duration>,
}

#[async_trait]
impl ExtendedQueryHandler for RustrinoExtendedHandler {
    type Statement = <DfSessionService as ExtendedQueryHandler>::Statement;
    type QueryParser = <DfSessionService as ExtendedQueryHandler>::QueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.inner.query_parser()
    }

    /// D-16 + nested-CTE lift, applied to the raw pre-parse text — the only
    /// point in the extended protocol's lifecycle where that text still
    /// exists (`Parse.query`, before `StoredStatement::parse` consumes it).
    /// `Parse` is `#[non_exhaustive]` (its fields are `pub` but it forbids
    /// struct-literal reconstruction from outside the crate) — mutate the
    /// owned `message` in place instead of rebuilding it.
    async fn on_parse<C>(&self, client: &mut C, mut message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        message.query = normalize_grafana_sql(&message.query).into_owned();
        ExtendedQueryHandler::on_parse(self.inner.as_ref(), client, message).await
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        // Already-normalized, re-serialized SQL (portal.statement.statement.0
        // is `ast::Statement::to_string()` from `Parser::parse_sql`) — not
        // byte-identical to the client's original text, unlike the simple
        // path's `sql_preview` (deliberate: a side-map to preserve the
        // pre-normalization original is unneeded complexity for this fix's
        // actual scope, see RustrinoHandlers' doc comment).
        let sql_preview = sql_preview(&portal.statement.statement.0, 200);

        // Same scope as the simple path: the row-counting / deadline / cancel
        // adapter is attached to the stream itself, so it keeps working if
        // this `Response::Query` is parked in `PortalExecutionState::Suspended`
        // and drained across several later `Execute` messages.
        let scope = PgQueryScope::begin(
            &self.store,
            &self.seq,
            self.query_timeout,
            client.pid_and_secret_key(),
            sql_preview,
        );
        let result = scope
            .race(ExtendedQueryHandler::do_query(
                self.inner.as_ref(),
                client,
                portal,
                max_rows,
            ))
            .await;
        scope.settle_extended(result)
    }
}

/// Wraps `DfSessionService` for the extended-query (Parse/Bind/Describe/
/// Execute) protocol — the same 4 mechanisms `RustrinoSimpleHandler` applies
/// to simple-query clients, now also applied here (fixed 2026-09-29, see
/// internal notes's 2026-09-13 audit entry, "4th fix"): `on_parse` runs
/// `normalize_grafana_sql` on the raw pre-parse text (concretely verified,
/// via a real pgwire round-trip test, to fix D-16's empty `IN (-)`
/// artifact — `sqlparser` hard-errors on the un-rewritten text over this
/// protocol, matching `RustrinoSimpleHandler`'s existing D-16 coverage);
/// `do_query` races the delegated call against `query_timeout`/
/// `CancellationToken` exactly like the simple path, and drives the same
/// shared `QueryStore` (start/finish/row-count/dashboard history) via the
/// same shared `(pid, secret_key)` cancel-key map, so a pgwire
/// `CancelRequest` or a `DELETE /api/queries/:id` cancels either protocol's
/// query indifferently.
///
/// The nested `WITH <cte> AS (WITH <inner> SELECT ...)` hard-error this
/// same `normalize_grafana_sql` call (via `lift_nested_ctes`) was originally
/// filed to fix (internal notes 2026-09-13) did **not** reproduce here against 3
/// different nested-WITH shapes, even with this `on_parse` override fully
/// disabled, on the dependency versions currently pinned (`datafusion-
/// postgres` 0.16.0 / `sqlparser` 0.61.0) — likely already resolved by a
/// prior dependency bump. Not re-asserted as a live bug; see internal notes.
///
/// Timeout / cancel coverage (R06, 2026-10-09): `do_query`'s race covers
/// the delegate's setup phase only; the delegate returns a *lazy*
/// `QueryResponse` whose rows are fetched/joined/encoded while pgwire drains
/// it afterwards. That stream is therefore wrapped in `GuardedRowStream`,
/// which checks the same absolute deadline and cancel token on every poll —
/// including the suspended-portal fetches (`max_rows>0`, later `Execute`
/// messages on the same portal) that resume through pgwire's own
/// `send_partial_query_response` without ever re-entering `do_query`. The
/// one thing that cannot be preempted on this path is a delegate that
/// blocks its worker thread during planning (`block_in_place` TVFs): the
/// delegate borrows the client, so it cannot be moved to its own task the
/// way the HTTP path's planning is; the deadline is applied as soon as it
/// returns.
struct RustrinoHandlers {
    simple: Arc<RustrinoSimpleHandler>,
    extended: Arc<RustrinoExtendedHandler>,
    cancel_handler: Arc<RustrinoCancelHandler>,
    /// One instance for the whole server: it owns the pid counter that makes
    /// every connection's `BackendKeyData` unique.
    startup: Arc<RustrinoStartupHandler>,
}

impl PgWireServerHandlers for RustrinoHandlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.simple.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.extended.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.startup.clone()
    }

    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        self.cancel_handler.clone()
    }
}

// ─── Metrics & AppState ───────────────────────────────────────────────────────

#[derive(Clone)]
struct AppState {
    ctx: Arc<SessionContext>,
    /// Read-only SQL guard shared with the pgwire hook (sql_guard.rs).
    guard: Arc<SqlGuard>,
    query_timeout: Option<Duration>,
    connectors: Arc<Vec<(String, String)>>,
    /// Fallback `x-request-id` counter (`r-<ms>-<n>`); only moves when the
    /// client supplied no header.
    request_seq: Arc<AtomicU64>,
    /// Dedicated `hq-<ms>-<n>` query-id counter, `fetch_add` on every
    /// request (R08: the id used to read `request_seq` with `load`, so
    /// same-millisecond requests — all of them when the client sends
    /// `x-request-id` — shared an id and overwrote each other in the store).
    query_seq: Arc<AtomicU64>,
    metrics: Arc<Metrics>,
    store: QueryStore,
    failed_connectors: Arc<std::sync::Mutex<Vec<(String, String, String)>>>,
    /// Catalogs configured `critical`: only their failure makes `/healthz` 500.
    critical_catalogs: Arc<std::collections::HashSet<String>>,
}

#[derive(Default, Debug)]
struct Metrics {
    query_total: AtomicU64,
    query_fail_total: AtomicU64,
    query_duration_ms_sum: AtomicU64,
    query_in_flight: AtomicU64,
    planned_total: AtomicU64,
    connector_query_counts: std::sync::RwLock<Vec<(String, AtomicU64)>>,
}

// ─── DataFusion optimizer rule (query counter) ────────────────────────────────

#[derive(Debug)]
struct QueryCounterRule(Arc<Metrics>);

impl OptimizerRule for QueryCounterRule {
    fn name(&self) -> &str {
        "rustrino_query_counter"
    }
    fn supports_rewrite(&self) -> bool {
        true
    }
    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DfResult<Transformed<LogicalPlan>> {
        self.0.planned_total.fetch_add(1, Ordering::Relaxed);
        let counts = self.0.connector_query_counts.read_recover();
        if !counts.is_empty() {
            let mut seen = std::collections::HashSet::new();
            let _ = plan.apply(|node| {
                if let LogicalPlan::TableScan(scan) = node {
                    if let Some(catalog) = scan.table_name.catalog() {
                        seen.insert(catalog.to_string());
                    } else {
                        let table = scan.table_name.table();
                        if let Some(pos) = table.find('_') {
                            seen.insert(table[..pos].to_string());
                        }
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            });
            for name in &seen {
                if let Some((_, counter)) = counts.iter().find(|(n, _)| n == name) {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        Ok(Transformed::no(plan))
    }
}

// ─── DataFusion optimizer rule (empty-projection count(*) fix) ────────────────
//
// TBD-31 #1: `count(*)` against a real (non-Quickwit) table hard-errors.
// DataFusion's built-in `PushDownProjection` rewrites a count(*)-only scan's
// TableScan to `projection = Some(vec![])` (no column data needed). For a
// SQL-backed TableProvider (`vendor/datafusion-table-providers`'s `SqlTable`,
// used by the postgres/mysql/clickhouse/odbc/sqlite/duckdb connectors) this
// can't be satisfied — Postgres has no way to `SELECT` zero columns, so the
// physical plan ends up representing this as a fabricated 1-column result,
// which then fails DataFusion's own physical-vs-logical schema check for the
// Aggregate node above it. That check exists precisely to catch this class
// of provider bug and cannot safely be disabled (`datafusion.execution.
// skip_physical_aggregate_schema_check` bypasses the check but not the
// underlying inconsistency — the aggregate's physical execution then reads
// past the real column count and panics deep inside DataFusion's own
// accumulator code, confirmed via a live test — worse than the original
// error, not a fix).
//
// This rule runs after PushDownProjection (registered last, like every other
// rustrino optimizer rule) and rewrites any empty-projection TableScan back
// to a single real column — id=0, always present on any real table — before
// physical planning ever sees it. `TableScan::try_new` recomputes
// `projected_schema` from that projection, so every downstream node that
// reads `input.schema()` (including the Aggregate's own check) sees a
// consistent 1-column view; nothing is cached/stale. Quickwit-backed scans
// (`qw_raw`/`qw_agg`) are unaffected in practice — they always fetch full
// rows from Quickwit regardless of projection and delegate the actual
// column-selection to DataFusion's own `MemTable`, which already handles an
// empty projection correctly — but the rule doesn't special-case them, since
// forcing one extra already-fetched column through MemTable is harmless.
#[derive(Debug, Default)]
struct EmptyProjectionFixRule;

impl OptimizerRule for EmptyProjectionFixRule {
    fn name(&self) -> &str {
        "rustrino_empty_projection_fix"
    }
    fn supports_rewrite(&self) -> bool {
        true
    }
    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DfResult<Transformed<LogicalPlan>> {
        // `rewrite()` is only ever called once, with the plan's ROOT node —
        // the framework does not recurse per node on its own; `transform_up`
        // (bottom-up, matching `QwAggPushdownRule`'s own `transform_down`
        // pattern but reversed — see below for why) is what walks every node,
        // invoking the closure on each, children before parents.
        //
        // Bottom-up matters here for a second reason found the hard way: when
        // a query wraps the fixed TableScan in anything else — a CTE
        // (`SubqueryAlias`), an extra `Projection`, etc. — that wrapper's OWN
        // cached `schema` field does NOT get automatically recomputed just
        // because its child changed; DataFusion's generic tree-rewrite
        // machinery swaps the child pointer but doesn't know how to rebuild
        // an arbitrary parent's schema (that's genuinely a per-variant
        // operation). Left alone, the wrapper keeps advertising the OLD
        // 0-column schema even though its child now has 1 — which trips the
        // exact same Aggregate physical-vs-logical check one level up,
        // confirmed via a live end-to-end test with a `WITH t AS (...)
        // SELECT count(*) FROM t` shape (every real dashboard's `view_*_
        // rustrino` CTEs are exactly this shape). Fix: after fixing the
        // TableScan, walk back up (transform_up gives us that order for
        // free) and call `LogicalPlan::recompute_schema()` — a real
        // DataFusion API built for exactly this ("useful after modifying a
        // plan's Exprs or input plans via `map_children`") — on every other
        // node, so each ancestor's cached schema is rebuilt from its
        // (possibly-just-changed) child, one level at a time, using
        // DataFusion's own correct per-variant reconstruction logic instead
        // of guesswork.
        plan.transform_up(|node| {
            if let LogicalPlan::TableScan(scan) = &node {
                let needs_fix = matches!(&scan.projection, Some(cols) if cols.is_empty())
                    && !scan.source.schema().fields().is_empty();
                if !needs_fix {
                    return Ok(Transformed::no(node));
                }
                let LogicalPlan::TableScan(scan) = node else {
                    unreachable!("matched above")
                };
                let rebuilt = TableScan::try_new(
                    scan.table_name,
                    scan.source,
                    Some(vec![0]),
                    scan.filters,
                    scan.fetch,
                )?;
                return Ok(Transformed::yes(LogicalPlan::TableScan(rebuilt)));
            }
            let before = node.schema().fields().len();
            let recomputed = node.recompute_schema()?;
            if recomputed.schema().fields().len() != before {
                Ok(Transformed::yes(recomputed))
            } else {
                Ok(Transformed::no(recomputed))
            }
        })
    }
}

// ─── /proc mem helper ────────────────────────────────────────────────────────

fn read_proc_mem() -> (u64, u64) {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return (0, 0);
    };
    let mut rss_kb = 0u64;
    let mut vsz_kb = 0u64;
    for line in status.lines() {
        if line.starts_with("VmRSS:") {
            rss_kb = line
                .split_whitespace()
                .nth(1)
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
        } else if line.starts_with("VmSize:") {
            vsz_kb = line
                .split_whitespace()
                .nth(1)
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
        }
    }
    (vsz_kb * 1024, rss_kb * 1024)
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

// ─── HTTP handlers ───────────────────────────────────────────────────────────

async fn healthz(State(state): State<AppState>) -> impl IntoResponse {
    let failed = state.failed_connectors.lock_recover();
    if failed.is_empty() {
        (StatusCode::OK, "ok\n".to_string())
    } else if rustrino_core::registry::has_critical_failure(&failed, &state.critical_catalogs) {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed_connectors: {}\n", failed.len()),
        )
    } else {
        // Degraded, not unhealthy: the retry task re-registers these, `/info`
        // lists them; a liveness restart would not fix a dependency that is down.
        (
            StatusCode::OK,
            format!(
                "ok (degraded: {} non-critical connector(s) failed, see /info)\n",
                failed.len()
            ),
        )
    }
}
async fn version() -> &'static str {
    concat!("rustrino ", env!("CARGO_PKG_VERSION"), "\n")
}

async fn info(State(state): State<AppState>) -> impl IntoResponse {
    let mut catalogs = serde_json::Map::new();
    for cname in state.ctx.catalog_names() {
        if let Some(cat) = state.ctx.catalog(&cname) {
            let mut schemas = serde_json::Map::new();
            for sname in cat.schema_names() {
                if let Some(sch) = cat.schema(&sname) {
                    let mut tables = sch.table_names();
                    tables.sort();
                    schemas.insert(sname, serde_json::Value::from(tables));
                }
            }
            catalogs.insert(cname, serde_json::Value::Object(schemas));
        }
    }
    let connectors: Vec<serde_json::Value> = state
        .connectors
        .iter()
        .map(|(name, kind)| serde_json::json!({"catalog": name, "kind": kind}))
        .collect();
    let session_state = state.ctx.state();
    let mut tvfs: Vec<String> = session_state.table_functions().keys().cloned().collect();
    tvfs.sort();
    let known_udfs = ["ip_to_country", "ip_to_latitude", "ip_to_longitude"];
    let scalar_funcs = session_state.scalar_functions();
    let mut udfs: Vec<&str> = known_udfs
        .iter()
        .copied()
        .filter(|name| scalar_funcs.contains_key(*name))
        .collect();
    udfs.sort();
    let mut body = serde_json::json!({
        "version": env!("CARGO_PKG_VERSION"),
        "query_timeout_secs": state.query_timeout.map(|d| d.as_secs()),
        "connectors": connectors,
        "catalogs": serde_json::Value::Object(catalogs),
        "tvfs": tvfs,
        "udfs": udfs,
    });

    let failed = state.failed_connectors.lock_recover();
    if !failed.is_empty() {
        let mut f_list = Vec::new();
        for (c, k, e) in failed.iter() {
            f_list.push(serde_json::json!({ "catalog": c, "kind": k, "error": e }));
        }
        body.as_object_mut().unwrap().insert(
            "failed_connectors".to_string(),
            serde_json::Value::Array(f_list),
        );
    }

    (
        [("content-type", "application/json")],
        serde_json::to_vec(&body).unwrap_or_default(),
    )
}

async fn query(
    State(state): State<AppState>,
    headers: HeaderMap,
    sql: String,
) -> axum::response::Response {
    let started = Instant::now();
    // R07: ONE absolute deadline for the whole request — planning, stream
    // setup and the streaming body all check this same instant.
    let deadline = state.query_timeout.map(|d| tokio::time::Instant::now() + d);
    let request_id = resolve_request_id(&headers, &state.request_seq);
    state
        .metrics
        .query_in_flight
        .fetch_add(1, Ordering::Relaxed);

    // Register in query store for G-05 UI + G-06 HTTP cancel
    let now_ms = unix_ms();
    let sql_trimmed = sql.trim();
    let query_id = next_http_query_id(&state.query_seq, now_ms);
    let plan_ms_arc = Arc::new(AtomicU64::new(0));
    let row_count_arc = Arc::new(AtomicU64::new(0));
    let exec_ms_arc = Arc::new(AtomicU64::new(0));
    let token = state.store.start(
        query_id.clone(),
        sql_preview(sql_trimmed, 200),
        now_ms,
        "http",
        plan_ms_arc.clone(),
        row_count_arc.clone(),
        exec_ms_arc.clone(),
    );
    let budget = QueryBudget {
        deadline,
        cancel: token,
    };
    let completion = HttpQueryCompletion {
        metrics: state.metrics.clone(),
        store: state.store.clone(),
        query_id,
        request_id: request_id.clone(),
        preview: sql_preview(sql_trimmed, 80),
        started,
        done: false,
    };

    let mut resp = match run_query(&state, sql_trimmed, &budget, plan_ms_arc).await {
        Ok((batch_stream, exec_start)) => {
            // From here on the body task owns the completion (R08b): status,
            // duration, row count, metrics and the log line are recorded when
            // the stream ends, not when this handler returns.
            let body = spawn_body_stream(
                batch_stream,
                exec_start,
                budget,
                row_count_arc,
                exec_ms_arc,
                completion,
            );
            ([("content-type", "application/json")], body).into_response()
        }
        Err((status, msg)) => {
            completion.finish(HttpOutcome::Failed(status));
            (status, msg).into_response()
        }
    };
    inject_request_id_header(resp.headers_mut(), &request_id);
    resp
}

/// `hq-<ms>-<n>` with a counter that moves on every request.
fn next_http_query_id(seq: &AtomicU64, now_ms: u64) -> String {
    format!("hq-{now_ms}-{}", seq.fetch_add(1, Ordering::Relaxed))
}

/// One absolute wall-clock budget per HTTP query plus its cancel token.
#[derive(Clone)]
struct QueryBudget {
    deadline: Option<tokio::time::Instant>,
    cancel: CancellationToken,
}

enum BudgetExpiry {
    Cancelled,
    Timeout,
}

impl QueryBudget {
    /// Resolves when the query is cancelled or its deadline passes (never,
    /// with no timeout configured and nobody cancelling).
    async fn expired(&self) -> BudgetExpiry {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => BudgetExpiry::Cancelled,
            _ = sleep_until_or_forever(self.deadline) => BudgetExpiry::Timeout,
        }
    }
}

/// Why a streaming body was aborted after its first byte (R05).
#[derive(Debug)]
enum AbortReason {
    Timeout,
    Cancelled,
    StreamError(String),
    SerializeError(String),
    ClientGone,
}

impl AbortReason {
    fn message(&self) -> String {
        match self {
            AbortReason::Timeout => "query timeout: response body aborted".to_string(),
            AbortReason::Cancelled => "query cancelled: response body aborted".to_string(),
            AbortReason::StreamError(e) => format!("query failed mid-stream: {e}"),
            AbortReason::SerializeError(e) => format!("result serialization failed: {e}"),
            AbortReason::ClientGone => "client disconnected".to_string(),
        }
    }
}

impl From<BudgetExpiry> for AbortReason {
    fn from(expiry: BudgetExpiry) -> Self {
        match expiry {
            BudgetExpiry::Cancelled => AbortReason::Cancelled,
            BudgetExpiry::Timeout => AbortReason::Timeout,
        }
    }
}

/// How an HTTP query ended, for [`HttpQueryCompletion`].
enum HttpOutcome {
    /// The body streamed to its closing `]`.
    Completed,
    /// Failed before the first byte; the client got this status code.
    Failed(StatusCode),
    /// Cut off after the first byte; the body was aborted.
    Aborted(AbortReason),
}

/// Metrics, log line and `QueryStore::finish` for one HTTP query, done
/// exactly once: by `query()` when the request fails before the first
/// byte, otherwise by the body task when the stream ends — with the real
/// status and duration (R08b). Dropping it unfinished (the body task went
/// away) counts as the client having gone.
struct HttpQueryCompletion {
    metrics: Arc<Metrics>,
    store: QueryStore,
    query_id: String,
    request_id: String,
    preview: String,
    started: Instant,
    done: bool,
}

impl HttpQueryCompletion {
    fn finish(mut self, outcome: HttpOutcome) {
        self.record(outcome);
    }

    fn record(&mut self, outcome: HttpOutcome) {
        if self.done {
            return;
        }
        self.done = true;
        let elapsed_ms = self.started.elapsed().as_millis() as u64;
        let m = &self.metrics;
        m.query_in_flight.fetch_sub(1, Ordering::Relaxed);
        m.query_total.fetch_add(1, Ordering::Relaxed);
        m.query_duration_ms_sum
            .fetch_add(elapsed_ms, Ordering::Relaxed);
        let (request_id, sql) = (&self.request_id, &self.preview);
        let status = match outcome {
            HttpOutcome::Completed => {
                info!(request_id = %request_id, elapsed_ms, sql = %sql, "query ok");
                QueryStatus::Ok
            }
            HttpOutcome::Failed(code) => {
                if code.is_server_error() {
                    m.query_fail_total.fetch_add(1, Ordering::Relaxed);
                }
                warn!(request_id = %request_id, elapsed_ms, status = code.as_u16(), sql = %sql, "query fail");
                if code == StatusCode::GATEWAY_TIMEOUT {
                    QueryStatus::Cancelled
                } else {
                    QueryStatus::Error
                }
            }
            HttpOutcome::Aborted(reason) => {
                let (status, server_side_failure) = match &reason {
                    AbortReason::Timeout | AbortReason::Cancelled => (QueryStatus::Cancelled, true),
                    AbortReason::ClientGone => (QueryStatus::Cancelled, false),
                    AbortReason::StreamError(_) | AbortReason::SerializeError(_) => {
                        (QueryStatus::Error, true)
                    }
                };
                if server_side_failure {
                    m.query_fail_total.fetch_add(1, Ordering::Relaxed);
                    warn!(request_id = %request_id, elapsed_ms, reason = %reason.message(), sql = %sql,
                        "query aborted mid-stream; response body terminated");
                } else {
                    info!(request_id = %request_id, elapsed_ms, sql = %sql,
                        "client went away mid-stream; query stopped");
                }
                status
            }
        };
        self.store.finish(&self.query_id, elapsed_ms, status);
    }
}

impl Drop for HttpQueryCompletion {
    fn drop(&mut self) {
        self.record(HttpOutcome::Aborted(AbortReason::ClientGone));
    }
}

/// POST /api/explain — return logical + physical plan of a SQL query as JSON.
/// Body: raw SQL text (no auth required, same as /query).
/// Response: { "logical_plan": "...", "physical_plan": "..." }
async fn api_explain(State(state): State<AppState>, sql: String) -> axum::response::Response {
    let sql = sql.trim().trim_end_matches(';').trim();
    if sql.is_empty() {
        return (StatusCode::BAD_REQUEST, "empty SQL body\n").into_response();
    }

    // D-16: rewrite empty Grafana multi-value `IN (-)` artifacts before parse.
    let normalized = normalize_grafana_sql(sql);
    let sql = normalized.as_ref();

    // Guarded like /query: `SessionContext::sql` executes DDL / engine SETs
    // inside `execute_logical_plan` (a `CREATE VIEW` sent here used to
    // persist in the shared catalog), so the plan is verified first.
    let df = match state.guard.sql(&state.ctx, sql).await {
        Ok(df) => df,
        Err(GuardedSqlError::Rejected(msg)) => {
            return (StatusCode::FORBIDDEN, format!("{msg}\n")).into_response()
        }
        Err(GuardedSqlError::DataFusion(e)) => {
            return (StatusCode::BAD_REQUEST, format!("plan error: {e}\n")).into_response()
        }
    };

    let logical_plan = format!("{}", df.logical_plan().display_indent());

    let sess = state.ctx.state();
    let physical_plan = match sess.create_physical_plan(df.logical_plan()).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("physical plan error: {e}\n"),
            )
                .into_response()
        }
    };
    let physical_plan = datafusion::physical_plan::displayable(physical_plan.as_ref())
        .indent(true)
        .to_string();

    let body = serde_json::json!({
        "logical_plan": logical_plan,
        "physical_plan": physical_plan,
    });

    (
        [("content-type", "application/json")],
        serde_json::to_vec(&body).unwrap_or_default(),
    )
        .into_response()
}

/// G-05: GET /api/queries — running + recent history as JSON.
/// Snapshot raw fields under each lock (minimal work), serialize outside — lock held only
/// for the cheap clone phase, not for JSON allocation / format! calls.
async fn api_queries(State(state): State<AppState>) -> impl IntoResponse {
    // Raw snapshots — POD types only, no JSON allocation inside lock.
    struct RunSnap {
        id: Arc<str>,
        sql: Arc<str>,
        started_ms: u64,
        source: &'static str,
    }
    struct HistSnap {
        id: Arc<str>,
        sql: Arc<str>,
        started_ms: u64,
        duration_ms: Option<u64>,
        plan_ms: u64,
        row_count: u64,
        exec_ms: u64,
        status: &'static str,
        source: &'static str,
    }

    let run_snap: Vec<RunSnap> = {
        let map = state.store.running.lock_recover();
        map.values()
            .map(|aq| RunSnap {
                id: aq.id.clone(),
                sql: aq.sql.clone(),
                started_ms: aq.started_ms,
                source: aq.source,
            })
            .collect()
    }; // lock released

    let hist_snap: Vec<HistSnap> = {
        let deque = state.store.history.lock_recover();
        // Serve last 50; UI only displays ~20 and full history is rare.
        deque
            .iter()
            .rev()
            .take(50)
            .map(|r| HistSnap {
                id: r.id.clone(),
                sql: r.sql.clone(),
                started_ms: r.started_ms,
                duration_ms: r.duration_ms,
                plan_ms: r.plan_ms.load(Ordering::Relaxed),
                row_count: r.row_count.load(Ordering::Relaxed),
                exec_ms: r.exec_ms.load(Ordering::Relaxed),
                status: match r.status {
                    QueryStatus::Ok => "ok",
                    QueryStatus::Error => "error",
                    QueryStatus::Cancelled => "cancelled",
                },
                source: r.source,
            })
            .collect()
    }; // lock released

    // Build JSON outside any lock — serde_json::json! allocates, locks must be free.
    let now_ms = unix_ms();
    let running: Vec<serde_json::Value> = run_snap
        .iter()
        .map(|aq| {
            serde_json::json!({
                "id": aq.id, "sql": aq.sql, "started_ms": aq.started_ms,
                "elapsed_ms": now_ms.saturating_sub(aq.started_ms),
                "status": "running", "source": aq.source,
            })
        })
        .collect();

    let history: Vec<serde_json::Value> = hist_snap
        .iter()
        .map(|r| {
            serde_json::json!({
                "id": r.id, "sql": r.sql, "started_ms": r.started_ms,
                "duration_ms": r.duration_ms, "plan_ms": r.plan_ms,
                "row_count": r.row_count, "exec_ms": r.exec_ms,
                "status": r.status, "source": r.source,
            })
        })
        .collect();

    let body = serde_json::json!({ "running": running, "history": history });
    (
        [("content-type", "application/json")],
        serde_json::to_vec(&body).unwrap_or_default(),
    )
}

/// G-06: DELETE /api/queries/:id — cancel a running HTTP query.
async fn api_cancel_query(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    if state.store.cancel_by_id(&id) {
        info!(query_id = %id, "HTTP query cancel requested");
        (StatusCode::OK, format!("cancelled {id}\n"))
    } else {
        (
            StatusCode::NOT_FOUND,
            format!("query {id} not found or already done\n"),
        )
    }
}

/// G-05: GET /ui — operator dashboard HTML.
async fn ui_handler() -> impl IntoResponse {
    (
        [("content-type", "text/html; charset=utf-8")],
        include_str!("ui.html"),
    )
}

async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    let m = &state.metrics;
    let total = m.query_total.load(Ordering::Relaxed);
    let fails = m.query_fail_total.load(Ordering::Relaxed);
    let dur_sum = m.query_duration_ms_sum.load(Ordering::Relaxed);
    let in_flight = m.query_in_flight.load(Ordering::Relaxed);
    let planned = m.planned_total.load(Ordering::Relaxed);
    let guard_rejected = state.guard.rejected_total();
    let panics_total = PANICS_TOTAL.load(Ordering::Relaxed);
    let poison_recoveries = rustrino_core::sync::poison_recoveries();
    let supervised_panics = rustrino_core::supervise::supervised_panics();

    let (cache_hits, cache_misses) = rustrino_connector_quickwit::cache_stats();
    let cache_backend = rustrino_connector_quickwit::cache_backend_name();
    let cache_ttl = rustrino_connector_quickwit::cache_ttl_secs();
    let redis_pool = rustrino_connector_quickwit::redis_pool_status();
    let moka_stats = rustrino_connector_quickwit::moka_cache_stats();
    let (oa_cache_hits, oa_cache_misses) = rustrino_connector_openapi::response_cache_stats();
    let (jemalloc_allocated, jemalloc_resident) = read_proc_mem();
    #[cfg(feature = "mqtt")]
    let mqtt_messages = rustrino_connector_mqtt::subscriber::mqtt_stats();
    #[cfg(not(feature = "mqtt"))]
    let mqtt_messages: u64 = 0;
    #[cfg(feature = "coap")]
    let coap_notifications = rustrino_connector_coap::observe::coap_observe_stats();
    #[cfg(not(feature = "coap"))]
    let coap_notifications: u64 = 0;
    #[cfg(feature = "iggy")]
    let iggy_messages = rustrino_connector_iggy::subscriber::iggy_stats();
    #[cfg(not(feature = "iggy"))]
    let iggy_messages: u64 = 0;

    let mut body = String::with_capacity(4096);
    use std::fmt::Write;

    let _ = writeln!(body,
        "# HELP rustrino_query_total Total HTTP /query requests completed.\n\
         # TYPE rustrino_query_total counter\n\
         rustrino_query_total {total}\n\
         # HELP rustrino_query_fail_total HTTP /query 5xx+504 server-side failures.\n\
         # TYPE rustrino_query_fail_total counter\n\
         rustrino_query_fail_total {fails}\n\
         # HELP rustrino_query_duration_ms_sum Sum of /query durations in ms.\n\
         # TYPE rustrino_query_duration_ms_sum counter\n\
         rustrino_query_duration_ms_sum {dur_sum}\n\
         # HELP rustrino_query_in_flight Currently in-flight /query requests.\n\
         # TYPE rustrino_query_in_flight gauge\n\
         rustrino_query_in_flight {in_flight}\n\
         # HELP rustrino_planned_total Queries successfully past DataFusion optimizer (HTTP + pgwire).\n\
         # TYPE rustrino_planned_total counter\n\
         rustrino_planned_total {planned}\n\
         # HELP rustrino_sql_guard_rejected_total Statements rejected by the read-only SQL guard (HTTP 403 + pgwire 42501).\n\
         # TYPE rustrino_sql_guard_rejected_total counter\n\
         rustrino_sql_guard_rejected_total {guard_rejected}\n\
         # HELP rustrino_panics_total Panics seen by the process-wide panic hook (one failed request, connection or background-task run each).\n\
         # TYPE rustrino_panics_total counter\n\
         rustrino_panics_total {panics_total}\n\
         # HELP rustrino_lock_poison_recoveries_total Accesses to a std lock that a panic had poisoned and that were recovered.\n\
         # TYPE rustrino_lock_poison_recoveries_total counter\n\
         rustrino_lock_poison_recoveries_total {poison_recoveries}\n\
         # HELP rustrino_supervised_task_panics_total Panics of supervised background tasks (restarted with backoff) and per-notification handlers.\n\
         # TYPE rustrino_supervised_task_panics_total counter\n\
         rustrino_supervised_task_panics_total {supervised_panics}\n\
         # HELP rustrino_qw_cache_hits Quickwit search cache hits.\n\
         # TYPE rustrino_qw_cache_hits counter\n\
         rustrino_qw_cache_hits {cache_hits}\n\
         # HELP rustrino_qw_cache_misses Quickwit search cache misses (HTTP fetches).\n\
         # TYPE rustrino_qw_cache_misses counter\n\
         rustrino_qw_cache_misses {cache_misses}\n\
         # HELP rustrino_qw_cache_backend Active Quickwit cache backend (info metric, always 1).\n\
         # TYPE rustrino_qw_cache_backend gauge\n\
         rustrino_qw_cache_backend{{backend=\"{cache_backend}\"}} 1\n\
         # HELP rustrino_qw_cache_ttl_secs Configured search cache TTL in seconds (0 = disabled).\n\
         # TYPE rustrino_qw_cache_ttl_secs gauge\n\
         rustrino_qw_cache_ttl_secs {cache_ttl}\n\
         # HELP rustrino_oa_cache_hits OpenAPI response cache hits (R08j; 0 when disabled).\n\
         # TYPE rustrino_oa_cache_hits counter\n\
         rustrino_oa_cache_hits {oa_cache_hits}\n\
         # HELP rustrino_oa_cache_misses OpenAPI response cache misses / HTTP fetches.\n\
         # TYPE rustrino_oa_cache_misses counter\n\
         rustrino_oa_cache_misses {oa_cache_misses}\n\
         # HELP rustrino_mqtt_messages_total MQTT messages received and pushed to buffer (0 when --features mqtt absent).\n\
         # TYPE rustrino_mqtt_messages_total counter\n\
         rustrino_mqtt_messages_total {mqtt_messages}\n\
         # HELP rustrino_coap_observe_notifications_total CoAP-Observe notifications received (0 when --features coap absent).\n\
         # TYPE rustrino_coap_observe_notifications_total counter\n\
         rustrino_coap_observe_notifications_total {coap_notifications}\n\
         # HELP rustrino_iggy_messages_total Apache Iggy messages received and pushed to buffer (0 when --features iggy absent).\n\
         # TYPE rustrino_iggy_messages_total counter\n\
         rustrino_iggy_messages_total {iggy_messages}\n\
         # HELP rustrino_proc_virtual_bytes Process virtual memory size in bytes (/proc/self/status VmSize).\n\
         # TYPE rustrino_proc_virtual_bytes gauge\n\
         rustrino_proc_virtual_bytes {jemalloc_allocated}\n\
         # HELP rustrino_proc_rss_bytes Process resident set size in bytes (/proc/self/status VmRSS).\n\
         # TYPE rustrino_proc_rss_bytes gauge\n\
         rustrino_proc_rss_bytes {jemalloc_resident}\n\
         # HELP rustrino_connectors Total registered connectors.\n\
         # TYPE rustrino_connectors gauge\n\
         rustrino_connectors {connectors_count}\n",
        connectors_count = state.connectors.len(),
    );

    // Result-quality counters of the Quickwit connector (and the shared
    // schema-align cast counter): results that were silently incomplete or
    // silently rewritten, made visible (see quickwit `client.rs`
    // `QualityCounters`).
    let qc = rustrino_connector_quickwit::quality_counters();
    let _ = writeln!(body,
        "# HELP rustrino_qw_truncated_results_total Quickwit scans that returned fewer hits than matched (num_hits), by path.\n\
         # TYPE rustrino_qw_truncated_results_total counter\n\
         rustrino_qw_truncated_results_total{{path=\"catalog\"}} {}\n\
         rustrino_qw_truncated_results_total{{path=\"qw_raw\"}} {}\n\
         # HELP rustrino_qw_terms_sum_other_total Quickwit aggregation scans where a terms agg dropped buckets beyond size.\n\
         # TYPE rustrino_qw_terms_sum_other_total counter\n\
         rustrino_qw_terms_sum_other_total {}\n\
         # HELP rustrino_qw_histogram_interval_rewrites_total Histogram intervals widened to stay under 50000 buckets.\n\
         # TYPE rustrino_qw_histogram_interval_rewrites_total counter\n\
         rustrino_qw_histogram_interval_rewrites_total {}\n\
         # HELP rustrino_qw_u64_overflow_nulled_total Quickwit integers above i64::MAX returned as NULL.\n\
         # TYPE rustrino_qw_u64_overflow_nulled_total counter\n\
         rustrino_qw_u64_overflow_nulled_total {}\n\
         # HELP rustrino_align_cast_nulled_values_total Non-null values a safe schema-align cast turned NULL (all connectors).\n\
         # TYPE rustrino_align_cast_nulled_values_total counter\n\
         rustrino_align_cast_nulled_values_total {}",
        qc.truncated_catalog_scans,
        qc.truncated_raw_scans,
        qc.terms_sum_other_scans,
        qc.histogram_interval_rewrites,
        qc.u64_overflow_nulled_values,
        qc.align_cast_nulled_values,
    );

    if let Some((moka_entries, moka_capacity)) = moka_stats {
        let _ = writeln!(body,
            "# HELP rustrino_moka_cache_entries Current number of entries in the moka search cache.\n\
             # TYPE rustrino_moka_cache_entries gauge\n\
             rustrino_moka_cache_entries {moka_entries}\n\
             # HELP rustrino_moka_cache_capacity Configured max capacity of the moka search cache.\n\
             # TYPE rustrino_moka_cache_capacity gauge\n\
             rustrino_moka_cache_capacity {moka_capacity}\n"
        );
    }

    if let Some((pool_size, pool_available, pool_waiting)) = redis_pool {
        let _ = writeln!(
            body,
            "# HELP rustrino_redis_pool_size Configured Redis connection pool size.\n\
             # TYPE rustrino_redis_pool_size gauge\n\
             rustrino_redis_pool_size {pool_size}\n\
             # HELP rustrino_redis_pool_available Available (idle) Redis connections.\n\
             # TYPE rustrino_redis_pool_available gauge\n\
             rustrino_redis_pool_available {pool_available}\n\
             # HELP rustrino_redis_pool_waiting Requests waiting for a Redis connection.\n\
             # TYPE rustrino_redis_pool_waiting gauge\n\
             rustrino_redis_pool_waiting {pool_waiting}\n"
        );
    }

    let conn_counts = state.metrics.connector_query_counts.read_recover();
    if !conn_counts.is_empty() {
        body.push_str(
            "# HELP rustrino_connector_query_total Queries past optimizer per connector.\n\
             # TYPE rustrino_connector_query_total counter\n",
        );
        for (name, count) in conn_counts.iter() {
            let _ = writeln!(
                body,
                "rustrino_connector_query_total{{connector=\"{name}\"}} {}",
                count.load(Ordering::Relaxed)
            );
        }
    }

    (
        [("content-type", "text/plain; version=0.0.4")],
        body.into_bytes(),
    )
}

// ─── Core query execution ─────────────────────────────────────────────────────

enum SetupError {
    Rejected(String),
    Plan(DataFusionError),
    Exec(DataFusionError),
}

/// Aborts the wrapped task when dropped. A client that goes away while the
/// handler still waits for the first batch drops the handler future, and the
/// query task (now running until its first row) must not keep going for the
/// rest of its budget.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T> Future for AbortOnDrop<T> {
    type Output = Result<T, tokio::task::JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

/// Pulls `stream` until its first non-empty batch is in hand and returns a
/// stream that yields that batch first and everything after it unchanged.
/// An error raised before any row exists (a numeric that does not fit, a
/// division by zero in the first batch) comes back as `Err` here, so the
/// caller can still answer with a status code and a message instead of a
/// `200` whose body is cut off. Empty batches are skipped: the JSON writer
/// ignores them anyway. A stream that ends without a row comes back empty.
async fn prime_first_batch(
    mut stream: SendableRecordBatchStream,
) -> DfResult<SendableRecordBatchStream> {
    let schema = stream.schema();
    loop {
        match stream.next().await {
            None => {
                return Ok(Box::pin(RecordBatchStreamAdapter::new(
                    schema,
                    futures::stream::empty(),
                )))
            }
            Some(Err(e)) => return Err(e),
            Some(Ok(batch)) if batch.num_rows() == 0 => continue,
            Some(Ok(batch)) => {
                let rest = futures::stream::once(std::future::ready(Ok(batch))).chain(stream);
                return Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rest)));
            }
        }
    }
}

/// Status/message mapping for errors raised before the first byte:
/// planner/schema/SQL errors are the client's (400), the rest 500. The
/// class is decided on the root cause: DataFusion wraps most planning errors
/// (a missing table, an unknown column) in `Diagnostic` / `Context`, and
/// matching the outer variant sent those to 500.
fn map_df_error(e: &DataFusionError, phase: &str) -> (StatusCode, String) {
    match e.find_root() {
        DataFusionError::Plan(_)
        | DataFusionError::SchemaError(_, _)
        | DataFusionError::SQL(_, _) => (StatusCode::BAD_REQUEST, format!("{phase}: {e}\n")),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("{phase} err: {e}\n"),
        ),
    }
}

/// Parse + plan (guarded), open the batch stream and pull its first
/// non-empty batch, inside the request's single budget (R07). The work runs
/// on its own task: a TVF that blocks its worker thread during planning
/// (`block_in_place`, e.g. `oa_get` / `qw_raw` schema discovery) could
/// otherwise keep the deadline arm from ever being polled. On expiry the
/// task is aborted and the client gets a 504; the same goes for a cancel.
/// Everything that happens before the first row exists, including an
/// execution error or a timeout of an aggregate that has produced nothing
/// yet, is therefore still an HTTP status with a message; only the failures
/// after the first batch abort the body (R05). The returned instant is when
/// execution started, so `exec_ms` also covers the wait for the first batch.
async fn run_query(
    state: &AppState,
    sql: &str,
    budget: &QueryBudget,
    plan_ms_arc: Arc<AtomicU64>,
) -> Result<(SendableRecordBatchStream, Instant), (StatusCode, String)> {
    if sql.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "empty SQL body\n".into()));
    }

    // D-16: rewrite empty Grafana multi-value `IN (-)` artifacts before parse.
    let sql = normalize_grafana_sql(sql).into_owned();

    let mut setup = {
        let ctx = state.ctx.clone();
        let guard = state.guard.clone();
        AbortOnDrop(tokio::spawn(async move {
            let plan_start = Instant::now();
            // Read-only guard (sql_guard.rs): the plan is verified with
            // DataFusion's `SQLOptions` before `execute_logical_plan`, which
            // is where DDL and engine SETs take effect. Guard rejections are
            // 403, never 500.
            let df = guard.sql(&ctx, &sql).await.map_err(|e| match e {
                GuardedSqlError::Rejected(msg) => SetupError::Rejected(msg),
                GuardedSqlError::DataFusion(e) => SetupError::Plan(e),
            })?;
            plan_ms_arc.store(plan_start.elapsed().as_millis() as u64, Ordering::Relaxed);
            // Stream RecordBatches directly to the HTTP body — peak RAM stays
            // at ~1 batch. execute_stream() may itself do I/O (e.g. Prometheus
            // eager scan), so it is inside the budget too, and so is the wait
            // for the first batch: only then is the 200 committed.
            let exec_started = Instant::now();
            let stream = df.execute_stream().await.map_err(SetupError::Exec)?;
            let stream = prime_first_batch(stream).await.map_err(SetupError::Exec)?;
            Ok((stream, exec_started))
        }))
    };

    let joined = tokio::select! {
        biased;
        expiry = budget.expired() => {
            setup.0.abort();
            return Err(match expiry {
                BudgetExpiry::Cancelled => (StatusCode::GATEWAY_TIMEOUT, "query cancelled by user\n".into()),
                BudgetExpiry::Timeout => {
                    budget.cancel.cancel();
                    let secs = state.query_timeout.map(|d| d.as_secs()).unwrap_or(0);
                    (StatusCode::GATEWAY_TIMEOUT, format!("query timeout ({secs}s)\n"))
                }
            });
        }
        joined = &mut setup => joined,
    };
    match joined {
        Ok(Ok(primed)) => Ok(primed),
        Ok(Err(SetupError::Rejected(msg))) => Err((StatusCode::FORBIDDEN, format!("{msg}\n"))),
        Ok(Err(SetupError::Plan(e))) => Err(map_df_error(&e, "plan")),
        Ok(Err(SetupError::Exec(e))) => Err(map_df_error(&e, "exec")),
        Err(join) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("plan err: query setup task failed: {join}\n"),
        )),
    }
}

type BodyChunkSender = tokio::sync::mpsc::Sender<Result<axum::body::Bytes, std::io::Error>>;

/// Streams the batches as one JSON array — `[`, the first batch's objects,
/// `,`-prefixed later batches, `]` — exactly as before on the normal path.
/// Any timeout, cancel, stream or serialisation error after the first byte
/// ABORTS the body instead (R05): an `Err` item makes hyper terminate the
/// chunked response, so the client sees a transfer error rather than a
/// well-formed but truncated array with status 200. The completion then
/// records the real outcome (R08b).
fn spawn_body_stream(
    batch_stream: SendableRecordBatchStream,
    exec_start: Instant,
    budget: QueryBudget,
    row_count: Arc<AtomicU64>,
    exec_ms: Arc<AtomicU64>,
    completion: HttpQueryCompletion,
) -> axum::body::Body {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(8);

    tokio::spawn(async move {
        let end = stream_json_array(&tx, batch_stream, &budget, &row_count).await;
        exec_ms.store(exec_start.elapsed().as_millis() as u64, Ordering::Relaxed);
        match end {
            Ok(()) => {
                let _ = tx.send(Ok(axum::body::Bytes::from_static(b"]"))).await;
                completion.finish(HttpOutcome::Completed);
            }
            Err(reason) => {
                let _ = tx.send(Err(std::io::Error::other(reason.message()))).await;
                completion.finish(HttpOutcome::Aborted(reason));
            }
        }
    });

    let body_stream =
        futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|v| (v, rx)) });
    axum::body::Body::from_stream(body_stream)
}

async fn stream_json_array(
    tx: &BodyChunkSender,
    mut stream: SendableRecordBatchStream,
    budget: &QueryBudget,
    row_count: &AtomicU64,
) -> Result<(), AbortReason> {
    send_chunk(tx, budget, axum::body::Bytes::from_static(b"[")).await?;
    let mut first = true;

    loop {
        let next = tokio::select! {
            biased;
            expiry = budget.expired() => return Err(expiry.into()),
            _ = tx.closed() => return Err(AbortReason::ClientGone),
            n = stream.next() => n,
        };

        match next {
            None => return Ok(()),
            Some(Err(e)) => return Err(AbortReason::StreamError(e.to_string())),
            Some(Ok(batch)) => {
                if batch.num_rows() == 0 {
                    continue;
                }
                row_count.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                let mut buf = Vec::new();
                {
                    let mut writer = ArrayWriter::new(&mut buf);
                    writer
                        .write(&batch)
                        .and_then(|_| writer.finish())
                        .map_err(|e| AbortReason::SerializeError(e.to_string()))?;
                }
                // buf = "[{...}]"; strip outer brackets
                while buf.last() == Some(&b'\n') || buf.last() == Some(&b']') {
                    buf.pop();
                }
                if buf.len() <= 1 {
                    continue;
                }
                let chunk = if first {
                    first = false;
                    // Skip the leading '['
                    axum::body::Bytes::from(buf).slice(1..)
                } else {
                    // Replace the leading '[' with ','
                    buf[0] = b',';
                    axum::body::Bytes::from(buf)
                };
                send_chunk(tx, budget, chunk).await?;
            }
        }
    }
}

/// Hands a chunk to hyper; a slow reader does not extend the budget.
async fn send_chunk(
    tx: &BodyChunkSender,
    budget: &QueryBudget,
    chunk: axum::body::Bytes,
) -> Result<(), AbortReason> {
    tokio::select! {
        biased;
        expiry = budget.expired() => Err(expiry.into()),
        sent = tx.send(Ok(chunk)) => sent.map_err(|_| AbortReason::ClientGone),
    }
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

fn resolve_request_id(headers: &HeaderMap, seq: &AtomicU64) -> String {
    if let Some(v) = headers.get("x-request-id") {
        if let Ok(s) = v.to_str() {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                let safe: String = trimmed
                    .chars()
                    .filter(|c| c.is_ascii_graphic() || *c == ' ')
                    .take(64)
                    .collect();
                if !safe.is_empty() {
                    return safe;
                }
            }
        }
    }
    let n = seq.fetch_add(1, Ordering::Relaxed);
    let now_ms = unix_ms();
    format!("r-{now_ms}-{n}")
}

fn inject_request_id_header(headers: &mut HeaderMap, request_id: &str) {
    if let Ok(value) = axum::http::HeaderValue::from_str(request_id) {
        headers.insert("x-request-id", value);
    }
}

fn sql_preview(sql: &str, max: usize) -> String {
    let mut out = String::with_capacity(max + 3);
    let mut last_was_space = false;
    let mut char_count = 0;

    for c in sql.chars() {
        if c.is_whitespace() {
            if !last_was_space && char_count > 0 {
                if char_count == max {
                    out.push('…');
                    return out;
                }
                out.push(' ');
                char_count += 1;
                last_was_space = true;
            }
        } else {
            if char_count == max {
                out.push('…');
                return out;
            }
            out.push(c);
            char_count += 1;
            last_was_space = false;
        }
    }

    // Trim trailing space if any
    if out.ends_with(' ') {
        out.pop();
    }
    out
}

fn parse_query_timeout() -> Option<Duration> {
    let raw = std::env::var("RUSTRINO_QUERY_TIMEOUT_SECS").ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    match trimmed.parse::<u64>() {
        Ok(0) => None,
        Ok(secs) => Some(Duration::from_secs(secs)),
        Err(e) => {
            warn!(value = %trimmed, error = %e, "RUSTRINO_QUERY_TIMEOUT_SECS parse hatası, timeout devre dışı");
            None
        }
    }
}

fn register_quote_ident_udf(ctx: &SessionContext) -> Result<()> {
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use datafusion::logical_expr::ColumnarValue;

    let scalar_impl = Arc::new(
        |args: &[ColumnarValue]| -> datafusion::error::Result<ColumnarValue> {
            let input = match &args[0] {
                ColumnarValue::Array(a) => a.clone(),
                ColumnarValue::Scalar(s) => s.to_array()?,
            };
            let s = input
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    datafusion::error::DataFusionError::Internal(
                        "quote_ident expects Utf8 input".into(),
                    )
                })?;
            let out: StringArray = s
                .iter()
                .map(|v| {
                    v.map(|t| {
                        let escaped = t.replace('"', "\"\"");
                        format!("\"{escaped}\"")
                    })
                })
                .collect();
            Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
        },
    );
    let udf = datafusion::prelude::create_udf(
        "quote_ident",
        vec![datafusion::arrow::datatypes::DataType::Utf8],
        datafusion::arrow::datatypes::DataType::Utf8,
        datafusion::logical_expr::Volatility::Immutable,
        scalar_impl,
    );
    ctx.register_udf(udf);
    Ok(())
}

// ─── Memory diagnostic ────────────────────────────────────────────────────────

#[derive(Default)]
struct SmapEntry {
    label: String,
    rss_kb: u64,
    size_kb: u64,
    private_dirty_kb: u64,
}

/// Each individual anonymous mapping with its virtual size (for arena profiling).
struct AnonMapping {
    addr: String,
    size_kb: u64,
    rss_kb: u64,
    private_dirty_kb: u64,
}

fn read_smaps() -> (Vec<SmapEntry>, Vec<AnonMapping>) {
    let Ok(content) = std::fs::read_to_string("/proc/self/smaps") else {
        return (vec![], vec![]);
    };
    let mut map: std::collections::HashMap<String, SmapEntry> = HashMap::new();
    let mut anon_detail: Vec<AnonMapping> = Vec::new();
    let mut cur_label = String::new();
    let mut cur_addr = String::new();
    let mut cur_rss: u64 = 0;
    let mut cur_size: u64 = 0;
    let mut cur_pd: u64 = 0;
    let mut cur_is_anon = false;
    let mut in_entry = false;

    let flush = |map: &mut std::collections::HashMap<String, SmapEntry>,
                 anon: &mut Vec<AnonMapping>,
                 label: &str,
                 addr: &str,
                 rss: u64,
                 size: u64,
                 pd: u64,
                 is_anon: bool| {
        if rss == 0 && size == 0 {
            return;
        }
        let e = map.entry(label.to_string()).or_insert_with(|| SmapEntry {
            label: label.to_string(),
            ..Default::default()
        });
        e.rss_kb += rss;
        e.size_kb += size;
        e.private_dirty_kb += pd;
        if is_anon && size >= 64 {
            anon.push(AnonMapping {
                addr: addr.to_string(),
                size_kb: size,
                rss_kb: rss,
                private_dirty_kb: pd,
            });
        }
    };

    for line in content.lines() {
        let first = line.as_bytes().first().copied().unwrap_or(0);
        if first.is_ascii_hexdigit() {
            if in_entry {
                flush(
                    &mut map,
                    &mut anon_detail,
                    &cur_label,
                    &cur_addr,
                    cur_rss,
                    cur_size,
                    cur_pd,
                    cur_is_anon,
                );
            }
            let parts: Vec<&str> = line.splitn(6, ' ').collect();
            cur_addr = parts.first().copied().unwrap_or("").to_string();
            cur_label = if parts.len() >= 6 {
                let path = parts[5].trim();
                if path.is_empty() {
                    "anonymous".to_string()
                } else if path.starts_with('[') {
                    path.to_string()
                } else {
                    path.rsplit('/').next().unwrap_or(path).to_string()
                }
            } else {
                "anonymous".to_string()
            };
            cur_is_anon = cur_label == "anonymous";
            cur_rss = 0;
            cur_size = 0;
            cur_pd = 0;
            in_entry = true;
        } else if let Some(v) = line.strip_prefix("Rss:") {
            cur_rss = smaps_kb(v);
        } else if let Some(v) = line.strip_prefix("Size:") {
            cur_size = smaps_kb(v);
        } else if let Some(v) = line.strip_prefix("Private_Dirty:") {
            cur_pd = smaps_kb(v);
        }
    }
    if in_entry {
        flush(
            &mut map,
            &mut anon_detail,
            &cur_label,
            &cur_addr,
            cur_rss,
            cur_size,
            cur_pd,
            cur_is_anon,
        );
    }

    let mut entries: Vec<SmapEntry> = map.into_values().collect();
    entries.sort_by(|a, b| b.rss_kb.cmp(&a.rss_kb));
    entries.truncate(30);
    anon_detail.sort_by(|a, b| b.size_kb.cmp(&a.size_kb));
    anon_detail.truncate(40);
    (entries, anon_detail)
}

fn smaps_kb(s: &str) -> u64 {
    s.split_whitespace()
        .next()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// Read jemalloc allocator stats. Returns (allocated, active, resident, retained) in bytes.
#[cfg(all(
    not(target_arch = "wasm32"),
    not(feature = "alloc-mimalloc"),
    not(feature = "alloc-system")
))]
fn jemalloc_stats() -> (usize, usize, usize, usize) {
    if epoch::advance().is_err() {
        return (0, 0, 0, 0);
    }
    let allocated = jstats::allocated::mib()
        .ok()
        .and_then(|m| m.read().ok())
        .unwrap_or(0);
    let active = jstats::active::mib()
        .ok()
        .and_then(|m| m.read().ok())
        .unwrap_or(0);
    let resident = jstats::resident::mib()
        .ok()
        .and_then(|m| m.read().ok())
        .unwrap_or(0);
    let retained = jstats::retained::mib()
        .ok()
        .and_then(|m| m.read().ok())
        .unwrap_or(0);
    (allocated, active, resident, retained)
}

// Non-jemalloc builds (wasm32, or an alloc-mimalloc/alloc-system benchmark
// build): jemalloc's own mallctl counters don't apply. `/metrics`' actual
// RSS figure (rustrino_proc_rss_bytes) already comes from read_proc_mem()'s
// generic /proc/self/status read, not from here, so an all-zero stub is
// honest rather than a gap.
#[cfg(any(
    target_arch = "wasm32",
    feature = "alloc-mimalloc",
    feature = "alloc-system"
))]
fn jemalloc_stats() -> (usize, usize, usize, usize) {
    (0, 0, 0, 0)
}

/// Force jemalloc to release dirty pages from all arenas back to OS.
#[cfg(all(
    not(target_arch = "wasm32"),
    not(feature = "alloc-mimalloc"),
    not(feature = "alloc-system")
))]
fn jemalloc_purge() {
    // MALLCTL_ARENAS_ALL = 4294967295 — purges every arena
    unsafe {
        let _ = tikv_jemalloc_ctl::raw::write(b"arena.4294967295.purge\0", 0u32);
    }
}

#[cfg(any(
    target_arch = "wasm32",
    feature = "alloc-mimalloc",
    feature = "alloc-system"
))]
fn jemalloc_purge() {}

async fn api_mem(
    State(_state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    if params.get("purge").map(|s| s == "1").unwrap_or(false) {
        jemalloc_purge();
    }
    let (vsz_bytes, rss_bytes) = read_proc_mem();
    let (entries, anon_detail) = read_smaps();
    let total_rss_kb: u64 = entries.iter().map(|e| e.rss_kb).sum();
    let (je_alloc, je_active, je_resident, je_retained) = jemalloc_stats();

    let mappings: Vec<serde_json::Value> = entries
        .iter()
        .map(|e| {
            serde_json::json!({
                "label": e.label,
                "rss_kb": e.rss_kb,
                "size_kb": e.size_kb,
                "private_dirty_kb": e.private_dirty_kb,
            })
        })
        .collect();

    let anon_arenas: Vec<serde_json::Value> = anon_detail
        .iter()
        .map(|a| {
            serde_json::json!({
                "addr": a.addr,
                "size_kb": a.size_kb,
                "rss_kb": a.rss_kb,
                "private_dirty_kb": a.private_dirty_kb,
            })
        })
        .collect();

    let body = serde_json::json!({
        "proc_rss_bytes": rss_bytes,
        "proc_vsz_bytes": vsz_bytes,
        "smaps_total_rss_kb": total_rss_kb,
        "jemalloc": {
            "allocated_bytes": je_alloc,
            "active_bytes": je_active,
            "resident_bytes": je_resident,
            "retained_bytes": je_retained,
            "overhead_bytes": je_resident.saturating_sub(je_alloc),
            "fragmentation_pct": if je_resident > 0 {
                (je_resident - je_alloc) * 100 / je_resident
            } else { 0 },
        },
        "mappings": mappings,
        "anon_arenas": anon_arenas,
    });
    (
        [("content-type", "application/json")],
        serde_json::to_vec(&body).unwrap_or_default(),
    )
}

// ─── CLI + Entry point ────────────────────────────────────────────────────────

#[derive(Parser)]
#[command(
    name = "rustrino",
    version,
    about = "Federated SQL engine — pgwire :5433 + HTTP :8765\n\
             Run without arguments on a terminal to open an interactive shell.\n\
             In non-interactive contexts (Docker, k8s) the server starts automatically."
)]
struct Cli {
    /// Execute a single SQL query and exit  (like psql -c)
    #[arg(short = 'c', long = "command", value_name = "SQL")]
    command: Option<String>,

    #[command(subcommand)]
    subcmd: Option<SubCmd>,
}

#[derive(Subcommand)]
enum SubCmd {
    /// Start HTTP + pgwire server (default in non-interactive mode)
    Serve,
}

enum RunMode {
    Serve,
    Query(String),
    Interactive,
}

fn determine_mode(cli: &Cli) -> RunMode {
    if let Some(sql) = &cli.command {
        return RunMode::Query(sql.clone());
    }
    match &cli.subcmd {
        Some(SubCmd::Serve) => RunMode::Serve,
        None => {
            if std::io::stdin().is_terminal() {
                RunMode::Interactive
            } else {
                RunMode::Serve
            }
        }
    }
}

/// Build a `SessionContext` with all connectors + UDFs loaded.
/// Shared between interactive/query mode and (partially) server mode.
async fn build_shell_context() -> Result<Arc<SessionContext>> {
    let cfg = SessionConfig::new()
        .with_information_schema(true)
        .with_default_catalog_and_schema("rustrino", "public");

    let mem_limit = std::env::var("RUSTRINO_MEMORY_LIMIT_MB")
        .map(|v| v.parse::<usize>().unwrap_or(512))
        .unwrap_or(512)
        * 1024
        * 1024;
    let rt_config =
        RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(mem_limit)));
    let runtime = rt_config.build_arc()?;
    let ctx = Arc::new(SessionContext::new_with_config_rt(cfg, runtime));
    ctx.add_optimizer_rule(Arc::new(EmptyProjectionFixRule));

    let mut registry = ConnectorRegistry::new();
    #[cfg(feature = "quickwit")]
    registry.add_builder(Box::new(rustrino_connector_quickwit::QuickwitBuilder));
    #[cfg(feature = "postgres")]
    registry.add_builder(Box::new(rustrino_connector_postgres::PostgresBuilder));
    #[cfg(feature = "mysql")]
    registry.add_builder(Box::new(rustrino_connector_mysql::MysqlBuilder));
    #[cfg(feature = "clickhouse")]
    registry.add_builder(Box::new(rustrino_connector_clickhouse::ClickHouseBuilder));
    #[cfg(feature = "odbc")]
    registry.add_builder(Box::new(rustrino_connector_odbc::OdbcBuilder));
    #[cfg(feature = "mssql")]
    registry.add_builder(Box::new(rustrino_connector_mssql::MssqlBuilder));
    #[cfg(feature = "duckdb")]
    registry.add_builder(Box::new(rustrino_connector_duckdb::DuckDbBuilder));
    #[cfg(feature = "flight")]
    registry.add_builder(Box::new(rustrino_connector_flight::FlightBuilder));
    #[cfg(feature = "prometheus")]
    registry.add_builder(Box::new(rustrino_connector_prometheus::PrometheusBuilder));
    #[cfg(feature = "openapi")]
    registry.add_builder(Box::new(rustrino_connector_openapi::OpenApiBuilder));
    #[cfg(feature = "graphql")]
    registry.add_builder(Box::new(rustrino_connector_graphql::GraphQlBuilder));
    #[cfg(feature = "coap")]
    registry.add_builder(Box::new(rustrino_connector_coap::CoapBuilder));
    #[cfg(feature = "mqtt")]
    registry.add_builder(Box::new(rustrino_connector_mqtt::MqttBuilder));
    #[cfg(feature = "iggy")]
    registry.add_builder(Box::new(rustrino_connector_iggy::IggyBuilder));
    #[cfg(feature = "sqlite")]
    registry.add_builder(Box::new(rustrino_connector_sqlite::SqliteBuilder));
    #[cfg(feature = "csv")]
    registry.add_builder(Box::new(rustrino_connector_csv::CsvBuilder));

    let conn_dir =
        std::env::var("RUSTRINO_CONN_DIR").unwrap_or_else(|_| "conf/connectors".to_string());
    let configs = load_connectors_dir(&conn_dir)?;
    registry.instantiate(&configs)?;
    registry.register_all(&ctx).await?;

    rustrino_udf_geoip::register_geoip_udfs(&ctx)?;
    for udf in [
        datafusion_functions_json::udfs::json_get_udf(),
        datafusion_functions_json::udfs::json_get_str_udf(),
        datafusion_functions_json::udfs::json_get_int_udf(),
        datafusion_functions_json::udfs::json_get_float_udf(),
        datafusion_functions_json::udfs::json_get_bool_udf(),
        datafusion_functions_json::udfs::json_get_json_udf(),
        datafusion_functions_json::udfs::json_get_array_udf(),
        datafusion_functions_json::udfs::json_as_text_udf(),
        datafusion_functions_json::udfs::json_contains_udf(),
        datafusion_functions_json::udfs::json_length_udf(),
        datafusion_functions_json::udfs::json_object_keys_udf(),
        datafusion_functions_json::udfs::json_from_scalar_udf(),
    ] {
        ctx.register_udf((*udf).clone());
    }
    register_quote_ident_udf(&ctx)?;
    rustrino_connector_quickwit::register_qw_terms_udf(&ctx);

    Ok(ctx)
}

// ─── Entry point ─────────────────────────────────────────────────────────────

/// Worker-thread count: `TOKIO_WORKER_THREADS` env var if set to a positive
/// integer, else the number of available cores. The old fixed 64 was tuned
/// for a 32-core benchmark host; edge/constrained pods (0.25-1 CPU) don't
/// need that many pre-allocated stacks, and over-threading there adds
/// context-switch and CFS-throttle pressure instead of helping (2026-09-13
/// Engine Audit).
fn worker_threads() -> usize {
    std::env::var("TOKIO_WORKER_THREADS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        })
}

fn main() -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads())
        .enable_all()
        .build()
        .expect("failed to build the Tokio runtime")
        .block_on(async_main())
}

async fn async_main() -> Result<()> {
    let cli = Cli::parse();

    // The local shell / `-c` runner (shell.rs) is an operator tool on the
    // server host and is deliberately NOT behind the read-only SQL guard
    // (sql_guard.rs): it keeps full DDL/COPY/SET. Only the network
    // transports started in server mode below are guarded.
    match determine_mode(&cli) {
        RunMode::Query(sql) => {
            tracing_subscriber::fmt()
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
                )
                .init();
            let ctx = build_shell_context().await?;
            return shell::run_single_query(ctx, &sql).await;
        }
        RunMode::Interactive => {
            tracing_subscriber::fmt()
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
                )
                .init();
            let ctx = build_shell_context().await?;
            return shell::run_interactive(ctx).await;
        }
        RunMode::Serve => {}
    }

    // ── Server mode (original code) ───────────────────────────────────────────
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,rustrino=debug")),
        )
        .init();
    install_panic_hook();

    let app_metrics = Arc::new(Metrics::default());

    let cfg = SessionConfig::new()
        .with_information_schema(true)
        .with_default_catalog_and_schema("rustrino", "public");

    let mem_limit = std::env::var("RUSTRINO_MEMORY_LIMIT_MB")
        .map(|v| v.parse::<usize>().unwrap_or(512))
        .unwrap_or(512)
        * 1024
        * 1024;
    let rt_config =
        RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(mem_limit)));
    let runtime = rt_config.build_arc().unwrap();
    let ctx = Arc::new(SessionContext::new_with_config_rt(cfg, runtime));
    ctx.add_optimizer_rule(Arc::new(QueryCounterRule(app_metrics.clone())));
    ctx.add_optimizer_rule(Arc::new(EmptyProjectionFixRule));

    let mut registry = ConnectorRegistry::new();
    #[cfg(feature = "quickwit")]
    registry.add_builder(Box::new(rustrino_connector_quickwit::QuickwitBuilder));
    #[cfg(feature = "postgres")]
    registry.add_builder(Box::new(rustrino_connector_postgres::PostgresBuilder));
    #[cfg(feature = "mysql")]
    registry.add_builder(Box::new(rustrino_connector_mysql::MysqlBuilder));
    #[cfg(feature = "clickhouse")]
    registry.add_builder(Box::new(rustrino_connector_clickhouse::ClickHouseBuilder));
    #[cfg(feature = "odbc")]
    registry.add_builder(Box::new(rustrino_connector_odbc::OdbcBuilder));
    #[cfg(feature = "mssql")]
    registry.add_builder(Box::new(rustrino_connector_mssql::MssqlBuilder));
    #[cfg(feature = "duckdb")]
    registry.add_builder(Box::new(rustrino_connector_duckdb::DuckDbBuilder));
    #[cfg(feature = "flight")]
    registry.add_builder(Box::new(rustrino_connector_flight::FlightBuilder));
    #[cfg(feature = "prometheus")]
    registry.add_builder(Box::new(rustrino_connector_prometheus::PrometheusBuilder));
    #[cfg(feature = "openapi")]
    registry.add_builder(Box::new(rustrino_connector_openapi::OpenApiBuilder));
    #[cfg(feature = "graphql")]
    registry.add_builder(Box::new(rustrino_connector_graphql::GraphQlBuilder));
    #[cfg(feature = "coap")]
    registry.add_builder(Box::new(rustrino_connector_coap::CoapBuilder));
    #[cfg(feature = "mqtt")]
    registry.add_builder(Box::new(rustrino_connector_mqtt::MqttBuilder));
    #[cfg(feature = "iggy")]
    registry.add_builder(Box::new(rustrino_connector_iggy::IggyBuilder));
    #[cfg(feature = "sqlite")]
    registry.add_builder(Box::new(rustrino_connector_sqlite::SqliteBuilder));
    #[cfg(feature = "csv")]
    registry.add_builder(Box::new(rustrino_connector_csv::CsvBuilder));

    let conn_dir =
        std::env::var("RUSTRINO_CONN_DIR").unwrap_or_else(|_| "conf/connectors".to_string());
    let configs = load_connectors_dir(&conn_dir)?;
    info!(path = %conn_dir, count = configs.len(), "connector config taraması tamamlandı");
    registry.instantiate(&configs)?;
    registry.register_all(&ctx).await?;

    rustrino_udf_geoip::register_geoip_udfs(&ctx)?;

    for udf in [
        datafusion_functions_json::udfs::json_get_udf(),
        datafusion_functions_json::udfs::json_get_str_udf(),
        datafusion_functions_json::udfs::json_get_int_udf(),
        datafusion_functions_json::udfs::json_get_float_udf(),
        datafusion_functions_json::udfs::json_get_bool_udf(),
        datafusion_functions_json::udfs::json_get_json_udf(),
        datafusion_functions_json::udfs::json_get_array_udf(),
        datafusion_functions_json::udfs::json_as_text_udf(),
        datafusion_functions_json::udfs::json_contains_udf(),
        datafusion_functions_json::udfs::json_length_udf(),
        datafusion_functions_json::udfs::json_object_keys_udf(),
        datafusion_functions_json::udfs::json_from_scalar_udf(),
    ] {
        ctx.register_udf((*udf).clone());
    }

    register_quote_ident_udf(&ctx)?;
    rustrino_connector_quickwit::register_qw_terms_udf(&ctx);

    let shutdown = Arc::new(Notify::new());
    let refresh_handles = registry.start_refresh_tasks(ctx.clone(), shutdown.clone());

    let http_addr: std::net::SocketAddr = std::env::var("RUSTRINO_HTTP_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:8765".to_string())
        .parse()?;
    let pg_addr: std::net::SocketAddr = std::env::var("RUSTRINO_PG_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:5433".to_string())
        .parse()?;

    let query_timeout = parse_query_timeout();
    if let Some(d) = query_timeout {
        info!(timeout_secs = d.as_secs(), "HTTP query timeout aktif");
    }

    // Read-only SQL guard (TBD-39 R09): `RUSTRINO_ALLOW_WRITE_SQL` /
    // `RUSTRINO_ALLOW_DML` are read once here, like the other RUSTRINO_* vars.
    let sql_guard = Arc::new(SqlGuard::from_env());
    info!(mode = sql_guard.mode_name(), "{}", sql_guard.describe());

    // G-06: shared query store (cancel + history)
    let store = QueryStore::default();

    *app_metrics.connector_query_counts.write_recover() = registry
        .summary()
        .iter()
        .map(|(name, _)| (name.clone(), AtomicU64::new(0)))
        .collect();

    let pg_seq = Arc::new(AtomicU64::new(1));

    // Build pgwire handler factory with cancel support. The guard hook runs
    // FIRST: the library's `SetShowHook` forwards every `SET` it does not
    // keep in client metadata to the shared SessionContext (process-global
    // engine configuration), so it must never see a rejected statement.
    let pg_hooks: Vec<Arc<dyn QueryHook>> = vec![
        Arc::new(SqlGuardHook::new(sql_guard.clone())),
        Arc::new(SetShowHook),
        Arc::new(TransactionStatementHook),
    ];
    let df_service = Arc::new(DfSessionService::new_with_hooks(ctx.clone(), pg_hooks));
    let pg_handlers = Arc::new(RustrinoHandlers {
        simple: Arc::new(RustrinoSimpleHandler {
            inner: df_service.clone(),
            store: store.clone(),
            seq: pg_seq.clone(),
            query_timeout,
        }),
        // Shares `store`/`seq` with `simple` above: one `QueryStore` (so a
        // pgwire CancelRequest or `/api/queries/:id` cancels either
        // protocol's query) and one query-id counter (so simple- and
        // extended-protocol query ids can never collide).
        extended: Arc::new(RustrinoExtendedHandler {
            inner: df_service,
            store: store.clone(),
            seq: pg_seq,
            query_timeout,
        }),
        cancel_handler: Arc::new(RustrinoCancelHandler {
            store: store.clone(),
        }),
        startup: Arc::new(RustrinoStartupHandler {
            next_pid: AtomicU32::new(0),
        }),
    });

    let state = AppState {
        ctx: ctx.clone(),
        guard: sql_guard,
        query_timeout,
        connectors: Arc::new(registry.summary()),
        request_seq: Arc::new(AtomicU64::new(1)),
        query_seq: Arc::new(AtomicU64::new(1)),
        metrics: app_metrics.clone(),
        store,
        failed_connectors: registry.failed.clone(),
        critical_catalogs: Arc::new(registry.critical_catalogs()),
    };

    let app = Router::new()
        .route("/", get(|| async { Redirect::permanent("/ui") }))
        .route("/ui/", get(|| async { Redirect::permanent("/ui") }))
        .route("/healthz", get(healthz))
        .route("/version", get(version))
        .route("/info", get(info))
        .route("/metrics", get(metrics))
        .route("/query", post(query))
        .route("/api/explain", post(api_explain))
        .route("/api/queries", get(api_queries))
        .route("/api/queries/{id}", delete(api_cancel_query))
        .route("/api/mem", get(api_mem))
        .route("/ui", get(ui_handler))
        .layer(axum::extract::DefaultBodyLimit::max(1_000_000))
        .with_state(state);

    let http_listener = tokio::net::TcpListener::bind(http_addr).await?;
    info!(%http_addr, "rustrino HTTP listening");

    let pg_opts = datafusion_postgres::ServerOptions::new()
        .with_host(pg_addr.ip().to_string())
        .with_port(pg_addr.port());
    info!(%pg_addr, "rustrino pgwire listening (G-06 cancel active)");

    let mut tracker = tokio::task::JoinSet::new();

    let http_shutdown = shutdown.clone();
    tracker.spawn(async move {
        let serve = axum::serve(http_listener, app).with_graceful_shutdown(async move {
            http_shutdown.notified().await;
            info!("HTTP graceful shutdown başladı");
        });
        if let Err(e) = serve.await {
            warn!(error = %e, "HTTP server stopped");
        } else {
            info!("HTTP graceful shutdown tamamlandı");
        }
    });

    let pg_shutdown = shutdown.clone();
    tracker.spawn(async move {
        tokio::select! {
            r = serve_with_handlers(pg_handlers, &pg_opts) => {
                if let Err(e) = r {
                    warn!(error = %e, "pgwire server stopped");
                }
            }
            _ = pg_shutdown.notified() => {
                info!("pgwire abort (datafusion-postgres graceful shutdown desteklemiyor)");
            }
        }
    });

    match wait_for_shutdown_or_server_exit(&mut tracker, tokio::signal::ctrl_c()).await {
        ShutdownCause::Signal => info!("SIGINT alındı; graceful shutdown başlatılıyor"),
        ShutdownCause::ServerTaskEnded(detail) => {
            error!(
                detail = %detail,
                "a core server task (HTTP or pgwire) ended before shutdown; exiting so the orchestrator restarts the pod"
            );
            std::process::exit(1);
        }
    }

    shutdown.notify_waiters();
    while tracker.join_next().await.is_some() {}

    for h in refresh_handles {
        let _ = h.await;
    }
    info!("tüm task'lar kapandı");
    Ok(())
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::{resolve_request_id, sql_preview, unix_ms, EmptyProjectionFixRule};
    use axum::http::HeaderMap;
    use std::sync::atomic::AtomicU64;
    use std::sync::Arc;

    #[test]
    fn sql_preview_collapses_whitespace_and_caps_length() {
        let s = "SELECT  *\n  FROM   foo\n  WHERE   x = 1";
        assert_eq!(sql_preview(s, 80), "SELECT * FROM foo WHERE x = 1");
    }

    #[test]
    fn sql_preview_truncates_long_input_with_ellipsis() {
        let s = "SELECT a, b, c, d, e, f, g, h, i, j, k, l, m FROM very_long_table_name";
        let p = sql_preview(s, 30);
        assert_eq!(p.chars().count(), 31);
        assert!(p.ends_with('…'));
    }

    #[test]
    fn sql_preview_handles_unicode_safely() {
        let s = "SELECT 'türkçe karakterler ışığında ÜçÇŞ' AS x";
        let p = sql_preview(s, 20);
        assert_eq!(p.chars().count(), 21);
    }

    #[test]
    fn request_id_uses_client_supplied_when_present() {
        let mut headers = HeaderMap::new();
        headers.insert("x-request-id", "client-abc-123".parse().unwrap());
        let seq = Arc::new(AtomicU64::new(1));
        let id = resolve_request_id(&headers, &seq);
        assert_eq!(id, "client-abc-123");
    }

    #[test]
    fn request_id_generates_when_header_missing() {
        let headers = HeaderMap::new();
        let seq = Arc::new(AtomicU64::new(1));
        let id = resolve_request_id(&headers, &seq);
        assert!(id.starts_with("r-"), "generated id format: {id}");
        assert!(id.contains("-1"), "seq=1 should appear: {id}");
    }

    #[test]
    fn request_id_caps_length_at_64() {
        let mut headers = HeaderMap::new();
        let long = "x".repeat(100);
        headers.insert("x-request-id", long.parse().unwrap());
        let seq = Arc::new(AtomicU64::new(1));
        let id = resolve_request_id(&headers, &seq);
        assert!(id.chars().count() <= 64, "capped at 64: len={}", id.len());
        assert!(id.starts_with("xxx"));
    }

    #[test]
    fn request_id_falls_back_when_header_value_empty_after_filter() {
        let mut headers = HeaderMap::new();
        headers.insert("x-request-id", "  ".parse().unwrap());
        let seq = Arc::new(AtomicU64::new(42));
        let id = resolve_request_id(&headers, &seq);
        assert!(id.starts_with("r-"));
        assert!(id.ends_with("-42"));
    }

    #[test]
    fn unix_ms_is_reasonable() {
        let ms = unix_ms();
        // 2020-01-01 in ms
        assert!(ms > 1_577_836_800_000, "unix_ms too small: {ms}");
    }

    #[tokio::test]
    async fn query_store_start_finish_cycle() {
        let store = super::QueryStore::default();
        let token = store.start(
            "q-1".to_string(),
            "SELECT 1".to_string(),
            1000,
            "http",
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
        );
        assert!(!token.is_cancelled());

        {
            let running = store.running.lock().unwrap();
            assert!(running.contains_key("q-1"));
        }

        store.finish("q-1", 42, super::QueryStatus::Ok);

        {
            let running = store.running.lock().unwrap();
            assert!(!running.contains_key("q-1"));
            let hist = store.history.lock().unwrap();
            assert_eq!(hist.len(), 1);
            assert_eq!(hist[0].id, "q-1".into());
        }
    }

    #[tokio::test]
    async fn query_store_cancel_by_id() {
        let store = super::QueryStore::default();
        let token = store.start(
            "q-2".to_string(),
            "SELECT 2".to_string(),
            2000,
            "http",
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
        );
        assert!(!token.is_cancelled());

        let cancelled = store.cancel_by_id("q-2");
        assert!(cancelled);
        assert!(token.is_cancelled());

        // Non-existent ID
        let not_found = store.cancel_by_id("q-999");
        assert!(!not_found);
    }

    #[tokio::test]
    async fn streaming_json_array_format_is_correct() {
        use datafusion::arrow::array::{Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::json::ArrayWriter;
        use datafusion::arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        // Build two small batches
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(StringArray::from(vec!["c"])),
            ],
        )
        .unwrap();

        // Simulate the streaming logic: serialize each batch and stitch
        let batches = vec![b1, b2];
        let mut parts: Vec<axum::body::Bytes> = vec![axum::body::Bytes::from_static(b"[")];
        let mut first = true;
        for batch in &batches {
            let mut buf = Vec::new();
            let mut writer = ArrayWriter::new(&mut buf);
            writer.write(batch).unwrap();
            writer.finish().unwrap();
            // buf = "[{...}]", strip outer brackets
            let inner = &buf[1..buf.len() - 1];
            if inner.is_empty() {
                continue;
            }
            let chunk = if first {
                first = false;
                inner.to_vec()
            } else {
                let mut v = Vec::with_capacity(inner.len() + 1);
                v.push(b',');
                v.extend_from_slice(inner);
                v
            };
            parts.push(chunk.into());
        }
        parts.push(axum::body::Bytes::from_static(b"]"));

        let combined: Vec<u8> = parts.into_iter().flatten().collect();
        let json_str = std::str::from_utf8(&combined).unwrap();

        // Must be a valid JSON array with 3 items
        let parsed: serde_json::Value = serde_json::from_str(json_str).unwrap();
        let arr = parsed.as_array().unwrap();
        assert_eq!(arr.len(), 3);
        assert_eq!(arr[0]["id"], 1);
        assert_eq!(arr[1]["name"], "b");
        assert_eq!(arr[2]["id"], 3);
    }

    /// Unit coverage for the wave-1 ingress lifecycle fixes (N1 cancel keys,
    /// R06 row-stream deadline/cancel adapter, R08 query ids, R08b exactly-once
    /// completion). The end-to-end counterparts are in
    /// `tests/ingress_lifecycle_e2e.rs` and `tests/query_timeout_e2e.rs`.
    mod ingress_lifecycle_tests {
        use crate::{
            cancel_key, next_backend_pid, next_http_query_id, random_secret_key, GuardedRowStream,
            PgQueryFinisher, PgQueryScope, QueryStatus, QueryStore,
        };
        use datafusion_postgres::pgwire::api::results::{Response, SendableRowStream};
        use datafusion_postgres::pgwire::error::PgWireError;
        use datafusion_postgres::pgwire::messages::{data::DataRow, startup::SecretKey};
        use futures::StreamExt;
        use std::collections::HashSet;
        use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
        use std::sync::Arc;
        use std::time::{Duration, Instant};
        use tokio_util::sync::CancellationToken;

        #[test]
        fn backend_pid_is_positive_unique_and_wraps_safely() {
            let counter = AtomicU32::new(0);
            let mut seen = HashSet::new();
            for _ in 0..1000 {
                let pid = next_backend_pid(&counter);
                assert!(pid > 0, "pid must be positive, never 0: {pid}");
                assert!(seen.insert(pid), "pid repeated: {pid}");
            }
            // Across the u32 wrap and across the i32::MAX fold: still > 0.
            for start in [u32::MAX - 3, i32::MAX as u32 - 2] {
                let counter = AtomicU32::new(start);
                for _ in 0..8 {
                    let pid = next_backend_pid(&counter);
                    assert!(pid > 0, "pid after wrapping from {start}: {pid}");
                }
            }
        }

        #[test]
        fn secret_key_is_not_constant() {
            let draws: HashSet<i32> = (0..1000)
                .map(|_| random_secret_key().expect("OS randomness"))
                .collect();
            assert!(
                draws.len() > 900,
                "1000 draws from the OS CSPRNG produced only {} distinct values",
                draws.len()
            );
        }

        #[test]
        fn cancel_key_canonicalises_i32_and_four_byte_secrets() {
            // What this server issues (protocol 3.0 client) vs what pgwire
            // decodes from the CancelRequest on a fresh connection (3.2).
            let issued = SecretKey::I32(0x1234_5678);
            let echoed = SecretKey::Bytes(axum::body::Bytes::copy_from_slice(
                &0x1234_5678i32.to_be_bytes(),
            ));
            assert_ne!(
                issued, echoed,
                "pgwire itself never considers the two equal"
            );
            assert_eq!(cancel_key(7, &issued), Some((7, 0x1234_5678)));
            assert_eq!(cancel_key(7, &echoed), Some((7, 0x1234_5678)));
            let longer =
                SecretKey::Bytes(axum::body::Bytes::from_static(&[1, 2, 3, 4, 5, 6, 7, 8]));
            assert_eq!(
                cancel_key(7, &longer),
                None,
                "not a key this server could have issued"
            );
        }

        #[test]
        fn http_query_ids_are_distinct_within_one_millisecond() {
            let seq = AtomicU64::new(1);
            let ids: HashSet<String> = (0..10_000)
                .map(|_| next_http_query_id(&seq, 1_700_000_000_000))
                .collect();
            assert_eq!(
                ids.len(),
                10_000,
                "ids must not repeat within one millisecond"
            );
            assert!(ids.contains("hq-1700000000000-1"));
        }

        #[tokio::test]
        async fn query_store_deregister_pgwire_only_removes_its_own_mapping() {
            let store = QueryStore::default();
            let key = (5, 99);
            store.register_pgwire(key, "pq-1".to_string());
            // A later query on the same connection replaced the mapping ...
            store.register_pgwire(key, "pq-2".to_string());
            // ... and the first query finishing late must not remove it.
            store.deregister_pgwire(&key, "pq-1");
            assert_eq!(
                store.pg_keys.lock().unwrap().get(&key).map(String::as_str),
                Some("pq-2")
            );
            store.deregister_pgwire(&key, "pq-2");
            assert!(store.pg_keys.lock().unwrap().get(&key).is_none());
        }

        fn row() -> DataRow {
            DataRow::new(Default::default(), 0)
        }

        /// A registered query whose row stream is `inner`, wrapped like the
        /// handlers do; returns the stream, its cancel token and the store.
        fn guarded(
            inner: SendableRowStream,
            deadline: Option<Duration>,
            finish_on_end: bool,
        ) -> (GuardedRowStream, CancellationToken, QueryStore) {
            let store = QueryStore::default();
            let row_count = Arc::new(AtomicU64::new(0));
            let exec_ms = Arc::new(AtomicU64::new(0));
            let token = store.start(
                "pq-t".to_string(),
                "SELECT 1".to_string(),
                1,
                "pgwire",
                Arc::new(AtomicU64::new(0)),
                row_count.clone(),
                exec_ms.clone(),
            );
            store.register_pgwire((1, 2), "pq-t".to_string());
            let finisher = Arc::new(PgQueryFinisher {
                store: store.clone(),
                query_id: "pq-t".to_string(),
                pg_key: Some((1, 2)),
                exec_start: Instant::now(),
                exec_ms,
                done: AtomicBool::new(false),
            });
            let stream = GuardedRowStream {
                inner,
                deadline: deadline.map(|d| Box::pin(tokio::time::sleep(d))),
                cancelled: Box::pin(token.clone().cancelled_owned()),
                row_count,
                finisher,
                finish_on_end,
                done: false,
            };
            (stream, token, store)
        }

        fn last_status(store: &QueryStore) -> QueryStatus {
            let hist = store.history.lock().unwrap();
            hist.back().expect("a history entry").status.clone()
        }

        fn assert_completed(store: &QueryStore, expect_cancelled: bool, expect_ok: bool) {
            assert!(
                store.running.lock().unwrap().is_empty(),
                "query must have left `running`"
            );
            assert!(
                store.pg_keys.lock().unwrap().is_empty(),
                "cancel key must be released"
            );
            let status = last_status(store);
            assert_eq!(
                matches!(status, QueryStatus::Cancelled),
                expect_cancelled,
                "{status:?}"
            );
            assert_eq!(matches!(status, QueryStatus::Ok), expect_ok, "{status:?}");
        }

        fn sqlstate(item: &Result<DataRow, PgWireError>) -> Option<(String, String)> {
            match item {
                Err(PgWireError::UserError(info)) => {
                    Some((info.code.clone(), info.message.clone()))
                }
                _ => None,
            }
        }

        #[tokio::test]
        async fn guarded_row_stream_deadline_yields_one_57014_then_ends() {
            let (stream, _token, store) = guarded(
                Box::pin(futures::stream::pending()),
                Some(Duration::from_millis(30)),
                true,
            );
            let items: Vec<_> = stream.collect().await;
            assert_eq!(
                items.len(),
                1,
                "exactly one error item, then the stream ends"
            );
            assert_eq!(
                sqlstate(&items[0]),
                Some((
                    "57014".to_string(),
                    "canceling statement due to query timeout".to_string()
                ))
            );
            assert_completed(&store, true, false);
        }

        #[tokio::test]
        async fn guarded_row_stream_cancel_token_yields_one_57014_then_ends() {
            let (mut stream, token, store) =
                guarded(Box::pin(futures::stream::pending()), None, true);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                token.cancel();
            });
            let first = stream.next().await.expect("an item");
            assert_eq!(
                sqlstate(&first),
                Some((
                    "57014".to_string(),
                    "canceling statement due to user request".to_string()
                ))
            );
            assert!(stream.next().await.is_none());
            assert_completed(&store, true, false);
        }

        #[tokio::test]
        async fn guarded_row_stream_counts_rows_and_finishes_ok() {
            let rows = futures::stream::iter(vec![Ok(row()), Ok(row()), Ok(row())]);
            let (stream, _token, store) =
                guarded(Box::pin(rows), Some(Duration::from_secs(30)), true);
            let items: Vec<_> = stream.collect().await;
            assert_eq!(items.len(), 3);
            assert!(items.iter().all(Result::is_ok));
            let hist = store.history.lock().unwrap();
            assert_eq!(hist.back().unwrap().row_count.load(Ordering::Relaxed), 3);
            drop(hist);
            assert_completed(&store, false, true);
        }

        #[tokio::test]
        async fn guarded_row_stream_not_last_in_batch_leaves_completion_to_the_last() {
            let rows = futures::stream::iter(vec![Ok(row())]);
            let (mut stream, _token, store) = guarded(Box::pin(rows), None, false);
            assert!(stream.next().await.unwrap().is_ok());
            assert!(stream.next().await.is_none());
            assert_eq!(
                store.running.lock().unwrap().len(),
                1,
                "not the last stream of the batch: a later one completes the query"
            );
            // Dropping the last handle to the finisher without a completion is
            // the "dropped unconsumed" case and records a cancellation.
            drop(stream);
            assert_completed(&store, true, false);
        }

        #[tokio::test]
        async fn guarded_row_stream_dropped_before_end_records_cancelled() {
            let rows = futures::stream::iter(vec![Ok(row()), Ok(row())]);
            let (mut stream, _token, store) = guarded(Box::pin(rows), None, true);
            assert!(stream.next().await.unwrap().is_ok());
            drop(stream);
            assert_completed(&store, true, false);
        }

        #[tokio::test]
        async fn guarded_row_stream_inner_error_records_error() {
            let rows = futures::stream::iter(vec![
                Ok(row()),
                Err(PgWireError::ApiError(Box::new(std::io::Error::other(
                    "upstream broke",
                )))),
            ]);
            let (stream, _token, store) = guarded(Box::pin(rows), None, true);
            let items: Vec<_> = stream.collect().await;
            assert_eq!(items.len(), 2);
            assert!(matches!(items[1], Err(PgWireError::ApiError(_))));
            assert!(store.running.lock().unwrap().is_empty());
            assert!(matches!(last_status(&store), QueryStatus::Error));
        }

        #[tokio::test]
        async fn pg_query_scope_settles_non_stream_responses_immediately() {
            let store = QueryStore::default();
            let seq = AtomicU64::new(1);
            let scope = PgQueryScope::begin(
                &store,
                &seq,
                Some(Duration::from_secs(30)),
                (3, SecretKey::I32(4)),
                "SET x".to_string(),
            );
            let id = store
                .running
                .lock()
                .unwrap()
                .keys()
                .next()
                .unwrap()
                .to_string();
            assert!(id.starts_with("pq-"), "{id}");
            assert_eq!(
                store
                    .pg_keys
                    .lock()
                    .unwrap()
                    .get(&(3, 4))
                    .map(String::as_str),
                Some(id.as_str()),
                "the connection's canonical key maps to the running query"
            );
            let settled = scope.settle_extended(Ok(Response::EmptyQuery));
            assert!(matches!(settled, Ok(Response::EmptyQuery)));
            assert_completed(&store, false, true);
        }

        #[tokio::test]
        async fn pg_query_scope_race_resolves_on_cancel_and_deadline() {
            let store = QueryStore::default();
            let seq = AtomicU64::new(1);
            let scope = PgQueryScope::begin(
                &store,
                &seq,
                Some(Duration::from_millis(30)),
                (3, SecretKey::I32(4)),
                "SELECT 1".to_string(),
            );
            let result = scope
                .race(std::future::pending::<Result<Response, PgWireError>>())
                .await;
            let err = result.err().expect("deadline must resolve the race");
            assert!(
                matches!(&err, PgWireError::UserError(info) if info.code == "57014"),
                "{err:?}"
            );
            let settled = scope.settle_extended(Err(err));
            assert!(settled.is_err());
            assert_completed(&store, true, false);

            let scope = PgQueryScope::begin(
                &store,
                &seq,
                None,
                (3, SecretKey::I32(4)),
                "SELECT 1".to_string(),
            );
            let id = store
                .running
                .lock()
                .unwrap()
                .keys()
                .next()
                .unwrap()
                .to_string();
            assert!(store.cancel_by_id(&id));
            let result = scope
                .race(std::future::pending::<Result<Response, PgWireError>>())
                .await;
            assert!(
                matches!(&result, Err(PgWireError::UserError(info)) if info.message.contains("user request"))
            );
            let _ = scope.settle_extended(result);
            assert!(store.pg_keys.lock().unwrap().is_empty());
        }
    }

    mod empty_projection_fix_tests {
        use super::EmptyProjectionFixRule;
        use datafusion::execution::context::{SessionConfig, SessionContext};
        use datafusion_table_providers::sql::db_connection_pool::dbconnection::duckdbconn::{
            DuckDBSyncParameter, DuckDbConnection,
        };
        use datafusion_table_providers::sql::db_connection_pool::{
            duckdbpool::DuckDbConnectionPool, DbConnectionPool,
        };
        use datafusion_table_providers::sql::sql_provider_datafusion::SqlTable;
        use duckdb::DuckdbConnectionManager;
        use std::sync::Arc;

        type Pool = Arc<
            dyn DbConnectionPool<
                    r2d2::PooledConnection<DuckdbConnectionManager>,
                    Box<dyn DuckDBSyncParameter>,
                > + Send
                + Sync,
        >;

        /// Real in-memory DuckDB table with 3 rows, registered under
        /// `count_test` — same shape both tests need.
        async fn seeded_count_table() -> Result<Pool, Box<dyn std::error::Error + Send + Sync>> {
            let pool: Pool = Arc::new(DuckDbConnectionPool::new_memory()?);
            let conn = pool.connect().await?;
            let db_conn = conn
                .as_any()
                .downcast_ref::<DuckDbConnection>()
                .expect("Unable to downcast to DuckDbConnection");
            db_conn.conn.execute_batch(
                "CREATE TABLE count_test (a INTEGER, b VARCHAR); \
                 INSERT INTO count_test VALUES (1, 'x'), (2, 'y'), (3, 'z');",
            )?;
            Ok(pool)
        }

        /// Baseline for TBD-31 #1: without `EmptyProjectionFixRule`, a real
        /// end-to-end `count(*)` query against a SQL-backed table still hits
        /// DataFusion's Aggregate physical-planner schema check exactly as
        /// documented — confirms the bug is real and this test setup
        /// actually exercises it, not just a narrower proxy.
        #[tokio::test]
        async fn count_star_without_rule_reproduces_known_error(
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            let ctx = SessionContext::new();
            let pool = seeded_count_table().await?;
            let duckdb_table = SqlTable::new("duckdb", &pool, "count_test").await?;
            ctx.register_table("count_test", Arc::new(duckdb_table))?;
            let err = ctx
                .sql("SELECT count(*) FROM count_test")
                .await?
                .collect()
                .await
                .expect_err("count(*) should still hard-error without the fix rule");
            assert!(
                err.to_string()
                    .contains("Physical input schema should be the same"),
                "unexpected error shape, may no longer be TBD-31 #1: {err}"
            );
            Ok(())
        }

        /// Fix for TBD-31 #1: with `EmptyProjectionFixRule` registered (as
        /// rustrino-server does for every real SessionContext), the same
        /// query succeeds and returns the correct row count.
        #[tokio::test]
        async fn count_star_with_rule_returns_correct_count(
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            let cfg = SessionConfig::new();
            let ctx = SessionContext::new_with_config(cfg);
            ctx.add_optimizer_rule(Arc::new(EmptyProjectionFixRule));
            let pool = seeded_count_table().await?;
            let duckdb_table = SqlTable::new("duckdb", &pool, "count_test").await?;
            ctx.register_table("count_test", Arc::new(duckdb_table))?;
            let batches = ctx
                .sql("SELECT count(*) AS n FROM count_test")
                .await?
                .collect()
                .await?;
            let n = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("count(*) column should be Int64")
                .value(0);
            assert_eq!(n, 3, "count(*) should reflect the 3 inserted rows");
            Ok(())
        }

        /// Regression for a real production failure found *after* the first
        /// version of this fix was deployed and live-tested: `count(*)` over
        /// a bare table worked, but every real dashboard's `view_*_rustrino`
        /// variables wrap their query in a CTE — `WITH t AS (SELECT ...)
        /// SELECT count(*) FROM t` — and that shape still hard-errored with
        /// the exact same "physical vs logical schema" mismatch, one level
        /// up. Root cause: fixing the `TableScan` alone isn't enough — the
        /// `SubqueryAlias` wrapping it (what a CTE reference desugars to)
        /// caches its OWN schema, computed before the fix ran, and nothing
        /// recomputes it just because its child changed. See `rewrite()`'s
        /// doc comment for the full mechanism and the `recompute_schema()`
        /// fix.
        #[tokio::test]
        async fn count_star_over_cte_returns_correct_count(
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            let ctx = SessionContext::new();
            ctx.add_optimizer_rule(Arc::new(EmptyProjectionFixRule));
            let pool = seeded_count_table().await?;
            let duckdb_table = SqlTable::new("duckdb", &pool, "count_test").await?;
            ctx.register_table("count_test", Arc::new(duckdb_table))?;
            let batches = ctx
                .sql("WITH t AS (SELECT a, b FROM count_test) SELECT count(*) AS n FROM t")
                .await?
                .collect()
                .await?;
            let n = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("count(*) column should be Int64")
                .value(0);
            assert_eq!(
                n, 3,
                "count(*) over a CTE should reflect the 3 inserted rows"
            );
            Ok(())
        }

        /// Same shape, two CTE layers deep (`view_*_rustrino` variables
        /// sometimes wrap one CTE inside another) — confirms the
        /// bottom-up recompute isn't limited to a single wrapper level.
        #[tokio::test]
        async fn count_star_over_nested_cte_returns_correct_count(
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            let ctx = SessionContext::new();
            ctx.add_optimizer_rule(Arc::new(EmptyProjectionFixRule));
            let pool = seeded_count_table().await?;
            let duckdb_table = SqlTable::new("duckdb", &pool, "count_test").await?;
            ctx.register_table("count_test", Arc::new(duckdb_table))?;
            let batches = ctx
                .sql(
                    "WITH inner_t AS (SELECT a, b FROM count_test), \
                     outer_t AS (SELECT a FROM inner_t) \
                     SELECT count(*) AS n FROM outer_t",
                )
                .await?
                .collect()
                .await?;
            let n = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("count(*) column should be Int64")
                .value(0);
            assert_eq!(
                n, 3,
                "count(*) over a doubly-nested CTE should reflect the 3 inserted rows"
            );
            Ok(())
        }

        /// Guards against a regression risk considered during design: could
        /// DataFusion's own PushDownProjection, if it ran again on a later
        /// optimizer iteration, shrink the rule's `[0]` projection back down
        /// to `[]` (since count(*) still doesn't reference any real column),
        /// oscillating and undoing the fix? Empirically it does not — this
        /// test would fail the same way as the baseline test above if it did.
        #[tokio::test]
        async fn count_star_with_rule_is_stable_across_a_second_query(
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            let ctx = SessionContext::new();
            ctx.add_optimizer_rule(Arc::new(EmptyProjectionFixRule));
            let pool = seeded_count_table().await?;
            let duckdb_table = SqlTable::new("duckdb", &pool, "count_test").await?;
            ctx.register_table("count_test", Arc::new(duckdb_table))?;
            for _ in 0..2 {
                let batches = ctx
                    .sql("SELECT count(*) AS n FROM count_test")
                    .await?
                    .collect()
                    .await?;
                let n = batches[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .expect("count(*) column should be Int64")
                    .value(0);
                assert_eq!(n, 3);
            }
            Ok(())
        }
    }
}

/// `panic = "unwind"` preconditions that live in the server binary: the panic
/// hook and the supervision of the two core server tasks.
#[cfg(test)]
mod unwind_support_tests {
    use super::*;

    /// A server task that ends before shutdown (returned, failed or panicked)
    /// must make the supervisor report it, so `async_main` can exit non-zero
    /// and the pod gets restarted instead of staying up half dead.
    #[tokio::test]
    async fn a_core_task_that_returns_is_reported() {
        let mut tracker = tokio::task::JoinSet::new();
        tracker.spawn(async {});
        let cause = wait_for_shutdown_or_server_exit(&mut tracker, std::future::pending()).await;
        assert_eq!(
            cause,
            ShutdownCause::ServerTaskEnded("task returned".to_string())
        );
    }

    #[tokio::test]
    async fn a_core_task_that_panics_is_reported_not_ignored() {
        let mut tracker = tokio::task::JoinSet::new();
        // a long-lived task next to it, like the pgwire one next to the HTTP one
        tracker.spawn(std::future::pending());
        tracker.spawn(async {
            tokio::task::yield_now().await;
            panic!("simulated core task panic");
        });
        let cause = wait_for_shutdown_or_server_exit(&mut tracker, std::future::pending()).await;
        match cause {
            ShutdownCause::ServerTaskEnded(detail) => {
                assert!(detail.contains("panicked"), "{detail}")
            }
            other => panic!("want ServerTaskEnded, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn the_signal_wins_while_the_tasks_are_alive() {
        let mut tracker = tokio::task::JoinSet::new();
        tracker.spawn(std::future::pending());
        tracker.spawn(std::future::pending());
        let cause =
            wait_for_shutdown_or_server_exit(&mut tracker, std::future::ready(Ok(()))).await;
        assert_eq!(cause, ShutdownCause::Signal);
        // and a failing signal handler still shuts down, as before
        let cause = wait_for_shutdown_or_server_exit(
            &mut tracker,
            std::future::ready(Err(std::io::Error::other("no signal support"))),
        )
        .await;
        assert_eq!(cause, ShutdownCause::Signal);
    }

    #[tokio::test]
    async fn an_empty_tracker_is_not_mistaken_for_a_running_server() {
        let mut tracker = tokio::task::JoinSet::new();
        let cause = wait_for_shutdown_or_server_exit(&mut tracker, std::future::pending()).await;
        assert!(matches!(cause, ShutdownCause::ServerTaskEnded(_)));
    }

    /// A panic while a `QueryStore` lock is held must not cascade: under
    /// `panic = "unwind"` the next request used to hit `PoisonError` from
    /// `.lock().unwrap()` and panic as well, until every request failed.
    #[test]
    fn query_store_keeps_working_after_its_locks_are_poisoned() {
        let store = QueryStore::default();
        for which in 0..3 {
            let s = store.clone();
            let joined = std::thread::spawn(move || match which {
                0 => {
                    let _guard = s.running.lock().unwrap();
                    panic!("poison running (expected)");
                }
                1 => {
                    let _guard = s.history.lock().unwrap();
                    panic!("poison history (expected)");
                }
                _ => {
                    let _guard = s.pg_keys.lock().unwrap();
                    panic!("poison pg_keys (expected)");
                }
            })
            .join();
            assert!(joined.is_err());
        }
        assert!(
            store.running.is_poisoned()
                && store.history.is_poisoned()
                && store.pg_keys.is_poisoned()
        );
        // every access path used by requests: none may panic
        assert!(!store.cancel_by_id("no-such-query"));
        assert!(!store.cancel_pgwire(&(1, 2)));
        store.register_pgwire((7, 8), "q-1".to_string());
        assert!(
            !store.cancel_pgwire(&(7, 8)),
            "q-1 is not running, so there is nothing to cancel"
        );
        store.deregister_pgwire(&(7, 8), "q-1");
        assert!(
            store.pg_keys.lock_recover().is_empty(),
            "the mapping is gone again"
        );
    }

    /// The hook counts every panic (it is process-wide; other tests' caught
    /// panics are counted too, hence `>=`).
    #[test]
    fn panic_hook_counts_panics() {
        install_panic_hook();
        let before = PANICS_TOTAL.load(Ordering::Relaxed);
        let caught = std::panic::catch_unwind(|| panic!("panic_hook_counts_panics: expected"));
        assert!(caught.is_err());
        assert!(PANICS_TOTAL.load(Ordering::Relaxed) > before);
    }
}

/// HTTP status class of query errors (`map_df_error`) and the first-batch
/// priming that lets an error before the first row still be a status code.
#[cfg(test)]
mod http_status_tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::Diagnostic;

    /// The shape DataFusion really produces for a missing table: a SQL-span
    /// diagnostic around a context-wrapped planner error.
    fn wrapped(inner: DataFusionError) -> DataFusionError {
        DataFusionError::Diagnostic(
            Box::new(Diagnostic::new_error("table not found", None)),
            Box::new(DataFusionError::Context("planning".into(), Box::new(inner))),
        )
    }

    #[test]
    fn planner_errors_are_400_however_deep_they_are_wrapped() {
        for e in [
            DataFusionError::Plan("table 'x' not found".into()),
            wrapped(DataFusionError::Plan("table 'x' not found".into())),
            DataFusionError::Context("ctx".into(), Box::new(DataFusionError::Plan("p".into()))),
            DataFusionError::Shared(Arc::new(wrapped(DataFusionError::Plan("p".into())))),
        ] {
            let (status, body) = map_df_error(&e, "plan");
            assert_eq!(status, StatusCode::BAD_REQUEST, "{e:?}");
            assert!(body.starts_with("plan: "), "{body}");
        }
    }

    #[test]
    fn execution_errors_stay_500_however_deep_they_are_wrapped() {
        for e in [
            DataFusionError::Execution("boom".into()),
            wrapped(DataFusionError::Execution("boom".into())),
            DataFusionError::External(Box::new(std::io::Error::other("backend down"))),
        ] {
            let (status, body) = map_df_error(&e, "exec");
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{e:?}");
            assert!(body.starts_with("exec err: "), "{body}");
        }
    }

    fn batch(values: &[i64]) -> RecordBatch {
        RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from(values.to_vec())) as ArrayRef)])
            .expect("batch")
    }

    fn stream_of(items: Vec<DfResult<RecordBatch>>) -> SendableRecordBatchStream {
        let schema = batch(&[1]).schema();
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(items),
        ))
    }

    async fn drain(mut s: SendableRecordBatchStream) -> Vec<DfResult<Vec<i64>>> {
        let mut out = Vec::new();
        while let Some(item) = s.next().await {
            out.push(item.map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("int64")
                    .values()
                    .to_vec()
            }));
        }
        out
    }

    #[tokio::test]
    async fn priming_skips_empty_batches_and_keeps_the_rest_in_order() {
        let primed = prime_first_batch(stream_of(vec![
            Ok(batch(&[])),
            Ok(batch(&[1, 2])),
            Ok(batch(&[])),
            Ok(batch(&[3])),
        ]))
        .await
        .expect("primed");
        let rows: Vec<Vec<i64>> = drain(primed)
            .await
            .into_iter()
            .map(|r| r.expect("ok"))
            .collect();
        // The empty batches before the first row are dropped; later ones are
        // passed through untouched (the JSON writer ignores them).
        assert_eq!(rows, vec![vec![1, 2], vec![], vec![3]]);
    }

    #[tokio::test]
    async fn priming_returns_an_error_raised_before_the_first_row() {
        let err = match prime_first_batch(stream_of(vec![
            Ok(batch(&[])),
            Err(DataFusionError::Execution("Divide by zero error".into())),
            Ok(batch(&[1])),
        ]))
        .await
        {
            Ok(_) => panic!("an error before the first row must fail the priming"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("Divide by zero"), "{err}");
    }

    #[tokio::test]
    async fn priming_leaves_a_later_error_in_the_stream() {
        let primed = prime_first_batch(stream_of(vec![
            Ok(batch(&[7])),
            Err(DataFusionError::Execution("later failure".into())),
        ]))
        .await
        .expect("the first batch is fine, so priming succeeds");
        let items = drain(primed).await;
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].as_ref().expect("first batch"), &vec![7]);
        assert!(items[1]
            .as_ref()
            .expect_err("later error")
            .to_string()
            .contains("later failure"));
    }

    #[tokio::test]
    async fn priming_a_stream_without_rows_yields_an_empty_stream_with_its_schema() {
        let source = stream_of(vec![Ok(batch(&[])), Ok(batch(&[]))]);
        let schema = source.schema();
        let primed = prime_first_batch(source).await.expect("primed");
        assert_eq!(primed.schema(), schema);
        assert!(drain(primed).await.is_empty());
    }

    #[tokio::test]
    async fn abort_on_drop_stops_the_task() {
        struct SetOnDrop(Arc<AtomicBool>);
        impl Drop for SetOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let guard_flag = dropped.clone();
        let handle = AbortOnDrop(tokio::spawn(async move {
            let _guard = SetOnDrop(guard_flag);
            std::future::pending::<()>().await;
        }));
        tokio::task::yield_now().await; // let the task start and take its guard
        drop(handle);
        for _ in 0..50 {
            if dropped.load(Ordering::SeqCst) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the task was still alive after the AbortOnDrop wrapper was dropped");
    }
}
