//! Supervised background tasks and panic containment.
//!
//! `tokio::spawn` already catches a panic inside a task, but it only stores it
//! in the task's `JoinHandle`. Rustrino's long-lived loops (MQTT/Iggy
//! subscribers, CoAP observers, schema refresh) are fire-and-forget, so with
//! `panic = "unwind"` a panic would end such a loop silently: its table goes
//! stale while the process looks healthy. [`spawn_supervised`] restarts them:
//!
//! ```no_run
//! # async fn subscriber_loop(_catalog: String) {}
//! # async fn demo() {
//! use std::sync::Arc;
//! use rustrino_core::supervise::{spawn_supervised, supervised_panics};
//!
//! let catalog = "sensors".to_string();
//! let shutdown = Arc::new(tokio::sync::Notify::new());
//! // The closure is called once per run, so it must build a fresh future
//! // (clone what the loop owns).
//! let handle = spawn_supervised("mqtt-subscriber:sensors", Some(shutdown.clone()), move || {
//!     subscriber_loop(catalog.clone())
//! });
//! // ... later, at shutdown:
//! shutdown.notify_waiters();
//! handle.await.ok();
//! let _metric = supervised_panics(); // for /metrics
//! # }
//! ```
//!
//! Policy of [`spawn_supervised`]:
//! * The run **panics** (or the factory itself panics): one `tracing::error!`
//!   with the task name and panic message, [`supervised_panics`] += 1, wait
//!   the backoff, then start a fresh run from the factory. Backoff starts at
//!   [`INITIAL_BACKOFF`] (1 s), doubles after every restart, is capped at
//!   [`MAX_BACKOFF`] (30 s), and is reset to 1 s when the run that panicked had
//!   been up for at least [`HEALTHY_RUN`] (60 s).
//! * The run **returns**: supervision ends (a clean exit is not restarted).
//! * **Shutdown** (`notify_waiters()` on the `Notify` passed in): the current
//!   run is aborted and awaited, or the backoff sleep is cut short, and the
//!   supervisor ends. The shutdown listener is registered synchronously inside
//!   `spawn_supervised` (a tokio `OwnedNotified` sees every `notify_waiters()`
//!   issued after its creation), so a shutdown signalled while a run is busy,
//!   or before the supervisor task is first polled, is never lost.
//! * Dropping the returned `JoinHandle` detaches the supervisor (like
//!   `tokio::spawn`); `abort()` on it also aborts the current run.
//!
//! Why a nested `tokio::spawn` + `JoinError::is_panic()` per run, and not
//! `FutureExt::catch_unwind` around the run: tokio's task harness catches a
//! panic both while polling the run *and while dropping it* (a panicking
//! `Drop` of the run's state after the first panic would otherwise unwind
//! through the supervisor and end supervision silently); it tells a panic
//! apart from a cancellation (runtime shutdown is not restarted); and every
//! run stays an independent task exactly like the plain `tokio::spawn` it
//! replaces. [`catch_panic`] (inline `catch_unwind`) is for the other case: a
//! single borrowed future, e.g. one `Connector::register(&ctx)` call, whose
//! panic must become an ordinary error of that call.
//!
//! Limitation: a panic in a task that a *library* spawns internally (e.g. the
//! `coap` crate runs the observe handler in its own task) is not seen by the
//! supervisor of the loop that started it; guard such callbacks with
//! [`catch_panic_sync`].

use std::any::Any;
use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use tokio::sync::futures::OwnedNotified;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{error, info, warn};

/// Delay before the first restart after a panic.
pub const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
/// Upper bound of the restart delay.
pub const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// A run that lasted at least this long before panicking resets the backoff.
pub const HEALTHY_RUN: Duration = Duration::from_secs(60);

/// Panics caught by this module: supervised runs (and their factories) that
/// panicked, plus [`catch_panic`] / [`catch_panic_sync`] calls that caught one.
static SUPERVISED_PANICS: AtomicU64 = AtomicU64::new(0);

/// Process-wide number of panics caught by this module: every panicking run
/// (or factory call) of a [`spawn_supervised`] task, plus every panic caught
/// by [`catch_panic`] / [`catch_panic_sync`]. Intended for `/metrics`.
pub fn supervised_panics() -> u64 {
    SUPERVISED_PANICS.load(Ordering::Relaxed)
}

/// Best-effort text of a panic payload (`panic!("..")` gives `&str` or
/// `String`; anything else is reported as non-string).
pub fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "<non-string panic payload>".to_string()
    }
}

/// Polls `fut` to completion; a panic while polling it is caught, counted in
/// [`supervised_panics`] and returned as `Err(panic message)`. The future is
/// dropped after a panic. Does not log: the caller adds context and logs.
pub async fn catch_panic<F: Future>(fut: F) -> Result<F::Output, String> {
    match AssertUnwindSafe(fut).catch_unwind().await {
        Ok(output) => Ok(output),
        Err(payload) => {
            SUPERVISED_PANICS.fetch_add(1, Ordering::Relaxed);
            Err(panic_message(&*payload))
        }
    }
}

/// Synchronous variant of [`catch_panic`] for callbacks that run inside
/// someone else's task (e.g. a library's message handler).
pub fn catch_panic_sync<R>(f: impl FnOnce() -> R) -> Result<R, String> {
    panic::catch_unwind(AssertUnwindSafe(f)).map_err(|payload| {
        SUPERVISED_PANICS.fetch_add(1, Ordering::Relaxed);
        panic_message(&*payload)
    })
}

/// Spawns a supervised background task on the current tokio runtime (must be
/// called from within one, like `tokio::spawn`).
///
/// `make_future` is called for every run (the first one and each restart) and
/// must return a fresh future. A panicking run is restarted with backoff, a
/// run that returns ends supervision, and `shutdown` (if given) stops it; see
/// the module docs for the exact policy. The returned handle is the
/// supervisor's: it completes once supervision has ended.
pub fn spawn_supervised<F, Fut>(
    name: impl Into<String>,
    shutdown: Option<Arc<Notify>>,
    make_future: F,
) -> JoinHandle<()>
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let name = name.into();
    // Registered here, synchronously: see "Shutdown" in the module docs.
    let shutdown = shutdown.map(|notify| Box::pin(notify.notified_owned()));
    tokio::spawn(supervise(name, shutdown, make_future))
}

type ShutdownSignal = Option<Pin<Box<OwnedNotified>>>;

/// How one run ended.
enum RunEnd {
    Completed,
    Panicked(String),
    Cancelled,
    Shutdown,
}

/// Aborts the run's task when the supervisor itself is dropped or aborted.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn supervise<F, Fut>(name: String, mut shutdown: ShutdownSignal, mut make_future: F)
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let mut backoff = INITIAL_BACKOFF;
    let mut restarts: u64 = 0;
    loop {
        if shutdown_already_signalled(&mut shutdown).await {
            info!(task = %name, restarts, "supervised task not started: shutdown already signalled");
            return;
        }
        let started = Instant::now();
        let end = match panic::catch_unwind(AssertUnwindSafe(&mut make_future)) {
            Ok(run) => run_once(run, &mut shutdown).await,
            Err(payload) => RunEnd::Panicked(panic_message(&*payload)),
        };
        match end {
            RunEnd::Completed => {
                info!(task = %name, restarts, "supervised task finished");
                return;
            }
            RunEnd::Shutdown => {
                info!(task = %name, restarts, "supervised task stopped by shutdown");
                return;
            }
            RunEnd::Cancelled => {
                warn!(task = %name, restarts, "supervised task cancelled (runtime shutdown); not restarted");
                return;
            }
            RunEnd::Panicked(message) => {
                let total = SUPERVISED_PANICS.fetch_add(1, Ordering::Relaxed) + 1;
                if started.elapsed() >= HEALTHY_RUN {
                    backoff = INITIAL_BACKOFF;
                }
                error!(
                    task = %name,
                    panic = %message,
                    restart_in_ms = u64::try_from(backoff.as_millis()).unwrap_or(u64::MAX),
                    restarts,
                    supervised_panics_total = total,
                    "supervised task panicked; restarting it after the backoff"
                );
                tokio::select! {
                    biased;
                    () = wait_for_shutdown(&mut shutdown) => {
                        info!(task = %name, restarts, "supervised task stopped by shutdown during restart backoff");
                        return;
                    }
                    () = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(MAX_BACKOFF);
                restarts += 1;
            }
        }
    }
}

/// Runs one future as its own task until it ends or shutdown is signalled.
async fn run_once<Fut>(run: Fut, shutdown: &mut ShutdownSignal) -> RunEnd
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let mut task = AbortOnDrop(tokio::spawn(run));
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown) => {
            task.0.abort();
            // Wait until the run has actually been dropped, so that "the
            // supervisor's handle completed" implies "the run is gone".
            let _ = (&mut task.0).await;
            RunEnd::Shutdown
        }
        joined = &mut task.0 => match joined {
            Ok(()) => RunEnd::Completed,
            Err(e) if e.is_panic() => RunEnd::Panicked(panic_message(&*e.into_panic())),
            Err(_) => RunEnd::Cancelled,
        },
    }
}

/// Resolves when shutdown is signalled; never resolves without a signal.
async fn wait_for_shutdown(shutdown: &mut ShutdownSignal) {
    match shutdown.as_mut() {
        Some(notified) => notified.as_mut().await,
        None => std::future::pending().await,
    }
}

/// `true` if shutdown has already been signalled (polls the signal once).
async fn shutdown_already_signalled(shutdown: &mut ShutdownSignal) -> bool {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown) => true,
        () = std::future::ready(()) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::sync::Mutex;

    /// Start instants of every run, relative to the test start.
    #[derive(Clone, Default)]
    struct Starts(Arc<Mutex<Vec<Duration>>>);

    impl Starts {
        fn record(&self, t0: Instant) -> usize {
            let mut v = self.0.lock().unwrap();
            v.push(t0.elapsed());
            v.len()
        }
        fn offsets_secs(&self) -> Vec<u64> {
            self.0.lock().unwrap().iter().map(|d| d.as_secs()).collect()
        }
        fn gaps_secs(&self) -> Vec<u64> {
            let v = self.0.lock().unwrap();
            v.windows(2).map(|w| (w[1] - w[0]).as_secs()).collect()
        }
        fn len(&self) -> usize {
            self.0.lock().unwrap().len()
        }
    }

    /// A unit-returning panic, so async blocks built around it have output `()`.
    fn boom(what: &str) {
        panic!("{what} (test)");
    }

    /// Sets the flag when dropped (proves a run was really torn down).
    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn panics_twice_then_completes_restarts_exactly_twice_with_1s_then_2s() {
        let t0 = Instant::now();
        let starts = Starts::default();
        let panics_before = supervised_panics();
        let s = starts.clone();
        let handle = spawn_supervised("t-twice", None, move || {
            let run = s.record(t0);
            async move {
                if run <= 2 {
                    panic!("run {run} panics (test)");
                }
            }
        });
        handle.await.expect("the supervisor itself must not panic");
        assert_eq!(starts.len(), 3, "first run + exactly two restarts");
        assert_eq!(
            starts.offsets_secs(),
            vec![0, 1, 3],
            "backoff 1 s, then 2 s"
        );
        assert!(supervised_panics() >= panics_before + 2);

        // OLD code path: a plain tokio::spawn of the same loop dies at the
        // first panic and is never run again; the panic is only visible to
        // whoever awaits the handle (nobody, for a fire-and-forget loop).
        let plain_runs = Arc::new(AtomicUsize::new(0));
        let r = Arc::clone(&plain_runs);
        let plain = tokio::spawn(async move {
            let run = r.fetch_add(1, Ordering::SeqCst) + 1;
            if run <= 2 {
                panic!("run {run} panics (test)");
            }
        });
        let joined = plain.await;
        assert!(joined
            .expect_err("plain spawn: the panic ends the task")
            .is_panic());
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(
            plain_runs.load(Ordering::SeqCst),
            1,
            "plain spawn: never restarted"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn backoff_doubles_and_caps_at_30s() {
        let t0 = Instant::now();
        let starts = Starts::default();
        let s = starts.clone();
        let handle = spawn_supervised("t-cap", None, move || {
            let run = s.record(t0);
            async move {
                if run < 9 {
                    panic!("run {run} panics (test)");
                }
            }
        });
        handle.await.unwrap();
        assert_eq!(starts.gaps_secs(), vec![1, 2, 4, 8, 16, 30, 30, 30]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_healthy_run_resets_the_backoff() {
        let t0 = Instant::now();
        let starts = Starts::default();
        let s = starts.clone();
        let handle = spawn_supervised("t-reset", None, move || {
            let run = s.record(t0);
            async move {
                match run {
                    1 | 2 => panic!("run {run} panics at once (test)"),
                    3 => {
                        // Up for 61 s (>= HEALTHY_RUN) before panicking.
                        tokio::time::sleep(Duration::from_secs(61)).await;
                        panic!("run 3 panics after a healthy minute (test)");
                    }
                    _ => {}
                }
            }
        });
        handle.await.unwrap();
        // 1 s, 2 s, then (61 s of run 3) and a reset 1 s instead of 4 s.
        assert_eq!(starts.offsets_secs(), vec![0, 1, 3, 3 + 61 + 1]);
    }

    #[tokio::test(start_paused = true)]
    async fn clean_completion_ends_supervision() {
        let t0 = Instant::now();
        let starts = Starts::default();
        let s = starts.clone();
        let handle = spawn_supervised("t-clean", None, move || {
            s.record(t0);
            async {}
        });
        handle.await.unwrap();
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(starts.len(), 1, "a run that returns is not restarted");
    }

    #[tokio::test(start_paused = true)]
    async fn a_panicking_factory_is_treated_like_a_panicking_run() {
        let t0 = Instant::now();
        let starts = Starts::default();
        let s = starts.clone();
        let handle = spawn_supervised("t-factory", None, move || {
            if s.record(t0) == 1 {
                panic!("factory panics on the first call (test)");
            }
            async {}
        });
        handle.await.unwrap();
        assert_eq!(starts.offsets_secs(), vec![0, 1]);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_stops_a_running_task_and_drops_it() {
        let shutdown = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let runs = Arc::new(AtomicUsize::new(0));
        let (d, r) = (Arc::clone(&dropped), Arc::clone(&runs));
        let handle = spawn_supervised("t-shutdown", Some(Arc::clone(&shutdown)), move || {
            r.fetch_add(1, Ordering::SeqCst);
            let guard = DropFlag(Arc::clone(&d));
            async move {
                let _guard = guard;
                std::future::pending::<()>().await;
            }
        });
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!handle.is_finished());
        assert!(!dropped.load(Ordering::SeqCst));
        shutdown.notify_waiters();
        handle.await.unwrap();
        assert!(
            dropped.load(Ordering::SeqCst),
            "the run was aborted and dropped"
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_during_backoff_stops_without_restarting() {
        let t0 = Instant::now();
        let shutdown = Arc::new(Notify::new());
        let starts = Starts::default();
        let s = starts.clone();
        let handle = spawn_supervised("t-backoff-stop", Some(Arc::clone(&shutdown)), move || {
            s.record(t0);
            async { boom("always panics") }
        });
        // First run panics at t=0, the supervisor sleeps 1 s before restarting.
        tokio::time::sleep(Duration::from_millis(500)).await;
        shutdown.notify_waiters();
        handle.await.unwrap();
        assert_eq!(
            t0.elapsed(),
            Duration::from_millis(500),
            "backoff cut short"
        );
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(starts.len(), 1, "no restart after shutdown");
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_signalled_before_first_poll_is_not_lost() {
        let shutdown = Arc::new(Notify::new());
        let runs = Arc::new(AtomicUsize::new(0));
        let r = Arc::clone(&runs);
        let handle = spawn_supervised("t-early-stop", Some(Arc::clone(&shutdown)), move || {
            r.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<()>()
        });
        // Current-thread runtime: the supervisor task has not run yet.
        shutdown.notify_waiters();
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("supervisor must stop")
            .unwrap();
        assert_eq!(
            runs.load(Ordering::SeqCst),
            0,
            "no run started after shutdown"
        );

        // OLD pattern (what start_refresh_tasks did): the task creates its
        // `notified()` future only when it runs, so a `notify_waiters()` sent
        // before that is lost and the task never stops.
        let old_shutdown = Arc::new(Notify::new());
        let n = Arc::clone(&old_shutdown);
        let old = tokio::spawn(async move { n.notified().await });
        old_shutdown.notify_waiters();
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert!(!old.is_finished(), "old pattern: shutdown lost");
        old.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn aborting_the_supervisor_aborts_the_run() {
        let dropped = Arc::new(AtomicBool::new(false));
        let d = Arc::clone(&dropped);
        let handle = spawn_supervised("t-abort", None, move || {
            let guard = DropFlag(Arc::clone(&d));
            async move {
                let _guard = guard;
                std::future::pending::<()>().await;
            }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        handle.abort();
        assert!(handle.await.unwrap_err().is_cancelled());
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(
            dropped.load(Ordering::SeqCst),
            "the run must not outlive its supervisor"
        );
    }

    #[tokio::test]
    async fn catch_panic_turns_a_panic_into_an_error() {
        let before = supervised_panics();
        let ok = catch_panic(async { 7 }).await;
        assert_eq!(ok, Ok(7));
        let caught = catch_panic(async {
            tokio::task::yield_now().await; // panics on the second poll
            boom("inline panic")
        })
        .await;
        assert_eq!(caught, Err("inline panic (test)".to_string()));
        assert!(supervised_panics() > before);

        // OLD code path: the same future awaited without the guard unwinds out
        // of the awaiting task (shown here via the task's JoinError).
        let old = tokio::spawn(async {
            tokio::task::yield_now().await;
            boom("inline panic")
        })
        .await;
        assert!(old.unwrap_err().is_panic());
    }

    #[test]
    fn catch_panic_sync_and_panic_message() {
        assert_eq!(catch_panic_sync(|| 1 + 1), Ok(2));
        assert_eq!(
            catch_panic_sync(|| -> u8 { panic!("static str (test)") }),
            Err("static str (test)".to_string())
        );
        let n = 3;
        assert_eq!(
            catch_panic_sync(|| -> u8 { panic!("formatted {n} (test)") }),
            Err("formatted 3 (test)".to_string())
        );
        assert_eq!(
            catch_panic_sync(|| -> u8 { std::panic::panic_any(42_u32) }),
            Err("<non-string panic payload>".to_string())
        );
    }
}
