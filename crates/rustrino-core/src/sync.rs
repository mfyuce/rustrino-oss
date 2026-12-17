//! Poison-tolerant access to `std::sync::{Mutex, RwLock}`.
//!
//! A std lock is poisoned when a thread panics while holding its guard. After
//! that, every `.lock().unwrap()` / `.read().expect(..)` on the same lock
//! panics too, so with `panic = "unwind"` a single panic would cascade into a
//! panic on every later request (or ingest loop) that touches the lock. The
//! data behind Rustrino's locks (query registries, ring buffers, metric maps,
//! the failed-connector list) stays usable after such a panic, so callers
//! recover the guard instead of propagating the poison:
//!
//! ```
//! use std::sync::{Mutex, RwLock};
//! use rustrino_core::sync::{poison_recoveries, LockRecover, RwLockRecover};
//!
//! let failed: Mutex<Vec<String>> = Mutex::new(Vec::new());
//! failed.lock_recover().push("pg".into()); // was: failed.lock().unwrap()
//!
//! let counts: RwLock<u64> = RwLock::new(0);
//! *counts.write_recover() += 1; // was: counts.write().unwrap()
//! assert_eq!(*counts.read_recover(), 1); // was: counts.read().unwrap()
//! let _metric = poison_recoveries(); // for /metrics
//! ```
//!
//! Behaviour:
//! * Not poisoned: identical to `.lock().unwrap()` (same guard, no extra lock).
//! * Poisoned: the guard is taken out of the `PoisonError`
//!   (`PoisonError::into_inner`), [`poison_recoveries`] is incremented, and the
//!   first recovery at each call site (file:line:col of the caller, via
//!   `#[track_caller]`) logs one `tracing::error!`; later recoveries at the
//!   same site are only counted.
//! * The poison flag is NOT cleared, so `is_poisoned()` keeps telling the
//!   truth and every later access to that lock through these methods is
//!   counted again (the counter measures accesses to poisoned locks).
//!
//! Under the current `panic = "abort"` release profile no lock can ever be
//! poisoned (the process ends before any guard is dropped), so these methods
//! always take the `Ok` path there.

use std::collections::BTreeSet;
use std::panic::Location;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Number of lock acquisitions that found the lock poisoned and recovered it.
static POISON_RECOVERIES: AtomicU64 = AtomicU64::new(0);

/// Call sites that have already logged their (single) recovery error.
static LOGGED_SITES: Mutex<BTreeSet<&'static Location<'static>>> = Mutex::new(BTreeSet::new());

/// Process-wide count of lock acquisitions that found a poisoned lock and
/// recovered it (every access, not every site). `0` means no std lock was
/// ever poisoned. Intended for `/metrics`.
pub fn poison_recoveries() -> u64 {
    POISON_RECOVERIES.load(Ordering::Relaxed)
}

/// The call sites (`file:line:col`) that have recovered a poisoned lock at
/// least once, in sorted order. Intended for diagnostics (`/healthz`, logs).
pub fn poison_recovery_sites() -> Vec<String> {
    LOGGED_SITES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .map(|site| site.to_string())
        .collect()
}

/// Poison-tolerant [`Mutex::lock`].
pub trait LockRecover<T: ?Sized> {
    /// Like `self.lock().unwrap()`, but a poisoned mutex is recovered (and
    /// counted/logged) instead of panicking.
    #[track_caller]
    fn lock_recover(&self) -> MutexGuard<'_, T>;
}

/// Poison-tolerant [`RwLock::read`] / [`RwLock::write`].
pub trait RwLockRecover<T: ?Sized> {
    /// Like `self.read().unwrap()`, but a poisoned lock is recovered (and
    /// counted/logged) instead of panicking.
    #[track_caller]
    fn read_recover(&self) -> RwLockReadGuard<'_, T>;

    /// Like `self.write().unwrap()`, but a poisoned lock is recovered (and
    /// counted/logged) instead of panicking.
    #[track_caller]
    fn write_recover(&self) -> RwLockWriteGuard<'_, T>;
}

impl<T: ?Sized> LockRecover<T> for Mutex<T> {
    #[track_caller]
    fn lock_recover(&self) -> MutexGuard<'_, T> {
        match self.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                note_recovery("Mutex::lock", Location::caller());
                poisoned.into_inner()
            }
        }
    }
}

impl<T: ?Sized> RwLockRecover<T> for RwLock<T> {
    #[track_caller]
    fn read_recover(&self) -> RwLockReadGuard<'_, T> {
        match self.read() {
            Ok(guard) => guard,
            Err(poisoned) => {
                note_recovery("RwLock::read", Location::caller());
                poisoned.into_inner()
            }
        }
    }

    #[track_caller]
    fn write_recover(&self) -> RwLockWriteGuard<'_, T> {
        match self.write() {
            Ok(guard) => guard,
            Err(poisoned) => {
                note_recovery("RwLock::write", Location::caller());
                poisoned.into_inner()
            }
        }
    }
}

/// Counts one recovery and logs it once per call site. Runs only on the
/// poisoned path. The site set is released before logging, so a subscriber
/// that itself takes locks cannot deadlock against it.
#[cold]
#[inline(never)]
fn note_recovery(op: &'static str, site: &'static Location<'static>) {
    let total = POISON_RECOVERIES.fetch_add(1, Ordering::Relaxed) + 1;
    let first_at_site = LOGGED_SITES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(site);
    if first_at_site {
        tracing::error!(
            site = %site,
            op,
            poison_recoveries_total = total,
            "recovered a poisoned std lock (a thread panicked while holding it); \
             continuing with its data; logged once per call site"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{self, AssertUnwindSafe};
    use std::sync::atomic::AtomicUsize;
    use std::sync::Arc;

    /// Poisons `lock` the way production would: a thread panics while it
    /// holds the guard.
    fn poison<L: Send + Sync + 'static>(lock: &Arc<L>, hold: fn(&L)) {
        let l = Arc::clone(lock);
        let joined = std::thread::spawn(move || hold(&l)).join();
        assert!(joined.is_err(), "the holder thread must have panicked");
    }

    fn hold_mutex(m: &Mutex<Vec<u32>>) {
        let _guard = m.lock().unwrap();
        panic!("panic while holding the mutex (test)");
    }

    fn hold_rw_write(l: &RwLock<Vec<u32>>) {
        let _guard = l.write().unwrap();
        panic!("panic while holding the write lock (test)");
    }

    fn payload_text(p: &(dyn std::any::Any + Send)) -> String {
        p.downcast_ref::<String>()
            .cloned()
            .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_default()
    }

    #[test]
    fn not_poisoned_is_plain_lock() {
        let m = Mutex::new(5);
        *m.lock_recover() += 1;
        assert_eq!(*m.lock().unwrap(), 6);
        let l = RwLock::new(1);
        *l.write_recover() += 1;
        assert_eq!(*l.read_recover(), 2);
        assert!(!m.is_poisoned() && !l.is_poisoned());
    }

    #[test]
    fn mutex_recovers_after_holder_panicked() {
        let m = Arc::new(Mutex::new(vec![1, 2, 3]));
        poison(&m, hold_mutex);
        assert!(m.is_poisoned());

        // OLD code path: `.lock().unwrap()` panics with the PoisonError.
        let old = panic::catch_unwind(AssertUnwindSafe(|| m.lock().unwrap().len()));
        let msg = payload_text(&*old.expect_err("plain lock().unwrap() must panic"));
        assert!(
            msg.contains("PoisonError"),
            "unexpected panic message: {msg}"
        );

        // NEW code path: data comes back, counter moves.
        let before = poison_recoveries();
        let (line, len) = (line!(), m.lock_recover().len());
        assert_eq!(len, 3);
        m.lock_recover().push(4);
        assert_eq!(*m.lock_recover(), vec![1, 2, 3, 4]);
        assert!(poison_recoveries() >= before + 3, "each access is counted");
        assert!(m.is_poisoned(), "the poison flag is left set on purpose");
        let site = format!("{}:{}:", file!(), line);
        assert!(
            poison_recovery_sites().iter().any(|s| s.starts_with(&site)),
            "track_caller must record the caller's line {site}: {:?}",
            poison_recovery_sites()
        );
    }

    #[test]
    fn rwlock_recovers_read_and_write_after_writer_panicked() {
        let l = Arc::new(RwLock::new(vec![7_u32]));
        poison(&l, hold_rw_write);
        assert!(l.is_poisoned());

        let old_read = panic::catch_unwind(AssertUnwindSafe(|| l.read().unwrap().len()));
        let msg = payload_text(&*old_read.expect_err("plain read().unwrap() must panic"));
        assert!(
            msg.contains("PoisonError"),
            "unexpected panic message: {msg}"
        );
        let old_write = panic::catch_unwind(AssertUnwindSafe(|| l.write().expect("buf").len()));
        let msg = payload_text(&*old_write.expect_err("plain write().expect() must panic"));
        assert!(
            msg.starts_with("buf: PoisonError"),
            "unexpected panic message: {msg}"
        );

        let before = poison_recoveries();
        assert_eq!(*l.read_recover(), vec![7]);
        l.write_recover().push(8);
        assert_eq!(*l.read_recover(), vec![7, 8]);
        assert!(poison_recoveries() >= before + 3);
    }

    /// Counts ERROR events emitted by this module (thread-local subscriber).
    struct ErrorCounter(Arc<AtomicUsize>);

    impl tracing::Subscriber for ErrorCounter {
        fn register_callsite(
            &self,
            _: &'static tracing::Metadata<'static>,
        ) -> tracing::subscriber::Interest {
            tracing::subscriber::Interest::sometimes()
        }
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let meta = event.metadata();
            // The target is the module of the `error!` call (note_recovery).
            if *meta.level() == tracing::Level::ERROR && meta.target() == "rustrino_core::sync" {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[test]
    fn logs_once_per_call_site_but_counts_every_access() {
        let m = Arc::new(Mutex::new(0_u32));
        poison(&m, |m: &Mutex<u32>| {
            let _guard = m.lock().unwrap();
            panic!("panic while holding the mutex (test)");
        });
        let errors = Arc::new(AtomicUsize::new(0));
        let before = poison_recoveries();
        tracing::subscriber::with_default(ErrorCounter(Arc::clone(&errors)), || {
            for _ in 0..5 {
                *m.lock_recover() += 1; // one call site, five recoveries
            }
            assert_eq!(
                errors.load(Ordering::SeqCst),
                1,
                "one error for the first site"
            );
            *m.lock_recover() += 1; // a second call site
            assert_eq!(
                errors.load(Ordering::SeqCst),
                2,
                "one more for the second site"
            );
            *m.lock_recover() += 1; // a third call site
        });
        assert_eq!(errors.load(Ordering::SeqCst), 3);
        assert_eq!(*m.lock_recover(), 7);
        assert!(poison_recoveries() >= before + 8, "every access counted");
    }
}
