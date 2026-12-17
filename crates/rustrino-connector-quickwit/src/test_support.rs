//! Test-only helpers.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::Once;

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

thread_local! {
    /// WARN events of the current thread while a [`WarnCapture`] is alive.
    static CAPTURED: RefCell<Option<Vec<String>>> = const { RefCell::new(None) };
}

static INSTALL: Once = Once::new();

/// Captures the WARN events emitted **on the current thread** while alive.
///
/// One process-wide subscriber records into a thread-local buffer, so tests
/// running in parallel do not see each other's events. (A per-thread
/// `set_default` subscriber is not reliable here: a callsite that another
/// test thread registers first, while no such subscriber exists, can get its
/// interest cached as "never".) Use it from `#[test]` or a current-thread
/// `#[tokio::test]` and call the code under test directly, so the events
/// fire on the test thread.
pub(crate) struct WarnCapture {
    _same_thread: PhantomData<*const ()>,
}

impl WarnCapture {
    pub(crate) fn start() -> Self {
        INSTALL.call_once(|| {
            tracing::subscriber::set_global_default(Collector)
                .expect("no other global tracing subscriber in this test binary");
        });
        // Re-evaluate every callsite against the global subscriber, in case
        // one was mid-registration while it was being installed.
        tracing::callsite::rebuild_interest_cache();
        CAPTURED.with(|c| *c.borrow_mut() = Some(Vec::new()));
        Self {
            _same_thread: PhantomData,
        }
    }

    /// Rendered WARN events (`field=value ...`) that contain `needle`.
    pub(crate) fn matching(&self, needle: &str) -> Vec<String> {
        CAPTURED.with(|c| {
            c.borrow()
                .iter()
                .flatten()
                .filter(|e| e.contains(needle))
                .cloned()
                .collect()
        })
    }
}

impl Drop for WarnCapture {
    fn drop(&mut self) {
        CAPTURED.with(|c| *c.borrow_mut() = None);
    }
}

struct Collector;

impl Subscriber for Collector {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= Level::WARN
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        // WARN and ERROR (ERROR orders below WARN in `tracing`'s level ordering).
        if !matches!(*event.metadata().level(), Level::WARN | Level::ERROR) {
            return;
        }
        CAPTURED.with(|c| {
            if let Some(events) = c.borrow_mut().as_mut() {
                let mut rendered = Render(String::new());
                event.record(&mut rendered);
                events.push(rendered.0);
            }
        });
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

struct Render(String);

impl Visit for Render {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        let _ = write!(self.0, "{}={:?} ", field.name(), value);
    }
}
