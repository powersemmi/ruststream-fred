//! What the crate logs on a test's own thread, kept as one line per event.

use std::fmt::{Debug, Write};
use std::sync::{Arc, LazyLock, Mutex};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::DefaultGuard;
use tracing::{Dispatch, Event, Metadata, Subscriber};

/// A second subscriber that lives for the whole process and is never the default of any thread.
/// With one alone, `tracing` asks only the thread that first reaches a call site whether anyone
/// listens, and keeps the answer: a test logging nowhere would silence the site for every capture.
static BESIDE: LazyLock<Dispatch> = LazyLock::new(|| Dispatch::new(Log::default()));

/// The events of this crate, as `LEVEL field=value ..`.
#[derive(Clone, Default)]
pub(crate) struct Log(Arc<Mutex<Vec<String>>>, Option<&'static str>);

impl Log {
    /// The events of one target instead of the crate's own.
    // The crate's unit tests include this file and read the crate's own target alone.
    #[allow(dead_code)]
    pub(crate) fn of(target: &'static str) -> Self {
        Self(Arc::default(), Some(target))
    }

    /// Logs into this on the test's own thread until the guard is dropped.
    pub(crate) fn capture(&self) -> DefaultGuard {
        LazyLock::force(&BESIDE);
        tracing::subscriber::set_default(self.clone())
    }

    pub(crate) fn lines(&self) -> Vec<String> {
        self.0.lock().expect("log").clone()
    }
}

impl Subscriber for Log {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata
            .target()
            .starts_with(self.1.unwrap_or("ruststream_fred"))
    }

    fn event(&self, event: &Event<'_>) {
        let mut line = Line(event.metadata().level().to_string());
        event.record(&mut line);
        self.0.lock().expect("log").push(line.0);
    }

    // The crate opens no span of its own, so there is nothing to follow.
    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        let _ = write!(self.0, " {}={value:?}", field.name());
    }
}
