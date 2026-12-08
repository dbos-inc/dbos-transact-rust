//! A `tracing` subscriber for this crate's unit tests that check what was logged.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tracing::Level;

/// One event, as logged.
#[derive(Clone, Debug)]
pub(crate) struct Logged {
    pub(crate) level: Level,
    pub(crate) message: String,
    /// Every field but the message, by name.
    pub(crate) fields: BTreeMap<String, String>,
}

impl Logged {
    pub(crate) fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }
}

/// A subscriber that keeps every event.
///
/// Hand-rolled because the crate has no `tracing-subscriber` dependency, and a few tests do not
/// justify one: the trait is eight methods, six of which do nothing here.
pub(crate) struct Capture(pub(crate) Arc<Mutex<Vec<Logged>>>);

/// The events logged on this thread since [`capture`], until it drops.
pub(crate) struct Log {
    events: Arc<Mutex<Vec<Logged>>>,
    _default: tracing::subscriber::DefaultGuard,
}

/// Captures what is logged on the calling thread, until the returned [`Log`] drops. A
/// `#[tokio::test]` runs on a current-thread runtime, so this sees what the test's tasks log too.
pub(crate) fn capture() -> Log {
    let events = Arc::default();
    let default = tracing::subscriber::set_default(Capture(Arc::clone(&events)));
    Log {
        events,
        _default: default,
    }
}

impl Log {
    /// Every event so far, in the order logged.
    pub(crate) fn events(&self) -> Vec<Logged> {
        self.events.lock().unwrap().clone()
    }

    /// The events at `level` whose message contains `text`.
    pub(crate) fn matching(&self, level: Level, text: &str) -> Vec<Logged> {
        self.events()
            .into_iter()
            .filter(|event| event.level == level && event.message.contains(text))
            .collect()
    }
}

impl tracing::Subscriber for Capture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(Logged);
        impl tracing::field::Visit for Fields {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.keep(field, value.to_owned());
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.keep(field, format!("{value:?}"));
            }
        }
        impl Fields {
            fn keep(&mut self, field: &tracing::field::Field, value: String) {
                if field.name() == "message" {
                    self.0.message = value;
                } else {
                    self.0.fields.insert(field.name().to_owned(), value);
                }
            }
        }
        let mut fields = Fields(Logged {
            level: *event.metadata().level(),
            message: String::new(),
            fields: BTreeMap::new(),
        });
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}
