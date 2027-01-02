//! Which of Redis's three command families reaches a name this service reads.
//!
//! A stream is written with `XADD`, a list with `LPUSH`, a channel with `PUBLISH`, and a write of
//! the wrong family is either refused (`WRONGTYPE`) or lands where nobody reads it. A subscription
//! records its name here when it opens, and its dead-letter destination with it, so the broker's
//! default publisher, the one a retry copy and a dead-letter move leave through when the mount site
//! names none, writes each name with the family of the subscription it belongs to.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt::{Debug, Formatter};
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use crate::envelope::Framing;
use crate::error::RedisError;
use crate::pubsub::PubSubMode;

/// How a name is written: the publish of the form that reads it, in the envelope it reads.
#[derive(Clone)]
pub(crate) enum Route {
    /// `XADD`, the family of a name nothing here records.
    Stream { framing: Framing },
    /// `LPUSH`, framed the way the list subscription reads.
    List { framing: Framing },
    /// `PUBLISH` or `SPUBLISH`, framed the way the channel subscription reads.
    Channel { mode: PubSubMode, framing: Framing },
}

impl Route {
    /// A stream in the broker's own envelope.
    pub(crate) const STREAM: Self = Self::Stream {
        framing: Framing::Own,
    };

    /// The envelope the name is written in.
    pub(crate) const fn framing(&self) -> &Framing {
        match self {
            Self::Stream { framing } | Self::List { framing } | Self::Channel { framing, .. } => {
                framing
            }
        }
    }

    /// What a name written this way is, for the refusal that names two of them.
    const fn noun(&self) -> &'static str {
        match self {
            Self::Stream { .. } => "stream",
            Self::List { .. } => "list",
            Self::Channel { .. } => "Pub/Sub channel",
        }
    }

    /// Whether a publish written this way reaches a subscription that reads `other`: the same
    /// family and the same envelope, and for a channel the same mode.
    fn writes_like(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Stream { framing: a }, Self::Stream { framing: b })
            | (Self::List { framing: a }, Self::List { framing: b }) => a.writes_like(b),
            (
                Self::Channel {
                    mode: mode_a,
                    framing: a,
                },
                Self::Channel {
                    mode: mode_b,
                    framing: b,
                },
            ) => mode_a == mode_b && a.writes_like(b),
            _ => false,
        }
    }

    /// Whether the default publisher has to read the table to write this name: every route but a
    /// stream in the broker's own envelope.
    const fn foreign(&self) -> bool {
        !matches!(
            self,
            Self::Stream {
                framing: Framing::Own
            }
        )
    }
}

impl Debug for Route {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stream { framing } | Self::List { framing } => {
                write!(f, "{} framed by `{framing:?}`", self.noun())
            }
            Self::Channel { mode, framing } => {
                let mode = match mode {
                    PubSubMode::Classic => "classic",
                    PubSubMode::Sharded => "sharded",
                };
                write!(f, "{mode} {} framed by `{framing:?}`", self.noun())
            }
        }
    }
}

/// The names this connection's subscriptions read or dead-letter to, each with its family.
///
/// Written when a subscription opens and read on every publish through the default policy. A
/// service that reads nothing but streams records no list or channel, and its publishes skip the
/// table on one relaxed load.
#[derive(Debug, Default)]
pub(crate) struct Routes {
    table: RwLock<HashMap<String, Held>>,
    /// Set once a name is recorded that is no stream in the broker's own envelope: before that
    /// every name is one.
    foreign: AtomicBool,
    /// What the next subscription to record its names is told apart by.
    next: AtomicU64,
}

/// What is recorded for one name. The route of a subscription that reads the name writes it, ahead
/// of one that only dead-letters to it: the two may hold different values of one envelope type,
/// and only the reader's is read there.
///
/// Each list holds the routes in the order they were recorded, and its first one writes. It ends at
/// the first subscription that opened: that one stays, so nothing after it is ever needed.
#[derive(Debug, Default)]
struct Held {
    read: Vec<Holder>,
    dead_letter: Vec<Holder>,
}

/// The route one subscription recorded, opened or still opening: it goes when that subscription
/// fails to open.
#[derive(Debug)]
struct Holder {
    subscription: u64,
    route: Route,
    opened: bool,
}

/// What a subscription does with a name it records.
#[derive(Debug, Clone, Copy)]
enum Role {
    Reads,
    DeadLetters,
}

impl Held {
    fn route(&self) -> Option<&Route> {
        self.read
            .first()
            .or_else(|| self.dead_letter.first())
            .map(|holder| &holder.route)
    }

    const fn of(&mut self, role: Role) -> &mut Vec<Holder> {
        match role {
            Role::Reads => &mut self.read,
            Role::DeadLetters => &mut self.dead_letter,
        }
    }
}

impl Routes {
    /// Records a subscription's own name and its dead-letter destination with `route`, when it
    /// opens: both or neither.
    ///
    /// Two subscriptions that write one name the same way share it. The first one to read it has
    /// its route kept, and the first one to dead-letter to it where none reads it. What this call
    /// recorded is let go of again unless the returned [`Recorded`] is kept, so a subscription
    /// that fails to open leaves nothing behind.
    ///
    /// # Errors
    ///
    /// Returns [`RedisError::InvalidOptions`] when another subscription already reads or
    /// dead-letters to either name another way (another Redis type, framing or Pub/Sub mode),
    /// since one of the two would receive writes it cannot read.
    pub(crate) fn record_subscription(
        &self,
        name: &str,
        dead_letter: Option<&str>,
        route: &Route,
    ) -> Result<Recorded<'_>, RedisError> {
        let mut routes = self.table.write().expect("redis route table poisoned");
        let names = std::iter::once((name, Role::Reads))
            .chain(dead_letter.map(|name| (name, Role::DeadLetters)));
        for (written, _) in names.clone() {
            if let Some(held) = routes.get(written).and_then(Held::route)
                && !held.writes_like(route)
            {
                return Err(RedisError::InvalidOptions(format!(
                    "the subscription on `{name}` writes `{written}` as a {route:?}, but this \
                     service already reads or dead-letters to `{written}` as a {held:?}: one of \
                     the two would receive writes it cannot read, so give one of them another \
                     name or the same settings",
                )));
            }
        }
        let subscription = self.next.fetch_add(1, Ordering::Relaxed);
        let mut recorded = Recorded {
            routes: self,
            subscription,
            added: Vec::new(),
        };
        for (written, role) in names {
            let holders = routes.entry(written.to_owned()).or_default().of(role);
            if holders.iter().all(|holder| !holder.opened) {
                if route.foreign() {
                    self.foreign.store(true, Ordering::Release);
                }
                holders.push(Holder {
                    subscription,
                    route: route.clone(),
                    opened: false,
                });
            }
            recorded.added.push((written.to_owned(), role));
        }
        drop(routes);
        Ok(recorded)
    }

    /// Settles the names `subscription` recorded: one that opened keeps its routes, and one that
    /// did not lets go of them. What another subscription recorded for a name stays.
    fn settle(&self, subscription: u64, names: &[(String, Role)], opened: bool) {
        // A route may hold the last value of a service's envelope, whose drop runs after the
        // lock is released: no code of a service runs under it.
        let mut removed = Vec::new();
        // A poisoned table is left as it is: a destructor does not panic.
        if let Ok(mut routes) = self.table.write() {
            for (name, role) in names {
                let Entry::Occupied(mut entry) = routes.entry(name.clone()) else {
                    continue;
                };
                let holders = entry.get_mut().of(*role);
                let Some(at) = holders
                    .iter()
                    .position(|holder| holder.subscription == subscription)
                else {
                    continue;
                };
                if opened {
                    holders[at].opened = true;
                    removed.extend(holders.drain(at + 1..));
                } else {
                    removed.push(holders.remove(at));
                }
                if entry.get().route().is_none() {
                    entry.remove();
                }
            }
        }
        drop(removed);
    }

    /// How `name` is written: the recorded family, or `XADD` for a name nothing here reads.
    pub(crate) fn route(&self, name: &str) -> Route {
        // A relaxed load suffices: a route is recorded while its subscription opens, before any
        // delivery of it exists to be answered or retried.
        if !self.foreign.load(Ordering::Relaxed) {
            return Route::STREAM;
        }
        self.table
            .read()
            .expect("redis route table poisoned")
            .get(name)
            .and_then(Held::route)
            .cloned()
            .unwrap_or(Route::STREAM)
    }
}

/// The names one subscription wrote to the table while it opens. Dropped, it lets go of them;
/// [`keep`](Self::keep) once the subscription has opened.
#[must_use = "the routes are forgotten again unless kept"]
pub(crate) struct Recorded<'a> {
    routes: &'a Routes,
    subscription: u64,
    added: Vec<(String, Role)>,
}

impl Recorded<'_> {
    /// The subscription opened: its routes stay.
    pub(crate) fn keep(mut self) {
        let added = std::mem::take(&mut self.added);
        self.routes.settle(self.subscription, &added, true);
    }
}

impl Drop for Recorded<'_> {
    fn drop(&mut self) {
        if !self.added.is_empty() {
            self.routes.settle(self.subscription, &self.added, false);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use ruststream::HeaderMap;

    use super::*;
    use crate::envelope::{Envelope, Location, RustStream, SealError};

    /// A service's envelope that notes, when dropped, whether the route table was free.
    #[derive(Debug, Clone)]
    struct Watching {
        routes: Arc<Routes>,
        dropped_free: Arc<Mutex<Vec<bool>>>,
    }

    impl Drop for Watching {
        fn drop(&mut self) {
            let free = self.routes.table.try_write().is_ok();
            self.dropped_free.lock().expect("not poisoned").push(free);
        }
    }

    impl Envelope for Watching {
        const CONTENT_TYPE: &'static str = "text/plain";

        fn locate(&self, _value: &[u8]) -> Location {
            Location::Bare
        }

        fn headers(&self, _value: &[u8]) -> Option<HeaderMap> {
            None
        }

        fn seal(&self, _: &[u8], _: &HeaderMap, _: &mut Vec<u8>) -> Result<(), SealError> {
            Ok(())
        }
    }

    const LIST: Route = Route::List {
        framing: Framing::RustStream,
    };

    #[test]
    fn a_name_nothing_reads_is_a_stream() {
        assert!(matches!(
            Routes::default().route("orders"),
            Route::Stream {
                framing: Framing::Own
            }
        ));
    }

    #[test]
    fn a_failed_open_keeps_a_route_another_subscription_shares() {
        let routes = Routes::default();
        let channel = Route::Channel {
            mode: PubSubMode::Classic,
            framing: Framing::RustStream,
        };
        let failing = routes
            .record_subscription("events", Some("events.dead"), &channel)
            .expect("record");
        routes
            .record_subscription("events", Some("events.dead"), &channel)
            .expect("a second subscription shares the channel")
            .keep();
        drop(failing);
        assert!(matches!(routes.route("events"), Route::Channel { .. }));
        assert!(matches!(routes.route("events.dead"), Route::Channel { .. }));
    }

    #[test]
    fn a_recorded_name_keeps_its_family() {
        let routes = Routes::default();
        routes
            .record_subscription("jobs", None, &LIST)
            .expect("record")
            .keep();
        routes
            .record_subscription("jobs", None, &LIST)
            .expect("a second list on the same key shares it")
            .keep();
        assert!(matches!(routes.route("jobs"), Route::List { .. }));
    }

    #[test]
    fn a_name_read_in_two_families_is_refused() {
        let routes = Routes::default();
        routes
            .record_subscription("jobs", None, &LIST)
            .expect("record")
            .keep();
        let err = routes
            .record_subscription("orders", Some("jobs"), &Route::STREAM)
            .err()
            .expect("a list key cannot be a stream too");
        let text = err.to_string();
        assert!(text.contains("`orders`") && text.contains("stream") && text.contains("list"));
        assert!(
            matches!(
                routes.route("orders"),
                Route::Stream {
                    framing: Framing::Own
                }
            ),
            "a refused subscription records neither of its names"
        );
    }

    #[test]
    fn a_channel_read_in_two_modes_is_refused() {
        let routes = Routes::default();
        let channel = |mode| Route::Channel {
            mode,
            framing: Framing::RustStream,
        };
        routes
            .record_subscription("events", None, &channel(PubSubMode::Classic))
            .expect("record")
            .keep();
        let err = routes
            .record_subscription("events", None, &channel(PubSubMode::Sharded))
            .err()
            .expect("a sharded subscription never hears a classic publish");
        assert!(err.to_string().contains("sharded"), "got {err}");
    }

    #[test]
    fn a_subscription_that_does_not_open_forgets_its_routes() {
        let routes = Routes::default();
        drop(
            routes
                .record_subscription("jobs", Some("jobs.dead"), &LIST)
                .expect("record"),
        );
        assert!(matches!(
            routes.route("jobs"),
            Route::Stream {
                framing: Framing::Own
            }
        ));
        assert!(matches!(
            routes.route("jobs.dead"),
            Route::Stream {
                framing: Framing::Own
            }
        ));
        routes
            .record_subscription("jobs", None, &Route::STREAM)
            .expect("the name is free again")
            .keep();
    }

    /// A reader that fails to open gives the name back to the subscription that dead-letters to it.
    #[test]
    fn a_reader_writes_a_dead_letter_name_while_it_is_recorded() {
        let routes = Routes::default();
        routes
            .record_subscription("jobs", Some("jobs.dead"), &Route::STREAM)
            .expect("record")
            .keep();
        let journal = Arc::new(Mutex::new(Vec::new()));
        let reader = Route::Stream {
            framing: Framing::of::<Watching, Watching>(&Watching {
                routes: Arc::new(Routes::default()),
                dropped_free: journal,
            }),
        };
        let opening = routes
            .record_subscription("jobs.dead", None, &reader)
            .expect("one envelope type");
        assert!(matches!(
            routes.route("jobs.dead").framing(),
            Framing::Service(_)
        ));
        drop(opening);
        assert!(matches!(routes.route("jobs.dead").framing(), Framing::Own));
    }

    /// Two values of one envelope type share a name. When the one recorded first fails to open,
    /// nobody reads its value, so the name is written with the value of the one that opened.
    #[test]
    fn a_failed_open_leaves_the_name_to_the_value_that_opened() {
        let routes = Routes::default();
        let valued = || {
            let envelope = Watching {
                routes: Arc::default(),
                dropped_free: Arc::default(),
            };
            Route::List {
                framing: Framing::of::<RustStream, Watching>(&envelope),
            }
        };
        let (failing, opening) = (valued(), valued());
        let failed = routes
            .record_subscription("jobs", Some("jobs.dead"), &failing)
            .expect("record");
        routes
            .record_subscription("jobs", Some("jobs.dead"), &opening)
            .expect("one envelope type")
            .keep();
        drop(failed);

        for name in ["jobs", "jobs.dead"] {
            let route = routes.route(name);
            let (Framing::Service(written), Framing::Service(opened)) =
                (route.framing(), opening.framing())
            else {
                panic!("`{name}` is written as a {route:?}");
            };
            assert!(Arc::ptr_eq(written, opened), "`{name}`");
        }
    }

    /// A service may open and drop subscriptions on one name for as long as it runs.
    #[test]
    fn subscriptions_opened_again_and_again_hold_one_route() {
        let routes = Routes::default();
        let overtaken = routes
            .record_subscription("jobs", None, &LIST)
            .expect("record");
        for _ in 0..3 {
            routes
                .record_subscription("jobs", None, &LIST)
                .expect("the same list")
                .keep();
        }
        overtaken.keep();
        let held = routes.table.read().expect("not poisoned")["jobs"]
            .read
            .len();
        assert_eq!(held, 1);
    }

    /// A subscription that fails to open lets go of the last value of its envelope, and the
    /// value's drop is the service's code: it runs with the table unlocked.
    #[test]
    fn an_envelope_is_dropped_outside_the_lock() {
        let routes = Arc::new(Routes::default());
        let dropped_free = Arc::new(Mutex::new(Vec::new()));
        let envelope = Watching {
            routes: Arc::clone(&routes),
            dropped_free: Arc::clone(&dropped_free),
        };
        let route = Route::List {
            framing: Framing::of::<RustStream, Watching>(&envelope),
        };
        let recorded = routes
            .record_subscription("jobs", None, &route)
            .expect("the name is free");
        drop((envelope, route));
        dropped_free.lock().expect("not poisoned").clear();

        drop(recorded);

        assert_eq!(*dropped_free.lock().expect("not poisoned"), [true]);
    }
}
