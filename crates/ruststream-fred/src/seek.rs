//! Repositioning a consumer group over the stream: [`EntryId`], [`RedisGroupPosition`], and the
//! [`RedisGroupSeeker`] handle behind the core `Seekable` capability.
//!
//! Redis Streams keep every entry until the stream is trimmed, so a consumer group can be moved
//! back over history or forward past a region. The move is `XGROUP SETID`, which rewrites the
//! group's cursor - and a group has one cursor, so the move applies to **every consumer of that
//! group**, not just the subscription that asked. The type names say `Group` for exactly that
//! reason; see [`RedisGroupSeeker`] for the full contract.

use std::fmt::{Display, Formatter};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fred::clients::Pool;
use fred::interfaces::StreamsInterface;
use ruststream::{AckError, Seeker};

use crate::connection::{Connection, pick};
use crate::error::RedisError;
use crate::hold::Hold;
use crate::redirect;

/// A Redis Streams entry id: the `<milliseconds>-<sequence>` pair the server assigns to every
/// entry.
///
/// Parsed on construction, so a value of this type is always a well-formed id and comparisons
/// order entries the way the stream does. The `<milliseconds>` half alone is accepted too
/// (`"1700000000000"` means `1700000000000-0`), matching what Redis accepts on the wire.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use std::time::{Duration, SystemTime, UNIX_EPOCH};
///
/// use ruststream_fred::stream::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Quote {
///     price: u64,
/// }
///
/// // The id's first half is the server clock at `XADD`, so a quote's age needs no field of its own.
/// #[subscriber(RedisStream::new("quotes").group("pricing"))]
/// async fn price(quote: &Quote, Ctx(id): Ctx<keys::EntryId>) -> HandlerOutcome {
///     let added = UNIX_EPOCH + Duration::from_millis(id.milliseconds());
///     let age = SystemTime::now().duration_since(added).unwrap_or_default();
///     if age > Duration::from_secs(5) {
///         tracing::warn!(%id, age_ms = age.as_millis(), "stale quote");
///         return HandlerOutcome::drop();
///     }
///     tracing::info!(quote.price, "quote");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         RedisBroker::standalone("redis://localhost:6379"),
///         |b| {
///             b.include(price)
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntryId {
    milliseconds: u64,
    sequence: u64,
}

impl EntryId {
    /// The lowest id the stream can express, below every real entry (Redis rejects `0-0` as an
    /// entry id, so nothing can sit at it).
    pub const ZERO: Self = Self::new(0, 0);

    /// Builds an id from its two halves.
    #[must_use]
    pub const fn new(milliseconds: u64, sequence: u64) -> Self {
        Self {
            milliseconds,
            sequence,
        }
    }

    /// The `<milliseconds>` half: the entry's server-side timestamp.
    #[must_use]
    pub const fn milliseconds(&self) -> u64 {
        self.milliseconds
    }

    /// The `<sequence>` half: the counter distinguishing entries added within one millisecond.
    #[must_use]
    pub const fn sequence(&self) -> u64 {
        self.sequence
    }

    /// The id immediately below this one, saturating at [`ZERO`](Self::ZERO).
    ///
    /// Sequence numbers are dense within a millisecond, so the predecessor of `<ms>-0` is
    /// `<ms - 1>-<u64::MAX>`. Used to turn "resume *at* this entry" into the exclusive cursor
    /// `XGROUP SETID` takes.
    #[must_use]
    pub const fn previous(&self) -> Self {
        match (self.milliseconds, self.sequence) {
            (0, 0) => Self::ZERO,
            (ms, 0) => Self::new(ms - 1, u64::MAX),
            (ms, seq) => Self::new(ms, seq - 1),
        }
    }
}

impl Display for EntryId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}-{}", self.milliseconds, self.sequence)
    }
}

impl FromStr for EntryId {
    type Err = RedisError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let invalid = || {
            RedisError::InvalidOptions(format!(
                "`{raw}` is not a redis stream entry id (expected `<milliseconds>-<sequence>`)"
            ))
        };
        let (ms, seq) = match raw.split_once('-') {
            Some((ms, seq)) => (ms, seq),
            // Redis accepts a bare `<ms>`, which means `<ms>-0`.
            None => (raw, "0"),
        };
        Ok(Self::new(
            ms.parse().map_err(|_| invalid())?,
            seq.parse().map_err(|_| invalid())?,
        ))
    }
}

/// Where a consumer group's cursor sits, for [`RedisGroupSeeker::seek`] and the
/// `start_at(..)` clause of `#[subscriber]`.
///
/// The cursor is **group-wide**: it belongs to the consumer group, not to one subscription, so
/// moving it moves it for every consumer reading that group.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use std::convert::Infallible;
/// use std::sync::Arc;
///
/// use ruststream_fred::EntryId;
/// use ruststream_fred::stream::prelude::*;
/// use serde::Deserialize;
/// use tokio::sync::Mutex;
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
///     // Set on the producer's resync marker: the last entry it still stands behind.
///     resync_after: Option<String>,
/// }
///
/// // Replays the whole retained stream into the `auditors` group on every start.
/// #[subscriber(
///     RedisStream::new("orders").group("auditors"),
///     start_at(RedisGroupPosition::beginning())
/// )]
/// async fn audit(order: &Order) -> HandlerOutcome {
///     tracing::info!(order.id, "audited");
///     HandlerOutcome::ack()
/// }
///
/// /// The last resync marker the workers acted on. The checkpoint lies before the marker, so
/// /// resuming there delivers the marker again.
/// #[derive(Debug, Clone, Default, FromRef)]
/// struct Resynced {
///     last_resync: Arc<Mutex<Option<EntryId>>>,
/// }
///
/// // On a resync marker the `workers` group resumes right after the named entry.
/// #[subscriber(RedisStream::new("orders").group("workers"))]
/// async fn work(
///     order: &Order,
///     Ctx(entry): Ctx<keys::EntryId>,
///     Ctx(seeker): Ctx<keys::SeekHandle>,
///     State(last_resync): State<Arc<Mutex<Option<EntryId>>>>,
/// ) -> HandlerOutcome {
///     let Some(checkpoint) = &order.resync_after else {
///         return HandlerOutcome::ack();
///     };
///     let Ok(after) = checkpoint.parse::<EntryId>() else {
///         return HandlerOutcome::drop();
///     };
///     let mut last = last_resync.lock().await;
///     if Some(entry) <= *last {
///         return HandlerOutcome::ack();
///     }
///     match seeker.seek(RedisGroupPosition::after(after)).await {
///         Ok(()) => {
///             *last = Some(entry);
///             HandlerOutcome::ack()
///         }
///         Err(_) => HandlerOutcome::retry(),
///     }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App<State = Resynced> {
///     RustStream::new(AppInfo::new("orders", "0.1.0"))
///         .on_startup(async move |()| Ok::<_, Infallible>(Resynced::default()))
///         .with_broker(RedisBroker::standalone("redis://localhost:6379"), |b| {
///             b.include(audit).include(work)
///         })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RedisGroupPosition {
    /// The oldest entry the stream still retains: the group replays everything it holds.
    Beginning,
    /// The tail: only entries added after the seek are delivered.
    End,
    /// The first entry *after* `id`. The cursor is exclusive, exactly like the id argument of
    /// `XGROUP SETID`, so the entry at `id` itself is not delivered again.
    After(EntryId),
}

impl RedisGroupPosition {
    /// The oldest retained entry. Constructor form of [`Beginning`](Self::Beginning).
    #[must_use]
    pub const fn beginning() -> Self {
        Self::Beginning
    }

    /// Only entries added from now on. Constructor form of [`End`](Self::End).
    #[must_use]
    pub const fn end() -> Self {
        Self::End
    }

    /// Resume with the entry following `id`. Constructor form of [`After`](Self::After).
    #[must_use]
    pub const fn after(id: EntryId) -> Self {
        Self::After(id)
    }

    /// The id `XGROUP SETID` takes for this position.
    fn as_xid(self) -> String {
        match self {
            Self::Beginning => EntryId::ZERO.to_string(),
            Self::End => "$".to_owned(),
            Self::After(id) => id.to_string(),
        }
    }
}

/// Moves a consumer group's cursor.
///
/// The handle behind the core `Seekable` capability, minted with
/// [`Seekable::seeker`](ruststream::Seekable::seeker) or read out of a delivery's context under
/// the [`SeekHandle`](crate::context::keys::SeekHandle) key - as a
/// `Ctx(seeker): Ctx<keys::SeekHandle>` handler parameter, or with
/// `ctx.context(keys::SeekHandle)`.
///
/// # A seek is group-wide
///
/// Redis keeps one cursor per consumer group, so `XGROUP SETID` moves the read position for
/// **every consumer of that group**, not only for the subscription this seeker came from. That is
/// unlike a partitioned log, where a seek is scoped to one consumer instance. Treat a seek as an
/// operation on the group: replaying a range replays it for the whole worker pool, and skipping
/// forward skips for all of them.
///
/// # What a seek does not do
///
/// * It does not clear the pending entries list. Entries already delivered and not acknowledged
///   stay pending and remain reachable through the reclaim path
///   ([`RedisStream::reclaim`](crate::RedisStream::reclaim)), whichever way the cursor moved.
/// * It does not cancel delayed retries. Copies already scheduled in a
///   [`DelayedRetry::DurableZset`](crate::DelayedRetry::DurableZset) queue are keyed by their due
///   time, not by the cursor, so they are appended to the stream when they fall due regardless of
///   where the group is reading. An entry a claiming or reclaiming subscription holds for a delay
///   stays pending until it falls due.
/// * It does not carry the native delivery count over. A replayed entry is read as a new
///   delivery, and Redis counts it from one again, so a `max_attempts` declaration at the mount
///   site that reads this count caps from the replay on; the framework retry-count header only
///   moves on an actual retry.
///
/// # Timing
///
/// The cursor changes as soon as `seek` returns, but a subscription parked in a blocking
/// `XREADGROUP` observes it only on its next read - within one
/// [`RedisStream::block`](crate::RedisStream::block) interval. Entries selected under the old
/// cursor are discarded rather than delivered, so a seek never yields a message from the position
/// it moved away from.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use std::convert::Infallible;
/// use std::sync::Arc;
///
/// use ruststream_fred::EntryId;
/// use ruststream_fred::stream::prelude::*;
/// use serde::Deserialize;
/// use tokio::sync::Mutex;
///
/// #[derive(Deserialize)]
/// struct Event {
///     kind: String,
/// }
///
/// /// The last `rebuild` event the projection acted on: the replay delivers it again.
/// #[derive(Debug, Clone, Default, FromRef)]
/// struct Rebuilt {
///     last_rebuild: Arc<Mutex<Option<EntryId>>>,
/// }
///
/// // A `rebuild` event makes the projection group read the whole retained stream again.
/// #[subscriber(RedisStream::new("events").group("projection"))]
/// async fn project(
///     event: &Event,
///     Ctx(entry): Ctx<keys::EntryId>,
///     Ctx(seeker): Ctx<keys::SeekHandle>,
///     State(last_rebuild): State<Arc<Mutex<Option<EntryId>>>>,
/// ) -> HandlerOutcome {
///     if event.kind != "rebuild" {
///         tracing::info!(event.kind, "projecting");
///         return HandlerOutcome::ack();
///     }
///     let mut last = last_rebuild.lock().await;
///     if Some(entry) <= *last {
///         return HandlerOutcome::ack();
///     }
///     match seeker.seek(RedisGroupPosition::beginning()).await {
///         Ok(()) => {
///             *last = Some(entry);
///             HandlerOutcome::ack()
///         }
///         Err(_) => HandlerOutcome::retry(),
///     }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App<State = Rebuilt> {
///     RustStream::new(AppInfo::new("projection", "0.1.0"))
///         .on_startup(async move |()| Ok::<_, Infallible>(Rebuilt::default()))
///         .with_broker(RedisBroker::standalone("redis://localhost:6379"), |b| {
///             b.include(project)
///         })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Clone)]
pub struct RedisGroupSeeker {
    /// Asked before a seek, which after the broker's shutdown refuses at once.
    connection: Arc<Connection>,
    /// The same pool, kept at hand for the delivery contexts that give it to a handler.
    pool: Pool,
    // `Arc<str>` rather than `String`: every delivery's context clones this handle, so the clone
    // has to stay allocation-free on the dispatch path.
    key: Arc<str>,
    group: Arc<str>,
    /// Shared with the subscription: bumped on every seek so entries selected under the old
    /// cursor are recognised as stale and dropped instead of delivered.
    generation: Arc<AtomicU64>,
    /// The held entries of a claiming subscription. It lives here so that a delivery reaches it
    /// through the handle it carries anyway.
    hold: Option<Arc<Hold>>,
}

impl std::fmt::Debug for RedisGroupSeeker {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisGroupSeeker")
            .field("key", &self.key)
            .field("group", &self.group)
            .finish_non_exhaustive()
    }
}

impl RedisGroupSeeker {
    pub(crate) fn new(
        connection: Arc<Connection>,
        key: impl Into<Arc<str>>,
        group: impl Into<Arc<str>>,
        generation: Arc<AtomicU64>,
    ) -> Self {
        Self {
            pool: connection.pool().clone(),
            connection,
            key: key.into(),
            group: group.into(),
            generation,
            hold: None,
        }
    }

    pub(crate) fn with_hold(mut self, hold: Option<Arc<Hold>>) -> Self {
        self.hold = hold;
        self
    }

    pub(crate) fn hold(&self) -> Option<&Arc<Hold>> {
        self.hold.as_ref().filter(|hold| !hold.refused())
    }

    /// The connection pool this handle issues its commands on.
    pub(crate) const fn pool(&self) -> &Pool {
        &self.pool
    }

    /// Refuses a settlement of one of this subscription's deliveries once the broker shut down.
    ///
    /// Asked through the seeker because every delivery already carries it: the check adds nothing
    /// to what a delivery holds.
    #[inline]
    pub(crate) fn ensure_open_to_settle(&self) -> Result<(), AckError> {
        self.connection.ensure_open_to_settle()
    }

    /// The stream key this handle repositions a group over.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The consumer group whose cursor this handle moves.
    ///
    /// The cursor belongs to the group, so this names everything a
    /// [`seek`](Seeker::seek) through this handle repositions.
    #[must_use]
    pub fn group(&self) -> &str {
        &self.group
    }
}

impl Seeker for RedisGroupSeeker {
    type Position = RedisGroupPosition;
    type Error = RedisError;

    /// Moves the group cursor with `XGROUP SETID`.
    ///
    /// # Errors
    ///
    /// Returns [`RedisError::Stream`] when the group or the stream does not exist, or the
    /// command fails, and [`RedisError::ShutDown`] once the broker was shut down.
    async fn seek(&self, to: RedisGroupPosition) -> Result<(), RedisError> {
        self.connection.ensure_open()?;
        let client = pick(&self.pool);
        redirect::once(|| {
            client.xgroup_setid::<(), _, _, _>(&*self.key, &*self.group, to.as_xid())
        })
        .await
        .map_err(RedisError::stream)?;
        // Bumped after the cursor moved, so a reader that observes the new generation is
        // guaranteed to read under the new cursor.
        self.generation.fetch_add(1, Ordering::Release);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entry_ids_parse_and_render() {
        let id: EntryId = "1700000000000-4".parse().expect("valid id");
        assert_eq!(id, EntryId::new(1_700_000_000_000, 4));
        assert_eq!(id.to_string(), "1700000000000-4");
        // A bare millisecond half means sequence zero, as on the wire.
        assert_eq!(
            "5".parse::<EntryId>().expect("valid id"),
            EntryId::new(5, 0)
        );
    }

    #[test]
    fn malformed_entry_ids_are_rejected() {
        for raw in ["", "-", "abc", "5-x", "5-6-7"] {
            assert!(
                raw.parse::<EntryId>().is_err(),
                "`{raw}` must not parse as an entry id"
            );
        }
    }

    // The predecessor is what turns a captured delivery into the exclusive cursor that redelivers
    // it, so the sequence and millisecond borrows must both be right.
    #[test]
    fn previous_walks_back_one_id() {
        assert_eq!(EntryId::new(5, 3).previous(), EntryId::new(5, 2));
        assert_eq!(EntryId::new(5, 0).previous(), EntryId::new(4, u64::MAX));
        assert_eq!(EntryId::ZERO.previous(), EntryId::ZERO);
        assert_eq!(EntryId::new(0, 1).previous(), EntryId::ZERO);
    }

    #[test]
    fn positions_map_to_setid_arguments() {
        assert_eq!(RedisGroupPosition::beginning().as_xid(), "0-0");
        assert_eq!(RedisGroupPosition::end().as_xid(), "$");
        assert_eq!(
            RedisGroupPosition::after(EntryId::new(7, 2)).as_xid(),
            "7-2"
        );
    }
}
