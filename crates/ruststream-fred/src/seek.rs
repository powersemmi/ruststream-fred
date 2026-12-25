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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard, PoisonError};

use fred::clients::Pool;
use fred::interfaces::StreamsInterface;
use fred::types::Value;
use ruststream::{AckError, Seeker};
use tokio::sync::{Mutex, Notify};
use tracing::warn;

use crate::connection::{Connection, pick};
use crate::error::RedisError;
use crate::hold::{Hold, refused_for_rights};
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
}

/// What a subscription's seeks leave behind for the reads beside them.
///
/// A read takes its entries from the cursor as it stands when the server runs it, which the client
/// cannot see. It can see whether a seek was under way at any moment between asking and hearing
/// back, so the count moves on both ends of every seek.
#[derive(Debug, Default)]
pub(crate) struct Seeks {
    /// Starts and ends of seeks: odd while one is under way.
    count: AtomicU64,
    /// Held by the seek under way, so that two take turns and the position kept is the one the
    /// server ended with. Seeks alone wait for it: it goes to the next waiter in line, which has
    /// to be polled.
    turn: Mutex<()>,
    /// The last move the server confirmed. The count that ends that seek moves under this lock.
    last: StdMutex<Option<Move>>,
    /// Wakes the streams that wait for a seek to end.
    over: Notify,
    /// Set once a seek was refused the read of the tail, which is said once.
    tail_refused: AtomicBool,
}

/// A move of the group the server confirmed.
#[derive(Debug, Clone, Copy)]
struct Move {
    /// The count that ended the seek.
    ended: u64,
    /// The cursor the group was moved to: entries after it are read from here on. `None` for a
    /// move to `$`, which names no id to compare with, and after a later seek ended unconfirmed,
    /// which may have moved the group from here.
    to: Option<EntryId>,
}

impl Seeks {
    #[inline]
    pub(crate) fn count(&self) -> u64 {
        self.count.load(Ordering::Acquire)
    }

    fn last(&self) -> StdMutexGuard<'_, Option<Move>> {
        // Held only to copy the move in or out, which cannot panic.
        self.last.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Judges what a read took, once no seek is under way.
    ///
    /// Cancel safe: nothing changes until it resolves, and a future left unpolled holds nothing.
    pub(crate) async fn judge(&self, read: &mut Selected) -> Stale {
        let (now, moved) = loop {
            // Taken before the count is looked at: a seek ending after the look still wakes it.
            let over = self.over.notified();
            {
                let last = self.last();
                let now = self.count();
                if now & 1 == 0 {
                    break (now, *last);
                }
            }
            over.await;
        };
        let stale = match moved {
            // A move that began after the server had answered: what was read lies under the
            // cursor the group left, and is read again if the new one is before it.
            Some(last) if last.ended > read.answered + (read.answered & 1) => Stale::All,
            // A move beside the read: the server may have run the read on either side of it.
            // Entries after the new position are delivered either way.
            // With no id to compare with, all of it is delivered.
            Some(last) if last.ended > read.asked => last.to.map_or(Stale::Nothing, Stale::Through),
            _ => Stale::Nothing,
        };
        *read = Selected::new(now, now);
        stale
    }

    /// Starts a seek's time under way, which ends when the guard is dropped: a seek that failed,
    /// or whose future was dropped, ends without a move and nothing is judged stale for it.
    fn begin(&self) -> UnderWay<'_> {
        self.count.fetch_add(1, Ordering::AcqRel);
        UnderWay {
            seeks: self,
            moved: None,
        }
    }
}

struct UnderWay<'a> {
    seeks: &'a Seeks,
    /// The move, once the server confirmed it.
    moved: Option<Move>,
}

impl UnderWay<'_> {
    /// Records the move the server confirmed.
    fn moved(mut self, to: Option<EntryId>) {
        self.moved = Some(Move {
            ended: self.seeks.count() + 1,
            to,
        });
    }
}

impl Drop for UnderWay<'_> {
    fn drop(&mut self) {
        let mut last = self.seeks.last();
        match (self.moved, last.as_mut()) {
            (Some(moved), _) => *last = Some(moved),
            // The command may have run without its answer: a read beside the move before it may
            // hold entries from a position nobody knows, so none of them is judged by that move.
            (None, Some(before)) => before.to = None,
            (None, None) => {}
        }
        // Ends the seek before the lock is let go: the move and its count are seen together.
        self.seeks.count.fetch_add(1, Ordering::Release);
        drop(last);
        self.seeks.over.notify_waiters();
    }
}

/// The counts a read was asked and answered at, which tell which seeks it ran beside.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Selected {
    asked: u64,
    answered: u64,
    /// The count these entries need no judgement under. None, for a read beside a seek.
    clear: Option<u64>,
}

impl Selected {
    pub(crate) fn new(asked: u64, answered: u64) -> Self {
        Self {
            asked,
            answered,
            clear: (asked == answered && answered & 1 == 0).then_some(answered),
        }
    }

    /// Whether what was read needs no judgement while the count is `now`.
    #[inline]
    pub(crate) fn is_clear_at(self, now: u64) -> bool {
        self.clear == Some(now)
    }
}

/// Which of a read's entries from the group's cursor a seek left behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stale {
    Nothing,
    /// Those at or before this id.
    Through(EntryId),
    All,
}

/// The newest entry of a stream as `XREVRANGE` answers it. Its fields stay undecoded: another
/// program may have written them, and only the id is asked for.
type Tail = Vec<(String, Value)>;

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
/// * A seek forward leaves pending what was read and then stepped over. A
///   [`claiming`](crate::RedisStream::claiming) or [`reclaim`](crate::RedisStream::reclaim)
///   subscription claims those entries after `min_idle`; one reading new entries never takes
///   them.
/// * It does not carry the native delivery count over. A replayed entry is read as a new
///   delivery, and Redis counts it from one again, so a `max_attempts` declaration at the mount
///   site that reads this count caps from the replay on; the framework retry-count header only
///   moves on an actual retry.
///
/// # Timing
///
/// `seek` returns once Redis moved the cursor. A subscription parked in a blocking `XREADGROUP`
/// observes it with the next entry added, or within one
/// [`RedisStream::block`](crate::RedisStream::block) interval. What the subscription had read and
/// not yet delivered when the seek began is discarded.
///
/// A read in flight during the seek delivers the entries that lie after the new position, because
/// Redis may have run it on either side of the move. A seek back can therefore deliver them twice,
/// and ahead of the replayed ones. Entries claimed from the pending list are delivered wherever
/// the cursor moved.
///
/// Seeks on one subscription take turns, and its deliveries wait for the one under way before
/// they are judged.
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
    /// Shared with the subscription, whose reads are judged against the seeks made here.
    seeks: Arc<Seeks>,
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
        seeks: Arc<Seeks>,
    ) -> Self {
        Self {
            pool: connection.pool().clone(),
            connection,
            key: key.into(),
            group: group.into(),
            seeks,
            hold: None,
        }
    }

    pub(crate) fn with_hold(mut self, hold: Option<Arc<Hold>>) -> Self {
        self.hold = hold;
        self
    }

    pub(crate) fn seeks(&self) -> &Seeks {
        &self.seeks
    }

    /// The id the group's cursor takes for `to`. The tail is read before the move, so that an
    /// entry can be compared with it: one added in between lies after it and is delivered.
    /// `None` when the user may not read the tail: the group then moves to `$`.
    async fn resolve(&self, to: RedisGroupPosition) -> Result<Option<EntryId>, RedisError> {
        match to {
            RedisGroupPosition::Beginning => Ok(Some(EntryId::ZERO)),
            RedisGroupPosition::After(id) => Ok(Some(id)),
            RedisGroupPosition::End => {
                let client = pick(&self.pool);
                let tail: Result<Tail, _> =
                    redirect::once(|| client.xrevrange(&*self.key, "+", "-", Some(1))).await;
                match tail {
                    Ok(tail) => tail
                        .first()
                        .map_or(Ok(EntryId::ZERO), |(id, _)| id.parse())
                        .map(Some),
                    Err(error) if refused_for_rights(&error) => {
                        if !self.seeks.tail_refused.swap(true, Ordering::Relaxed) {
                            warn!(
                                stream = %self.key,
                                group = %self.group,
                                %error,
                                "the user may not run XREVRANGE: a seek to the end moves the \
                                 group to `$`, and a read beside it is delivered whole"
                            );
                        }
                        Ok(None)
                    }
                    Err(error) => Err(RedisError::stream(error)),
                }
            }
        }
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

    /// Moves the group cursor with `XGROUP SETID`. For [`RedisGroupPosition::End`] the newest
    /// entry's id is read first with `XREVRANGE`, so an entry added between the two commands is
    /// delivered. A user without the right to `XREVRANGE` seeks to `$` instead, and a read in
    /// flight is then delivered whole, entries from before the end included.
    ///
    /// # Cancel safety
    ///
    /// A dropped future discards nothing the subscription holds. The command it sent may still
    /// move the cursor.
    ///
    /// # Errors
    ///
    /// Returns [`RedisError::Stream`] when the group or the stream does not exist, or the
    /// command fails, and [`RedisError::ShutDown`] once the broker was shut down.
    async fn seek(&self, to: RedisGroupPosition) -> Result<(), RedisError> {
        self.connection.ensure_open()?;
        let _turn = self.seeks.turn.lock().await;
        // Asked again after each wait: a command sent after the shutdown is never answered.
        self.connection.ensure_open()?;
        let to = self.resolve(to).await?;
        self.connection.ensure_open()?;
        let under_way = self.seeks.begin();
        let client = pick(&self.pool);
        let id = to.map_or_else(|| "$".to_owned(), |id| id.to_string());
        redirect::once(|| {
            client.xgroup_setid::<(), _, _, _>(&*self.key, &*self.group, id.as_str())
        })
        .await
        .map_err(RedisError::stream)?;
        under_way.moved(to);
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

    fn id(n: u64) -> EntryId {
        EntryId::new(n, 0)
    }

    /// Moves the group to `to` as a seek does once the server answered.
    async fn moved(seeks: &Seeks, to: EntryId) {
        let _turn = seeks.turn.lock().await;
        seeks.begin().moved(Some(to));
    }

    #[tokio::test]
    async fn a_read_answered_before_a_move_is_stale() {
        let seeks = Seeks::default();
        let mut read = Selected::new(seeks.count(), seeks.count());
        moved(&seeks, id(0)).await;
        assert!(!read.is_clear_at(seeks.count()));
        assert_eq!(seeks.judge(&mut read).await, Stale::All);
        assert!(read.is_clear_at(seeks.count()));
    }

    #[tokio::test]
    async fn a_read_beside_a_move_keeps_what_lies_after_it() {
        let seeks = Seeks::default();
        // Asked before the move and answered after it.
        let asked = seeks.count();
        moved(&seeks, id(5)).await;
        let mut read = Selected::new(asked, seeks.count());
        assert_eq!(seeks.judge(&mut read).await, Stale::Through(id(5)));
        // A later move drops what is left of it.
        moved(&seeks, id(9)).await;
        assert_eq!(seeks.judge(&mut read).await, Stale::All);
    }

    #[tokio::test]
    async fn the_last_of_the_moves_beside_a_read_counts() {
        let seeks = Seeks::default();
        let asked = seeks.count();
        moved(&seeks, id(100)).await;
        moved(&seeks, id(1)).await;
        let mut read = Selected::new(asked, seeks.count());
        assert_eq!(seeks.judge(&mut read).await, Stale::Through(id(1)));
    }

    #[tokio::test]
    async fn a_move_to_an_unknown_position_keeps_a_read_beside_it_whole() {
        let seeks = Seeks::default();
        let asked = seeks.count();
        let mut before = Selected::new(asked, asked);
        seeks.begin().moved(None);
        let mut beside = Selected::new(asked, seeks.count());
        assert_eq!(seeks.judge(&mut before).await, Stale::All);
        assert_eq!(seeks.judge(&mut beside).await, Stale::Nothing);
    }

    #[tokio::test]
    async fn a_seek_that_ends_unconfirmed_leaves_the_move_before_it_unknown() {
        let seeks = Seeks::default();
        let asked = seeks.count();
        let mut before = Selected::new(asked, asked);
        moved(&seeks, id(5)).await;
        drop(seeks.begin());
        let mut beside = Selected::new(asked, seeks.count());
        assert_eq!(seeks.judge(&mut beside).await, Stale::Nothing);
        assert_eq!(seeks.judge(&mut before).await, Stale::All);
    }

    #[tokio::test]
    async fn a_seek_that_ends_without_a_move_leaves_a_read_whole() {
        let seeks = Seeks::default();
        let mut before = Selected::new(seeks.count(), seeks.count());
        let under_way = seeks.begin();
        let mut beside = Selected::new(0, seeks.count());
        drop(under_way);
        assert_eq!(seeks.judge(&mut before).await, Stale::Nothing);
        assert_eq!(seeks.judge(&mut beside).await, Stale::Nothing);
    }
}
