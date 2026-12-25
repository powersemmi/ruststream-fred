//! Redis Streams subscriber driving `XREADGROUP` (the fresh tail, or claim-and-read on Redis 8.4
//! and later) or `XAUTOCLAIM` (reclaim).

use std::collections::{HashMap, VecDeque};
use std::fmt::{Debug, Formatter};
use std::mem;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fred::clients::Client;
use fred::error::Error as FredError;
use fred::interfaces::{ClientLike, StreamsInterface};
use fred::types::streams::XReadValue;
use fred::types::{CustomCommand, Value};
use futures::Stream;
use futures::stream::unfold;
use ruststream::{BatchStream, BatchSubscriber, Seekable, Subscriber};
use tracing::warn;

use crate::batch::{Member, ReadBatches};
use crate::broker::ensure_group;
use crate::claim::{self, ClaimedEntry};
use crate::connection::{Connection, ReadConnection, pick};
use crate::delay::DelayConfig;
use crate::envelope::{EntryBody, Envelope, Meta, RustStream};
use crate::hold::{Hold, HoldGuard};
use crate::loopback::Tap;
use crate::message::RedisMessage;
use crate::pipeline::{Round, RoundMessage, StreamForm, Window};
use crate::read_pause::ReadPause;
use crate::redirect;
use crate::seek::{EntryId, RedisGroupSeeker};
use crate::{error::RedisError, stream::ReadMode};

/// One decoded stream entry: its id, its field map, and the server's delivery count where the read
/// mode reports one.
///
/// The count reaches the delivery as a value rather than only as a header, because the runtime
/// reads it to apply the registration's `max_attempts` declaration.
struct Entry {
    id: String,
    fields: HashMap<String, Vec<u8>>,
    /// Deliveries of this entry counting this one, on the two modes that claim. `None` on the
    /// fresh tail, which claims nothing.
    delivered: Option<u64>,
    /// What a claim reported about the entry, which reaches a handler as headers.
    meta: Option<Meta>,
}

/// `XREADGROUP` reply shape parsed as nested arrays rather than maps: the RESP2 reply is an array of
/// `[key, [[id, [field, value, ...]], ...]]`, which does not convert to fred's map-based
/// `XReadResponse` (the outer array is not a flat key/value list). Pairing into tuples does work, so
/// we collect the entry fields into a map ourselves.
type RawStreams = Vec<(String, Vec<(String, Vec<(String, Vec<u8>)>)>)>;

/// Cursor a fresh reclaim scan starts from (the whole pending list).
const RECLAIM_START: &str = "0-0";

/// The command the claiming mode sends. It goes out as a custom command because `CLAIM` changes
/// the reply shape, which the typed `xreadgroup` of `fred` cannot parse.
const XREADGROUP: &str = "XREADGROUP";

/// `COUNT` for a read on the single-message path, where the framework names no batch size: a read
/// that fetched one entry per round trip would spend a round trip per message, so the loop
/// prefetches and drains the buffer between reads. Batches take their own `COUNT` from the size the
/// mount site asked for instead.
pub(crate) const PREFETCH: u64 = 64;

/// How many pending entries one `XPENDING` of a reclaim lists.
const PENDING_PAGE: usize = 128;

/// Where a group the server lost starts again: the first entry of the stream.
const RECREATED_GROUP_START: &str = "0";

/// Whether the server refused a read because the group (or its stream) no longer exists.
fn lost_group(err: &RedisError) -> bool {
    matches!(err, RedisError::Stream(source)
        if source
            .downcast_ref::<FredError>()
            .is_some_and(|err| err.details().starts_with("NOGROUP")))
}

fn duration_to_millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// A Redis Streams subscription bound to a consumer group.
///
/// Constructed by [`crate::ConnectedRedisBroker::subscribe`] from a [`crate::RedisStream`]
/// descriptor. The read mode (fresh tail, reclaim, or claim-and-read) is fixed at construction.
pub struct RedisSubscriber<Env = RustStream> {
    connection: Arc<Connection>,
    /// The connection every read goes out on, apart from the pool: a blocking read holds its
    /// connection until it returns.
    reader: ReadConnection,
    key: String,
    group: String,
    consumer: String,
    block: Duration,
    mode: ReadMode,
    /// Set when the subscription opted into a durable ZSET delay queue; drives native `nack_after`
    /// on each delivery and the due-entry sweep on each fetch.
    delay: Option<DelayConfig>,
    /// The held entries of a claiming or reclaiming subscription, ended with it.
    hold: Option<HoldGuard>,
    /// Reclaim cursor; advances across `XAUTOCLAIM` calls, unused in fresh mode.
    cursor: String,
    /// Set when a held entry fell due behind the cursor: the scan runs to its end and starts over
    /// without a pause.
    rescan: bool,
    /// Entries fetched but not yet yielded.
    buffer: VecDeque<Entry>,
    /// The wait before the next read while reads fail.
    pause: ReadPause,
    /// Bumped by every [`RedisGroupSeeker`] minted off this subscription. Shared, because a seek
    /// can land while this subscriber is parked in a blocking read.
    generation: Arc<AtomicU64>,
    /// The generation the buffered entries were selected under. A mismatch means a seek moved the
    /// cursor after they were chosen, so they belong to the position the group left.
    buffer_generation: u64,
    /// Minted once, when the subscription opens, and handed to every delivery so its context can
    /// carry the handle without building one per message.
    seeker: Arc<RedisGroupSeeker>,
    /// The subscription's registration with the in-process server; empty on a real connection.
    tap: Tap,
    /// What each entry is read through, and what the delay queue's sweep writes back.
    envelope: Env,
}

impl<Env> Debug for RedisSubscriber<Env> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisSubscriber")
            .field("key", &self.key)
            .field("group", &self.group)
            .field("consumer", &self.consumer)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl<Env: Envelope> RedisSubscriber<Env> {
    #[allow(
        clippy::too_many_arguments,
        reason = "internal constructor mirroring the descriptor"
    )]
    pub(crate) fn new(
        connection: Arc<Connection>,
        reader: ReadConnection,
        key: String,
        group: String,
        consumer: String,
        block: Duration,
        mode: ReadMode,
        delay: Option<DelayConfig>,
        hold: Option<Arc<Hold>>,
        tap: Tap,
        envelope: Env,
    ) -> Self {
        let generation = Arc::new(AtomicU64::new(0));
        let seeker = Arc::new(
            RedisGroupSeeker::new(
                Arc::clone(&connection),
                key.as_str(),
                group.as_str(),
                Arc::clone(&generation),
            )
            .with_hold(hold.clone()),
        );
        Self {
            connection,
            reader,
            key,
            group,
            consumer,
            block,
            mode,
            delay,
            hold: hold.map(HoldGuard),
            cursor: RECLAIM_START.to_owned(),
            rescan: false,
            buffer: VecDeque::new(),
            pause: ReadPause::default(),
            generation,
            buffer_generation: 0,
            seeker,
            tap,
            envelope,
        }
    }

    /// Builds the delivery for one fetched entry.
    ///
    /// # Errors
    ///
    /// Returns [`RedisError::Stream`] when the server sent an id that is not a well-formed
    /// `<milliseconds>-<sequence>` pair, which would leave the delivery unable to report its
    /// position.
    fn message(&self, entry: Entry) -> Result<RedisMessage<Env>, RedisError> {
        let id = entry.id;
        let parsed: EntryId = id.parse()?;
        let body = EntryBody::open(self.envelope.clone(), entry.fields, entry.meta);
        Ok(RedisMessage::new(
            self.connection.pool().clone(),
            self.key.clone(),
            self.group.clone(),
            id,
            parsed,
            body,
            self.delay.clone(),
            entry.delivered,
            Arc::clone(&self.seeker),
            self.mode.requeue(),
            self.tap.delivered(),
        ))
    }

    /// Drops entries selected before a seek moved the group cursor: they belong to the position
    /// the group left, so delivering them would contradict the reposition. Returns how many it
    /// dropped.
    fn discard_stale(&mut self) -> usize {
        let current = self.generation.load(Ordering::Acquire);
        if self.buffer_generation == current {
            return 0;
        }
        let dropped = self.buffer.len();
        self.buffer.clear();
        self.buffer_generation = current;
        #[cfg(feature = "testing")]
        self.tap.discard(dropped);
        dropped
    }

    /// The stream key this subscription reads.
    pub(crate) fn key(&self) -> &str {
        &self.key
    }

    /// The settle side of this subscription inside a window.
    pub(crate) fn round_form(&self) -> StreamForm<Env> {
        StreamForm::new(
            self.key.as_str(),
            self.group.as_str(),
            self.delay.clone(),
            self.mode.requeue(),
            self.hold.as_ref().map(|HoldGuard(hold)| Arc::clone(hold)),
        )
    }

    /// The window's client: a connection of the pool, where no read blocks.
    pub(crate) fn round_client(&self) -> Client {
        pick(self.connection.pool()).clone()
    }

    /// Yields one delivery per entry, each with a slot in `window`, and reports a failed flush of
    /// the window once.
    pub(crate) fn round_stream<'a>(
        &'a mut self,
        window: &'a Arc<Window<StreamForm<Env>>>,
    ) -> impl Stream<Item = Result<RoundMessage<StreamForm<Env>>, RedisError>> + Send + 'a {
        unfold(self, move |s| async move {
            loop {
                if let Some(failure) = window.take_failure() {
                    return Some((Err(failure), s));
                }
                window.discarded(s.discard_stale());
                if let Some(entry) = s.buffer.pop_front() {
                    let delivery = match s.message(entry) {
                        Ok(delivery) => delivery,
                        Err(err) => {
                            window.discarded(1);
                            return Some((Err(err), s));
                        }
                    };
                    let round = window.open();
                    return Some((
                        Ok(RoundMessage::new(delivery, Arc::clone(window), round)),
                        s,
                    ));
                }
                if let Err(err) = s.fetch(PREFETCH).await {
                    return Some((Err(err), s));
                }
                window.fetched(s.buffer.len());
            }
        })
    }

    /// Fetches up to `count` entries into the buffer. A read that timed out with nothing pending
    /// leaves the buffer empty (the caller loops and reads again), and so does a read that failed
    /// as the one before it did: see [`ReadPause`].
    async fn fetch(&mut self, count: u64) -> Result<(), RedisError> {
        self.pause.wait(&self.connection).await;
        let read = self.read(count).await;
        self.pause.note(&self.key, read)
    }

    /// One read, with what goes with it.
    async fn read(&mut self, count: u64) -> Result<(), RedisError> {
        // In process the read below cannot block, so the wait it would hold open is taken here,
        // before the sweep, which then finds what came due while it waited.
        #[cfg(feature = "testing")]
        self.tap.readable().await;
        // The read connection is the subscription's own, so the broker's shutdown does not close
        // it: a read after the shutdown refuses here instead of delivering past it.
        self.connection.ensure_open()?;
        // Replay any due delayed-retry entries before reading, so they re-enter the stream and get
        // delivered through the normal read path. Granularity is the read block interval.
        if let Some(cfg) = &self.delay {
            cfg.sweep_due(self.connection.pool(), &self.key, &self.envelope)
                .await?;
        }
        // Captured before the read, not after: a blocking read selects its entries against the
        // cursor as it stood when the read started, so a seek that lands mid-read invalidates
        // whatever comes back.
        let selected_at = self.generation.load(Ordering::Acquire);
        let read = match self.mode.clone() {
            ReadMode::Fresh => self.fetch_fresh(count).await,
            ReadMode::Reclaim { min_idle } => self.fetch_reclaim(min_idle, count).await,
            ReadMode::Claiming { min_idle } => self.fetch_claiming(min_idle, count).await,
        };
        let entries = match read {
            Ok(entries) => entries,
            Err(err) if lost_group(&err) => return self.recreate_group().await,
            Err(err) => return Err(err),
        };
        // Before the seek check: an entry dropped there was delivered to this consumer all the same.
        if let Some(HoldGuard(hold)) = &self.hold {
            hold.delivered(entries.iter().map(|entry| entry.id.as_str()))
                .await;
        }
        if selected_at != self.generation.load(Ordering::Acquire) {
            // A seek overtook this read; drop its entries and let the caller read again.
            #[cfg(feature = "testing")]
            self.tap.discard(entries.len());
            return Ok(());
        }
        self.buffer_generation = selected_at;
        self.buffer.extend(entries);
        Ok(())
    }

    /// Creates the group again after the server lost it, and reads it from the start of the
    /// stream.
    ///
    /// A server that keeps no data comes back from a restart without the stream and its groups,
    /// and every read after that is refused. Everything the stream holds by now was added after
    /// the loss, so reading from the start delivers it all and nothing published in between is
    /// skipped. The reclaim cursor starts over with the group.
    #[cold]
    async fn recreate_group(&mut self) -> Result<(), RedisError> {
        warn!(
            subscription = self.key.as_str(),
            group = self.group.as_str(),
            "the Redis server lost this stream's consumer group, as after a restart that kept no \
             data; creating it again and reading the stream from its start"
        );
        ensure_group(
            self.connection.pool(),
            &self.key,
            &self.group,
            RECREATED_GROUP_START,
        )
        .await?;
        RECLAIM_START.clone_into(&mut self.cursor);
        Ok(())
    }

    async fn fetch_fresh(&self, count: u64) -> Result<Vec<Entry>, RedisError> {
        let client = self.reader.client();
        let resp: RawStreams = redirect::once(|| {
            client.xreadgroup(
                self.group.as_str(),
                self.consumer.as_str(),
                Some(count),
                Some(duration_to_millis(self.block)),
                false,
                self.key.as_str(),
                ">",
            )
        })
        .await
        .map_err(RedisError::stream)?;
        let entries = resp
            .into_iter()
            .find(|(key, _)| key == &self.key)
            .map(|(_, entries)| entries)
            .unwrap_or_default();
        Ok(entries
            .into_iter()
            .map(|(id, fields)| Entry {
                id,
                fields: fields.into_iter().collect(),
                delivered: None,
                meta: None,
            })
            .collect())
    }

    /// One `XREADGROUP GROUP g c COUNT n BLOCK ms CLAIM min-idle STREAMS key >`: the group's
    /// entries idle at least `min_idle` first, longest idle first, then fresh ones up to the
    /// remaining `COUNT`. The read blocks on both a new entry and an entry ageing past the
    /// threshold.
    ///
    /// It goes out as a custom command because `CLAIM` makes every entry `[id, fields, idle-ms,
    /// delivery-count]`, which the typed `xreadgroup` of `fred` parses as a two-element entry and
    /// rejects. The two extra fields become the headers the reclaim path already writes, so a
    /// handler reads them the same way on either mode.
    async fn fetch_claiming(
        &self,
        min_idle: Duration,
        count: u64,
    ) -> Result<Vec<Entry>, RedisError> {
        // The key is hashed into the command's cluster slot: it is not the first argument, so the
        // default "hash the first key" policy would route the read by the group name.
        // Every argument goes as a string, which is what a Redis command is on the wire. The
        // client takes them with the command, so a repeat builds its own.
        // A held entry is read when it is due, not when a long block happens to end.
        let (block, reading) = match &self.hold {
            Some(HoldGuard(hold)) => {
                let (block, reading) = hold.begin_read(self.block);
                (block, Some(reading))
            }
            None => (self.block, None),
        };
        let args = || -> Vec<Value> {
            [
                "GROUP",
                self.group.as_str(),
                self.consumer.as_str(),
                "COUNT",
                &count.to_string(),
                "BLOCK",
                &duration_to_millis(block).to_string(),
                "CLAIM",
                &duration_to_millis(min_idle).to_string(),
                "STREAMS",
                self.key.as_str(),
                ">",
            ]
            .into_iter()
            .map(Value::from)
            .collect()
        };

        let client = self.reader.client();
        let frame = redirect::once(|| {
            // The key is hashed into the command's cluster slot: it is not the first argument, so
            // the default "hash the first key" policy would route the read by the group name.
            let command = CustomCommand::new_static(XREADGROUP, self.key.as_str(), true);
            client.custom_raw(command, args())
        })
        .await;
        drop(reading);
        let frame = frame.map_err(RedisError::stream)?;
        let claimed = claim::decode_reply(&frame, &self.key)?;
        Ok(Self::annotate_claimed(claimed))
    }

    /// Hands each claimed entry its two counters: as headers a handler can read, and as the
    /// delivery count the runtime caps on.
    ///
    /// Unlike the reclaim path this needs no round trip of its own: `CLAIM` reports both counters
    /// with the entry. It reports them as of the delivery before this one, so the count this
    /// delivery makes is added on, which is where the reclaim path's `XPENDING` value already
    /// stands - the two modes then cap at the same attempt.
    fn annotate_claimed(claimed: Vec<ClaimedEntry>) -> Vec<Entry> {
        claimed
            .into_iter()
            .map(|entry| Entry {
                id: entry.id,
                fields: entry.fields,
                delivered: Some(entry.delivery_count + 1),
                meta: Some(Meta {
                    delivery_count: entry.delivery_count,
                    idle_ms: entry.idle_ms,
                }),
            })
            .collect()
    }

    async fn fetch_reclaim(
        &mut self,
        min_idle: Duration,
        count: u64,
    ) -> Result<Vec<Entry>, RedisError> {
        // An entry that fell due may be behind the cursor. The scan still runs to its end first:
        // started over at once, entries retried again and again would keep it from those after them.
        if self
            .hold
            .as_ref()
            .is_some_and(|HoldGuard(hold)| hold.take_due())
        {
            self.rescan |= self.cursor != RECLAIM_START;
        }
        let client = self.reader.client();
        let (cursor, entries): (String, Vec<XReadValue<String, String, Vec<u8>>>) =
            redirect::once(|| {
                client.xautoclaim_values(
                    self.key.as_str(),
                    self.group.as_str(),
                    self.consumer.as_str(),
                    duration_to_millis(min_idle),
                    self.cursor.as_str(),
                    Some(count),
                    false,
                )
            })
            .await
            .map_err(RedisError::stream)?;
        self.cursor = cursor;
        let ended = self.cursor == RECLAIM_START;
        let rescan = ended && mem::take(&mut self.rescan);
        // Nothing left to reclaim this pass: avoid a hot loop until more entries go stale.
        if entries.is_empty() {
            // In process the next fetch waits until an entry goes stale instead.
            #[cfg(feature = "testing")]
            if self.tap.in_process() {
                return Ok(Vec::new());
            }
            match &self.hold {
                // Held entries stay pending, so the pending list is scanned to its end before the
                // pause: a due one may be many pages away.
                Some(_) if !ended || rescan => {}
                Some(HoldGuard(hold)) => hold.pause(self.block).await,
                None => tokio::time::sleep(self.block).await,
            }
            return Ok(Vec::new());
        }
        self.enrich_reclaimed(entries).await
    }

    /// Annotates reclaimed entries with their native delivery count and idle time.
    ///
    /// `XAUTOCLAIM` does not report either, so this costs an `XPENDING` per read that found
    /// something - not per entry. It is what the mode answers `redelivery_count` with, which is
    /// how a `max_attempts` declaration at the mount site reaches a reclaimed delivery.
    async fn enrich_reclaimed(
        &self,
        entries: Vec<XReadValue<String, String, Vec<u8>>>,
    ) -> Result<Vec<Entry>, RedisError> {
        // `XAUTOCLAIM` answers in the order of the ids.
        let (Some((first, _)), Some((last, _))) = (entries.first(), entries.last()) else {
            return Ok(Vec::new());
        };
        let meta = self.pending_meta(first, last).await?;
        let mut out = Vec::with_capacity(entries.len());
        for (id, fields) in entries {
            let (idle, count) = meta.get(&id).copied().unwrap_or((0, 0));
            out.push(Entry {
                id,
                fields,
                delivered: Some(count),
                meta: Some(Meta {
                    delivery_count: count,
                    idle_ms: idle,
                }),
            });
        }
        Ok(out)
    }

    /// Maps each of this consumer's pending entry IDs from `first` to `last` to its
    /// `(idle_ms, delivery_count)` via extended `XPENDING`, which - unlike `XAUTOCLAIM` - reports
    /// the native delivery count.
    ///
    /// The range leaves out the entries in flight before `first`. Those between the two ends are
    /// listed with the claimed ones, so a full page is followed by the next.
    async fn pending_meta(
        &self,
        first: &str,
        last: &str,
    ) -> Result<HashMap<String, (u64, u64)>, RedisError> {
        let page = u64::try_from(PENDING_PAGE).unwrap_or(u64::MAX);
        let client = self.reader.client();
        let mut meta = HashMap::new();
        let mut start = first.to_owned();
        loop {
            let rows: Vec<(String, String, u64, u64)> = redirect::once(|| {
                client.xpending(
                    self.key.as_str(),
                    self.group.as_str(),
                    (0_u64, start.as_str(), last, page, self.consumer.as_str()),
                )
            })
            .await
            .map_err(RedisError::stream)?;
            let next = rows
                .last()
                .filter(|(id, ..)| rows.len() >= PENDING_PAGE && id != last)
                .map(|(id, ..)| format!("({id}"));
            meta.extend(
                rows.into_iter()
                    .map(|(id, _consumer, idle, count)| (id, (idle, count))),
            );
            let Some(next) = next else {
                return Ok(meta);
            };
            start = next;
        }
    }
}

impl<Env: Envelope> RedisSubscriber<Env> {
    /// Yields one batch per read, native all the way down as the batches without a window are:
    /// `size` is the read's `COUNT`, and the batch shares one slot of `window`, so what the batch
    /// handler queued commits with the settles of every entry.
    pub(crate) fn round_batches<'a>(
        &'a mut self,
        window: &'a Arc<Window<StreamForm<Env>>>,
        size: NonZeroUsize,
    ) -> impl BatchStream<Vec<RoundMessage<StreamForm<Env>>>, Error = RedisError> + Send + 'a {
        let count = u64::try_from(size.get()).unwrap_or(u64::MAX);
        window.fill_at(size.get());
        let state = (self, 0_usize, None::<Round>);
        ReadBatches::new(unfold(state, move |(s, mut left, mut round)| async move {
            loop {
                if left > 0
                    && let (Some(entry), Some(open)) = (s.buffer.pop_front(), round.as_ref())
                {
                    left -= 1;
                    let member = s.message(entry).map(|delivery| {
                        Member::new(
                            RoundMessage::new(delivery, Arc::clone(window), open.clone()),
                            left,
                        )
                    });
                    if member.is_err() {
                        // The rest of a read that failed goes with it, as it always did: the
                        // entries stay pending and the claiming modes pick them up again.
                        s.buffer.drain(..left.min(s.buffer.len()));
                        left = 0;
                    }
                    return Some((member, (s, left, round)));
                }
                if let Some(failure) = window.take_failure() {
                    return Some((Err(failure), (s, 0, None)));
                }
                window.discarded(s.discard_stale());
                if !s.buffer.is_empty() {
                    // The read already capped itself at `count`; the cap here is what keeps a batch
                    // within `size` when a re-entered subscription asks for a smaller one than the
                    // buffered read used.
                    left = size.get().min(s.buffer.len());
                    let members = u32::try_from(left).unwrap_or(u32::MAX);
                    round = Some(window.open_batch(members));
                    continue;
                }
                if let Err(err) = s.fetch(count).await {
                    return Some((Err(err), (s, 0, None)));
                }
                window.fetched(s.buffer.len());
            }
        }))
    }
}

impl<Env: Envelope> Subscriber for RedisSubscriber<Env> {
    type Message = RedisMessage<Env>;
    type Error = RedisError;

    /// Yields one message per entry, refilling from Redis when the local buffer drains.
    ///
    /// # Cancel safety
    ///
    /// Dropping the returned stream between items is safe. Dropping it while a read is in flight
    /// drops the read future; entries already delivered to this consumer but not yet acked stay in
    /// the group's pending list, where the reclaim and claiming modes pick them up again.
    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + Send + '_ {
        unfold(self, |s| async move {
            loop {
                let _ = s.discard_stale();
                if let Some(entry) = s.buffer.pop_front() {
                    return Some((s.message(entry), s));
                }
                // An empty fetch (a blocking read that timed out) just loops and reads again.
                if let Err(err) = s.fetch(PREFETCH).await {
                    return Some((Err(err), s));
                }
            }
        })
    }
}

/// Repositioning the subscription moves its consumer group's cursor, which is shared by every
/// consumer of that group; see [`RedisGroupSeeker`] for the full contract.
impl<Env: Envelope> Seekable for RedisSubscriber<Env> {
    type Seeker = RedisGroupSeeker;

    fn seeker(&self) -> RedisGroupSeeker {
        (*self.seeker).clone()
    }
}

impl<Env: Envelope> BatchSubscriber for RedisSubscriber<Env> {
    type Batch = Vec<RedisMessage<Env>>;

    /// Yields one batch per non-empty read, native all the way down: `size` is the `COUNT` of the
    /// `XREADGROUP` (or `XAUTOCLAIM`) that fetches it, so the server never sends more than the
    /// batch holds. Never yields an empty batch.
    ///
    /// # Cancel safety
    ///
    /// Same as [`Subscriber::stream`]: dropping the stream mid-read leaves fetched-but-unacked
    /// entries in the pending list.
    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<Self::Batch, Error = Self::Error> + Send + '_ {
        let count = u64::try_from(size.get()).unwrap_or(u64::MAX);
        ReadBatches::new(unfold((self, 0_usize), move |(s, mut left)| async move {
            loop {
                if left > 0
                    && let Some(entry) = s.buffer.pop_front()
                {
                    left -= 1;
                    let member = s.message(entry).map(|delivery| Member::new(delivery, left));
                    if member.is_err() {
                        // The rest of a read that failed goes with it, as it always did: the
                        // entries stay pending and the claiming modes pick them up again.
                        s.buffer.drain(..left.min(s.buffer.len()));
                        left = 0;
                    }
                    return Some((member, (s, left)));
                }
                let _ = s.discard_stale();
                if !s.buffer.is_empty() {
                    // The read already capped itself at `count`; the cap here is what keeps a batch
                    // within `size` when a re-entered subscription asks for a smaller one than the
                    // buffered read used.
                    left = size.get().min(s.buffer.len());
                    continue;
                }
                if let Err(err) = s.fetch(count).await {
                    return Some((Err(err), (s, 0)));
                }
            }
        }))
    }
}
