//! Redis Streams: a stream read through a consumer group, the durable form.
//!
//! - [RedisStream][streams]: [`RedisStream`], fresh entries off the tail with
//!   [`RedisStream::new`].
//! - [reclaim][reclaim]: [`RedisStream::reclaim`], the entries another consumer fetched and never
//!   acked.
//! - [claiming][claiming]: [`RedisStream::claiming`], pending and fresh entries in one read
//!   (Redis 8.4 and later).
//! - [StreamStart][stream-start]: [`StreamStart`], where a group starts when it is created.
//! - [RedisPublish][publish]: [`Publish`](struct@Publish), `XADD` to a stream.
//! - [Transactions][transactions]: [`TransactionalPublish`](struct@TransactionalPublish), the same publisher for replies
//!   committed in one `MULTI` / `EXEC` block; a cluster refuses it at startup.
//! - [Prelude][prelude]: [`prelude`], everything a Redis Streams service imports.
//!
//! [transactions]: https://powersemmi.github.io/ruststream-fred/latest/components/transactions/
//! [streams]: https://powersemmi.github.io/ruststream-fred/latest/components/streams/
//! [reclaim]: https://powersemmi.github.io/ruststream-fred/latest/components/streams/reclaim/
//! [claiming]: https://powersemmi.github.io/ruststream-fred/latest/components/streams/claiming/
//! [stream-start]: https://powersemmi.github.io/ruststream-fred/latest/components/streams/stream-start/
//! [publish]: https://powersemmi.github.io/ruststream-fred/latest/components/publishing/
//! [prelude]: https://powersemmi.github.io/ruststream-fred/latest/components/broker/prelude/

use std::future::{Future, ready};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::runtime::IntoSource;
use ruststream::{
    AddressedCopies, Counted, CountsDeliveries, RedeliveryAddress, RedeliveryAddressed,
    RetryDeclaration, SubscriptionSource,
};

#[cfg(feature = "asyncapi")]
use crate::asyncapi;
use crate::broker::ConnectedRedisBroker;
use crate::delay::{DelayConfig, DelayedRetry};
use crate::envelope::{Envelope, EnvelopeChoice, Inherited};
use crate::uncounted::{headed, payload_alone};
use crate::{error::RedisError, subscriber::RedisSubscriber};

/// This form's publish policy, [`RedisPublish`](struct@crate::RedisPublish), under the mount-site
/// name every form gives its own.
pub use crate::publisher::RedisPublish as Publish;

/// This form's transactional publish policy,
/// [`RedisTransactionalPublish`](struct@crate::RedisTransactionalPublish), under the mount-site
/// name: the same live publisher as [`Publish`](struct@Publish), refused at startup on a cluster.
pub use crate::publisher::RedisTransactionalPublish as TransactionalPublish;

/// The core prelude plus everything a Redis Streams service writes.
///
/// The broker, the [`RedisStream`] descriptor and its options, the group seek types with the
/// delivery and batch contexts that carry them, this form's [`Publish`](struct@Publish) policy, and
/// the transaction, position and seek capabilities.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_fred::stream::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, Serialize, Outgoing)]
/// #[outgoing(name = "orders.priced")]
/// struct Order {
///     id: u64,
/// }
///
/// #[subscriber(RedisStream::new("orders").group("workers"), reply)]
/// async fn price(orders: &[Order]) -> Result<Vec<Order>, HandlerOutcome> {
///     Ok(orders.iter().map(|order| Order { id: order.id }).collect())
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         RedisBroker::standalone("redis://localhost:6379"),
///         |b| {
///             // One batch's replies land together, as one MULTI / EXEC block.
///             b.include(price.batch(nonzero!(32)))
///                 .out_reply(TransactionalPublish)
///                 .transactional()
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
///
/// Two vocabularies that do not mix. A handler body imports `ruststream::prelude::*` and bounds an
/// injected slot with the broker capability trait it needs (`Out<impl Publisher>`, `Out<impl
/// TransactionalPublisher>`); a routes file globs this prelude and names the policy by its
/// mount-site word, the same word on every form.
///
/// The
/// [Prelude](https://powersemmi.github.io/ruststream-fred/latest/components/broker/prelude/)
/// page shows each form's prelude in a service.
///
/// A file that also globs another form's prelude sees an ambiguous `Publish`; use
/// [`crate::prelude`] and write `stream::Publish` there.
pub mod prelude {
    pub use ruststream::prelude::*;

    pub use ruststream::{
        OwnedTransactions, Positioned, Seeker, Transaction, TransactionalPublisher,
    };

    pub use super::{Publish, RedisStream, StreamStart, TransactionalPublish};
    // `keys` arrives as the module, not as a glob: its members are short words a service also uses
    // for its own types, and `Ctx<keys::SeekHandle>` reads as what it is at the use site.
    pub use crate::context::{
        PipelineContext, PoolContext, StreamBatchContext, StreamContext, keys,
    };
    pub use crate::pipeline::{Bindable, InRound, RedisPipelineSteps};
    pub use crate::{
        DelayedRetry, FastStream, Framed, NoOp, PARTITION_KEY_HEADER, RedisBroker,
        RedisEnvelopeExt, RedisGroupPosition, RedisGroupSeeker, RedisPublishOptions,
        RedisPublishSteps, RedisSubscribeExt, envelope,
    };

    #[cfg(any(
        feature = "tls-rustls",
        feature = "tls-rustls-ring",
        feature = "tls-native-tls"
    ))]
    pub use crate::{TlsConfig, TlsConnector};
}

const DEFAULT_BLOCK: Duration = Duration::from_secs(5);

/// Generates an automatic consumer name when the caller does not set one. Distinct names keep
/// each in-process subscriber's pending list separate within a shared group.
fn auto_consumer() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("ruststream-{n}")
}

/// Where a freshly created consumer group starts reading from. Only consulted when the group does
/// not yet exist; an existing group keeps its own cursor.
#[derive(Debug, Clone, Default)]
pub enum StreamStart {
    /// Only entries added after the group is created (`$`). The default.
    #[default]
    New,
    /// Every entry currently in the stream (`0`).
    Beginning,
    /// A specific entry ID, exclusive.
    Id(String),
}

impl StreamStart {
    pub(crate) fn as_id(&self) -> &str {
        match self {
            Self::New => "$",
            Self::Beginning => "0",
            Self::Id(id) => id,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum ReadMode {
    /// `XREADGROUP >` - fresh tail.
    Fresh,
    /// `XAUTOCLAIM` of entries idle at least this long.
    Reclaim { min_idle: Duration },
    /// `XREADGROUP ... CLAIM` - entries idle at least this long, then the fresh tail, in one read.
    Claiming { min_idle: Duration },
}

impl ReadMode {
    /// How a retry redelivers on a subscription reading this way.
    pub(crate) const fn requeue(&self) -> RequeueMode {
        match self {
            Self::Fresh | Self::Reclaim { .. } => RequeueMode::Republish,
            Self::Claiming { min_idle } => RequeueMode::LeavePending {
                min_idle: *min_idle,
            },
        }
    }
}

/// What a retry does with an entry, which is a property of the read mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequeueMode {
    /// Append a copy to the stream and ack the original. The retry is immediate, and the copy is
    /// a new entry whose delivery count starts over. A reclaiming subscription that holds its
    /// retries takes this path only where the hold is refused.
    Republish,
    /// Leave the entry in the pending entries list. The subscription's own next read claims it
    /// back once it has been idle `min_idle`, with the server's delivery count one higher, which
    /// is how a claiming subscription retries without duplicating the entry. A delayed retry holds
    /// the entry until it is due.
    LeavePending { min_idle: Duration },
}

/// Describes one Redis Streams subscription against a [`ConnectedRedisBroker`].
///
/// # Examples
///
/// ```
/// # mod demo {
/// use std::time::Duration;
///
/// use ruststream_fred::stream::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// // Fresh tail: the normal worker, reading new entries.
/// #[subscriber(RedisStream::new("orders").group("workers"))]
/// async fn handle(order: &Order) -> HandlerOutcome {
///     tracing::info!(order.id, "order");
///     HandlerOutcome::ack()
/// }
///
/// // Recovery on the same group: entries a crashed worker left pending for over 30s.
/// #[subscriber(RedisStream::reclaim("orders", Duration::from_secs(30)).group("workers"))]
/// async fn recover(order: &Order) -> HandlerOutcome {
///     tracing::info!(order.id, "recovered");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         RedisBroker::standalone("redis://localhost:6379"),
///         |b| {
///             b.include(handle)
///                 .include(recover)
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone)]
#[must_use]
pub struct RedisStream<Env = Inherited> {
    key: String,
    group: Option<String>,
    consumer: Option<String>,
    block: Option<Duration>,
    start: StreamStart,
    mode: ReadMode,
    /// Whether a held entry is renewed by the script.
    verify_owner: bool,
    delayed_retry: Option<DelayedRetry>,
    /// Where the mount site sends a spent delivery, taken from its retry declaration when the
    /// subscription opens, so the broker writes that name as the stream it is.
    dead_letter: Option<String>,
    envelope: Env,
}

impl RedisStream {
    /// A fresh-tail subscription on `key`: reads new entries via `XREADGROUP >`.
    ///
    /// A consumer group is required; set it with [`group`](Self::group).
    ///
    /// # Examples
    ///
    /// A plain stream has no delivery count of its own, so a retry cap reads the framework's
    /// retry-count header on the copies the runtime publishes:
    ///
    /// ```
    /// # mod demo {
    /// use ruststream_fred::stream::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// // The handler counts nothing itself.
    /// #[subscriber(RedisStream::new("orders").group("workers"))]
    /// async fn handle(order: &Order) -> HandlerOutcome {
    ///     if order.id == 0 {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
    ///         RedisBroker::standalone("redis://localhost:6379"),
    ///         |b| {
    ///             // Five deliveries per message, counting the first. The fifth failure sends it to
    ///             // "orders.dlq" instead of back to "orders".
    ///             b.include(handle)
    ///                 .max_attempts(nonzero!(5u32))
    ///                 .dead_letter("orders.dlq")
    ///         },
    ///     )
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            group: None,
            consumer: None,
            block: None,
            start: StreamStart::New,
            mode: ReadMode::Fresh,
            verify_owner: false,
            delayed_retry: None,
            dead_letter: None,
            envelope: Inherited,
        }
    }

    /// A recovery subscription on `key`: reclaims pending entries idle at least `min_idle` via
    /// `XAUTOCLAIM`. Run it alongside a [`new`](Self::new) subscriber on the same group to pick up
    /// messages a consumer fetched but died before acking.
    ///
    /// `min_idle` has no default and must exceed the longest legitimate handler runtime: set it too
    /// low and a healthy consumer's in-flight message gets reclaimed and processed twice.
    ///
    /// A retry appends nothing: the entry stays pending with the server's delivery count.
    /// `retry()` brings it back to this subscription at once, and `retry_after(delay)` once the
    /// delay has passed. A crash or a shutdown during the delay brings it back after `min_idle`.
    /// Holding takes `XPENDING` and `XCLAIM`; a user who may not run them holds nothing: a retry is
    /// then a copy whose count starts over, and the start logs a warning.
    /// [`verify_owner`](Self::verify_owner) changes how the entry is renewed.
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use std::time::Duration;
    ///
    /// use ruststream_fred::stream::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber(RedisStream::new("orders").group("workers"))]
    /// async fn handle(order: &Order) -> HandlerOutcome {
    ///     tracing::info!(order.id, "processing");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// // Recovery on a server older than 8.4: a reclaim subscription beside the fresh-tail one, on the
    /// // same group, takes the orders a dead worker fetched and never finished.
    /// #[subscriber(RedisStream::reclaim("orders", Duration::from_secs(30)).group("workers"))]
    /// async fn recover(order: &Order) -> HandlerOutcome {
    ///     tracing::info!(order.id, "recovered");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
    ///         RedisBroker::standalone("redis://localhost:6379"),
    ///         |b| {
    ///             b.include(handle)
    ///                 .include(recover)
    ///         },
    ///     )
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn reclaim(key: impl Into<String>, min_idle: Duration) -> Self {
        Self {
            key: key.into(),
            group: None,
            consumer: None,
            block: None,
            start: StreamStart::New,
            mode: ReadMode::Reclaim { min_idle },
            verify_owner: false,
            delayed_retry: None,
            dead_letter: None,
            envelope: Inherited,
        }
    }

    /// A subscription on `key` that claims and reads in one call: `XREADGROUP ... CLAIM` first
    /// takes over the group's entries idle at least `min_idle`, longest idle first, then fills the
    /// rest of the read with fresh ones. One subscription, one consumer, one handler.
    ///
    /// Every delivery carries the server's own
    /// [`IDLE_MS_HEADER`](crate::IDLE_MS_HEADER) and
    /// [`DELIVERY_COUNT_HEADER`](crate::DELIVERY_COUNT_HEADER), both as of the delivery before
    /// this one: a fresh entry reports zero for both, and the first claim back reports one earlier
    /// delivery. The count is therefore the number of attempts that did not finish, which is what
    /// a handler reads to give up on a message itself.
    ///
    /// This is Redis's own redelivery, so this mode is the one that settles a retry natively.
    /// `retry()` leaves the entry in the pending entries list rather than appending a copy, so the
    /// next read brings it back under its own id with the count one higher, no sooner than
    /// `min_idle` from now. `retry_after(delay)` keeps the entry pending too and renews its idle
    /// time until the delay has passed, shorter or longer than `min_idle`. A crash or a shutdown
    /// during the delay brings the entry back after `min_idle`, as one more delivery. Holding
    /// takes `XPENDING` and `XCLAIM`; a user who may not run them holds nothing: the delay then
    /// rounds up to `min_idle`, and the start logs a warning.
    /// [`verify_owner`](Self::verify_owner) changes how the entry is renewed.
    /// The delivery reports its count to the runtime, which is what a `max_attempts` declaration
    /// at the mount site caps.
    ///
    /// `min_idle` has no default and must exceed the longest legitimate handler runtime: below it,
    /// a message a healthy consumer is still working on is taken away and processed twice.
    ///
    /// Redis 8.4.0 added the option. A registration of this mode against an older server refuses
    /// to start, naming both versions; on such a server use [`new`](Self::new) with a
    /// [`reclaim`](Self::reclaim) subscription beside it.
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use std::time::Duration;
    ///
    /// use ruststream_fred::stream::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    ///     in_stock: bool,
    /// }
    ///
    /// // New orders and the ones a dead worker took and never finished, in one subscription. A
    /// // retry stays pending and comes back after 30s under its own id.
    /// #[subscriber(RedisStream::claiming("orders", Duration::from_secs(30)).group("workers"))]
    /// async fn handle(order: &Order) -> HandlerOutcome {
    ///     if !order.in_stock {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     tracing::info!(order.id, "order");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
    ///         RedisBroker::standalone("redis://localhost:6379"),
    ///         |b| {
    ///             // The server's delivery count feeds the cap.
    ///             b.include(handle)
    ///                 .max_attempts(nonzero!(5u32))
    ///                 .dead_letter("orders.dlq")
    ///         },
    ///     )
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn claiming(key: impl Into<String>, min_idle: Duration) -> Self {
        Self {
            key: key.into(),
            group: None,
            consumer: None,
            block: None,
            start: StreamStart::New,
            mode: ReadMode::Claiming { min_idle },
            verify_owner: false,
            delayed_retry: None,
            dead_letter: None,
            envelope: Inherited,
        }
    }
}

impl<Env> RedisStream<Env> {
    /// Reads through `envelope` instead of the broker's: how a message's headers sit beside its
    /// payload. The publishers that write the same name use the same envelope.
    ///
    /// The manual path names the envelope here. Under `#[subscriber(..)]` the descriptor's type is
    /// fixed by its constructor, so the mount site names it instead, with
    /// [`RedisEnvelopeExt::envelope`](crate::RedisEnvelopeExt::envelope).
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use std::future::{Future, ready};
    ///
    /// use ruststream::schemars::{self, JsonSchema};
    /// use ruststream_fred::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize, JsonSchema)]
    /// struct Audit {
    ///     id: u64,
    /// }
    ///
    /// /// Logs every audit record.
    /// struct Log;
    ///
    /// impl Handle<Audit> for Log {
    ///     fn handle(
    ///         &self,
    ///         audit: &Audit,
    ///         _outs: &(),
    ///         _ctx: &mut Context<'_>,
    ///     ) -> impl Future<Output = Result<(), HandlerOutcome>> {
    ///         tracing::info!(audit.id, "audit");
    ///         ready(Ok(()))
    ///     }
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("audit", "0.1.0")).with_broker(
    ///         RedisBroker::standalone("redis://localhost:6379"),
    ///         |b| {
    ///             // A faststream service writes these.
    ///             let source = RedisStream::new("audit").group("audit").envelope(FastStream);
    ///             b.include(subscriber(source, Log).build())
    ///         },
    ///     )
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn envelope<Other: Envelope>(self, envelope: Other) -> RedisStream<Other> {
        RedisStream {
            key: self.key,
            group: self.group,
            consumer: self.consumer,
            block: self.block,
            start: self.start,
            mode: self.mode,
            verify_owner: self.verify_owner,
            delayed_retry: self.delayed_retry,
            dead_letter: self.dead_letter,
            envelope,
        }
    }

    /// The envelope this descriptor names, resolved against the broker's when it subscribes.
    pub(crate) const fn envelope_choice(&self) -> &Env {
        &self.envelope
    }

    /// Sets the consumer group. Required for every subscription.
    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    /// Sets this consumer's name within the group. Defaults to an auto-generated unique name.
    pub fn consumer(mut self, consumer: impl Into<String>) -> Self {
        self.consumer = Some(consumer.into());
        self
    }

    /// How long one read blocks waiting for entries. Defaults to 5 seconds. In the fresh-tail and
    /// claiming modes this is the `XREADGROUP` server-side block, which wakes on a new entry and,
    /// under `CLAIM`, on an entry ageing past the threshold; in reclaim mode `XAUTOCLAIM` does not
    /// block, so this is the poll interval slept between scans that find nothing to reclaim.
    ///
    /// Also reachable at the mount site, after the batch size, through
    /// [`RedisSubscribeExt`](crate::RedisSubscribeExt).
    pub const fn block(mut self, block: Duration) -> Self {
        self.block = Some(block);
        self
    }

    /// A waiting entry is extended only while it is still this subscription's, checked and
    /// extended in one step on the server.
    ///
    /// That step is a script: the user needs `EVAL`, `EVALSHA`, `SCRIPT LOAD`, `XPENDING` and
    /// `XCLAIM`, and a missing right fails the start. Before Redis 7.0 a missing `EVALSHA`,
    /// `XPENDING` or `XCLAIM` shows at the first retry instead, as a warning, and retries go on
    /// without a hold. Without this setting `XPENDING` and `XCLAIM` are enough, and the check and
    /// the extension are two commands.
    ///
    /// Take it on a [`claiming`](Self::claiming) or [`reclaim`](Self::reclaim) subscription where
    /// a command can be held up on its way for longer than `min_idle`, or where the group is moved
    /// back while entries wait. An extension that comes too late still loses the entry: another
    /// instance claims it once it has been idle `min_idle` and handles the message before the
    /// delay is up, and this instance logs a warning that the entry is no longer its consumer's.
    /// On a [`new`](Self::new) subscription, which holds nothing, the start is refused.
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use std::time::Duration;
    ///
    /// use ruststream_fred::stream::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    ///     in_stock: bool,
    /// }
    ///
    /// // An order out of stock waits five minutes, pending all along, and only this worker's
    /// // own entry is extended.
    /// #[subscriber(
    ///     RedisStream::claiming("orders", Duration::from_secs(30))
    ///         .group("workers")
    ///         .verify_owner()
    /// )]
    /// async fn handle(order: &Order) -> HandlerOutcome {
    ///     if !order.in_stock {
    ///         return HandlerOutcome::retry_after(Duration::from_secs(300));
    ///     }
    ///     tracing::info!(order.id, "order");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
    ///         RedisBroker::standalone("redis://localhost:6379"),
    ///         |b| {
    ///             b.include(handle)
    ///                 .max_attempts(nonzero!(5u32))
    ///                 .dead_letter("orders.dlq")
    ///         },
    ///     )
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub const fn verify_owner(mut self) -> Self {
        self.verify_owner = true;
        self
    }

    pub(crate) const fn verifies_owner(&self) -> bool {
        self.verify_owner
    }

    /// Where a newly created group starts reading. Ignored if the group already exists. Only
    /// meaningful for the modes that read the tail, [`new`](Self::new) and
    /// [`claiming`](Self::claiming).
    pub fn start_id(mut self, start: StreamStart) -> Self {
        self.start = start;
        self
    }

    /// Opts this subscription into durable, crash-safe delayed retry backed by a ZSET delay queue.
    ///
    /// For a [`new`](Self::new) subscription. A [`claiming`](Self::claiming) or
    /// [`reclaim`](Self::reclaim) one holds the entry pending instead: the step has no effect there,
    /// the start logs a warning, and the step goes away in 0.9.
    ///
    /// Off by default: without it, `retry_after(delay)` / `nack_after(delay)` degrade to the
    /// runtime's broker-agnostic deferred re-publish, which the mount site binds with `out_retry`
    /// and which is at-most-once over the delay window. With it, a delayed delivery is `ZADD`ed to
    /// the named ZSET and replayed from there once due, so a parked retry survives a process crash. See
    /// [`DelayedRetry`] for the key and TTL requirements.
    ///
    /// The sweeper that replays due entries runs inside this subscription's read loop, so its
    /// granularity is the read [`block`](Self::block) interval.
    pub fn delayed_retry(mut self, retry: DelayedRetry) -> Self {
        self.delayed_retry = Some(retry);
        self
    }

    /// The stream key this subscription reads.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    pub(crate) fn group_or_err(&self) -> Result<&str, RedisError> {
        self.group.as_deref().ok_or_else(|| {
            RedisError::InvalidOptions(format!(
                "stream subscription on `{}` requires a consumer group: call .group(name)",
                self.key
            ))
        })
    }

    pub(crate) fn consumer_or_auto(&self) -> String {
        self.consumer.clone().unwrap_or_else(auto_consumer)
    }

    pub(crate) fn block_or_default(&self) -> Duration {
        self.block.unwrap_or(DEFAULT_BLOCK)
    }

    pub(crate) const fn start(&self) -> &StreamStart {
        &self.start
    }

    pub(crate) fn mode(&self) -> ReadMode {
        self.mode.clone()
    }

    /// The dead-letter destination the mount site declared, once the registration has handed its
    /// declaration over.
    pub(crate) fn dead_letter(&self) -> Option<&str> {
        self.dead_letter.as_deref()
    }

    /// Takes the dead-letter destination out of the mount site's declaration.
    fn with_declaration(mut self, declaration: &RetryDeclaration) -> Self {
        self.dead_letter = declaration.dead_letter().map(str::to_owned);
        self
    }

    pub(crate) fn delay_config(&self) -> Option<DelayConfig> {
        self.delayed_retry.as_ref().map(DelayConfig::from_retry)
    }

    /// Where a publisher reaches this subscription again, shared by both broker forms.
    fn redelivery_key(&self) -> RedeliveryAddress {
        RedeliveryAddress::new(self.key.clone())
    }

    /// What this subscription adds to its channel in the generated `AsyncAPI` document, shared by
    /// both broker forms: the group and consumer it reads through, its read mode and, on the two
    /// modes that claim, the idle threshold they claim at.
    #[cfg(feature = "asyncapi")]
    fn describe(&self, envelope: asyncapi::Envelope) -> Bindings {
        let (mode, min_idle) = match self.mode {
            ReadMode::Fresh => (asyncapi::ReadMode::Fresh, None),
            ReadMode::Reclaim { min_idle } => (asyncapi::ReadMode::Reclaim, Some(min_idle)),
            ReadMode::Claiming { min_idle } => (asyncapi::ReadMode::Claiming, Some(min_idle)),
        };
        asyncapi::channel(&asyncapi::StreamSubscription::new(
            self.group.as_deref(),
            self.consumer.as_deref(),
            mode,
            min_idle.map(|idle| u64::try_from(idle.as_millis()).unwrap_or(u64::MAX)),
            envelope,
        ))
    }
}

// The manual path binds a `Handle` body to its source with `subscriber(source, body)`, which
// takes the descriptor as it is, the way the `#[subscriber(..)]` attribute does.
impl<Env> IntoSource for RedisStream<Env> {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl<BrokerEnv, Env> SubscriptionSource<ConnectedRedisBroker<BrokerEnv>> for RedisStream<Env>
where
    BrokerEnv: Envelope,
    Env: EnvelopeChoice<BrokerEnv>,
{
    type Subscriber = RedisSubscriber<Env::Envelope>;
    /// A retry copy is an `XADD` this process makes, and the stream key is where it goes.
    type Copies = Counted<AddressedCopies>;

    fn name(&self) -> &str {
        self.key()
    }

    fn declare_retry(self, declaration: &RetryDeclaration) -> Self {
        self.with_declaration(declaration)
    }

    async fn subscribe(
        self,
        connected: &ConnectedRedisBroker<BrokerEnv>,
    ) -> Result<Self::Subscriber, RedisError> {
        connected.subscribe(self).await
    }

    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self) -> Bindings {
        self.describe(asyncapi::Envelope::of::<Env::Envelope>())
    }
}

/// Redis counts the deliveries of a claiming or reclaiming stream, and nothing else counts.
impl<BrokerEnv, Env> CountsDeliveries<ConnectedRedisBroker<BrokerEnv>> for RedisStream<Env>
where
    BrokerEnv: Envelope,
    Env: EnvelopeChoice<BrokerEnv>,
{
    fn uncounted(&self) -> Option<&'static str> {
        match self.mode {
            ReadMode::Claiming { .. } | ReadMode::Reclaim { .. } => None,
            ReadMode::Fresh => Some(
                if <<Env as EnvelopeChoice<BrokerEnv>>::Envelope as Envelope>::CARRIES_HEADERS {
                    headed!(
                        "Redis keeps no count for a stream read with `RedisStream::new`, which \
                         hands a new entry out once",
                        "Read it with `RedisStream::claiming` or `RedisStream::reclaim`, where \
                         Redis counts, or name a publisher that writes headers with \
                         `.out_retry(policy)`"
                    )
                } else {
                    payload_alone!(
                        "Redis keeps no count for a stream read with `RedisStream::new`",
                        "Read the stream with `RedisStream::claiming` or `RedisStream::reclaim`, \
                         where Redis counts, or give it an envelope with headers, which its \
                         producers write too"
                    )
                },
            ),
        }
    }
}

/// The stream key, in every read mode: an `XADD` there is read by the consumer group this
/// subscription belongs to.
///
/// A [`reclaim`](RedisStream::reclaim) subscription makes a copy only where it cannot hold the
/// entry. That copy is read by the group's tail reader rather than by this subscription, which only ever takes entries already pending on another consumer.
/// That is the topology the mode is written for - a `reclaim` subscriber runs beside a
/// [`new`](RedisStream::new) one on the same group - so the copy reaches the handler either way.
impl<BrokerEnv, Env> RedeliveryAddressed<ConnectedRedisBroker<BrokerEnv>> for RedisStream<Env>
where
    BrokerEnv: Envelope,
    Env: EnvelopeChoice<BrokerEnv>,
{
    fn redelivery_address(
        &self,
        _connected: &ConnectedRedisBroker<BrokerEnv>,
    ) -> impl Future<Output = Result<RedeliveryAddress, RedisError>> {
        ready(Ok(self.redelivery_key()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_is_required() {
        let err = RedisStream::new("orders").group_or_err().unwrap_err();
        assert!(matches!(err, RedisError::InvalidOptions(msg) if msg.contains("consumer group")));
    }

    #[test]
    fn group_set_resolves() {
        let s = RedisStream::new("orders").group("workers");
        assert_eq!(s.group_or_err().expect("group set"), "workers");
    }

    #[test]
    fn start_maps_to_redis_ids() {
        assert_eq!(StreamStart::New.as_id(), "$");
        assert_eq!(StreamStart::Beginning.as_id(), "0");
        assert_eq!(StreamStart::Id("5-0".into()).as_id(), "5-0");
    }

    #[test]
    fn reclaim_carries_min_idle() {
        let s = RedisStream::reclaim("orders", Duration::from_secs(30)).group("g");
        assert!(matches!(s.mode(), ReadMode::Reclaim { min_idle } if min_idle.as_secs() == 30));
    }

    #[test]
    fn claiming_carries_min_idle() {
        let s = RedisStream::claiming("orders", Duration::from_secs(30)).group("g");
        assert!(matches!(s.mode(), ReadMode::Claiming { min_idle } if min_idle.as_secs() == 30));
    }

    /// Every read mode answers with the stream key: an `XADD` there is read by the group, which
    /// is what a retry copy has to reach.
    #[test]
    fn every_read_mode_addresses_its_copies_to_the_stream_key() {
        let idle = Duration::from_secs(30);
        for source in [
            RedisStream::new("orders"),
            RedisStream::claiming("orders", idle),
            RedisStream::reclaim("orders", idle),
        ] {
            assert_eq!(source.redelivery_key().as_str(), "orders");
        }
    }

    /// The retry a read mode performs is the read mode's own: the claiming mode leaves the entry
    /// pending so its next read claims it back, and the other two append a copy.
    #[test]
    fn the_claiming_mode_retries_by_leaving_the_entry_pending() {
        let idle = Duration::from_secs(30);
        assert_eq!(
            RedisStream::claiming("orders", idle).mode().requeue(),
            RequeueMode::LeavePending { min_idle: idle }
        );
        assert_eq!(
            RedisStream::new("orders").mode().requeue(),
            RequeueMode::Republish
        );
        assert_eq!(
            RedisStream::reclaim("orders", idle).mode().requeue(),
            RequeueMode::Republish
        );
    }
}
