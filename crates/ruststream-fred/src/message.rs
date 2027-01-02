//! Delivered-message wrapper that implements [`IncomingMessage`].

use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use std::time::Duration;

use fred::clients::Pool;
use fred::interfaces::StreamsInterface;
use ruststream::{AckError, HeaderMap, IncomingMessage, Partitioned, Positioned, Settle};

use crate::connection::pick;
use crate::delay::DelayConfig;
use crate::envelope::{EntryBody, Envelope, RustStream};
use crate::error::RedisError;
use crate::loopback::InFlight;
use crate::redirect;
use crate::seek::{EntryId, RedisGroupPosition, RedisGroupSeeker};
use crate::stream::RequeueMode;

/// The well-known header key for per-message routing / partitioning.
///
/// The partition key controls key-based fan-out when the runtime is configured with
/// `workers(N, by_key)`. The value is opaque bytes; the runtime hashes it to assign a dispatch
/// lane. Redis has no native partition concept, so the key travels as this header value on all
/// three transports.
///
/// A publish sets it with the [`partition_key`](crate::RedisPublishSteps::partition_key) step,
/// which resolves into this header. Writing the header at the call site still works, and is the
/// spelling that carries across brokers.
pub const PARTITION_KEY_HEADER: &str = "redis-partition-key";

/// Header carrying the native Redis Streams delivery count, so a handler can branch on how many
/// attempts a message has already had.
///
/// Written by the two read modes that claim: a [`reclaim`](crate::RedisStream::reclaim) delivery
/// reports the count including itself, a [`claiming`](crate::RedisStream::claiming) delivery the
/// attempts made before it (zero on a fresh entry). The
/// [`redelivery_count`](IncomingMessage::redelivery_count) the runtime reads normalises the two,
/// counting this delivery on both.
pub const DELIVERY_COUNT_HEADER: &str = "redis-delivery-count";

/// Header carrying how long (milliseconds) the delivery had been pending before this read. Zero on
/// an entry a [`claiming`](crate::RedisStream::claiming) subscription read off the tail.
pub const IDLE_MS_HEADER: &str = "redis-idle-ms";

/// Everything a [`RedisMessage`] needs to settle itself against the stream it came from.
struct AckHandle {
    pool: Pool,
    key: String,
    group: String,
    id: String,
}

/// A Redis Streams delivery, read from a consumer group via `XREADGROUP` or `XAUTOCLAIM`.
///
/// `ack` and a drop are `XACK`. On a [`new`](crate::RedisStream::new) subscription a retry
/// re-appends a copy of the entry to the same stream and then acks the original (at-least-once, so
/// a duplicate is possible if the process crashes between the two).
///
/// On a [`claiming`](crate::RedisStream::claiming) or [`reclaim`](crate::RedisStream::reclaim)
/// subscription a retry makes no copy: the entry stays in the pending entries list, and the
/// subscription's read claims it back with the server's delivery count one higher, which is the
/// count this delivery reports.
pub struct RedisMessage<Env = RustStream> {
    /// The entry as it arrived: its payload located, its headers read when first asked for.
    body: EntryBody<Env>,
    ack: Option<AckHandle>,
    /// The parsed form of the entry id, kept beside the wire form so
    /// [`Positioned::position`] cannot fail. Both are derived from the same server-issued id.
    entry: EntryId,
    /// Set when the subscription opted into a durable ZSET delay queue; makes `nack_after` native.
    delay: Option<DelayConfig>,
    /// The server's own delivery count, counting this delivery, on the read modes that report one.
    delivered: Option<u64>,
    /// The subscription's reposition handle, minted once when it opened. Shared rather than
    /// rebuilt, so carrying it costs one reference-count bump per delivery.
    seeker: Arc<RedisGroupSeeker>,
    /// What `nack(requeue = true)` does here, which the subscription's read mode decides.
    requeue: RequeueMode,
    /// The test harness's count of this delivery; empty outside the in-process mode.
    #[cfg_attr(
        not(feature = "testing"),
        allow(
            dead_code,
            reason = "held for its release on drop, which only `testing` gives"
        )
    )]
    flight: InFlight,
}

impl<Env: Envelope> Debug for RedisMessage<Env> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("RedisMessage");
        s.field("payload_len", &self.body.len());
        if let Some(ack) = &self.ack {
            s.field("key", &ack.key).field("id", &ack.id);
        }
        s.finish_non_exhaustive()
    }
}

impl<Env: Envelope> RedisMessage<Env> {
    #[allow(
        clippy::too_many_arguments,
        reason = "internal constructor mirroring the descriptor"
    )]
    pub(crate) fn new(
        pool: Pool,
        key: String,
        group: String,
        id: String,
        entry: EntryId,
        body: EntryBody<Env>,
        delay: Option<DelayConfig>,
        delivered: Option<u64>,
        seeker: Arc<RedisGroupSeeker>,
        requeue: RequeueMode,
        flight: InFlight,
    ) -> Self {
        Self {
            body,
            ack: Some(AckHandle {
                pool,
                key,
                group,
                id,
            }),
            entry,
            delay,
            delivered,
            seeker,
            requeue,
            flight,
        }
    }

    /// The stream entry ID (for example `1700000000000-0`) this message was read at.
    #[must_use]
    pub fn id(&self) -> Option<&str> {
        self.ack.as_ref().map(|a| a.id.as_str())
    }

    /// The parsed entry id this message was read at.
    #[must_use]
    pub const fn entry_id(&self) -> EntryId {
        self.entry
    }

    /// The consumer group this delivery was read through, or `None` once the message has settled.
    #[must_use]
    pub fn group(&self) -> Option<&str> {
        self.ack.as_ref().map(|a| a.group.as_str())
    }

    /// The subscription's reposition handle, for the per-delivery context to carry.
    pub(crate) fn seeker(&self) -> &RedisGroupSeeker {
        &self.seeker
    }

    /// Takes the harness's count of this delivery, for a window to hold until its flush.
    #[cfg(feature = "testing")]
    pub(crate) fn take_flight(&mut self) -> InFlight {
        std::mem::take(&mut self.flight)
    }

    /// Whether a retry that nothing holds leaves the entry pending, to come back after `min_idle`
    /// with Redis's count one higher: always on a claiming subscription, and on a reclaiming one
    /// behind an envelope without headers, where a copy would start the count over.
    pub(crate) fn stays_pending(&self) -> bool {
        matches!(self.requeue, RequeueMode::LeavePending { .. })
            || (!Env::CARRIES_HEADERS && self.delivered.is_some())
    }

    /// A delayed retry where nothing holds the entry: the delay queue the subscription named, or
    /// the pending entries list as it is where the entry [stays there](Self::stays_pending).
    async fn retry_after_without_hold(
        &self,
        handle: AckHandle,
        delay: Duration,
    ) -> Result<(), AckError> {
        let Some(cfg) = self.delay.as_ref() else {
            if self.stays_pending() {
                drop(handle);
                return Ok(());
            }
            return Err(AckError::Unsupported);
        };
        // ZADD the delayed copy before XACK-ing the original, so a crash in between leaves a
        // duplicate (the scheduled copy plus the still-pending original) rather than a loss.
        cfg.schedule(
            &handle.pool,
            &handle.key,
            &handle.id,
            self.body.payload(),
            self.body.headers(&handle.key),
            delay,
            self.body.envelope(),
        )
        .await?;
        xack(&handle).await
    }

    /// Takes what a window settles this delivery with: its entry id, and the entry a retry
    /// republishes or schedules.
    pub(crate) fn into_settle(mut self) -> (String, EntryBody<Env>) {
        let handle = self.ack.take().expect("RedisMessage settled twice");
        (handle.id, self.body)
    }
}

impl<Env: Envelope> Partitioned for RedisMessage<Env> {
    fn partition_key(&self) -> Option<&[u8]> {
        self.headers().get(PARTITION_KEY_HEADER)
    }
}

/// The position of a delivery is the group cursor that redelivers it.
///
/// The cursor is exclusive (a group resumes *after* the id it holds), so the pinned position is
/// the id immediately below this entry's - seeking to it delivers this message again, followed by
/// the entries after it. Repositioning is group-wide; see
/// [`RedisGroupSeeker`](crate::RedisGroupSeeker).
impl<Env: Envelope> Positioned for RedisMessage<Env> {
    type Position = RedisGroupPosition;

    fn position(&self) -> RedisGroupPosition {
        RedisGroupPosition::after(self.entry.previous())
    }
}

impl<Env: Envelope> IncomingMessage for RedisMessage<Env> {
    fn payload(&self) -> &[u8] {
        self.body.payload()
    }

    fn headers(&self) -> &HeaderMap {
        // The handle goes only when the delivery settles, which consumes it.
        self.body
            .headers(self.ack.as_ref().map_or("", |handle| handle.key.as_str()))
    }

    // The runtime's keyed worker lanes read the key from here, not from `Partitioned`, so the
    // capability has to be wired through or `workers(n, by_key)` silently rotates every delivery.
    fn partition_key(&self) -> Option<&[u8]> {
        Partitioned::partition_key(self)
    }

    /// How many times the server has delivered this entry, counting this delivery.
    ///
    /// Answered on the two read modes that claim, from the count Redis keeps in the pending
    /// entries list: [`claiming`](crate::RedisStream::claiming) is told the count as of the
    /// previous delivery, so this one is added to it, and [`reclaim`](crate::RedisStream::reclaim)
    /// reads `XPENDING` after the claim, where this delivery is already counted. The fresh tail
    /// claims nothing and has no count of its own, so a cap on it is the runtime's header instead.
    fn redelivery_count(&self) -> Option<u64> {
        self.delivered
    }
}

impl<Env: Envelope> Settle for RedisMessage<Env> {
    async fn ack(mut self) -> Result<(), AckError> {
        let handle = self.ack.take().expect("RedisMessage settled twice");
        self.seeker.ensure_open_to_settle()?;
        xack(&handle).await
    }

    /// Settles a rejected delivery, or retries it when `requeue` is set.
    ///
    /// On [`reclaim`](crate::RedisStream::reclaim), where the entry is not held and the envelope
    /// carries no headers, a retry appends no copy: the entry stays pending and comes back after
    /// `min_idle`.
    async fn nack(mut self, requeue: bool) -> Result<(), AckError> {
        let handle = self.ack.take().expect("RedisMessage settled twice");
        self.seeker.ensure_open_to_settle()?;
        if requeue && let RequeueMode::LeavePending { .. } = self.requeue {
            // The claiming mode retries through the pending entries list: no copy is appended and
            // the original is not acked, so the subscription's next read claims it back once it
            // has been idle `min_idle`, with the server's delivery count one higher.
            drop(handle);
            return Ok(());
        }
        if requeue
            && let Some(hold) = self.seeker.hold()
            && hold
                .retry_now(&handle.id, self.delivered.unwrap_or(0))
                .await?
        {
            return Ok(());
        }
        if requeue && self.stays_pending() {
            drop(handle);
            return Ok(());
        }
        if requeue {
            republish(&handle, &self.body).await?;
        }
        xack(&handle).await
    }

    /// Whether a delay reaches Redis rather than the runtime's deferred copy.
    ///
    /// True on a [`claiming`](crate::RedisStream::claiming) or
    /// [`reclaim`](crate::RedisStream::reclaim) subscription, which holds the entry pending, and on
    /// a subscription that named a ZSET delay queue with
    /// [`RedisStream::delayed_retry`](crate::RedisStream::delayed_retry). Elsewhere the runtime
    /// publishes the copy, which the mount site can customise with `out_retry`.
    ///
    /// A subscription whose user may not renew a held entry holds nothing: it leaves the entry to
    /// `min_idle` on `claiming`, and on `reclaim` through an envelope without headers; on any
    /// other `reclaim` it answers as if it claimed nothing.
    fn supports_nack_after(&self) -> bool {
        self.delay.is_some() || self.seeker.hold().is_some() || self.stays_pending()
    }

    /// Holds the message back for `delay` and redelivers it.
    ///
    /// A subscription that claims keeps the entry in the pending entries list and renews its idle
    /// time until the delay has passed, shorter or longer than `min_idle`. No copy is made, so the
    /// delivery count stays Redis's own. A crash during the delay brings the entry back after
    /// `min_idle` as one more delivery.
    ///
    /// Elsewhere a ZSET delay queue serves the delay: the delayed copy is `ZADD`ed and the original
    /// `XACK`ed, and the subscriber's sweeper re-`XADD`s it once due, so the retry survives a
    /// crash.
    ///
    /// # Errors
    ///
    /// Returns [`AckError::Unsupported`] when the subscription has neither, or
    /// [`AckError::Broker`] when Redis refuses the command that holds or schedules the entry.
    async fn nack_after(mut self, delay: Duration) -> Result<(), AckError> {
        let handle = self.ack.take().expect("RedisMessage settled twice");
        self.seeker.ensure_open_to_settle()?;
        if let Some(hold) = self.seeker.hold() {
            let count = self.delivered.unwrap_or(0);
            if hold.retry_after(&handle.id, count, delay).await? {
                return Ok(());
            }
            // Refused just now, and the runtime was told this delivery is delayed here: with no
            // queue to take it, the entry stays pending and comes back after `min_idle`.
            if self.delay.is_none() {
                drop(handle);
                return Ok(());
            }
        }
        self.retry_after_without_hold(handle, delay).await
    }
}

fn broker_err(err: fred::error::Error) -> AckError {
    AckError::Broker(Box::new(err))
}

/// Re-appends a copy of the message to the tail of its stream (the at-least-once retry). Runs before
/// the caller's `XACK` so a crash leaves a duplicate rather than a loss.
async fn republish<Env: Envelope>(
    handle: &AckHandle,
    body: &EntryBody<Env>,
) -> Result<(), AckError> {
    let seal = || {
        body.envelope()
            .seal_entry(body.payload().to_vec(), body.headers(&handle.key))
            .map_err(|err| AckError::Broker(Box::new(RedisError::seal(&handle.key, err))))
    };
    let client = pick(&handle.pool);
    let first: Result<(), _> = client
        .xadd(handle.key.as_str(), false, None::<()>, "*", seal()?)
        .await;
    let fields = match &first {
        Err(err) if redirect::refused(err) => Some(seal()?),
        _ => None,
    };
    if let Some(fields) = fields {
        client
            .xadd::<(), _, _, _, _>(handle.key.as_str(), false, None::<()>, "*", fields)
            .await
            .map_err(broker_err)?;
    } else {
        first.map_err(broker_err)?;
    }
    Ok(())
}

async fn xack(handle: &AckHandle) -> Result<(), AckError> {
    let client = pick(&handle.pool);
    redirect::once(|| {
        client.xack::<(), _, _, _>(
            handle.key.as_str(),
            handle.group.as_str(),
            handle.id.as_str(),
        )
    })
    .await
    .map_err(broker_err)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::Connection;
    use crate::context::keys::{ConsumerGroup, EntryId as EntryIdKey, Position, SeekHandle};
    use crate::context::{StreamBatchContext, StreamContext};
    use fred::clients::Pool;
    use fred::types::config::Config;
    use ruststream::{BuildBatchContext, BuildContext, Field};

    /// An unconnected pool (just client structs); `Pool::new` opens no sockets.
    fn offline_pool() -> Pool {
        Pool::new(Config::default(), None, None, None, 1).expect("offline pool")
    }

    fn delivery(id: &str) -> RedisMessage {
        let mut fields = std::collections::HashMap::new();
        fields.insert("_payload".to_owned(), b"{}".to_vec());
        let pool = offline_pool();
        let seeker = Arc::new(RedisGroupSeeker::new(
            Connection::new(pool.clone()),
            "orders",
            "workers",
            Arc::default(),
        ));
        RedisMessage::new(
            pool,
            "orders".to_owned(),
            "workers".to_owned(),
            id.to_owned(),
            id.parse().expect("valid entry id"),
            EntryBody::open(RustStream, fields, None),
            None,
            None,
            seeker,
            RequeueMode::Republish,
            InFlight::default(),
        )
    }

    #[test]
    fn build_context_reads_the_native_fields() {
        let cx = StreamContext::build(&delivery("1700000000000-0"));
        assert_eq!(EntryIdKey.get(&cx), EntryId::new(1_700_000_000_000, 0));
        assert_eq!(ConsumerGroup.get(&cx), "workers");
        assert_eq!(SeekHandle.get(&cx).key(), "orders");
    }

    // The seek key is what a handler repositions through, so the context has to hand back the
    // subscription's own handle rather than one rebuilt off the delivery.
    #[test]
    fn build_context_carries_the_position_that_redelivers() {
        let cx = StreamContext::build(&delivery("1700000000000-4"));
        assert_eq!(
            Position.get(&cx),
            RedisGroupPosition::after(EntryId::new(1_700_000_000_000, 3))
        );
    }

    // A batch spans many deliveries, so its context carries only what the subscription shares: the
    // group and its cursor handle, never one delivery's entry id or position.
    #[test]
    fn build_batch_context_carries_only_subscription_scoped_fields() {
        let cx = StreamBatchContext::build(&delivery("1700000000000-0"));
        assert_eq!(ConsumerGroup.get(&cx), "workers");
        assert_eq!(SeekHandle.get(&cx).group(), "workers");
    }

    // The group cursor is exclusive, so the position that redelivers an entry sits one id below
    // it: pinning `<ms>-0` has to borrow from the millisecond half.
    #[test]
    fn position_pins_the_delivery_for_redelivery() {
        assert_eq!(
            delivery("1700000000000-4").position(),
            RedisGroupPosition::after(EntryId::new(1_700_000_000_000, 3))
        );
        assert_eq!(
            delivery("1700000000000-0").position(),
            RedisGroupPosition::after(EntryId::new(1_699_999_999_999, u64::MAX))
        );
    }
}
