//! Durable delayed retry backed by a Redis sorted-set (ZSET) delay queue.
//!
//! `retry_after(delay)` (a handler returning [`HandlerOutcome::retry_after`], or a delivery
//! `nack_after`-ed) asks the broker to redeliver a message no sooner than `delay` from now. Redis
//! Streams have no native per-message delay. A
//! [`claiming`](crate::RedisStream::claiming) or [`reclaim`](crate::RedisStream::reclaim)
//! subscription holds the entry pending until the delay has passed. On a
//! [`new`](crate::RedisStream::new) one, without this module the runtime falls back to its
//! broker-agnostic deferred re-publish: the mount site binds the publisher that copy leaves
//! through with `out_retry`, and the copy is at-most-once over the delay window (a process crash
//! before the timer fires loses it). A registration that binds nothing drops the delay and
//! requeues the message at once.
//!
//! This module adds a crash-safe alternative, **opt-in and OFF by default**: when a subscription
//! names a ZSET key with [`RedisStream::delayed_retry`](crate::RedisStream::delayed_retry),
//! `nack_after` becomes native (`supports_nack_after` reports `true`). A delayed message is `ZADD`ed
//! to the named ZSET with score `fire_at = now + delay`, then the original is `XACK`ed; a sweeper
//! folded into the subscriber's read loop moves due entries (`score <= now`) back onto the source
//! stream with `XADD`. The entry lives in Redis across a crash, so redelivery survives a restart.
//!
//! Scores are wall-clock epoch milliseconds taken on the publishing process, so deployments should
//! keep clocks reasonably synced (NTP) - the same assumption any wall-clock delay queue makes.
//!
//! [`HandlerOutcome::retry_after`]: ruststream::runtime::HandlerOutcome::retry_after

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use fred::clients::Pool;
use fred::error::{Error, ErrorKind};
use fred::interfaces::{KeysInterface, SortedSetsInterface, StreamsInterface};
use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream::{AckError, HeaderMap};
use tracing::{error, warn};

use crate::connection::pick;
use crate::envelope::{Envelope, RustStream, SealError, unframe_own};
use crate::error::RedisError;
use crate::loopback::Loopback;
use crate::redirect;

/// How many due entries one sweep pass claims and re-publishes before yielding back to the read
/// loop. Bounds the work a single fetch does so a large backlog cannot stall fresh delivery.
const SWEEP_BATCH: i64 = 128;

/// How a subscription should handle `retry_after` / `nack_after` delays.
///
/// Passed to [`RedisStream::delayed_retry`](crate::RedisStream::delayed_retry). There is no default
/// that enables it: a delay queue costs extra Redis keys, memory, and the polling sweeper, so a user
/// opts in and names the ZSET key explicitly (the key has no sane default).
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
///     paid: bool,
/// }
///
/// // An unpaid order waits a minute in the ZSET, where a restart does not lose it. The mount
/// // site ends the waiting after an hour.
/// #[subscriber(
///     RedisStream::new("orders")
///         .group("workers")
///         .delayed_retry(DelayedRetry::DurableZset {
///             key: "orders.delayed".to_owned(),
///             ttl: Some(Duration::from_secs(3600)),
///         })
/// )]
/// async fn handle(order: &Order) -> HandlerOutcome {
///     if !order.paid {
///         return HandlerOutcome::retry_after(Duration::from_secs(60));
///     }
///     tracing::info!(order.id, "shipping");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         RedisBroker::standalone("redis://localhost:6379"),
///         |b| {
///             b.include(handle)
///                 .max_attempts(nonzero!(60u32))
///                 .dead_letter("orders.dlq")
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum DelayedRetry {
    /// Schedule delayed redeliveries in the named ZSET.
    ///
    /// `key` is the ZSET delay-queue key (required, no default). `ttl`, when set, `PEXPIRE`s the
    /// key on every write so an abandoned queue cleans itself up; it **must exceed the longest
    /// scheduled `retry_after` delay**, or pending entries are dropped before they fire.
    DurableZset {
        /// The ZSET delay-queue key.
        key: String,
        /// Optional auto-cleanup TTL on the ZSET key. Must exceed the longest scheduled delay.
        ttl: Option<Duration>,
    },
}

/// The resolved delay-queue settings a subscriber and its messages carry. Cheap to clone.
#[derive(Debug, Clone)]
pub(crate) struct DelayConfig {
    zset_key: String,
    ttl: Option<Duration>,
    /// The connection the queue lives on, whose clock the scores are read off in process.
    loopback: Loopback,
}

impl DelayConfig {
    pub(crate) fn from_retry(retry: &DelayedRetry) -> Self {
        match retry {
            DelayedRetry::DurableZset { key, ttl } => Self {
                zset_key: key.clone(),
                ttl: *ttl,
                loopback: Loopback::default(),
            },
        }
    }

    /// The same queue on the connection `loopback` names.
    pub(crate) fn on(mut self, loopback: &Loopback) -> Self {
        self.loopback.clone_from(loopback);
        self
    }

    /// The wall clock the scores are written and swept against, in epoch milliseconds: the
    /// system's, or in process the in-process server's.
    fn now_ms(&self) -> u64 {
        #[cfg(feature = "testing")]
        {
            self.loopback.now_ms()
        }
        #[cfg(not(feature = "testing"))]
        {
            let _ = &self.loopback;
            now_ms()
        }
    }
}

/// Current wall-clock time as epoch milliseconds (the ZSET score space).
#[cfg_attr(
    feature = "testing",
    allow(dead_code, reason = "the loopback reads the clock under `testing`")
)]
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn delay_millis(delay: Duration) -> u64 {
    u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)
}

/// Epoch-millisecond timestamps stay well under 2^53, so representing one as the f64 score a ZSET
/// uses is lossless in practice.
#[allow(
    clippy::cast_precision_loss,
    reason = "epoch-ms < 2^53 is exact in f64"
)]
fn as_score(ms: u64) -> f64 {
    ms as f64
}

/// Positive millisecond count for `PEXPIRE`, clamped up to 1 (a `PEXPIRE 0` deletes the key).
fn ttl_millis(ttl: Duration) -> i64 {
    i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX).max(1)
}

/// Packs an entry for a ZSET member: a length-prefixed delivery id (a uniqueness salt, so two
/// byte-identical payloads do not collide into one member) followed by the lossless header/payload
/// frame. The id is not reused on redelivery; the sweep re-`XADD`s under a fresh id.
fn encode_member(id: &str, payload: &[u8], headers: &HeaderMap) -> Vec<u8> {
    let mut body = Vec::with_capacity(payload.len());
    // The member is this crate's own storage and no other client reads it, so it keeps this
    // crate's frame whatever envelope the stream is read through.
    RustStream
        .seal(payload, headers, &mut body)
        .expect("the crate's own frame carries any message");
    let id = id.as_bytes();
    let id_len = u32::try_from(id.len()).unwrap_or(u32::MAX);
    let mut buf = Vec::with_capacity(4 + id.len() + body.len());
    buf.extend_from_slice(&id_len.to_be_bytes());
    buf.extend_from_slice(id);
    buf.extend_from_slice(&body);
    buf
}

/// Reverses [`encode_member`], dropping the id salt and returning the payload and headers.
fn decode_member(member: &[u8]) -> Option<(Bytes, HeaderMap)> {
    let id_len = u32::from_be_bytes(member.get(0..4)?.try_into().ok()?) as usize;
    let body = member.get(4usize.checked_add(id_len)?..)?;
    // A member is written by this crate alone, so one a release before the frame marker queued is
    // still read as the frame it is.
    Some(unframe_own(body).unwrap_or_else(|| (Bytes::copy_from_slice(body), HeaderMap::new())))
}

/// The delivery id a member was salted with, for a message about that member.
fn entry_id(member: &[u8]) -> &[u8] {
    member
        .get(0..4)
        .and_then(|len| <[u8; 4]>::try_from(len).ok())
        .and_then(|len| member.get(4..4_usize.checked_add(u32::from_be_bytes(len) as usize)?))
        .unwrap_or_default()
}

/// The framework retry count a re-published copy carries next: the one on the delivery, plus this
/// round.
fn next_retry_count(headers: &HeaderMap) -> u64 {
    headers
        .get_str(RETRY_COUNT_HEADER)
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
        + 1
}

fn broker_err(err: Error) -> AckError {
    AckError::Broker(Box::new(err))
}

impl DelayConfig {
    /// The key of the delay queue.
    pub(crate) fn zset_key(&self) -> &str {
        &self.zset_key
    }

    /// The expiry re-armed on the delay queue with every `ZADD`, in milliseconds.
    pub(crate) fn ttl_millis(&self) -> Option<i64> {
        self.ttl.map(ttl_millis)
    }

    /// The `ZADD` a delayed redelivery owes: the score it is due at and the member that carries
    /// it, with the retry-count header raised.
    ///
    /// # Errors
    ///
    /// Returns [`SealError`] when the stream's `envelope` cannot carry the copy the sweep writes
    /// back, so the delivery stays pending instead of being queued for a write that would fail.
    pub(crate) fn scheduled<Env: Envelope>(
        &self,
        id: &str,
        payload: &[u8],
        headers: &HeaderMap,
        delay: Duration,
        envelope: &Env,
    ) -> Result<(f64, Vec<u8>), SealError> {
        let fire_at = self.now_ms().saturating_add(delay_millis(delay));
        let mut next = headers.clone();
        next.insert(RETRY_COUNT_HEADER, next_retry_count(headers).to_string());
        envelope.seal_entry(payload.to_vec(), &next)?;
        Ok((as_score(fire_at), encode_member(id, payload, &next)))
    }

    /// `ZADD`s a delayed copy of the message (retry count incremented) at `now + delay`,
    /// refreshing the optional key TTL. The caller `XACK`s the original afterwards, so a crash in
    /// between leaves the scheduled copy (a duplicate) rather than losing the message.
    #[allow(
        clippy::too_many_arguments,
        reason = "the delivery's parts, the delay and where it goes back"
    )]
    pub(crate) async fn schedule<Env: Envelope>(
        &self,
        pool: &Pool,
        stream_key: &str,
        id: &str,
        payload: &[u8],
        headers: &HeaderMap,
        delay: Duration,
        envelope: &Env,
    ) -> Result<(), AckError> {
        let entry = || {
            self.scheduled(id, payload, headers, delay, envelope)
                .map_err(|err| AckError::Broker(Box::new(RedisError::seal(stream_key, err))))
        };
        let client = pick(pool);
        let add = |entry: (f64, Vec<u8>)| {
            client.zadd::<(), _, _>(self.zset_key.as_str(), None, None, false, false, entry)
        };
        let first = add(entry()?).await;
        match first {
            Err(err) if redirect::refused(&err) => add(entry()?).await,
            other => other,
        }
        .map_err(broker_err)?;
        if let Some(ttl) = self.ttl {
            redirect::once(|| {
                client.pexpire::<(), _>(self.zset_key.as_str(), ttl_millis(ttl), None)
            })
            .await
            .map_err(broker_err)?;
        }
        Ok(())
    }

    /// Returns a claimed `member` to the queue after its write to `stream_key` failed, so a later
    /// sweep sends it.
    async fn put_back(&self, pool: &Pool, stream_key: &str, member: Bytes, score: f64) {
        let client = pick(pool);
        let add = || {
            client.zadd::<(), _, _>(
                self.zset_key.as_str(),
                None,
                None,
                false,
                false,
                (score, member.clone()),
            )
        };
        if let Err(error) = redirect::again(add().await, add).await {
            error!(
                subscription = stream_key,
                queue = self.zset_key.as_str(),
                entry = %String::from_utf8_lossy(entry_id(&member)),
                %error,
                "a delayed retry is lost: it was taken out of the queue, and neither the stream \
                 nor the queue accepted it"
            );
            return;
        }
        // The claim may have emptied the queue, and a key created anew has no expiry.
        if let Some(ttl) = self.ttl
            && let Err(error) = client
                .pexpire::<(), _>(self.zset_key.as_str(), ttl_millis(ttl), None)
                .await
        {
            warn!(
                queue = self.zset_key.as_str(),
                %error,
                "the delay queue has no expiry until the next retry is scheduled"
            );
        }
    }

    /// Moves entries whose `fire_at` has passed from the delay ZSET back onto `stream_key`,
    /// written in the stream's `envelope`.
    ///
    /// Each due member is claimed with `ZREM`: only the consumer whose `ZREM` removes it re-`XADD`s
    /// it, so concurrent sweepers never double-publish. Bounded to [`SWEEP_BATCH`] entries per
    /// pass.
    pub(crate) async fn sweep_due<Env: Envelope>(
        &self,
        pool: &Pool,
        stream_key: &str,
        envelope: &Env,
    ) -> Result<(), RedisError> {
        let now = as_score(self.now_ms());
        let client = pick(pool);
        let due: Vec<(Bytes, f64)> = redirect::once(|| {
            client.zrangebyscore(
                self.zset_key.as_str(),
                0.0,
                now,
                true,
                Some((0, SWEEP_BATCH)),
            )
        })
        .await
        .map_err(RedisError::stream)?;

        for (member, score) in due {
            let Some((payload, headers)) = decode_member(&member) else {
                continue;
            };
            // Written before the claim, so a copy the envelope refuses stays queued instead of
            // being taken out and lost. `schedule` refuses such a copy, so only a member queued
            // under another envelope gets here.
            let fields = match envelope.seal_entry(payload.to_vec(), &headers) {
                Ok(fields) => fields,
                Err(error) => {
                    warn!(
                        subscription = stream_key,
                        queue = self.zset_key.as_str(),
                        %error,
                        "a delayed retry in the queue does not fit the stream's envelope; it \
                         stays queued"
                    );
                    continue;
                }
            };
            let client = pick(pool);
            let removed: i64 =
                redirect::once(|| client.zrem(self.zset_key.as_str(), member.clone()))
                    .await
                    .map_err(RedisError::stream)?;
            // Another sweeper already claimed and re-published this entry.
            if removed != 1 {
                continue;
            }
            // The queue and the stream may sit on different nodes, and each client of the pool
            // learns of a move on its own: the write can be refused after the claim went through.
            let client = pick(pool);
            let written: Result<(), _> = client
                .xadd(stream_key, false, None::<()>, "*", fields)
                .await;
            let written = redirect::again(written, || async {
                // `seal_entry` accepted these bytes above.
                let fields = envelope
                    .seal_entry(payload.to_vec(), &headers)
                    .map_err(|err| Error::new(ErrorKind::InvalidArgument, err.to_string()))?;
                client
                    .xadd(stream_key, false, None::<()>, "*", fields)
                    .await
            })
            .await;
            if let Err(err) = written {
                self.put_back(pool, stream_key, member, score).await;
                return Err(RedisError::stream(err));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A member a release before the frame marker queued is still due: it reads back with its
    /// headers instead of arriving as the frame's bytes.
    #[test]
    fn a_member_queued_by_an_earlier_release_still_decodes() {
        let id = b"1700000000000-0";
        let mut member = Vec::new();
        member.extend_from_slice(&u32::try_from(id.len()).expect("short").to_be_bytes());
        member.extend_from_slice(id);
        member.extend_from_slice(&1u32.to_be_bytes());
        let name = RETRY_COUNT_HEADER.as_bytes();
        member.extend_from_slice(&u32::try_from(name.len()).expect("short").to_be_bytes());
        member.extend_from_slice(name);
        member.extend_from_slice(&1u32.to_be_bytes());
        member.extend_from_slice(b"3");
        member.extend_from_slice(&[0, 0, 0, 0, 7]);

        let (payload, headers) = decode_member(&member).expect("decodes");

        assert_eq!(payload.as_ref(), &[0, 0, 0, 0, 7]);
        assert_eq!(headers.get_str(RETRY_COUNT_HEADER), Some("3"));
    }

    #[test]
    fn member_round_trips_payload_and_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json");
        headers.insert(RETRY_COUNT_HEADER, "2");

        let member = encode_member("1700000000000-0", b"{}", &headers);
        let (payload, decoded) = decode_member(&member).expect("decodes");
        assert_eq!(payload.as_ref(), b"{}");
        assert_eq!(decoded.content_type(), Some("application/json"));
        assert_eq!(decoded.get_str(RETRY_COUNT_HEADER), Some("2"));
    }

    #[test]
    fn distinct_ids_yield_distinct_members_for_equal_payloads() {
        let headers = HeaderMap::new();
        let a = encode_member("1-0", b"dup", &headers);
        let b = encode_member("2-0", b"dup", &headers);
        assert_ne!(
            a, b,
            "the id salt must keep equal payloads from colliding in the ZSET"
        );
    }

    #[test]
    fn next_retry_count_starts_at_one_and_increments() {
        let mut headers = HeaderMap::new();
        assert_eq!(next_retry_count(&headers), 1);
        headers.insert(RETRY_COUNT_HEADER, "4");
        assert_eq!(next_retry_count(&headers), 5);
        // A malformed counter restarts from zero rather than panicking.
        headers.insert(RETRY_COUNT_HEADER, "not-a-number");
        assert_eq!(next_retry_count(&headers), 1);
    }

    #[test]
    fn ttl_millis_clamps_sub_millisecond_to_one() {
        assert_eq!(ttl_millis(Duration::from_secs(30)), 30_000);
        assert_eq!(ttl_millis(Duration::ZERO), 1);
    }
}
