//! The runtime's redelivery on a real server, one case per subscription form: a delivery that
//! asks for `retry_after` comes back once through its own form's publish, and at the cap it moves
//! to the dead-letter destination the same way. No mount here names a retry publisher, so what is
//! tested is the one a registration gets by default.
//!
//! ```bash
//! just brokers-up
//! REDIS_TEST_URL=redis://127.0.0.1:6379 \
//!     cargo test -p ruststream-fred --all-features --test suite integration_redelivery::
//! ```

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fred::clients::Pool;
use fred::interfaces::StreamsInterface;
use fred::types::Value;

use futures::StreamExt;
use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, Subscriber,
};
use ruststream_fred::prelude::*;
use ruststream_fred::{ConnectedRedisBroker, DelayedRetry, RedisListPublish, RedisPubSubPublish};
use serde::{Deserialize, Serialize};

use crate::live;

/// How long a copy waits before it is published back.
const DELAY: Duration = Duration::from_millis(200);

/// How long the dead-letter destination is watched before the case fails.
const WAIT: Duration = Duration::from_secs(10);

/// The body every case publishes, in the default codec's encoding.
const BODY: &[u8] = br#"{"id":7}"#;

#[derive(Debug, Deserialize, Serialize)]
struct Order {
    id: u64,
}

fn redis_url() -> Option<String> {
    live::url("REDIS_TEST_URL")
}

/// A name unique to this run and this base, the same on every call, so a descriptor written in a
/// `#[subscriber(..)]` attribute and the test body name one key.
fn key(base: &'static str) -> String {
    static RUN: OnceLock<u128> = OnceLock::new();
    static N: AtomicU64 = AtomicU64::new(0);
    static NAMES: OnceLock<Mutex<Vec<(&'static str, String)>>> = OnceLock::new();
    let run = RUN.get_or_init(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("a clock after the epoch")
            .as_nanos()
    });
    let mut names = NAMES
        .get_or_init(Default::default)
        .lock()
        .expect("names lock");
    if let Some((_, name)) = names.iter().find(|(known, _)| *known == base) {
        return name.clone();
    }
    let name = format!(
        "ruststream-it.redelivery.{base}.{run}.{}",
        N.fetch_add(1, Ordering::Relaxed)
    );
    names.push((base, name.clone()));
    name
}

/// Never succeeds, so the delay and then the cap decide where the message goes.
#[subscriber(RedisStream::new(key("stream")).group("workers"))]
async fn stream_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(RedisList::new(key("reliable")).reliable())]
async fn reliable_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(RedisList::new(key("plain")))]
async fn plain_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(RedisPubSub::new(key("channel")))]
async fn channel_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

async fn connected(url: &str) -> ConnectedRedisBroker {
    RedisBroker::standalone(url)
        .connect()
        .await
        .expect("connect to redis")
}

/// Waits for the one message the dead-letter destination receives and checks it is the original,
/// carried there after one deferred copy: two copies were published for it, so its retry count is
/// two.
async fn assert_dead_lettered<S: Subscriber>(subscription: &mut S) {
    let mut deliveries = Box::pin(subscription.stream());
    let delivered = tokio::time::timeout(WAIT, deliveries.next())
        .await
        .expect("the dead-letter destination received nothing: the copy was lost on the way")
        .expect("the dead-letter subscription ended")
        .unwrap_or_else(|_| panic!("the dead-letter subscription failed"));
    assert_eq!(delivered.payload(), BODY);
    assert_eq!(
        delivered.headers().get(RETRY_COUNT_HEADER),
        Some(b"2".as_slice())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_copy_and_its_dead_letter_leave_through_xadd() {
    let Some(url) = redis_url() else {
        return;
    };
    let dead = key("stream.dead");
    let app = RustStream::new(AppInfo::new("redelivery", "0.1.0")).with_broker(
        RedisBroker::standalone(url.clone()),
        |b| {
            b.include(stream_handler)
                .max_attempts(nonzero!(2u32))
                .dead_letter(dead.clone())
        },
    );
    let watcher = connected(&url).await;
    let mut dead_letters = watcher
        .subscribe(
            RedisStream::new(dead.clone())
                .group("check")
                .start_id(StreamStart::Beginning),
        )
        .await
        .expect("watch the dead-letter stream");
    let running = app.start().await.expect("start");

    watcher
        .publisher()
        .publish(OutgoingMessage::new(key("stream").as_str(), BODY), None)
        .await
        .expect("publish");
    assert_dead_lettered(&mut dead_letters).await;

    running.shutdown().await.expect("shutdown");
    watcher.shutdown().await.expect("shutdown watcher");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reliable_list_copy_and_its_dead_letter_leave_through_lpush() {
    let Some(url) = redis_url() else {
        return;
    };
    let dead = key("reliable.dead");
    let app = RustStream::new(AppInfo::new("redelivery", "0.1.0")).with_broker(
        RedisBroker::standalone(url.clone()),
        |b| {
            b.include(reliable_handler)
                .max_attempts(nonzero!(2u32))
                .dead_letter(dead.clone())
        },
    );
    let watcher = connected(&url).await;
    let mut dead_letters = watcher
        .subscribe_list(RedisList::new(dead.clone()))
        .await
        .expect("watch the dead-letter list");
    let running = app.start().await.expect("start");

    watcher
        .list_publisher(RedisListPublish::new())
        .publish(OutgoingMessage::new(key("reliable").as_str(), BODY), None)
        .await
        .expect("publish");
    assert_dead_lettered(&mut dead_letters).await;

    running.shutdown().await.expect("shutdown");
    watcher.shutdown().await.expect("shutdown watcher");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plain_list_copy_and_its_dead_letter_leave_through_lpush() {
    let Some(url) = redis_url() else {
        return;
    };
    let dead = key("plain.dead");
    let app = RustStream::new(AppInfo::new("redelivery", "0.1.0")).with_broker(
        RedisBroker::standalone(url.clone()),
        |b| {
            b.include(plain_handler)
                .max_attempts(nonzero!(2u32))
                .dead_letter(dead.clone())
        },
    );
    let watcher = connected(&url).await;
    let mut dead_letters = watcher
        .subscribe_list(RedisList::new(dead.clone()))
        .await
        .expect("watch the dead-letter list");
    let running = app.start().await.expect("start");

    watcher
        .list_publisher(RedisListPublish::new())
        .publish(OutgoingMessage::new(key("plain").as_str(), BODY), None)
        .await
        .expect("publish");
    assert_dead_lettered(&mut dead_letters).await;

    running.shutdown().await.expect("shutdown");
    watcher.shutdown().await.expect("shutdown watcher");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_channel_copy_and_its_dead_letter_leave_through_publish() {
    let Some(url) = redis_url() else {
        return;
    };
    let dead = key("channel.dead");
    let app = RustStream::new(AppInfo::new("redelivery", "0.1.0")).with_broker(
        RedisBroker::standalone(url.clone()),
        |b| {
            b.include(channel_handler)
                .max_attempts(nonzero!(2u32))
                .dead_letter(dead.clone())
        },
    );
    let watcher = connected(&url).await;
    let mut dead_letters = watcher
        .subscribe_pubsub(RedisPubSub::new(dead.clone()))
        .await
        .expect("watch the dead-letter channel");
    let running = app.start().await.expect("start");

    watcher
        .pubsub_publisher(RedisPubSubPublish::new())
        .publish(OutgoingMessage::new(key("channel").as_str(), BODY), None)
        .await
        .expect("publish");
    assert_dead_lettered(&mut dead_letters).await;

    running.shutdown().await.expect("shutdown");
    watcher.shutdown().await.expect("shutdown watcher");
}

// The same with a window: the retry's settle rides the window, and the copy and the move leave
// through the form's own publish.

#[subscriber(RedisStream::new(key("windowed-stream")).group("workers"))]
async fn windowed_stream_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(RedisList::new(key("atomic-list")).reliable())]
async fn atomic_list_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(RedisPubSub::new(key("windowed-channel")))]
async fn windowed_channel_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(RedisPubSubPattern::new(format!("{}.*", key("windowed-pattern"))))]
async fn windowed_pattern_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(RedisPubSubPattern::new(format!("{}.*", key("atomic-pattern"))))]
async fn atomic_pattern_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_windowed_stream_copy_and_its_dead_letter_leave_through_xadd() {
    let Some(url) = redis_url() else {
        return;
    };
    let dead = key("windowed-stream.dead");
    let app = RustStream::new(AppInfo::new("redelivery", "0.1.0")).with_broker(
        RedisBroker::standalone(url.clone()),
        |b| {
            b.include(windowed_stream_handler.pipeline())
                .max_attempts(nonzero!(2u32))
                .dead_letter(dead.clone())
        },
    );
    let watcher = connected(&url).await;
    let mut dead_letters = watcher
        .subscribe(RedisStream::new(dead.clone()).group("check"))
        .await
        .expect("watch the dead-letter stream");
    let running = app.start().await.expect("start");

    watcher
        .publisher()
        .publish(
            OutgoingMessage::new(key("windowed-stream").as_str(), BODY),
            None,
        )
        .await
        .expect("publish");
    assert_dead_lettered(&mut dead_letters).await;

    running.shutdown().await.expect("shutdown");
    watcher.shutdown().await.expect("shutdown watcher");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_atomic_list_copy_and_its_dead_letter_leave_through_lpush() {
    let Some(url) = redis_url() else {
        return;
    };
    let dead = key("atomic-list.dead");
    let app = RustStream::new(AppInfo::new("redelivery", "0.1.0")).with_broker(
        RedisBroker::standalone(url.clone()),
        |b| {
            b.include(atomic_list_handler.pipeline().atomic())
                .max_attempts(nonzero!(2u32))
                .dead_letter(dead.clone())
        },
    );
    let watcher = connected(&url).await;
    let mut dead_letters = watcher
        .subscribe_list(RedisList::new(dead.clone()))
        .await
        .expect("watch the dead-letter list");
    let running = app.start().await.expect("start");

    watcher
        .list_publisher(RedisListPublish::new())
        .publish(
            OutgoingMessage::new(key("atomic-list").as_str(), BODY),
            None,
        )
        .await
        .expect("publish");
    assert_dead_lettered(&mut dead_letters).await;

    running.shutdown().await.expect("shutdown");
    watcher.shutdown().await.expect("shutdown watcher");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_windowed_channel_copy_and_its_dead_letter_leave_through_publish() {
    let Some(url) = redis_url() else {
        return;
    };
    let dead = key("windowed-channel.dead");
    let app = RustStream::new(AppInfo::new("redelivery", "0.1.0")).with_broker(
        RedisBroker::standalone(url.clone()),
        |b| {
            b.include(windowed_channel_handler.pipeline())
                .max_attempts(nonzero!(2u32))
                .dead_letter(dead.clone())
        },
    );
    let watcher = connected(&url).await;
    let mut dead_letters = watcher
        .subscribe_pubsub(RedisPubSub::new(dead.clone()))
        .await
        .expect("watch the dead-letter channel");
    let running = app.start().await.expect("start");

    watcher
        .pubsub_publisher(RedisPubSubPublish::new())
        .publish(
            OutgoingMessage::new(key("windowed-channel").as_str(), BODY),
            None,
        )
        .await
        .expect("publish");
    assert_dead_lettered(&mut dead_letters).await;

    running.shutdown().await.expect("shutdown");
    watcher.shutdown().await.expect("shutdown watcher");
}

/// Runs one pipelined pattern registration to its cap. A pattern names no channel, so the mount
/// site names the one its copies go to; that channel matches the pattern, and the copy comes back
/// until the cap moves it to the dead-letter channel, which the pattern does not match.
async fn pattern_moves_at_the_cap(url: String, base: &'static str, app: RustStream) {
    let dead = key(if base == "windowed-pattern" {
        "windowed-pattern-dead"
    } else {
        "atomic-pattern-dead"
    });
    let watcher = connected(&url).await;
    let mut dead_letters = watcher
        .subscribe_pubsub(RedisPubSub::new(dead.clone()))
        .await
        .expect("watch the dead-letter channel");
    let running = app.start().await.expect("start");

    watcher
        .pubsub_publisher(RedisPubSubPublish::new())
        .publish(
            OutgoingMessage::new(format!("{}.orders", key(base)).as_str(), BODY),
            None,
        )
        .await
        .expect("publish");
    assert_dead_lettered(&mut dead_letters).await;

    running.shutdown().await.expect("shutdown");
    watcher.shutdown().await.expect("shutdown watcher");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_windowed_pattern_copy_and_its_dead_letter_leave_through_publish() {
    let Some(url) = redis_url() else {
        return;
    };
    let app = RustStream::new(AppInfo::new("redelivery", "0.1.0")).with_broker(
        RedisBroker::standalone(url.clone()),
        |b| {
            b.include(windowed_pattern_handler.pipeline())
                .max_attempts(nonzero!(2u32))
                .dead_letter(key("windowed-pattern-dead"))
                .out_retry(RedisPubSubPublish::new())
                .to(format!("{}.retry", key("windowed-pattern")))
        },
    );
    pattern_moves_at_the_cap(url, "windowed-pattern", app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_atomic_pattern_copy_and_its_dead_letter_leave_through_publish() {
    let Some(url) = redis_url() else {
        return;
    };
    let app = RustStream::new(AppInfo::new("redelivery", "0.1.0")).with_broker(
        RedisBroker::standalone(url.clone()),
        |b| {
            b.include(atomic_pattern_handler.pipeline().atomic())
                .max_attempts(nonzero!(2u32))
                .dead_letter(key("atomic-pattern-dead"))
                .out_retry(RedisPubSubPublish::new())
                .to(format!("{}.retry", key("atomic-pattern")))
        },
    );
    pattern_moves_at_the_cap(url, "atomic-pattern", app).await;
}

/// How long an entry is pending before a reclaim takes it.
const IDLE: Duration = Duration::from_millis(200);

#[subscriber(
    RedisStream::reclaim(key("reclaim"), IDLE)
        .group("workers")
        .block(Duration::from_millis(50))
)]
async fn reclaim_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry()
}

#[subscriber(
    RedisStream::claiming(key("claiming"), IDLE)
        .group("workers")
        .block(Duration::from_millis(50))
        .delayed_retry(DelayedRetry::DurableZset { key: key("claiming.delayed"), ttl: None })
)]
async fn claiming_zset_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

/// Waits for the dead-letter copy, while `ghost` takes each new entry of `source` and never
/// settles it, the way a worker that dies mid-handler leaves it.
async fn dead_letter_count<S: Subscriber>(
    subscription: &mut S,
    ghost: Option<(&Pool, &str)>,
) -> String {
    let mut deliveries = Box::pin(subscription.stream());
    let until = Instant::now() + WAIT;
    loop {
        if let Some((pool, source)) = ghost {
            let _: Value = pool
                .xreadgroup("workers", "ghost", Some(1), Some(20), false, source, ">")
                .await
                .expect("ghost read");
        }
        if let Ok(next) = tokio::time::timeout(Duration::from_millis(20), deliveries.next()).await {
            let delivered = next
                .expect("the dead-letter subscription ended")
                .unwrap_or_else(|_| panic!("the dead-letter subscription failed"));
            return delivered
                .headers()
                .get_str(RETRY_COUNT_HEADER)
                .expect("a retry count")
                .to_owned();
        }
        assert!(
            Instant::now() < until,
            "the dead-letter destination received nothing: the cap never applied"
        );
    }
}

#[subscriber(
    RedisStream::reclaim(key("reclaim.windowed"), IDLE)
        .group("workers")
        .block(Duration::from_millis(50))
)]
async fn windowed_reclaim_handler(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry()
}

/// A worker that dies on every copy and a reclaim that retries it: each requeue appends a new
/// entry, and the cap still counts every delivery.
macro_rules! reclaimed_poison_reaches_the_dead_letter {
    ($test:ident, $handler:expr, $base:literal) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $test() {
            let Some(url) = redis_url() else {
                return;
            };
            let source = key($base);
            let dead = key(concat!($base, ".dead"));
            let app = RustStream::new(AppInfo::new("redelivery", "0.1.0")).with_broker(
                RedisBroker::standalone(url.clone()),
                |b| {
                    b.include($handler)
                        .max_attempts(nonzero!(3u32))
                        .dead_letter(dead.clone())
                },
            );
            let watcher = connected(&url).await;
            let mut dead_letters = watcher
                .subscribe(
                    RedisStream::new(dead.clone())
                        .group("check")
                        .start_id(StreamStart::Beginning),
                )
                .await
                .expect("watch the dead-letter stream");
            let running = app.start().await.expect("start");
            watcher
                .publisher()
                .publish(OutgoingMessage::new(source.as_str(), BODY), None)
                .await
                .expect("publish");

            // Two deliveries to the ghost and two to the reclaim: the fourth is past the cap, and
            // the dead-letter copy adds one to the two the requeued entry carried.
            let pool = watcher.pool_handle().expect("a live pool");
            let count = dead_letter_count(&mut dead_letters, Some((&pool, &source))).await;
            assert_eq!(count, "3");

            running.shutdown().await.expect("shutdown");
            watcher.shutdown().await.expect("shutdown watcher");
        }
    };
}

reclaimed_poison_reaches_the_dead_letter!(
    a_reclaimed_poison_entry_reaches_the_dead_letter,
    reclaim_handler,
    "reclaim"
);
reclaimed_poison_reaches_the_dead_letter!(
    a_windowed_reclaimed_poison_entry_reaches_the_dead_letter,
    windowed_reclaim_handler.pipeline(),
    "reclaim.windowed"
);

/// The same for a claiming subscription whose delayed copies wait in a sorted set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claiming_stream_reaches_the_cap_through_delayed_copies() {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let dead = key("claiming.dead");
    let app = RustStream::new(AppInfo::new("redelivery", "0.1.0")).with_broker(
        RedisBroker::standalone(url.clone()),
        |b| {
            b.include(claiming_zset_handler)
                .max_attempts(nonzero!(3u32))
                .dead_letter(dead.clone())
        },
    );
    let watcher = connected(&url).await;
    let mut dead_letters = watcher
        .subscribe(
            RedisStream::new(dead.clone())
                .group("check")
                .start_id(StreamStart::Beginning),
        )
        .await
        .expect("watch the dead-letter stream");
    let running = app.start().await.expect("start");
    watcher
        .publisher()
        .publish(OutgoingMessage::new(key("claiming").as_str(), BODY), None)
        .await
        .expect("publish");

    assert_eq!(dead_letter_count(&mut dead_letters, None).await, "3");

    running.shutdown().await.expect("shutdown");
    watcher.shutdown().await.expect("shutdown watcher");
}
