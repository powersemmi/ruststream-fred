//! A retry on a claiming or reclaiming stream holds the entry: no copy, Redis's own count, the
//! delay the handler asked for. Each body runs in process and against a server.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]
#![cfg(feature = "testing")]

use std::collections::HashSet;
use std::convert::Infallible;
use std::error::Error;
use std::panic::{self, AssertUnwindSafe};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fred::clients::Pool;
use fred::interfaces::{ClientLike, KeysInterface, SortedSetsInterface, StreamsInterface};
use fred::types::{ClusterHash, CustomCommand, Value};
use futures::{FutureExt, Stream, StreamExt};
use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream::testing::{InProcess, TestApp};
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, Settle, Subscriber,
};
use ruststream_fred::context::{StreamContext, keys};
use ruststream_fred::stream::prelude::*;
use ruststream_fred::{
    ConnectedRedisBroker, DELIVERY_COUNT_HEADER, DelayedRetry, NoOp, RedisError,
    RedisGroupPosition, RedisGroupSeeker,
};
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tokio::time::timeout;

use crate::live;
use crate::live::cluster::{command, moving};
use crate::live::log::Log;
use crate::live::proxy::Proxy;

const MIN_IDLE: Duration = Duration::from_secs(2);
const SHORT: Duration = Duration::from_millis(1200);
const LONG: Duration = Duration::from_secs(5);
/// How far before and after a due time the bodies look.
const SLACK: Duration = Duration::from_millis(500);
const BLOCK: Duration = Duration::from_millis(100);

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "hold.short")]
struct Short {
    id: u64,
}

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "hold.long")]
struct Long {
    id: u64,
}

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "hold.bare")]
struct Bare {
    id: u64,
}

/// What asks the seeding handler to leave one entry pending on a consumer that is gone.
#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "hold.seed")]
struct Seed {
    key: String,
}

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "hold.seen")]
struct Seen {
    count: u64,
}

#[derive(OutSlot)]
#[publishes(Seen)]
struct Audit;

fn count<C, S>(ctx: &Context<'_, C, S>) -> u64 {
    ctx.headers()
        .get_str(DELIVERY_COUNT_HEADER)
        .and_then(|value| value.parse().ok())
        .unwrap_or_default()
}

#[subscriber(RedisStream::claiming("hold.short", MIN_IDLE).group("workers").block(BLOCK))]
async fn short(_order: &Short) -> HandlerOutcome {
    HandlerOutcome::retry_after(SHORT)
}

#[subscriber(RedisStream::claiming("hold.long", MIN_IDLE).group("workers").block(BLOCK))]
async fn long(_order: &Long) -> HandlerOutcome {
    HandlerOutcome::retry_after(LONG)
}

#[subscriber(RedisStream::claiming("hold.bare", MIN_IDLE).group("workers").block(BLOCK))]
async fn bare(_order: &Bare) -> HandlerOutcome {
    HandlerOutcome::retry_after(SHORT)
}

#[subscriber(RedisStream::new("hold.seed").group("workers").block(BLOCK))]
async fn seed(seed: &Seed, ctx: &mut Context<'_, StreamContext>) -> HandlerOutcome {
    leave_pending(ctx.context(keys::FredPool).clone(), &seed.key).await
}

/// Adds an entry to `key` and reads it as a consumer that is gone.
async fn leave_pending(pool: Pool, key: &str) -> HandlerOutcome {
    let _: String = pool
        .xadd(key, false, None::<()>, "*", ("_payload", "{\"id\":1}"))
        .await
        .expect("seed");
    let command = CustomCommand::new_static("XREADGROUP", ClusterHash::FirstKey, false);
    let args = vec![
        "GROUP", "workers", "gone", "COUNT", "1", "STREAMS", key, ">",
    ];
    let _: Value = pool.custom(command, args).await.expect("read");
    HandlerOutcome::ack()
}

#[subscriber(RedisStream::reclaim("hold.again", MIN_IDLE).group("workers").block(BLOCK))]
async fn again(
    _order: &Short,
    ctx: &mut Context<'_>,
    Out(audit): Out<impl Publisher, Audit>,
) -> HandlerOutcome {
    let seen = Seen { count: count(ctx) };
    let _ = audit.message(&seen).publish().await;
    HandlerOutcome::retry()
}

#[subscriber(RedisStream::reclaim("hold.later", MIN_IDLE).group("workers").block(BLOCK))]
async fn later(
    _order: &Long,
    ctx: &mut Context<'_>,
    Out(audit): Out<impl Publisher, Audit>,
) -> HandlerOutcome {
    let seen = Seen { count: count(ctx) };
    let _ = audit.message(&seen).publish().await;
    HandlerOutcome::retry_after(SHORT)
}

#[subscriber(RedisStream::reclaim("hold.bare.again", MIN_IDLE).group("workers").block(BLOCK))]
async fn bare_again(_order: &Bare) -> HandlerOutcome {
    HandlerOutcome::retry()
}

fn app(url: &str) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("hold", "0.1.0")).with_broker(RedisBroker::standalone(url), |b| {
        b.include(short)
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.short.dead")
            .include(long)
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.long.dead")
            .include(bare.envelope(NoOp))
            .max_attempts(nonzero!(3u32))
    })
}

/// The same subscriptions in pipelined windows, one of each mode atomic.
fn windowed_app(url: &str) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("hold", "0.1.0")).with_broker(RedisBroker::standalone(url), |b| {
        b.include(short.pipeline())
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.short.dead")
            .include(long.pipeline().atomic())
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.long.dead")
            .include(bare.envelope(NoOp))
            .max_attempts(nonzero!(3u32))
    })
}

fn windowed_reclaim_app(url: &str) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("hold", "0.1.0")).with_broker(RedisBroker::standalone(url), |b| {
        b.include(seed)
            .include(again.pipeline())
            .out(Audit, Publish)
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.again.dead")
            .include(later.pipeline().atomic())
            .out(Audit, Publish)
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.later.dead")
            .include(bare_again.envelope(NoOp))
            .max_attempts(nonzero!(3u32))
    })
}

#[tokio::test(start_paused = true)]
async fn a_window_holds_the_entries_it_retries_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(windowed_app("redis://localhost:6379")).await?;
    a_claiming_retry_waits_the_delay_and_reaches_its_dead_letter(tb).await?;
    let tb = TestApp::start(windowed_reclaim_app("redis://localhost:6379")).await?;
    a_reclaim_retry_makes_no_copy(tb).await
}

/// Apart from the claiming ones, for a server older than `XREADGROUP CLAIM`.
fn reclaim_app(url: &str) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("hold", "0.1.0")).with_broker(RedisBroker::standalone(url), |b| {
        b.include(seed)
            .include(again)
            .out(Audit, Publish)
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.again.dead")
            .include(later)
            .out(Audit, Publish)
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.later.dead")
            .include(bare_again.envelope(NoOp))
            .max_attempts(nonzero!(3u32))
    })
}

macro_rules! arrives_after {
    ($tb:ident, $name:literal, $delay:ident, $calls:expr) => {
        // After the first retry the look before it left the clock `SLACK` past the delivery.
        let passed = if $calls > 2 { SLACK } else { Duration::ZERO };
        $tb.advance($delay - SLACK - passed).await?;
        $tb.broker::<RedisBroker>()
            .subscriber($name)
            .assert_called($calls - 1);
        $tb.advance(SLACK * 2).await?;
        $tb.broker::<RedisBroker>()
            .subscriber($name)
            .assert_called($calls);
    };
}

/// Shorter and longer than `min_idle`, under a cap of three, with and without headers. `NoOp`
/// declares no dead letter: the runtime stamps a header on that copy, which `NoOp` cannot carry.
async fn a_claiming_retry_waits_the_delay_and_reaches_its_dead_letter(
    tb: TestApp<()>,
) -> Result<(), Box<dyn Error>> {
    let redis = tb.broker::<RedisBroker>();
    redis.message(&Short { id: 1 }).publish().await?;
    arrives_after!(tb, "hold.short", SHORT, 2);
    arrives_after!(tb, "hold.short", SHORT, 3);
    redis
        .published::<Short>("hold.short.dead")
        .assert_called_once();
    // No copy was made.
    redis.published::<Short>("hold.short").assert_called_once();

    redis.message(&Long { id: 2 }).publish().await?;
    arrives_after!(tb, "hold.long", LONG, 2);
    arrives_after!(tb, "hold.long", LONG, 3);
    redis
        .published::<Long>("hold.long.dead")
        .assert_called_once();
    redis.published::<Long>("hold.long").assert_called_once();

    redis.message(&Bare { id: 3 }).publish().await?;
    arrives_after!(tb, "hold.bare", SHORT, 2);
    arrives_after!(tb, "hold.bare", SHORT, 3);
    // Rejected at the cap: nothing brings it back.
    tb.advance(MIN_IDLE + SLACK).await?;
    redis.subscriber("hold.bare").assert_called(3);
    tb.shutdown().await?;
    Ok(())
}

/// Each entry was delivered once to a consumer that is gone, so the handler sees counts two and
/// three: a copy would start at one.
async fn a_reclaim_retry_makes_no_copy(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
    let redis = tb.broker::<RedisBroker>();
    for (key, name, dead) in [
        ("hold.again", "hold.again", Some("hold.again.dead")),
        ("hold.later", "hold.later", Some("hold.later.dead")),
        ("hold.bare.again", "hold.bare.again", None),
    ] {
        redis
            .message(&Seed {
                key: key.to_owned(),
            })
            .publish()
            .await?;
        tb.advance(MIN_IDLE + SLACK).await?;
        if name == "hold.later" {
            redis.subscriber(name).assert_called(1);
            tb.advance(SHORT + SLACK).await?;
        }
        redis.subscriber(name).assert_called(2);
        if let Some(dead) = dead {
            redis.published::<Short>(dead).assert_called_once();
        } else {
            tb.advance(MIN_IDLE + SLACK).await?;
            redis.subscriber(name).assert_called(2);
        }
    }
    let seen = redis.published::<Seen>("hold.seen");
    let counts: Vec<Seen> = seen
        .messages()
        .iter()
        .map(|message| serde_json::from_slice(message.payload()).expect("a count"))
        .collect();
    assert_eq!(
        counts,
        [2, 3, 2, 3].map(|count| Seen { count }),
        "the count is Redis's own"
    );
    tb.shutdown().await?;
    Ok(())
}

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "hold.queued")]
struct Queued {
    id: u64,
}

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "hold.queued.seed")]
struct QueuedSeed {
    key: String,
}

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "hold.old")]
struct Old {
    id: u64,
}

/// The delay queue a subscription of the released version names.
fn delay_queue(key: &str) -> DelayedRetry {
    DelayedRetry::DurableZset {
        key: key.to_owned(),
        ttl: None,
    }
}

#[subscriber(RedisStream::claiming("hold.queued", MIN_IDLE).group("workers").block(BLOCK).delayed_retry(delay_queue("hold.queued.delayed")))]
async fn queued(_order: &Queued) -> HandlerOutcome {
    HandlerOutcome::retry_after(SHORT)
}

#[subscriber(RedisStream::reclaim("hold.queued.again", MIN_IDLE).group("workers").block(BLOCK).delayed_retry(delay_queue("hold.queued.again.delayed")))]
async fn queued_again(
    _order: &Short,
    ctx: &mut Context<'_>,
    Out(audit): Out<impl Publisher, Audit>,
) -> HandlerOutcome {
    let seen = Seen { count: count(ctx) };
    let _ = audit.message(&seen).publish().await;
    HandlerOutcome::retry_after(SHORT)
}

/// The seed of its own stream, so that the two reclaim apps do not read each other's.
#[subscriber(RedisStream::new("hold.queued.seed").group("workers").block(BLOCK))]
async fn queued_seed(seed: &QueuedSeed, ctx: &mut Context<'_, StreamContext>) -> HandlerOutcome {
    leave_pending(ctx.context(keys::FredPool).clone(), &seed.key).await
}

/// Stands for the released version: its retry leaves a copy in the delay queue.
#[subscriber(RedisStream::new("hold.old").group("before").block(BLOCK).delayed_retry(delay_queue("hold.old.delayed")))]
async fn before(_order: &Old, ctx: &mut Context<'_>) -> HandlerOutcome {
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_none() {
        HandlerOutcome::retry_after(SHORT)
    } else {
        HandlerOutcome::ack()
    }
}

#[subscriber(RedisStream::claiming("hold.old", MIN_IDLE).group("workers").block(BLOCK).delayed_retry(delay_queue("hold.old.delayed")))]
async fn updated(_order: &Old) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn queued_app(url: &str) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("hold", "0.1.0")).with_broker(RedisBroker::standalone(url), |b| {
        b.include(queued)
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.queued.dead")
    })
}

fn queued_reclaim_app(url: &str) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("hold", "0.1.0")).with_broker(RedisBroker::standalone(url), |b| {
        b.include(queued_seed)
            .include(queued_again)
            .out(Audit, Publish)
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.queued.again.dead")
    })
}

fn old_copies_app(url: &str) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("hold", "0.1.0")).with_broker(RedisBroker::standalone(url), |b| {
        b.include(before).include(updated)
    })
}

/// The step is accepted and the delay is a hold: no copy, so the cap is reached.
async fn a_delayed_retry_on_claiming_holds_the_entry(
    tb: TestApp<()>,
) -> Result<(), Box<dyn Error>> {
    let redis = tb.broker::<RedisBroker>();
    redis.message(&Queued { id: 1 }).publish().await?;
    arrives_after!(tb, "hold.queued", SHORT, 2);
    arrives_after!(tb, "hold.queued", SHORT, 3);
    redis
        .published::<Queued>("hold.queued.dead")
        .assert_called_once();
    redis
        .published::<Queued>("hold.queued")
        .assert_called_once();
    tb.shutdown().await?;
    Ok(())
}

async fn a_delayed_retry_on_reclaim_holds_the_entry(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
    let redis = tb.broker::<RedisBroker>();
    redis
        .message(&QueuedSeed {
            key: "hold.queued.again".to_owned(),
        })
        .publish()
        .await?;
    tb.advance(MIN_IDLE + SLACK).await?;
    redis.subscriber("hold.queued.again").assert_called(1);
    tb.advance(SHORT + SLACK).await?;
    redis.subscriber("hold.queued.again").assert_called(2);
    redis
        .published::<Short>("hold.queued.again.dead")
        .assert_called_once();
    tb.shutdown().await?;
    Ok(())
}

/// A copy the released version left in the delay queue is still swept back and delivered.
async fn a_copy_in_the_delay_queue_is_still_delivered(
    tb: TestApp<()>,
) -> Result<(), Box<dyn Error>> {
    let redis = tb.broker::<RedisBroker>();
    redis.message(&Old { id: 1 }).publish().await?;
    // Both groups read the entry, and then the copy.
    redis.subscriber("hold.old").assert_called(2);
    tb.advance(SHORT + SLACK).await?;
    redis.subscriber("hold.old").assert_called(4);
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn delayed_retry_is_a_hold_in_process() -> Result<(), Box<dyn Error>> {
    let log = Log::default();
    let _capture = log.capture();
    let tb = TestApp::start(queued_app("redis://localhost:6379")).await?;
    a_delayed_retry_on_claiming_holds_the_entry(tb).await?;
    let warned: Vec<String> = log
        .lines()
        .into_iter()
        .filter(|line| line.starts_with("WARN") && line.contains("delayed_retry"))
        .collect();
    assert_eq!(warned.len(), 1, "{warned:?}");
    let tb = TestApp::start(queued_reclaim_app("redis://localhost:6379")).await?;
    a_delayed_retry_on_reclaim_holds_the_entry(tb).await?;
    let tb = TestApp::start(old_copies_app("redis://localhost:6379")).await?;
    a_copy_in_the_delay_queue_is_still_delivered(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delayed_retry_is_a_hold_live() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    clear_keys(&url, &["queued", "queued.delayed"]).await?;
    a_delayed_retry_on_claiming_holds_the_entry(TestApp::start_live(queued_app(&url)).await?).await
}

/// The update itself: the released version leaves a copy in the queue and stops, and the claiming
/// subscription that follows it sweeps the copy back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_copy_left_in_the_delay_queue_is_delivered() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let (key, queue) = ("hold.live.old", "hold.live.old.delayed");
    let broker = connect(&url).await?;
    let _: i64 = broker.pool_handle()?.del(vec![key, queue]).await?;
    let released = RedisStream::new(key)
        .group("workers")
        .delayed_retry(delay_queue(queue));
    let mut subscriber = broker.subscribe(released).await?;
    publish(&broker, key, 1).await?;
    let first = Box::pin(subscriber.stream())
        .next()
        .await
        .expect("delivery")?;
    first.nack_after(SHORT).await?;
    drop(subscriber);

    let updated = claiming(key, MIN_IDLE)
        .block(BLOCK)
        .delayed_retry(delay_queue(queue));
    let mut subscriber = broker.subscribe(updated).await?;
    let copy = timeout(LONG, Box::pin(subscriber.stream()).next())
        .await?
        .expect("the copy")?;
    assert_eq!(copy.headers().get_str(RETRY_COUNT_HEADER), Some("1"));
    copy.ack().await?;
    drop(subscriber);
    broker.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delayed_retry_on_reclaim_is_a_hold_live() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    clear_keys(
        &url,
        &["queued.seed", "queued.again", "queued.again.delayed"],
    )
    .await?;
    a_delayed_retry_on_reclaim_holds_the_entry(TestApp::start_live(queued_reclaim_app(&url)).await?)
        .await
}

/// Deletes what a killed run left behind.
async fn clear_keys(url: &str, names: &[&str]) -> Result<(), Box<dyn Error>> {
    let broker = RedisBroker::standalone(url).connect().await?;
    for name in names {
        let keys = vec![format!("hold.{name}"), format!("hold.{name}.dead")];
        let _: i64 = broker.pool_handle()?.del(keys).await?;
    }
    broker.shutdown().await?;
    Ok(())
}

/// Past `min_idle` by little, so a replay can start before the last renewal of the old hold.
const WIDE: Duration = Duration::from_secs(6);
const PAST_WIDE: Duration = Duration::from_millis(6500);
/// When the group is moved back under `WIDE`, and how long the replay then works: past the old
/// due time, and within `min_idle` of its own start.
const REWIND_AT: Duration = Duration::from_millis(1500);
const REPLAY_WORK: Duration = Duration::from_millis(5500);

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "hold.replayed")]
struct Replayed {
    rewind: bool,
}

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "hold.overdue")]
struct Overdue {
    rewind: bool,
}

/// How often the entry under test ran, and whether its group was moved back.
#[derive(Clone, Default)]
struct Replays(Arc<(AtomicUsize, AtomicBool)>);

impl Replays {
    /// Whether the group was already moved back; it is from now on.
    fn rewound(&self) -> bool {
        self.0.1.swap(true, Ordering::SeqCst)
    }

    /// Moves the group back to the start of its stream, the first time it is asked.
    async fn rewind(&self, group: &RedisGroupSeeker) -> HandlerOutcome {
        if !self.rewound() {
            group
                .seek(RedisGroupPosition::beginning())
                .await
                .expect("seek");
        }
        HandlerOutcome::ack()
    }

    fn run(&self) -> usize {
        self.0.0.fetch_add(1, Ordering::SeqCst)
    }
}

#[subscriber(RedisStream::claiming("hold.replayed", MIN_IDLE).group("workers").block(BLOCK))]
async fn replayed(
    order: &Replayed,
    ctx: &mut Context<'_, StreamContext, Replays>,
) -> HandlerOutcome {
    if order.rewind {
        return ctx.state().rewind(ctx.context(keys::SeekHandle)).await;
    }
    match ctx.state().run() {
        0 => HandlerOutcome::retry_after(LONG),
        1 => HandlerOutcome::retry_after(SHORT),
        _ => HandlerOutcome::ack(),
    }
}

#[subscriber(RedisStream::claiming("hold.overdue", WIDE).group("workers").block(BLOCK))]
async fn overdue(order: &Overdue, ctx: &mut Context<'_, StreamContext, Replays>) -> HandlerOutcome {
    if order.rewind {
        if !ctx.state().rewound() {
            // Moved as another instance moves it: `seek` also drops what a read beside this
            // handler selected before it returned.
            let pool = ctx.context(keys::FredPool);
            let _: () = pool
                .xgroup_setid("hold.overdue", "workers", "0")
                .await
                .expect("moved back");
        }
        return HandlerOutcome::ack();
    }
    match ctx.state().run() {
        0 => HandlerOutcome::retry_after(PAST_WIDE),
        1 => {
            // The handler's own work.
            tokio::time::sleep(REPLAY_WORK).await;
            HandlerOutcome::ack()
        }
        _ => HandlerOutcome::ack(),
    }
}

fn replayed_app(url: &str) -> impl App<State = Replays> {
    RustStream::new(AppInfo::new("hold", "0.1.0"))
        .on_startup(|()| async { Ok::<_, Infallible>(Replays::default()) })
        .with_broker(RedisBroker::standalone(url), |b| b.include(replayed))
}

fn overdue_app(url: &str) -> impl App<State = Replays> {
    RustStream::new(AppInfo::new("hold", "0.1.0"))
        .on_startup(|()| async { Ok::<_, Infallible>(Replays::default()) })
        .with_broker(RedisBroker::standalone(url), |b| {
            b.include(overdue).workers(Workers::pool(nonzero!(2usize)))
        })
}

/// The group is moved back over a held entry. Its replay asks for a delay of its own, and that is
/// the one it gets.
async fn a_replayed_entry_waits_its_own_delay(tb: TestApp<Replays>) -> Result<(), Box<dyn Error>> {
    let redis = tb.broker::<RedisBroker>();
    redis.message(&Replayed { rewind: false }).publish().await?;
    tb.advance(SLACK).await?;
    redis.message(&Replayed { rewind: true }).publish().await?;
    tb.advance(SHORT + SLACK).await?;
    // The entry and the message that moved the group, both twice, and the entry's retry.
    redis.subscriber("hold.replayed").assert_called(5);
    tb.shutdown().await?;
    Ok(())
}

/// A replay that asks its own renewal nothing and works past the old due time is delivered once.
async fn a_replayed_entry_is_not_claimed_at_the_old_due_time(
    tb: TestApp<Replays>,
) -> Result<(), Box<dyn Error>> {
    let redis = tb.broker::<RedisBroker>();
    redis.message(&Overdue { rewind: false }).publish().await?;
    tb.advance(REWIND_AT).await?;
    redis.message(&Overdue { rewind: true }).publish().await?;
    tb.advance(PAST_WIDE).await?;
    redis.subscriber("hold.overdue").assert_called(4);
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_seek_back_ends_the_hold_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(replayed_app("redis://localhost:6379")).await?;
    a_replayed_entry_waits_its_own_delay(tb).await
}

#[tokio::test(start_paused = true)]
async fn a_seek_back_leaves_no_old_due_time_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(overdue_app("redis://localhost:6379")).await?;
    a_replayed_entry_is_not_claimed_at_the_old_due_time(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_seek_back_ends_the_hold() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    clear_keys(&url, &["replayed"]).await?;
    let tb = TestApp::start_live(replayed_app(&url)).await?;
    a_replayed_entry_waits_its_own_delay(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_seek_back_leaves_no_old_due_time() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    clear_keys(&url, &["overdue"]).await?;
    let tb = TestApp::start_live(overdue_app(&url)).await?;
    a_replayed_entry_is_not_claimed_at_the_old_due_time(tb).await
}

#[tokio::test(start_paused = true)]
async fn claiming_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(app("redis://localhost:6379")).await?;
    a_claiming_retry_waits_the_delay_and_reaches_its_dead_letter(tb).await
}

#[tokio::test(start_paused = true)]
async fn reclaim_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(reclaim_app("redis://localhost:6379")).await?;
    a_reclaim_retry_makes_no_copy(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claiming_live() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    clear_keys(&url, &["short", "long", "bare"]).await?;
    let tb = TestApp::start_live(app(&url)).await?;
    a_claiming_retry_waits_the_delay_and_reaches_its_dead_letter(tb).await?;
    // The windowed forms read the same keys, so they follow here.
    clear_keys(&url, &["short", "long", "bare"]).await?;
    let tb = TestApp::start_live(windowed_app(&url)).await?;
    a_claiming_retry_waits_the_delay_and_reaches_its_dead_letter(tb).await
}

/// On the server without `XREADGROUP CLAIM`, the one `reclaim` is for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reclaim_live() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    clear_keys(&url, &["seed", "again", "later", "bare.again"]).await?;
    a_reclaim_retry_makes_no_copy(TestApp::start_live(reclaim_app(&url)).await?).await?;
    // The windowed forms read the same keys, so they follow here.
    clear_keys(&url, &["seed", "again", "later", "bare.again"]).await?;
    a_reclaim_retry_makes_no_copy(TestApp::start_live(windowed_reclaim_app(&url)).await?).await
}

fn bare_dead_app(url: &str) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("hold", "0.1.0")).with_broker(RedisBroker::standalone(url), |b| {
        b.include(bare.envelope(NoOp))
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.bare.dead")
    })
}

fn bare_reclaim_dead_app(url: &str) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("hold", "0.1.0")).with_broker(RedisBroker::standalone(url), |b| {
        b.include(seed)
            .include(bare_again.envelope(NoOp))
            .max_attempts(nonzero!(3u32))
            .dead_letter("hold.bare.again.dead")
    })
}

// A dead letter carries headers, which `NoOp` cannot write, and the delivery is acknowledged before
// the copy is published: the entry is lost, with a warning. The core changes this with
// powersemmi/ruststream#843, and these two bodies change with it.

/// Three deliveries of a claiming entry, then no dead letter and no entry.
async fn a_claiming_dead_letter_of_no_op_is_lost(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
    let redis = tb.broker::<RedisBroker>();
    redis.message(&Bare { id: 1 }).publish().await?;
    arrives_after!(tb, "hold.bare", SHORT, 2);
    arrives_after!(tb, "hold.bare", SHORT, 3);
    // Past `min_idle`, when a pending entry would have come back.
    tb.advance(MIN_IDLE + SLACK).await?;
    redis.subscriber("hold.bare").assert_called(3);
    redis.published::<Bare>("hold.bare.dead").assert_called(0);
    tb.shutdown().await?;
    Ok(())
}

/// Counts two and three of a reclaimed entry, then no dead letter and no entry.
async fn a_reclaim_dead_letter_of_no_op_is_lost(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
    let redis = tb.broker::<RedisBroker>();
    redis
        .message(&Seed {
            key: "hold.bare.again".to_owned(),
        })
        .publish()
        .await?;
    tb.advance(MIN_IDLE + SLACK).await?;
    redis.subscriber("hold.bare.again").assert_called(2);
    tb.advance(MIN_IDLE + SLACK).await?;
    redis.subscriber("hold.bare.again").assert_called(2);
    redis
        .published::<Bare>("hold.bare.again.dead")
        .assert_called(0);
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn no_op_loses_the_dead_letter_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(bare_dead_app("redis://localhost:6379")).await?;
    a_claiming_dead_letter_of_no_op_is_lost(tb).await?;
    let tb = TestApp::start(bare_reclaim_dead_app("redis://localhost:6379")).await?;
    a_reclaim_dead_letter_of_no_op_is_lost(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_no_op_loses_the_dead_letter() -> Result<(), Box<dyn Error>> {
    let (Some(claiming), Some(reclaim)) =
        (live::url("REDIS_84_TEST_URL"), live::url("REDIS_TEST_URL"))
    else {
        return Ok(());
    };
    clear_keys(&claiming, &["bare"]).await?;
    let tb = TestApp::start_live(bare_dead_app(&claiming)).await?;
    a_claiming_dead_letter_of_no_op_is_lost(tb).await?;
    clear_keys(&reclaim, &["seed", "bare.again"]).await?;
    let tb = TestApp::start_live(bare_reclaim_dead_app(&reclaim)).await?;
    a_reclaim_dead_letter_of_no_op_is_lost(tb).await
}

async fn connect(url: &str) -> Result<ConnectedRedisBroker, Box<dyn Error>> {
    Ok(RedisBroker::standalone(url).connect().await?)
}

/// A claiming subscription on `key`, with `count` entries published to it.
fn claiming(key: &str, min_idle: Duration) -> RedisStream {
    RedisStream::claiming(key, min_idle)
        .group("workers")
        .consumer("same")
}

async fn publish(
    broker: &ConnectedRedisBroker,
    key: &'static str,
    count: usize,
) -> Result<(), Box<dyn Error>> {
    let publisher = broker.publisher();
    for _ in 0..count {
        publisher
            .publish(OutgoingMessage::new(key, b"x"), None)
            .await?;
    }
    Ok(())
}

/// The group's pending entries of `key`: consumer, idle milliseconds, delivery count.
async fn pending(
    broker: &ConnectedRedisBroker,
    key: &str,
) -> Result<Vec<(String, String, u64, u64)>, Box<dyn Error>> {
    Ok(broker
        .pool_handle()?
        .xpending(key, "workers", ("-", "+", 10_u64))
        .await?)
}

/// A read that is already blocked when the retry is asked for still gets the entry on time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_blocked_read_is_woken_for_a_held_entry() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    woken(&url, "hold.live.woken", None).await
}

/// A read blocked without a limit has no end of its own to bring a held entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_read_without_a_limit_is_woken_for_a_held_entry() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    woken(&url, "hold.live.woken.unlimited", Some(Duration::ZERO)).await
}

async fn woken(
    url: &str,
    key: &'static str,
    block: Option<Duration>,
) -> Result<(), Box<dyn Error>> {
    let broker = connect(url).await?;
    let _: i64 = broker.pool_handle()?.del(key).await?;
    let mut source = claiming(key, MIN_IDLE);
    if let Some(block) = block {
        source = source.block(block);
    }
    let mut subscriber = broker.subscribe(source).await?;
    let mut stream = Box::pin(subscriber.stream());
    for delay in [SHORT, LONG] {
        publish(&broker, key, 1).await?;
        let first = stream.next().await.expect("delivery")?;
        let (came, asked) = tokio::join!(timeout(LONG * 2, stream.next()), async {
            // The read has to be blocked on the server when the retry is asked for.
            tokio::time::sleep(Duration::from_millis(300)).await;
            let asked = Instant::now();
            first.nack_after(delay).await.expect("held");
            asked
        });
        let second = came?.expect("redelivery")?;
        let waited = asked.elapsed();
        eprintln!("asked {delay:?}, came after {waited:?}");
        assert!(waited + Duration::from_millis(50) >= delay, "{waited:?}");
        assert!(waited < delay + SLACK, "{waited:?}");
        assert_eq!(second.redelivery_count(), Some(2));
        second.ack().await?;
    }
    broker.shutdown().await?;
    Ok(())
}

/// How many `XREADGROUP` the server has answered.
async fn reads(broker: &ConnectedRedisBroker) -> Result<u64, Box<dyn Error>> {
    let command = CustomCommand::new_static("INFO", ClusterHash::Random, false);
    let info: String = broker
        .pool_handle()?
        .custom(command, vec!["commandstats"])
        .await?;
    Ok(info
        .lines()
        .find_map(|line| line.strip_prefix("cmdstat_xreadgroup:calls="))
        .and_then(|rest| rest.split(',').next())
        .map_or(Ok(0), str::parse)?)
}

/// `block(0)` is the server's wait without a limit: an idle subscription stays in one read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_an_idle_claiming_read_without_a_limit_asks_once() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.idle";
    let broker = connect(&url).await?;
    let _: i64 = broker.pool_handle()?.del(key).await?;
    let mut subscriber = broker
        .subscribe(claiming(key, MIN_IDLE).block(Duration::ZERO))
        .await?;
    let mut stream = Box::pin(subscriber.stream());
    let before = reads(&broker).await?;
    assert!(
        timeout(Duration::from_secs(1), stream.next())
            .await
            .is_err(),
        "nothing was published"
    );
    let asked = reads(&broker).await? - before;
    assert!(asked <= 1, "{asked} reads in a second of idleness");
    broker.shutdown().await?;
    Ok(())
}

/// An instance whose renewal is held up on the way does not take back what another has claimed,
/// though both read as the same consumer. The other's claim is what a crash looks like too: one
/// delivery more, and only one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_late_renewal_takes_nothing_back() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.late";
    let direct = connect(&url).await?;
    let _: i64 = direct.pool_handle()?.del(key).await?;
    let proxy = Proxy::start(&url).await;
    let hung = connect(&proxy.url()).await?;
    let mut slow = hung.subscribe(claiming(key, MIN_IDLE)).await?;
    publish(&direct, key, 1).await?;
    let held = Box::pin(slow.stream()).next().await.expect("delivery")?;
    held.nack_after(LONG * 4).await?;

    proxy.stall(true);
    let mut other = direct.subscribe(claiming(key, MIN_IDLE)).await?;
    let taken = timeout(LONG, Box::pin(other.stream()).next())
        .await?
        .expect("claimed")?;
    assert_eq!(taken.redelivery_count(), Some(2), "one crash, one delivery");
    tokio::time::sleep(Duration::from_secs(1)).await;
    proxy.stall(false);
    tokio::time::sleep(Duration::from_millis(500)).await;

    let rows = pending(&direct, key).await?;
    assert_eq!(rows[0].3, 2, "{rows:?}");
    assert!(
        rows[0].2 >= 1400,
        "a late renewal reset the idle time: {rows:?}"
    );
    taken.ack().await?;
    hung.shutdown().await?;
    direct.shutdown().await?;
    Ok(())
}

/// The group is moved back while the last renewal of a held entry is on its way, and the renewal
/// reaches the server after the new delivery did. The new delivery's idle time is its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_renewal_in_flight_leaves_the_new_delivery_its_idle_time()
-> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.flight";
    let direct = connect(&url).await?;
    let _: i64 = direct.pool_handle()?.del(key).await?;
    let proxy = Proxy::start(&url).await;
    let broker = connect(&proxy.url()).await?;
    let mut subscriber = broker.subscribe(claiming(key, WIDE).block(BLOCK)).await?;
    publish(&direct, key, 1).await?;
    let mut stream = Box::pin(subscriber.stream());
    let first = stream.next().await.expect("delivery")?;
    first.nack_after(PAST_WIDE).await?;
    let before = proxy.scripts();
    proxy.stall_scripts(true);
    let (came, sent) = tokio::join!(timeout(LONG, stream.next()), async {
        // The first round is due a third of `min_idle` after the retry, and waits that long for
        // its answer.
        tokio::time::sleep(WIDE / 3 + SLACK / 2).await;
        let sent = proxy.scripts() - before;
        let _: () = direct
            .pool_handle()
            .expect("pool")
            .xgroup_setid(key, "workers", "0")
            .await
            .expect("moved back");
        tokio::time::sleep(SLACK).await;
        proxy.stall_scripts(false);
        sent
    });
    let second = came?.expect("redelivery")?;
    assert_eq!(sent, 1, "a renewal was on its way");
    tokio::time::sleep(SLACK).await;
    let rows = pending(&direct, key).await?;
    assert_eq!(rows[0].3, 1, "{rows:?}");
    assert!(
        rows[0].2 < 1000,
        "the idle time is the held delivery's: {rows:?}"
    );
    second.ack().await?;
    broker.shutdown().await?;
    direct.shutdown().await?;
    Ok(())
}

/// A thousand held entries cost two commands per third of `min_idle`, stay at their count, and a
/// shutdown waits for none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_many_held_entries_share_their_renewals() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.many";
    let min_idle = Duration::from_millis(1500);
    let proxy = Proxy::start(&url).await;
    let broker = connect(&proxy.url()).await?;
    let _: i64 = broker.pool_handle()?.del(key).await?;
    let mut subscriber = broker.subscribe(claiming(key, min_idle)).await?;
    publish(&broker, key, 1000).await?;
    let mut stream = Box::pin(subscriber.stream());
    for _ in 0..1000 {
        let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
        message.nack_after(Duration::from_secs(60)).await?;
    }
    let before = proxy.scripts();
    tokio::time::sleep(min_idle * 2).await;
    let commands = proxy.scripts() - before;
    eprintln!("{commands} commands for 1000 held entries in six periods of renewal");
    assert!((10..=14).contains(&commands), "{commands}");
    let rows = pending(&broker, key).await?;
    assert!(
        rows.iter().all(|row| row.3 == 1 && row.2 < 1500),
        "{rows:?}"
    );

    let stopping = Instant::now();
    drop(stream);
    drop(subscriber);
    broker.shutdown().await?;
    assert!(stopping.elapsed() < Duration::from_secs(1));
    Ok(())
}

/// Sends `ACL <args>`.
async fn acl(admin: &ConnectedRedisBroker, args: &[&str]) -> Result<(), Box<dyn Error>> {
    let command = CustomCommand::new_static("ACL", ClusterHash::Random, false);
    let _: Value = admin.pool_handle()?.custom(command, args.to_vec()).await?;
    Ok(())
}

/// Runs `body` with `user` on the server, allowed `+@all` and then `rules`, and takes the user
/// away, after a panic too.
async fn with_user<F>(url: &str, user: &str, rules: &[&str], body: F) -> Result<(), Box<dyn Error>>
where
    F: AsyncFnOnce(ConnectedRedisBroker, &ConnectedRedisBroker),
{
    let admin = connect(url).await?;
    let mut setup = vec![
        "SETUSER", user, "reset", "on", ">secret", "~*", "&*", "+@all",
    ];
    setup.extend_from_slice(rules);
    acl(&admin, &setup).await?;
    let ran = AssertUnwindSafe(async {
        let broker = RedisBroker::standalone(url)
            .credentials(user, "secret")
            .connect()
            .await
            .expect("connect as the user");
        body(broker, &admin).await;
    })
    .catch_unwind()
    .await;
    acl(&admin, &["DELUSER", user]).await?;
    ran.unwrap_or_else(|failed| panic::resume_unwind(failed));
    admin.shutdown().await?;
    Ok(())
}

fn warnings(log: &Log, text: &str) -> usize {
    log.lines()
        .iter()
        .filter(|line| line.starts_with("WARN") && line.contains(text))
        .count()
}

/// Publishes one entry to `key` and hands back its delivery.
async fn first_of<S, M>(
    broker: &ConnectedRedisBroker,
    key: &'static str,
    stream: &mut S,
) -> Result<M, Box<dyn Error>>
where
    S: Stream<Item = Result<M, RedisError>> + Unpin,
{
    publish(broker, key, 1).await?;
    Ok(timeout(LONG, stream.next()).await?.expect("delivery")?)
}

fn reclaiming(key: &str) -> RedisStream {
    RedisStream::reclaim(key, MIN_IDLE)
        .group("workers")
        .block(BLOCK)
}

/// An entry read by a consumer that is gone, which is what a `reclaim` subscription delivers.
async fn abandon(admin: &ConnectedRedisBroker, key: &str) {
    let pool = admin.pool_handle().expect("pool");
    let _: HandlerOutcome = leave_pending(pool.clone(), key).await;
}

/// The stream's length and how many of its entries are pending.
async fn kept(admin: &ConnectedRedisBroker, key: &str) -> (u64, usize) {
    let pool = admin.pool_handle().expect("pool");
    let length = pool.xlen(key).await.expect("xlen");
    let pending = pending(admin, key).await.expect("xpending").len();
    (length, pending)
}

/// A user who may not run the renewal retries as the released version does: `reclaim` by a copy,
/// `claiming` by leaving the entry to `min_idle`. The start says which right is missing.
#[tokio::test]
async fn live_a_user_without_the_rights_to_hold_retries_by_the_released_way()
-> Result<(), Box<dyn Error>> {
    let (Some(url), Some(newer)) = (live::url("REDIS_TEST_URL"), live::url("REDIS_84_TEST_URL"))
    else {
        return Ok(());
    };
    for (user, rules, named) in [
        ("hold-no-scripts", &["-@scripting"][..], "'eval'"),
        ("hold-load-only", &["-eval", "-evalsha"], "'eval'"),
        ("hold-no-load", &["-script|load"], "'script|load'"),
        ("hold-no-evalsha", &["-evalsha"], "EVALSHA"),
        ("hold-no-xclaim", &["-xclaim"], "XCLAIM"),
    ] {
        let log = Log::default();
        let _capture = log.capture();
        with_user(&url, user, rules, async |broker, admin| {
            let key = "hold.live.released";
            let _: i64 = admin
                .pool_handle()
                .expect("pool")
                .del(key)
                .await
                .expect("del");
            let mut subscriber = broker.subscribe(reclaiming(key)).await.expect("subscribe");
            assert_eq!(warnings(&log, named), 1, "{user}: {:?}", log.lines());
            abandon(admin, key).await;
            let mut stream = Box::pin(subscriber.stream());
            let first = timeout(LONG, stream.next()).await.expect("in time");
            let first = first.expect("delivery").expect("entry");
            assert!(!first.supports_nack_after(), "{user}");
            first.nack(true).await.expect("retry");
            // A copy, and the original acknowledged.
            assert_eq!(kept(admin, key).await, (2, 0), "{user}");
        })
        .await?;

        with_user(&newer, user, rules, async |broker, admin| {
            let key = "hold.live.released.claiming";
            let _: i64 = admin
                .pool_handle()
                .expect("pool")
                .del(key)
                .await
                .expect("del");
            let def = claiming(key, MIN_IDLE).block(BLOCK);
            let mut subscriber = broker.subscribe(def).await.expect("subscribe");
            let mut stream = Box::pin(subscriber.stream());
            let first = first_of(&broker, key, &mut stream).await.expect("first");
            let asked = Instant::now();
            first.nack_after(SHORT).await.expect("left pending");
            let again = timeout(LONG, stream.next()).await.expect("in time");
            let again = again.expect("delivery").expect("entry");
            // The delay rounds up to `min_idle`.
            assert!(
                asked.elapsed() > SHORT + SLACK,
                "{user}: {:?}",
                asked.elapsed()
            );
            assert_eq!(again.redelivery_count(), Some(2));
            again.ack().await.expect("ack");
        })
        .await?;
    }
    Ok(())
}

/// The delay queue keeps working for a user who cannot hold.
#[tokio::test]
async fn live_a_user_without_scripts_keeps_the_delay_queue() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    with_user(
        &url,
        "hold-queue",
        &["-@scripting"],
        async |broker, admin| {
            let (key, queue) = ("hold.live.queue", "hold.live.queue.delayed");
            let pool = admin.pool_handle().expect("pool");
            let _: i64 = pool.del(vec![key, queue]).await.expect("del");
            let def = reclaiming(key).delayed_retry(delay_queue(queue));
            let mut subscriber = broker.subscribe(def).await.expect("subscribe");
            let mut stream = Box::pin(subscriber.stream());
            abandon(admin, key).await;
            let first = timeout(LONG, stream.next()).await.expect("in time");
            let first = first.expect("delivery").expect("entry");
            first.nack_after(SHORT).await.expect("scheduled");
            let queued: i64 = pool.zcard(queue).await.expect("zcard");
            assert_eq!(queued, 1);
        },
    )
    .await
}

/// A right taken away while the service runs, which is also where a server that cannot be asked
/// refuses first: the subscription goes over to the released behaviour and says so once.
#[tokio::test]
async fn live_a_refused_renewal_switches_to_the_released_way() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    let log = Log::default();
    let _capture = log.capture();
    with_user(&url, "hold-revoked", &[], async |broker, admin| {
        let key = "hold.live.revoked";
        let _: i64 = admin
            .pool_handle()
            .expect("pool")
            .del(key)
            .await
            .expect("del");
        let mut subscriber = broker.subscribe(reclaiming(key)).await.expect("subscribe");
        let mut stream = Box::pin(subscriber.stream());
        abandon(admin, key).await;
        abandon(admin, key).await;
        let mut held = Vec::new();
        for _ in 0..2 {
            let next = timeout(LONG, stream.next()).await.expect("in time");
            held.push(next.expect("delivery").expect("entry"));
        }
        acl(admin, &["SETUSER", "hold-revoked", "-@scripting"])
            .await
            .expect("revoke");
        let second = held.pop().expect("two");
        let first = held.pop().expect("two");
        // The delayed retry that finds out has no queue to go to: the entry stays pending.
        assert!(first.supports_nack_after());
        first.nack_after(LONG).await.expect("left pending");
        // The retry after it is the released one: a copy.
        assert!(!second.supports_nack_after());
        second.nack(true).await.expect("retry");
        assert_eq!(kept(admin, key).await, (3, 1));
        assert_eq!(warnings(&log, "no longer holds"), 1, "{:?}", log.lines());
    })
    .await
}

/// The slot of the stream moves to a node that never had the script while an entry is held: the
/// renewals follow it, and the entry comes back once, when it is due, at the right count. The move
/// is made at once: a half-moved slot refuses every command of the crate's, renewals included, so
/// one that stays so longer than `min_idle` leaves an entry to be claimed early.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_held_entry_follows_its_slot() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let tag = "{hold-moves}";
    Box::pin(moving(&url.clone(), tag, |slot| async move {
        let key = format!("{tag}orders");
        let hash = ClusterHash::Custom(slot.slot);
        let broker = Broker::connect(RedisBroker::cluster([url]))
            .await
            .expect("connect");
        let pool = broker.pool_handle().expect("pool");
        let _: i64 = pool.del(&key).await.expect("del");
        let mut subscriber = broker.subscribe(reclaiming(&key)).await.expect("subscribe");
        let _: String = pool
            .xadd(&key, false, None::<()>, "*", ("_payload", "{}"))
            .await
            .expect("add");
        let read = CustomCommand::new_static("XREADGROUP", hash, false);
        let args = vec!["GROUP", "workers", "gone", "STREAMS", &key, ">"];
        let _: Value = pool.custom(read, args).await.expect("read");
        let mut stream = pin!(subscriber.stream());
        let first = timeout(LONG, stream.next()).await.expect("in time");
        let first = first.expect("delivery").expect("entry");

        let held_for = LONG + MIN_IDLE;
        let asked = Instant::now();
        first.nack_after(held_for).await.expect("held");
        let new_node = &slot.masters[slot.target].client;
        let _: Value = command(new_node, &["SCRIPT", "FLUSH"]).await;
        slot.begin(slot.source, slot.target).await;
        slot.finish(slot.source, slot.target).await;

        let again = timeout(held_for * 2, stream.next()).await.expect("in time");
        let again = again.expect("delivery").expect("entry");
        let waited = asked.elapsed();
        assert!(waited + SLACK > held_for, "{waited:?}");
        assert!(waited < held_for + SLACK * 2, "{waited:?}");
        assert_eq!(again.redelivery_count(), Some(3));
        again.ack().await.expect("ack");
        broker.shutdown().await.expect("shutdown");
    }))
    .await;
}

/// One step of the clock past several renewals, with more held entries than one command carries:
/// the renewals and the server's idle timers fall due together, and nothing comes early.
#[tokio::test(start_paused = true)]
async fn one_jump_past_several_renewals_brings_nothing_early() -> Result<(), Box<dyn Error>> {
    const HELD: usize = 1100;
    let tb = TestApp::start(app("redis://localhost:6379")).await?;
    let redis = tb.broker::<RedisBroker>();
    for id in 0..HELD {
        redis.message(&Long { id: id as u64 }).publish().await?;
    }
    redis.subscriber("hold.long").assert_called(HELD);
    tb.advance(LONG.saturating_sub(SLACK)).await?;
    redis.subscriber("hold.long").assert_called(HELD);
    tb.advance(SLACK * 2).await?;
    redis.subscriber("hold.long").assert_called(HELD * 2);
    tb.shutdown().await?;
    Ok(())
}

/// Entries retried again and again do not keep a reclaiming scan from what is pending behind them:
/// with as many of them as one read takes, the entry after them is still delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_retried_entries_do_not_starve_those_behind_them() -> Result<(), Box<dyn Error>> {
    /// What one read of a single-message subscription asks for.
    const READ: usize = 64;
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.behind";
    let broker = connect(&url).await?;
    let _: i64 = broker.pool_handle()?.del(key).await?;
    let source = RedisStream::reclaim(key, SLACK)
        .group("workers")
        .block(BLOCK);
    let mut subscriber = broker.subscribe(source).await?;
    for _ in 0..=READ {
        abandon(&broker, key).await;
    }
    tokio::time::sleep(SLACK * 2).await;

    let mut stream = Box::pin(subscriber.stream());
    let mut seen = HashSet::new();
    for _ in 0..READ * 4 {
        let delivery = timeout(LONG, stream.next()).await?.expect("delivery")?;
        seen.insert(delivery.id().expect("an id").to_owned());
        delivery.nack(true).await?;
    }
    assert_eq!(seen.len(), READ + 1, "every pending entry is delivered");
    broker.shutdown().await?;
    Ok(())
}

/// A retry settled after its subscription is gone wakes no read: nobody waits for the entry.
#[tokio::test]
async fn live_a_retry_after_the_subscription_wakes_no_read() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.gone";
    let broker = connect(&url).await?;
    let _: i64 = broker.pool_handle()?.del(key).await?;
    let mut subscriber = broker
        .subscribe(claiming(key, MIN_IDLE).block(Duration::ZERO))
        .await?;
    let mut stream = Box::pin(subscriber.stream());
    let first = first_of(&broker, key, &mut stream).await?;
    assert!(
        timeout(SLACK, stream.next()).await.is_err(),
        "a read blocks"
    );
    drop(stream);
    drop(subscriber);
    tokio::time::sleep(SLACK).await;
    let alive = || Handle::current().metrics().num_alive_tasks();
    let before = alive();
    first.nack_after(SHORT).await?;
    tokio::time::sleep(SLACK).await;
    assert_eq!(alive(), before, "a task still tries to wake the read");
    broker.shutdown().await?;
    Ok(())
}

/// A `block` longer than the server takes is the server's refusal, not a panic.
#[tokio::test]
async fn a_block_past_the_clock_is_refused_in_process() -> Result<(), Box<dyn Error>> {
    let broker = RedisBroker::standalone("redis://localhost:6379")
        .connect_in_process()
        .await?;
    let source = claiming("hold.block.max", MIN_IDLE).block(Duration::MAX);
    let mut subscriber = broker.subscribe(source).await?;
    let refused = first_of(
        &broker,
        "hold.block.max",
        &mut Box::pin(subscriber.stream()),
    )
    .await
    .expect_err("out of the server's range");
    assert!(refused.to_string().contains("out of range"), "{refused}");
    drop(subscriber);
    broker.shutdown().await?;
    Ok(())
}

/// Between two scans of a reclaiming subscription the same `block` is a wait without an end, which a
/// held entry cuts short.
#[tokio::test]
async fn live_a_block_past_the_clock_still_wakes_for_a_held_entry() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.block.max";
    let broker = connect(&url).await?;
    let _: i64 = broker.pool_handle()?.del(key).await?;
    let source = RedisStream::reclaim(key, SLACK)
        .group("workers")
        .block(Duration::MAX);
    let mut subscriber = broker.subscribe(source).await?;
    abandon(&broker, key).await;
    tokio::time::sleep(SLACK * 2).await;
    let mut stream = Box::pin(subscriber.stream());
    let first = timeout(LONG, stream.next()).await?.expect("delivery")?;
    first.nack_after(SHORT).await?;
    let again = timeout(LONG, stream.next()).await?.expect("redelivery")?;
    assert_eq!(again.redelivery_count(), Some(3));
    again.ack().await?;
    drop(stream);
    drop(subscriber);
    broker.shutdown().await?;
    Ok(())
}

/// The server counts a delay from when the renewal reached it, so on a slow link an entry falls
/// due later than by the service's clock. A `reclaim` reads it then, not a whole `block` later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_renewal_late_on_its_way_costs_no_block() -> Result<(), Box<dyn Error>> {
    const LATE: Duration = Duration::from_millis(200);
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.late.renewal";
    let proxy = Proxy::start(&url).await;
    let broker = connect(&proxy.url()).await?;
    // Within `min_idle` the first command sets the due time, past it the last renewal does.
    for delay in [SHORT, MIN_IDLE + SHORT] {
        let _: i64 = broker.pool_handle()?.del(key).await?;
        // The pause between two scans is longer than the test waits.
        let source = RedisStream::reclaim(key, MIN_IDLE)
            .group("workers")
            .block(LONG * 10);
        let mut subscriber = broker.subscribe(source).await?;
        abandon(&broker, key).await;
        tokio::time::sleep(MIN_IDLE + SLACK).await;
        let mut stream = Box::pin(subscriber.stream());
        let first = timeout(LONG, stream.next()).await?.expect("delivery")?;
        let asked = Instant::now();
        let stalling = async {
            while asked.elapsed() < delay {
                proxy.stall_scripts(true);
                tokio::time::sleep(LATE).await;
                proxy.stall_scripts(false);
                tokio::time::sleep(LATE / 4).await;
            }
        };
        let retried = async {
            tokio::time::sleep(LATE / 4).await;
            first.nack_after(delay).await?;
            Ok::<_, Box<dyn Error>>(timeout(LONG, stream.next()).await?.expect("redelivery")?)
        };
        let (again, ()) = tokio::join!(retried, stalling);
        let again = again.map_err(|err| format!("a delay of {delay:?}: {err}"))?;
        let waited = asked.elapsed();
        assert!(waited >= delay, "came back after {waited:?}");
        again.ack().await?;
        drop(stream);
        drop(subscriber);
    }
    broker.shutdown().await?;
    Ok(())
}
