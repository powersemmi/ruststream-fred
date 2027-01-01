//! A retry on a claiming or reclaiming stream holds the entry: no copy, Redis's own count, the
//! delay the handler asked for. Each body runs in process and against a server.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]
#![cfg(feature = "testing")]

use std::collections::HashSet;
use std::convert::Infallible;
use std::error::Error;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use fred::clients::Pool;
use fred::interfaces::{ClientLike, KeysInterface, StreamsInterface};
use fred::types::{ClusterHash, CustomCommand, Value};
use futures::{Stream, StreamExt};
use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream::testing::{InProcess, TestApp};
use ruststream::{Broker, ConnectedBroker, IncomingMessage, Publisher, Settle, Subscriber};
use ruststream_fred::context::{StreamContext, keys};
use ruststream_fred::stream::prelude::*;
use ruststream_fred::{
    ConnectedRedisBroker, DELIVERY_COUNT_HEADER, DelayedRetry, NoOp, RedisError,
    RedisGroupPosition, RedisGroupSeeker,
};
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tokio::time::{Instant as ClockInstant, timeout};

use crate::live;
use crate::live::log::Log;

pub(crate) const MIN_IDLE: Duration = Duration::from_secs(2);
pub(crate) const SHORT: Duration = Duration::from_millis(1200);
pub(crate) const LONG: Duration = Duration::from_secs(5);
/// How far before and after a due time the bodies look.
pub(crate) const SLACK: Duration = Duration::from_millis(500);
pub(crate) const BLOCK: Duration = Duration::from_millis(100);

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

#[tokio::test(start_paused = true)]
async fn a_window_holds_the_entries_it_retries_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(windowed_app("redis://localhost:6379")).await?;
    a_claiming_retry_waits_the_delay_and_reaches_its_dead_letter(tb).await?;
    let tb = TestApp::start(windowed_reclaim_app("redis://localhost:6379")).await?;
    a_reclaim_retry_makes_no_copy(tb).await
}

#[tokio::test(start_paused = true)]
async fn a_window_holds_the_entries_it_retries_with_verify_owner_in_process()
-> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(verify_owner::windowed_app("redis://localhost:6379")).await?;
    a_claiming_retry_waits_the_delay_and_reaches_its_dead_letter(tb).await?;
    let tb = TestApp::start(verify_owner::windowed_reclaim_app("redis://localhost:6379")).await?;
    a_reclaim_retry_makes_no_copy(tb).await
}

/// The subscriptions that hold entries, once for each way of renewing them: `$step` is what the
/// descriptor adds for it. Both have the same stream names.
macro_rules! holding {
    ($way:ident $(, $step:ident)?) => {
        mod $way {
            use super::*;

            #[subscriber(RedisStream::claiming("hold.short", MIN_IDLE).group("workers").block(BLOCK)$(.$step())?)]
            pub(super) async fn short(_order: &Short) -> HandlerOutcome {
                HandlerOutcome::retry_after(SHORT)
            }

            #[subscriber(RedisStream::claiming("hold.long", MIN_IDLE).group("workers").block(BLOCK)$(.$step())?)]
            pub(super) async fn long(_order: &Long) -> HandlerOutcome {
                HandlerOutcome::retry_after(LONG)
            }

            #[subscriber(RedisStream::claiming("hold.bare", MIN_IDLE).group("workers").block(BLOCK)$(.$step())?)]
            pub(super) async fn bare(_order: &Bare) -> HandlerOutcome {
                HandlerOutcome::retry_after(SHORT)
            }

            #[subscriber(RedisStream::reclaim("hold.again", MIN_IDLE).group("workers").block(BLOCK)$(.$step())?)]
            pub(super) async fn again(
                _order: &Short,
                ctx: &mut Context<'_>,
                Out(audit): Out<impl Publisher, Audit>,
            ) -> HandlerOutcome {
                let seen = Seen { count: count(ctx) };
                let _ = audit.message(&seen).publish().await;
                HandlerOutcome::retry()
            }

            #[subscriber(RedisStream::reclaim("hold.later", MIN_IDLE).group("workers").block(BLOCK)$(.$step())?)]
            pub(super) async fn later(
                _order: &Long,
                ctx: &mut Context<'_>,
                Out(audit): Out<impl Publisher, Audit>,
            ) -> HandlerOutcome {
                let seen = Seen { count: count(ctx) };
                let _ = audit.message(&seen).publish().await;
                HandlerOutcome::retry_after(SHORT)
            }

            #[subscriber(RedisStream::reclaim("hold.bare.again", MIN_IDLE).group("workers").block(BLOCK)$(.$step())?)]
            pub(super) async fn bare_again(_order: &Bare) -> HandlerOutcome {
                HandlerOutcome::retry()
            }

            pub(super) fn app(url: &str) -> impl App<State = ()> {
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
            pub(super) fn windowed_app(url: &str) -> impl App<State = ()> {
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

            pub(super) fn windowed_reclaim_app(url: &str) -> impl App<State = ()> {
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

            /// Apart from the claiming ones, for a server older than `XREADGROUP CLAIM`.
            pub(super) fn reclaim_app(url: &str) -> impl App<State = ()> {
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

            #[subscriber(RedisStream::claiming("hold.replayed", MIN_IDLE).group("workers").block(BLOCK)$(.$step())?)]
            pub(super) async fn replayed(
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

            #[subscriber(RedisStream::claiming("hold.overdue", OVERDUE_IDLE).group("workers").block(BLOCK)$(.$step())?)]
            pub(super) async fn overdue(order: &Overdue, ctx: &mut Context<'_, StreamContext, Replays>) -> HandlerOutcome {
                if order.rewind {
                    if !ctx.state().rewound() {
                        // Moved as another instance moves it, which leaves what this subscription's own
                        // reads hold as it is.
                        let pool = ctx.context(keys::FredPool);
                        let _: () = pool
                            .xgroup_setid("hold.overdue", "workers", "0")
                            .await
                            .expect("moved back");
                    }
                    return HandlerOutcome::ack();
                }
                match ctx.state().run() {
                    0 => HandlerOutcome::retry_after(OVERDUE_DELAY),
                    1 => {
                        // The handler's own work.
                        tokio::time::sleep(REPLAY_WORK).await;
                        HandlerOutcome::ack()
                    }
                    _ => HandlerOutcome::ack(),
                }
            }

            pub(super) fn replayed_app(url: &str) -> impl App<State = Replays> {
                RustStream::new(AppInfo::new("hold", "0.1.0"))
                    .on_startup(|()| async { Ok::<_, Infallible>(Replays::default()) })
                    .with_broker(RedisBroker::standalone(url), |b| b.include(replayed))
            }

            pub(super) fn overdue_app(url: &str, replays: Replays) -> impl App<State = Replays> {
                RustStream::new(AppInfo::new("hold", "0.1.0"))
                    .on_startup(|()| async move { Ok::<_, Infallible>(replays) })
                    .with_broker(RedisBroker::standalone(url), |b| {
                        b.include(overdue).workers(Workers::pool(nonzero!(2usize)))
                    })
            }
        }
    };
}

holding!(commands);
holding!(verify_owner, verify_owner);

use commands::{
    app, bare, bare_again, overdue_app, reclaim_app, replayed_app, windowed_app,
    windowed_reclaim_app,
};

use crate::raw::Raw;
use ruststream::runtime::PublishExt;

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
pub(crate) fn delay_queue(key: &str) -> DelayedRetry {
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
pub(crate) const WIDE: Duration = Duration::from_secs(6);
pub(crate) const PAST_WIDE: Duration = Duration::from_millis(6500);
/// The idle time of the seek back over a held entry, and the delay past it the entry asks for: the
/// old hold renews for the last time a third of `OVERDUE_IDLE` after the delivery, and a replay
/// that starts before that renewal can be taken by it.
const OVERDUE_IDLE: Duration = Duration::from_secs(15);
const OVERDUE_DELAY: Duration = Duration::from_millis(15200);
/// When the group is moved back under `OVERDUE_IDLE`, and how long the replay then works: a
/// second and a half before that renewal, past the old due time by more than a second, and two
/// seconds short of `min_idle` after its own start.
const REWIND_AT: Duration = Duration::from_millis(3500);
const REPLAY_WORK: Duration = Duration::from_secs(13);
/// The limit on a publish to a live server: the one that moves the group back returns once the
/// replay is done.
const REPLAY_LIMIT: Duration = Duration::from_secs(60);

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
struct Replays(Arc<(AtomicUsize, AtomicBool)>, Arc<ReplayTimes>);

/// When the entry under test was first delivered, and how long after that its replay started, on
/// the clock of the app, which a paused test moves.
#[derive(Default)]
struct ReplayTimes {
    delivered: OnceLock<ClockInstant>,
    replayed_after: OnceLock<Duration>,
}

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
        let run = self.0.0.fetch_add(1, Ordering::SeqCst);
        match run {
            0 => _ = self.1.delivered.set(ClockInstant::now()),
            1 => {
                if let Some(delivered) = self.1.delivered.get() {
                    _ = self.1.replayed_after.set(delivered.elapsed());
                }
            }
            _ => {}
        }
        run
    }

    /// Fails when the replay started too late to tell anything: the old hold renews for the last
    /// time `OVERDUE_IDLE / 3` after the first delivery, and only a replay before that can be taken by it.
    fn assert_replayed_before_the_last_renewal(&self) {
        let after = *self
            .1
            .replayed_after
            .get()
            .expect("the replay never started");
        assert!(
            after < OVERDUE_IDLE / 3,
            "the replay started {after:?} after the first delivery, not before the old hold's last \
             renewal at {:?}: this run checked nothing",
            OVERDUE_IDLE / 3
        );
    }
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
    replays: Replays,
) -> Result<(), Box<dyn Error>> {
    let redis = tb.broker::<RedisBroker>();
    redis.message(&Overdue { rewind: false }).publish().await?;
    tb.advance(REWIND_AT).await?;
    redis.message(&Overdue { rewind: true }).publish().await?;
    tb.advance(OVERDUE_DELAY).await?;
    replays.assert_replayed_before_the_last_renewal();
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
async fn a_seek_back_with_verify_owner_ends_the_hold_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(verify_owner::replayed_app("redis://localhost:6379")).await?;
    a_replayed_entry_waits_its_own_delay(tb).await
}

#[tokio::test(start_paused = true)]
async fn a_seek_back_leaves_no_old_due_time_in_process() -> Result<(), Box<dyn Error>> {
    let replays = Replays::default();
    let tb = TestApp::start(overdue_app("redis://localhost:6379", replays.clone())).await?;
    a_replayed_entry_is_not_claimed_at_the_old_due_time(tb, replays).await
}

#[tokio::test(start_paused = true)]
async fn a_seek_back_with_verify_owner_leaves_no_old_due_time_in_process()
-> Result<(), Box<dyn Error>> {
    let replays = Replays::default();
    let app = verify_owner::overdue_app("redis://localhost:6379", replays.clone());
    let tb = TestApp::start(app).await?;
    a_replayed_entry_is_not_claimed_at_the_old_due_time(tb, replays).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_seek_back_ends_the_hold() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    clear_keys(&url, &["replayed"]).await?;
    let tb = TestApp::start_live(replayed_app(&url)).await?;
    a_replayed_entry_waits_its_own_delay(tb).await?;
    clear_keys(&url, &["replayed"]).await?;
    let tb = TestApp::start_live(verify_owner::replayed_app(&url)).await?;
    a_replayed_entry_waits_its_own_delay(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_seek_back_leaves_no_old_due_time() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    clear_keys(&url, &["overdue"]).await?;
    let replays = Replays::default();
    let tb = TestApp::start_live_within(overdue_app(&url, replays.clone()), REPLAY_LIMIT).await?;
    a_replayed_entry_is_not_claimed_at_the_old_due_time(tb, replays).await?;
    clear_keys(&url, &["overdue"]).await?;
    let replays = Replays::default();
    let app = verify_owner::overdue_app(&url, replays.clone());
    let tb = TestApp::start_live_within(app, REPLAY_LIMIT).await?;
    a_replayed_entry_is_not_claimed_at_the_old_due_time(tb, replays).await
}

#[tokio::test(start_paused = true)]
async fn claiming_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(app("redis://localhost:6379")).await?;
    a_claiming_retry_waits_the_delay_and_reaches_its_dead_letter(tb).await
}

#[tokio::test(start_paused = true)]
async fn claiming_with_verify_owner_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(verify_owner::app("redis://localhost:6379")).await?;
    a_claiming_retry_waits_the_delay_and_reaches_its_dead_letter(tb).await
}

#[tokio::test(start_paused = true)]
async fn reclaim_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(reclaim_app("redis://localhost:6379")).await?;
    a_reclaim_retry_makes_no_copy(tb).await
}

#[tokio::test(start_paused = true)]
async fn reclaim_with_verify_owner_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(verify_owner::reclaim_app("redis://localhost:6379")).await?;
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
    a_claiming_retry_waits_the_delay_and_reaches_its_dead_letter(tb).await?;
    clear_keys(&url, &["short", "long", "bare"]).await?;
    let tb = TestApp::start_live(verify_owner::app(&url)).await?;
    a_claiming_retry_waits_the_delay_and_reaches_its_dead_letter(tb).await?;
    clear_keys(&url, &["short", "long", "bare"]).await?;
    let tb = TestApp::start_live(verify_owner::windowed_app(&url)).await?;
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
    a_reclaim_retry_makes_no_copy(TestApp::start_live(windowed_reclaim_app(&url)).await?).await?;
    clear_keys(&url, &["seed", "again", "later", "bare.again"]).await?;
    a_reclaim_retry_makes_no_copy(TestApp::start_live(verify_owner::reclaim_app(&url)).await?)
        .await?;
    clear_keys(&url, &["seed", "again", "later", "bare.again"]).await?;
    let tb = TestApp::start_live(verify_owner::windowed_reclaim_app(&url)).await?;
    a_reclaim_retry_makes_no_copy(tb).await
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

pub(crate) async fn connect(url: &str) -> Result<ConnectedRedisBroker, Box<dyn Error>> {
    Ok(RedisBroker::standalone(url).connect().await?)
}

/// A claiming subscription on `key`, with `count` entries published to it.
pub(crate) fn claiming(key: &str, min_idle: Duration) -> RedisStream {
    RedisStream::claiming(key, min_idle)
        .group("workers")
        .consumer("same")
}

pub(crate) async fn publish(
    broker: &ConnectedRedisBroker,
    key: &'static str,
    count: usize,
) -> Result<(), Box<dyn Error>> {
    let publisher = broker.publisher();
    for _ in 0..count {
        publisher.message(&Raw::new(b"x")).to(key).publish().await?;
    }
    Ok(())
}

/// The group's pending entries of `key`: consumer, idle milliseconds, delivery count.
pub(crate) async fn pending(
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

pub(crate) fn warnings(log: &Log, text: &str) -> usize {
    log.lines()
        .iter()
        .filter(|line| line.starts_with("WARN") && line.contains(text))
        .count()
}

/// Publishes one entry to `key` and hands back its delivery.
pub(crate) async fn first_of<S, M>(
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

pub(crate) fn reclaiming(key: &str) -> RedisStream {
    RedisStream::reclaim(key, MIN_IDLE)
        .group("workers")
        .block(BLOCK)
}

/// An entry read by a consumer that is gone, which is what a `reclaim` subscription delivers.
pub(crate) async fn abandon(admin: &ConnectedRedisBroker, key: &str) {
    let pool = admin.pool_handle().expect("pool");
    let _: HandlerOutcome = leave_pending(pool.clone(), key).await;
}

/// The stream's length and how many of its entries are pending.
pub(crate) async fn kept(admin: &ConnectedRedisBroker, key: &str) -> (u64, usize) {
    let pool = admin.pool_handle().expect("pool");
    let length = pool.xlen(key).await.expect("xlen");
    let pending = pending(admin, key).await.expect("xpending").len();
    (length, pending)
}

/// One step of the clock past several renewals, with more held entries than one command carries:
/// the renewals and the server's idle timers fall due together, and nothing comes early.
#[tokio::test(start_paused = true)]
async fn one_jump_past_several_renewals_brings_nothing_early() -> Result<(), Box<dyn Error>> {
    a_jump_past_several_renewals(TestApp::start(app("redis://localhost:6379")).await?).await
}

#[tokio::test(start_paused = true)]
async fn one_jump_past_several_renewals_with_verify_owner_brings_nothing_early()
-> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(verify_owner::app("redis://localhost:6379")).await?;
    a_jump_past_several_renewals(tb).await
}

async fn a_jump_past_several_renewals(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
    const HELD: usize = 1100;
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
