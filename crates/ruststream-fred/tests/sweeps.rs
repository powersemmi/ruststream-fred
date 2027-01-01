//! What the sweeps of delayed retries and of orphaned list entries leave behind when they are cut
//! between two commands. Live only: the subject is what the server has run by the moment a stream
//! is dropped or a connection is lost.

// A test body runs on its own task; its errors carry no Send.
#![allow(clippy::future_not_send)]
// Each case is one scenario on a test's own task; boxing its futures would only hide the steps.
#![allow(clippy::large_futures)]
#![cfg(feature = "testing")]

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::env;
use std::error::Error;
use std::pin::pin;
use std::process::Command;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fred::clients::Pool;
use fred::interfaces::{
    ClientLike, KeysInterface, ListInterface, SortedSetsInterface, StreamsInterface,
};
use fred::types::config::{Config, ConnectionConfig, ReconnectPolicy};
use fred::types::{SetOptions, Value};
use futures::{Stream, StreamExt};
use ruststream::runtime::App;
use ruststream::testing::TestApp;
use ruststream::{Broker, ConnectedBroker, Settle, Subscriber};
use ruststream_fred::pipeline::RedisPipelineSteps;
use ruststream_fred::stream::prelude::*;
use ruststream_fred::{
    ConnectedRedisBroker, DelayedRetry, RedisBroker, RedisList, RedisListPublish, RedisPublisher,
};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};

use crate::hold_renewal::until;
use crate::live;
use crate::live::acl::with_user;
use crate::live::log::Log;
use crate::live::proxy::Proxy;

use crate::raw::Raw;
use ruststream::runtime::PublishExt;

type Outcome = Result<(), Box<dyn Error>>;

const MIN_IDLE: Duration = Duration::from_secs(1);
/// Long enough for a claim to be older than [`MIN_IDLE`].
const AGED: Duration = Duration::from_millis(1300);
const BLOCK: Duration = Duration::from_millis(100);
/// How long a delivery that is due is waited for.
const DUE: Duration = Duration::from_secs(3);
/// The limit on a wait for a state: long enough for any machine, and no test ends by it.
const LIMIT: Duration = Duration::from_secs(30);
/// How long an entry without a claim is waited for: two comparisons a [`MIN_IDLE`] apart, then a
/// whole [`MIN_IDLE`] before it is due.
const UNTRACKED: Duration = Duration::from_secs(5);

/// What happens to the sweep while the server's answer to its command is on the way.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cut {
    /// The answer arrives: the control of every case.
    Nothing,
    /// The subscription is dropped, as an ordinary stop drops it.
    Dropped,
    /// The connection is lost, and the client reconnects.
    Severed,
}

async fn admin(keys: &[&str]) -> Result<Option<(String, ConnectedRedisBroker)>, Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(None);
    };
    let broker = RedisBroker::standalone(&url).connect().await?;
    for key in keys {
        let _: i64 = broker.pool_handle()?.del(*key).await?;
    }
    Ok(Some((url, broker)))
}

async fn through(url: &str) -> Result<ConnectedRedisBroker, Box<dyn Error>> {
    Ok(RedisBroker::standalone(url).connect().await?)
}

async fn send(broker: &ConnectedRedisBroker, key: &str, body: &[u8]) -> Outcome {
    broker
        .publisher()
        .message(&Raw::new(body))
        .to(key)
        .publish()
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

async fn push(broker: &ConnectedRedisBroker, key: &str, body: &[u8]) -> Outcome {
    broker
        .list_publisher(RedisListPublish::new())
        .message(&Raw::new(body))
        .to(key)
        .publish()
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

async fn xlen(pool: &Pool, key: &str) -> u64 {
    pool.xlen(key).await.expect("xlen")
}

async fn zcard(pool: &Pool, key: &str) -> u64 {
    pool.zcard(key).await.expect("zcard")
}

async fn llen(pool: &Pool, key: &str) -> u64 {
    pool.llen(key).await.expect("llen")
}

/// Everything `stream` delivers until it stays quiet for `quiet`, acknowledged, errors skipped.
async fn drain<S, M, E>(stream: S, quiet: Duration) -> Vec<Vec<u8>>
where
    S: Stream<Item = Result<M, E>>,
    M: Settle,
{
    let mut stream = pin!(stream);
    let mut bodies = Vec::new();
    while let Ok(Some(next)) = timeout(quiet, stream.next()).await {
        if let Ok(message) = next {
            bodies.push(message.payload().to_vec());
            message.ack().await.expect("ack");
        }
    }
    bodies
}

fn delayed(key: &str) -> RedisStream {
    RedisStream::new(key)
        .group("workers")
        .block(BLOCK)
        .delayed_retry(DelayedRetry::DurableZset {
            key: format!("{key}.due"),
            ttl: None,
        })
}

/// The command of a sweep whose answer is held back while the sweep is cut.
#[derive(Clone, Copy, PartialEq, Eq)]
enum At {
    /// The claim (`ZADD XX INCR`), before the entry is written.
    Claim,
    /// The removal of the member, after the entry is written.
    Removal,
}

impl At {
    fn command(self) -> &'static str {
        match self {
            Self::Claim => "INCR",
            Self::Removal => "ZREM",
        }
    }
}

fn epoch_ms() -> f64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch");
    now.as_secs_f64() * 1000.0
}

/// The members of the sorted set `key` with their scores.
async fn scored(pool: &Pool, key: &str) -> Vec<(Value, f64)> {
    pool.zrangebyscore(key, f64::NEG_INFINITY, f64::INFINITY, true, None)
        .await
        .expect("zrangebyscore")
}

/// Whether a sweep claimed the one member of `key`: its score is well ahead.
async fn claimed_ahead(pool: &Pool, key: &str) -> bool {
    scored(pool, key)
        .await
        .first()
        .is_some_and(|(_, score)| *score > epoch_ms() + 20_000.0)
}

/// Checks that the entry is leased once, for the 30 seconds of a delayed entry, and lets the lease
/// pass.
async fn let_the_lease_pass(pool: &Pool, key: &str) {
    let held = scored(pool, key).await;
    let [(member, score)] = held.as_slice() else {
        panic!("one entry is waiting, not {}", held.len());
    };
    let ahead = score - epoch_ms();
    assert!(
        (20_000.0..=30_000.0).contains(&ahead),
        "leased {ahead} ms ahead"
    );
    let _: Option<f64> = pool
        .zadd(key, None, None, false, false, (0.0, member.clone()))
        .await
        .expect("zadd");
}

/// Publishes one entry, asks for it again shortly, and cuts the sweep that moves it back while the
/// answer to its command at `at` is on the way. The entry has to come back.
async fn a_delayed_copy_survives(
    key: &'static str,
    cut: Cut,
    at: At,
    attempts: Option<u32>,
) -> Outcome {
    let due = format!("{key}.due");
    let Some((url, admin)) = admin(&[key, &due]).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    let proxy = Proxy::start(&url).await;
    let broker = match attempts {
        None => through(&proxy.url()).await?,
        // A pool of the service's own that sends a command once.
        Some(attempts) => {
            let connection = ConnectionConfig {
                max_command_attempts: attempts,
                ..ConnectionConfig::default()
            };
            let own = Pool::new(
                Config::from_url(&proxy.url())?,
                None,
                Some(connection),
                Some(ReconnectPolicy::new_exponential(0, 100, 1000, 2)),
                1,
            )?;
            own.init().await?;
            RedisBroker::from_pool(own).connect().await?
        }
    };
    let mut first = broker.subscribe(delayed(key)).await?;
    send(&admin, key, b"retried").await?;
    {
        let mut stream = pin!(first.stream());
        let message = timeout(DUE, stream.next()).await?.expect("open")?;
        message.nack_after(Duration::from_millis(10)).await?;
    }
    assert_eq!(zcard(&pool, &due).await, 1, "the copy waits in the set");

    proxy.hold_replies(Some(at.command()));
    let back = {
        let mut stream = Box::pin(first.stream());
        tokio::select! {
            _ = stream.next() => panic!("nothing can arrive while the sweep is unanswered"),
            () = until(async || match at {
                At::Claim => claimed_ahead(&pool, &due).await,
                At::Removal => zcard(&pool, &due).await == 0,
            }) => {}
        }
        let written = if at == At::Claim { 1 } else { 2 };
        assert_eq!(xlen(&pool, key).await, written, "the entries of the stream");
        match cut {
            Cut::Dropped => {
                drop(stream);
                proxy.hold_replies(None);
                drop(first);
                if at == At::Claim {
                    let_the_lease_pass(&pool, &due).await;
                }
                let mut next = broker.subscribe(delayed(key)).await?;
                drain(next.stream(), DUE).await
            }
            Cut::Severed => {
                assert_eq!(proxy.sever(at.command()), 1, "the connection of the sweep");
                proxy.hold_replies(None);
                if at == At::Claim {
                    // The command the client sends again claims nothing and lowers the score to
                    // its lease.
                    if attempts.is_none() {
                        timeout(DUE, async {
                            tokio::select! {
                                _ = stream.next() => panic!("the entry is still leased"),
                                () = until(async || {
                                    proxy.sent("LT") >= 1
                                        && scored(&pool, &due).await[0].1 <= epoch_ms() + 30_000.0
                                }) => {}
                            }
                        })
                        .await?;
                    } else {
                        assert!(timeout(BLOCK * 3, stream.next()).await.is_ok(), "the error");
                    }
                    let_the_lease_pass(&pool, &due).await;
                }
                drain(stream, DUE).await
            }
            Cut::Nothing => {
                proxy.hold_replies(None);
                drain(stream, DUE).await
            }
        }
    };
    assert_eq!(
        back,
        [b"retried".to_vec()],
        "stream length {}, set size {}, ZREMs sent {}",
        xlen(&pool, key).await,
        zcard(&pool, &due).await,
        proxy.sent("ZREM"),
    );
    broker.shutdown().await?;
    admin.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn live_d1_a_delayed_copy_is_written_control() -> Outcome {
    a_delayed_copy_survives("sweeps.d1.control", Cut::Nothing, At::Removal, None).await
}

#[tokio::test]
async fn live_d1_a_delayed_copy_survives_a_dropped_subscription() -> Outcome {
    a_delayed_copy_survives("sweeps.d1.dropped", Cut::Dropped, At::Removal, None).await
}

#[tokio::test]
async fn live_d2_a_delayed_copy_survives_a_resent_claim() -> Outcome {
    a_delayed_copy_survives("sweeps.d2.resent", Cut::Severed, At::Removal, None).await
}

#[tokio::test]
async fn live_d2_a_delayed_copy_survives_a_failed_claim() -> Outcome {
    a_delayed_copy_survives("sweeps.d2.failed", Cut::Severed, At::Removal, Some(1)).await
}

#[tokio::test]
async fn live_d1_a_claimed_copy_is_written_control() -> Outcome {
    a_delayed_copy_survives("sweeps.d1.claimed", Cut::Nothing, At::Claim, None).await
}

#[tokio::test]
async fn live_d1_a_claimed_copy_survives_a_dropped_subscription() -> Outcome {
    a_delayed_copy_survives("sweeps.d1.claim-dropped", Cut::Dropped, At::Claim, None).await
}

#[tokio::test]
async fn live_d2_a_resent_claim_takes_its_step_back() -> Outcome {
    a_delayed_copy_survives("sweeps.d2.claim-resent", Cut::Severed, At::Claim, None).await
}

#[tokio::test]
async fn live_d2_a_failed_claim_leaves_the_entry_leased() -> Outcome {
    a_delayed_copy_survives("sweeps.d2.claim-failed", Cut::Severed, At::Claim, Some(1)).await
}

/// A stream that refuses the write leaves the entry queued and due, so it is written as soon as
/// the stream takes writes again.
#[tokio::test]
async fn live_d1_a_refused_write_is_tried_again_at_once() -> Outcome {
    let key = "sweeps.d1.refused";
    let due = "sweeps.d1.refused.due";
    let Some((_, admin)) = admin(&[key, due]).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    let mut consumer = admin.subscribe(delayed(key)).await?;
    send(&admin, key, b"retried").await?;
    let mut stream = Box::pin(consumer.stream());
    let message = timeout(DUE, stream.next()).await?.expect("open")?;
    message.nack_after(Duration::from_millis(10)).await?;
    // A key of another type refuses `XADD`, and takes the group with it.
    let _: () = pool.set(key, "not a stream", None, None, false).await?;
    sleep(Duration::from_millis(50)).await;
    assert!(
        timeout(DUE, stream.next()).await?.expect("open").is_err(),
        "the write is refused"
    );
    let held = scored(&pool, due).await;
    assert!(
        matches!(held.as_slice(), [(_, score)] if *score <= epoch_ms()),
        "the entry is queued and due: {held:?}"
    );
    admin.shutdown().await?;
    Ok(())
}

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
struct Stopped {
    id: u64,
}

/// The service a case stops, on a stream of its own: the cases run beside each other.
macro_rules! stop_service {
    ($case:ident, $key:literal) => {
        mod $case {
            use super::*;

            pub(super) const KEY: &str = $key;

            #[subscriber(RedisStream::new(KEY).group("workers").block(BLOCK).delayed_retry(DelayedRetry::DurableZset { key: concat!($key, ".due").to_owned(), ttl: None }))]
            async fn stopped(_order: &Stopped) -> HandlerOutcome {
                HandlerOutcome::retry_after(Duration::from_millis(500))
            }

            pub(super) fn service(url: &str) -> impl App + use<> {
                RustStream::new(AppInfo::new("sweeps", "0.1.0"))
                    .with_broker(RedisBroker::standalone(url), |b| b.include(stopped))
            }
        }
    };
}

stop_service!(running, "sweeps.stop.running");
stop_service!(removal, "sweeps.stop.removal");
stop_service!(claim, "sweeps.stop.claim");

/// The service is stopped, or not, while the answer to the sweep's claim is on the way.
async fn a_service_keeps_the_retry_it_was_moving<A: App>(
    (key, service): (&str, impl FnOnce(&str) -> A),
    stop: bool,
    at: At,
) -> Outcome {
    let due = format!("{key}.due");
    let Some((url, admin)) = admin(&[key, &due]).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    let proxy = Proxy::start(&url).await;
    let tb = TestApp::start_live(service(&proxy.url())).await?;
    proxy.hold_replies(Some(at.command()));
    tb.broker::<RedisBroker>()
        .message(&Stopped { id: 1 })
        .to(key)
        .publish()
        .await?;
    until(async || {
        proxy.sent(at.command()) == 1
            && match at {
                At::Claim => claimed_ahead(&pool, &due).await,
                At::Removal => zcard(&pool, &due).await == 0,
            }
    })
    .await;
    let (length, queued) = if stop {
        // The subscription closes its read connection once the runtime dropped it.
        let release = async {
            until(async || proxy.sent("QUIT") > 0).await;
            proxy.hold_replies(None);
        };
        let (stopped, ()) = tokio::join!(tb.shutdown(), release);
        stopped?;
        (xlen(&pool, key).await, zcard(&pool, &due).await)
    } else {
        proxy.hold_replies(None);
        until(async || xlen(&pool, key).await > 1).await;
        let kept = (xlen(&pool, key).await, 0);
        tb.shutdown().await?;
        kept
    };
    assert!(
        length == 2 || queued == 1,
        "the retry is neither in the stream (length {length}) nor in the set (size {queued})"
    );
    admin.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn live_d1_a_running_service_writes_its_retry_control() -> Outcome {
    a_service_keeps_the_retry_it_was_moving((running::KEY, running::service), false, At::Removal)
        .await
}

#[tokio::test]
async fn live_d1_an_ordinary_stop_keeps_the_retry() -> Outcome {
    a_service_keeps_the_retry_it_was_moving((removal::KEY, removal::service), true, At::Removal)
        .await
}

#[tokio::test]
async fn live_d1_an_ordinary_stop_keeps_a_claimed_retry() -> Outcome {
    a_service_keeps_the_retry_it_was_moving((claim::KEY, claim::service), true, At::Claim).await
}

fn reliable(key: &str) -> RedisList {
    RedisList::new(key)
        .reliable()
        .min_idle(MIN_IDLE)
        .recovery_zset(format!("{key}.claims"))
        .block(BLOCK)
}

/// The keys of a reliable list: the queue, its processing list, its claims.
fn keys(key: &str) -> [String; 3] {
    [
        key.to_owned(),
        format!("{key}.processing"),
        format!("{key}.claims"),
    ]
}

async fn list_admin(
    key: &str,
) -> Result<Option<(String, ConnectedRedisBroker, [String; 3])>, Box<dyn Error>> {
    let keys = keys(key);
    let names: Vec<&str> = keys.iter().map(String::as_str).collect();
    Ok(admin(&names)
        .await?
        .map(|(url, broker)| (url, broker, keys)))
}

/// A consumer takes one entry and dies before it settles it.
async fn abandon(broker: &ConnectedRedisBroker, source: RedisList) -> Outcome {
    let mut consumer = broker.subscribe_list(source).await?;
    let mut stream = pin!(consumer.stream());
    let message = timeout(DUE, stream.next()).await?.expect("open")?;
    drop(message);
    Ok(())
}

async fn recovered(
    broker: &ConnectedRedisBroker,
    source: RedisList,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
    let mut consumer = broker.subscribe_list(source).await?;
    Ok(drain(consumer.stream(), DUE).await)
}

/// Cuts the sweep of an orphan while the answer to its command at `at` is on the way. The entry
/// has to come back.
async fn an_orphan_survives(key: &str, cut: Cut, at: At) -> Outcome {
    let Some((url, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    push(&admin, key, b"orphan").await?;
    abandon(&admin, reliable(key)).await?;
    sleep(AGED).await;

    let proxy = Proxy::start(&url).await;
    let broker = through(&proxy.url()).await?;
    let claimed_at = scored(&pool, &claims).await[0].1;
    let mut sweeper = broker.subscribe_list(reliable(key)).await?;
    proxy.hold_replies(Some(at.command()));
    let back = {
        let mut stream = Box::pin(sweeper.stream());
        tokio::select! {
            _ = stream.next() => panic!("nothing can arrive while the sweep is unanswered"),
            () = until(async || match at {
                At::Claim => scored(&pool, &claims).await[0].1 > claimed_at,
                At::Removal => zcard(&pool, &claims).await == 0,
            }) => {}
        }
        match cut {
            Cut::Dropped => {
                drop(stream);
                proxy.hold_replies(None);
                drop(sweeper);
                recovered(&broker, reliable(key)).await?
            }
            Cut::Severed => {
                assert_eq!(proxy.sever(at.command()), 1, "the connection of the sweep");
                proxy.hold_replies(None);
                drain(stream, DUE).await
            }
            Cut::Nothing => {
                proxy.hold_replies(None);
                drain(stream, DUE).await
            }
        }
    };
    assert_eq!(
        back,
        [b"orphan".to_vec()],
        "queue {}, processing {}, claims {}",
        llen(&pool, &queue).await,
        llen(&pool, &processing).await,
        zcard(&pool, &claims).await,
    );
    broker.shutdown().await?;
    admin.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn live_o1_an_orphan_is_recovered_control() -> Outcome {
    an_orphan_survives("sweeps.o1.control", Cut::Nothing, At::Removal).await
}

#[tokio::test]
async fn live_o1_an_orphan_survives_a_dropped_subscription() -> Outcome {
    an_orphan_survives("sweeps.o1.dropped", Cut::Dropped, At::Removal).await
}

#[tokio::test]
async fn live_o2_an_orphan_survives_a_resent_claim() -> Outcome {
    an_orphan_survives("sweeps.o2.resent", Cut::Severed, At::Removal).await
}

#[tokio::test]
async fn live_o1_a_claimed_orphan_survives_a_dropped_subscription() -> Outcome {
    an_orphan_survives("sweeps.o1.claim-dropped", Cut::Dropped, At::Claim).await
}

#[tokio::test]
async fn live_o2_an_orphan_survives_a_resent_first_claim() -> Outcome {
    an_orphan_survives("sweeps.o2.claim-resent", Cut::Severed, At::Claim).await
}

/// Cuts the move of an entry to the processing list before the claim is tracked.
async fn a_moved_entry_survives(key: &str, cut: Cut) -> Outcome {
    let Some((url, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    let proxy = Proxy::start(&url).await;
    let broker = through(&proxy.url()).await?;
    let mut consumer = broker.subscribe_list(reliable(key)).await?;
    push(&admin, key, b"moved").await?;
    proxy.hold_replies(Some("BLMOVE"));
    let back = {
        let mut stream = Box::pin(consumer.stream());
        tokio::select! {
            _ = stream.next() => panic!("nothing can arrive while the move is unanswered"),
            () = until(async || llen(&pool, &processing).await == 1) => {}
        }
        match cut {
            Cut::Dropped => {
                drop(stream);
                proxy.hold_replies(None);
                drop(consumer);
                {
                    let mut next = broker.subscribe_list(reliable(key)).await?;
                    drain(next.stream(), UNTRACKED).await
                }
            }
            Cut::Severed => {
                assert_eq!(proxy.sever("BLMOVE"), 1, "the connection of the move");
                proxy.hold_replies(None);
                drain(stream, UNTRACKED).await
            }
            Cut::Nothing => {
                proxy.hold_replies(None);
                drain(stream, UNTRACKED).await
            }
        }
    };
    assert_eq!(
        back,
        [b"moved".to_vec()],
        "queue {}, processing {}, claims {}",
        llen(&pool, &queue).await,
        llen(&pool, &processing).await,
        zcard(&pool, &claims).await,
    );
    broker.shutdown().await?;
    admin.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn live_c1_a_moved_entry_is_delivered_control() -> Outcome {
    a_moved_entry_survives("sweeps.c1.control", Cut::Nothing).await
}

#[tokio::test]
async fn live_c1_a_moved_entry_survives_a_dropped_subscription() -> Outcome {
    a_moved_entry_survives("sweeps.c1.dropped", Cut::Dropped).await
}

#[tokio::test]
async fn live_c1_a_moved_entry_survives_a_lost_connection() -> Outcome {
    a_moved_entry_survives("sweeps.c1.severed", Cut::Severed).await
}

#[subscriber(RedisList::new("sweeps.c1.window").reliable().min_idle(MIN_IDLE).recovery_zset("sweeps.c1.window.claims").block(BLOCK))]
async fn windowed(_order: &Stopped) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn window_service(url: &str) -> impl App<State = ()> + use<> {
    RustStream::new(AppInfo::new("sweeps", "0.1.0"))
        .with_broker(RedisBroker::standalone(url), |b| {
            b.include(windowed.pipeline())
        })
}

/// A queue of its own for the stopped service: the two tests run beside each other.
#[subscriber(RedisList::new("sweeps.c1.window.stop").reliable().min_idle(MIN_IDLE).recovery_zset("sweeps.c1.window.stop.claims").block(BLOCK))]
async fn windowed_until_stopped(_order: &Stopped) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn stopped_window_service(
    url: &str,
    publisher: Arc<OnceLock<RedisPublisher>>,
) -> impl App<State = ()> + use<> {
    RustStream::new(AppInfo::new("sweeps", "0.1.0")).with_broker(
        RedisBroker::standalone(url),
        |b| {
            // A publisher of the service's broker, which refuses once the broker shuts down.
            let b = b.after_startup(<Publish>::default(), async move |started| {
                publisher.get_or_init(|| started);
                Ok::<_, Infallible>(())
            });
            b.include(windowed_until_stopped.pipeline())
        },
    )
}

async fn start_window(
    url: &str,
    stop: bool,
    publisher: &Arc<OnceLock<RedisPublisher>>,
) -> Result<TestApp<()>, Box<dyn Error>> {
    Ok(if stop {
        TestApp::start_live(stopped_window_service(url, Arc::clone(publisher))).await?
    } else {
        TestApp::start_live(window_service(url)).await?
    })
}

/// A `.pipeline()` service is stopped, or not, while the answer to its pipelined claim is on the
/// way.
async fn a_service_keeps_the_entries_it_was_claiming(stop: bool) -> Outcome {
    let key = if stop {
        "sweeps.c1.window.stop"
    } else {
        "sweeps.c1.window"
    };
    let Some((url, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    for id in 0..3 {
        push(&admin, &queue, format!("{{\"id\":{id}}}").as_bytes()).await?;
    }
    let proxy = Proxy::start(&url).await;
    proxy.hold_replies(Some("LMOVE"));
    let publisher = Arc::default();
    let tb = start_window(&proxy.url(), stop, &publisher).await?;
    until(async || llen(&pool, &processing).await == 3).await;
    if stop {
        let publisher = publisher.get().expect("started");
        let probe = format!("{key}.probe");
        let release = async {
            // The broker shuts down once every subscription's stream is dropped, so its refusal
            // says the stop reached a claim that was still unanswered.
            until(async || {
                publisher
                    .message(&Raw::new(b""))
                    .to(&probe)
                    .publish()
                    .await
                    .is_err()
            })
            .await;
            proxy.hold_replies(None);
        };
        let (stopped, ()) = tokio::join!(tb.shutdown(), release);
        stopped?;
        assert_eq!(
            llen(&pool, &processing).await,
            3,
            "the stopped service had taken delivery of its claim"
        );
        let _: i64 = pool.del(&probe).await?;
    } else {
        proxy.hold_replies(None);
        until(async || llen(&pool, &processing).await == 0).await;
        tb.shutdown().await?;
    }
    // A consumer started afterwards takes what the set still tracks.
    let tb = start_window(&url, stop, &Arc::default()).await?;
    let taken = timeout(LIMIT, async {
        while llen(&pool, &processing).await + llen(&pool, &queue).await > 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        taken.is_ok(),
        "queue {}, processing {}, claims {}",
        llen(&pool, &queue).await,
        llen(&pool, &processing).await,
        zcard(&pool, &claims).await,
    );
    tb.shutdown().await?;
    admin.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn live_c1_a_window_claim_is_delivered_control() -> Outcome {
    a_service_keeps_the_entries_it_was_claiming(false).await
}

#[tokio::test]
async fn live_c1_an_ordinary_stop_keeps_a_window_claim() -> Outcome {
    a_service_keeps_the_entries_it_was_claiming(true).await
}

/// An entry moved to the processing list and tracked by nothing, as a claim cut before its
/// `ZADD` leaves it.
async fn move_untracked(pool: &Pool, queue: &str, processing: &str) -> Outcome {
    let _: Value = pool
        .lmove(
            queue,
            processing,
            fred::types::lists::LMoveDirection::Right,
            fred::types::lists::LMoveDirection::Left,
        )
        .await?;
    Ok(())
}

/// A claim on its way looks like an entry without one, so one look is not enough to track it.
#[tokio::test]
async fn live_c1_an_entry_is_tracked_on_the_second_look() -> Outcome {
    let key = "sweeps.c1.looks";
    let Some((_, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    push(&admin, key, b"untracked").await?;
    move_untracked(&pool, &queue, &processing).await?;
    let mut consumer = admin.subscribe_list(reliable(key)).await?;
    let mut stream = Box::pin(consumer.stream());
    assert!(timeout(MIN_IDLE / 2, stream.next()).await.is_err());
    assert_eq!(zcard(&pool, &claims).await, 0, "tracked on the first look");
    assert!(timeout(MIN_IDLE, stream.next()).await.is_err());
    assert_eq!(zcard(&pool, &claims).await, 1, "tracked on the second look");
    let message = timeout(DUE, stream.next()).await?.expect("open")?;
    message.ack().await?;
    admin.shutdown().await?;
    Ok(())
}

/// A comparison that takes long, as one of a very long list does, is made again no sooner than
/// twenty times what it took.
#[tokio::test]
async fn live_a_slow_comparison_is_made_less_often() -> Outcome {
    let key = "sweeps.c1.slow";
    let Some((url, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    push(&admin, key, b"untracked").await?;
    move_untracked(&pool, &queue, &processing).await?;
    let proxy = Proxy::start(&url).await;
    let broker = through(&proxy.url()).await?;
    let mut consumer = broker.subscribe_list(reliable(key)).await?;
    let mut stream = Box::pin(consumer.stream());
    proxy.stall_command(Some("ZSCAN"));
    tokio::select! {
        _ = stream.next() => panic!("the comparison is held back"),
        () = until(async || proxy.sent("ZSCAN") == 1) => {}
    }
    // The comparison goes on waiting, so it takes this long, and the next is due 8 s after it
    // started rather than a second.
    assert!(
        timeout(Duration::from_millis(400), stream.next())
            .await
            .is_err()
    );
    proxy.stall_command(None);
    assert!(timeout(MIN_IDLE * 3, stream.next()).await.is_err());
    assert_eq!(
        zcard(&pool, &claims).await,
        0,
        "compared again within min_idle"
    );
    broker.shutdown().await?;
    admin.shutdown().await?;
    Ok(())
}

/// Instances that find the same equal copies name them the same way, so each copy is tracked, and
/// run, once.
#[tokio::test]
async fn live_c1_equal_untracked_copies_run_once_each() -> Outcome {
    let key = "sweeps.c1.equal";
    let Some((url, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    for _ in 0..3 {
        push(&admin, key, b"same").await?;
        move_untracked(&pool, &queue, &processing).await?;
    }
    let other = through(&url).await?;
    let mut left = admin.subscribe_list(reliable(key)).await?;
    let mut right = other.subscribe_list(reliable(key)).await?;
    let (left, right) = tokio::join!(
        drain(left.stream(), UNTRACKED),
        drain(right.stream(), UNTRACKED)
    );
    assert_eq!(left.len() + right.len(), 3);
    assert_eq!(
        (llen(&pool, &processing).await, zcard(&pool, &claims).await),
        (0, 0)
    );
    other.shutdown().await?;
    admin.shutdown().await?;
    Ok(())
}

/// A pop still blocked when the subscription is dropped is interrupted, so what is published
/// afterwards stays in the queue.
#[tokio::test]
async fn live_c1_a_dropped_idle_pop_takes_nothing() -> Outcome {
    let key = "sweeps.c1.idle";
    let Some((url, admin, [queue, processing, _])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    let broker = through(&url).await?;
    let mut consumer = broker
        .subscribe_list(reliable(key).block(Duration::from_secs(5)))
        .await?;
    {
        let mut stream = pin!(consumer.stream());
        assert!(
            timeout(Duration::from_millis(300), stream.next())
                .await
                .is_err()
        );
    }
    drop(consumer);
    broker.shutdown().await?;
    push(&admin, key, b"later").await?;
    assert_eq!(
        (llen(&pool, &queue).await, llen(&pool, &processing).await),
        (1, 0)
    );
    admin.shutdown().await?;
    Ok(())
}

/// The consumer is away for longer than the set's `ttl`, then starts again: the entry comes back,
/// as the documentation says, tracked anew where the set expired.
async fn an_orphan_waits_out_an_absence(key: &str, ttl: Option<Duration>) -> Outcome {
    let Some((_, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    let source = || ttl.map_or_else(|| reliable(key), |ttl| reliable(key).recovery_ttl(ttl));
    push(&admin, key, b"orphan").await?;
    abandon(&admin, source()).await?;
    sleep(Duration::from_millis(2300)).await;
    let mut consumer = admin.subscribe_list(source()).await?;
    let back = drain(consumer.stream(), UNTRACKED).await;
    assert_eq!(
        back,
        [b"orphan".to_vec()],
        "queue {}, processing {}, claims {}",
        llen(&pool, &queue).await,
        llen(&pool, &processing).await,
        zcard(&pool, &claims).await,
    );
    admin.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn live_t1_an_orphan_waits_without_a_ttl_control() -> Outcome {
    an_orphan_waits_out_an_absence("sweeps.t1.control", None).await
}

#[tokio::test]
async fn live_t1_an_orphan_outlives_the_ttl_of_the_set() -> Outcome {
    an_orphan_waits_out_an_absence("sweeps.t1.ttl", Some(Duration::from_secs(2))).await
}

/// An entry held longer than `min_idle` is acknowledged while the claim of a sweep is on its way.
#[tokio::test]
async fn live_a1_an_ack_beside_a_sweep_repeats_nothing() -> Outcome {
    let key = "sweeps.a1";
    let Some((url, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    let proxy = Proxy::start(&url).await;
    let broker = through(&proxy.url()).await?;
    push(&admin, key, b"slow").await?;
    let mut worker = admin.subscribe_list(reliable(key)).await?;
    let mut working = Box::pin(worker.stream());
    let message = timeout(DUE, working.next()).await?.expect("open")?;
    sleep(AGED).await;

    let mut sweeper = broker.subscribe_list(reliable(key)).await?;
    proxy.stall_command(Some("INCR"));
    let mut stream = Box::pin(sweeper.stream());
    tokio::select! {
        _ = stream.next() => panic!("the claim is held back"),
        () = until(async || proxy.sent("INCR") == 1) => {}
    }
    message.ack().await?;
    proxy.stall_command(None);
    assert_eq!(drain(stream, DUE).await, Vec::<Vec<u8>>::new());
    assert_eq!(
        (
            llen(&pool, &queue).await,
            llen(&pool, &processing).await,
            zcard(&pool, &claims).await
        ),
        (0, 0, 0)
    );
    broker.shutdown().await?;
    admin.shutdown().await?;
    Ok(())
}

/// Two instances sweep the same orphans and the same delayed copies.
#[tokio::test]
async fn live_a2_two_sweeps_move_an_entry_once() -> Outcome {
    let key = "sweeps.a2";
    let Some((url, admin, [_, processing, _])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    let expected: BTreeSet<Vec<u8>> = (0..40).map(|n| format!("{n}").into_bytes()).collect();
    for body in &expected {
        push(&admin, key, body).await?;
    }
    {
        let mut dead = admin.subscribe_list(reliable(key)).await?;
        let mut stream = pin!(dead.stream());
        for _ in 0..expected.len() {
            drop(timeout(DUE, stream.next()).await?.expect("open")?);
        }
    }
    sleep(AGED).await;
    let other = through(&url).await?;
    let mut left = admin.subscribe_list(reliable(key)).await?;
    let mut right = other.subscribe_list(reliable(key)).await?;
    let (left, right) = tokio::join!(drain(left.stream(), DUE), drain(right.stream(), DUE));
    assert_eq!(left.len() + right.len(), expected.len());
    assert_eq!(
        left.into_iter().chain(right).collect::<BTreeSet<_>>(),
        expected
    );
    assert_eq!(llen(&pool, &processing).await, 0);

    let stream_key = "sweeps.a2.stream";
    let due = "sweeps.a2.stream.due";
    let _: i64 = pool.del(vec![stream_key, due]).await?;
    let mut left = admin.subscribe(delayed(stream_key)).await?;
    let mut right = other.subscribe(delayed(stream_key)).await?;
    for body in &expected {
        send(&admin, stream_key, body).await?;
    }
    {
        let mut stream = pin!(left.stream());
        for _ in 0..expected.len() {
            let message = timeout(DUE, stream.next()).await?.expect("open")?;
            message.nack_after(AGED).await?;
        }
    }
    let (left, right) = tokio::join!(drain(left.stream(), DUE), drain(right.stream(), DUE));
    assert_eq!(left.len() + right.len(), expected.len());
    assert_eq!(
        left.into_iter().chain(right).collect::<BTreeSet<_>>(),
        expected
    );
    other.shutdown().await?;
    admin.shutdown().await?;
    Ok(())
}

/// The instances of a rolling update share the set. A member an earlier release wrote, salted with
/// its process id and a counter, is swept by this one.
#[tokio::test]
async fn live_n1_a_member_of_an_earlier_release_is_swept() -> Outcome {
    let key = "sweeps.n1.old-name";
    let Some((_, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    push(&admin, key, b"orphan").await?;
    move_untracked(&pool, &queue, &processing).await?;
    let mut old = 1_u32.to_be_bytes().to_vec();
    old.extend_from_slice(&0_u64.to_be_bytes());
    old.extend_from_slice(b"orphan");
    let _: i64 = pool
        .zadd(
            &claims,
            None,
            None,
            false,
            false,
            (0.0, Value::Bytes(old.into())),
        )
        .await?;
    let mut consumer = admin.subscribe_list(reliable(key)).await?;
    let mut stream = Box::pin(consumer.stream());
    // Before two comparisons could have found the entry: the old member alone brought it back.
    let message = timeout(MIN_IDLE / 2, stream.next()).await?.expect("open")?;
    assert_eq!(message.payload(), b"orphan");
    message.ack().await?;
    assert_eq!(
        (llen(&pool, &processing).await, zcard(&pool, &claims).await),
        (0, 0)
    );
    admin.shutdown().await?;
    Ok(())
}

/// An earlier release sweeps a member of this one: it takes the member out, then moves the twelve
/// bytes shorter value.
#[tokio::test]
async fn live_n1_an_earlier_release_sweeps_a_member_of_this_one() -> Outcome {
    let key = "sweeps.n1.old-sweep";
    let Some((_, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    push(&admin, key, b"orphan").await?;
    abandon(&admin, reliable(key)).await?;
    let [(member, _)] = &scored(&pool, &claims).await[..] else {
        panic!("one claim");
    };
    let value = member.as_bytes().expect("bytes")[12..].to_vec();
    assert_eq!(value, b"orphan");
    let removed: i64 = pool.zrem(&claims, member.clone()).await?;
    assert_eq!(removed, 1);
    let _: i64 = pool
        .lpush(&queue, Value::Bytes(value.clone().into()))
        .await?;
    let _: i64 = pool
        .lrem(&processing, 1, Value::Bytes(value.into()))
        .await?;
    assert_eq!(
        recovered(&admin, reliable(key)).await?,
        [b"orphan".to_vec()]
    );
    admin.shutdown().await?;
    Ok(())
}

/// Two equal payloads, one orphaned and one being worked on within `min_idle`.
///
/// With `tracked_after_its_settle` the first one was settled and its claim stayed in the set, as
/// after a death between the `LREM` and the `ZREM` of a settle: then nothing is left to recover.
async fn equal_values_run_once_each(key: &str, tracked_after_its_settle: bool) -> Outcome {
    let Some((_, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    // No claim of this test comes of age by itself: the test sets the age of the first.
    let min_idle = LIMIT * 2;
    push(&admin, key, b"same").await?;
    abandon(&admin, reliable(key).min_idle(min_idle)).await?;
    if tracked_after_its_settle {
        let value: Value = pool.lindex(&processing, 0).await?;
        let _: i64 = pool.lrem(&processing, 1, value).await?;
    }
    let [(first, _)] = &scored(&pool, &claims).await[..] else {
        panic!("one claim");
    };
    push(&admin, key, b"same").await?;
    let mut worker = admin
        .subscribe_list(reliable(key).min_idle(min_idle))
        .await?;
    let mut stream = Box::pin(worker.stream());
    let second = timeout(LIMIT, stream.next()).await?.expect("open")?;
    // The first claim is past `min_idle` now, the second is not.
    let aged = (min_idle * 2).as_secs_f64().mul_add(-1000.0, epoch_ms());
    let _: Option<f64> = pool
        .zadd(
            &claims,
            Some(SetOptions::XX),
            None,
            false,
            false,
            (aged, first.clone()),
        )
        .await?;
    if tracked_after_its_settle {
        // The sweep drops the claim of the settled entry, and moves nothing: the queue stays
        // empty, and the entry being worked on is the one left.
        tokio::select! {
            _ = stream.next() => panic!("the value of a settled claim came back"),
            () = until(async || zcard(&pool, &claims).await == 1) => {}
        }
        assert_eq!(
            (llen(&pool, &queue).await, llen(&pool, &processing).await),
            (0, 1)
        );
    } else {
        let orphan = timeout(LIMIT, stream.next()).await?.expect("open")?;
        assert_eq!(orphan.payload(), b"same");
        orphan.ack().await?;
    }
    second.ack().await?;
    admin.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn live_a3_an_equal_orphan_is_recovered_control() -> Outcome {
    equal_values_run_once_each("sweeps.a3.orphan", false).await
}

#[tokio::test]
async fn live_a3_a_settled_claim_repeats_no_equal_value() -> Outcome {
    equal_values_run_once_each("sweeps.a3.settled", true).await
}

const INSTANCE: &str = "SWEEPS_INSTANCE_KEY";

/// The body of one instance of a service, run in a process of its own by the test below.
#[tokio::test]
#[ignore = "run in a child process by the test of the member names"]
async fn live_n1_instance() -> Outcome {
    let (Some(url), Ok(key)) = (live::url("REDIS_84_TEST_URL"), env::var(INSTANCE)) else {
        return Ok(());
    };
    let broker = through(&url).await?;
    abandon(&broker, reliable(&key)).await?;
    broker.shutdown().await?;
    Ok(())
}

/// Two processes each claim an equal payload first. What tells their members apart, the process
/// id aside, has to differ: in containers each of them is process 1.
#[tokio::test]
async fn live_n1_two_instances_name_their_claims_apart() -> Outcome {
    let key = "sweeps.n1.names";
    let Some((_, admin, [_, _, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    for _ in 0..2 {
        push(&admin, key, b"same").await?;
    }
    for _ in 0..2 {
        let status = Command::new(env::current_exe()?)
            .args(["sweeps::live_n1_instance", "--exact", "--ignored"])
            .env(INSTANCE, key)
            .output()?
            .status;
        assert!(status.success());
    }
    let members: Vec<Value> = pool
        .zrange(&claims, 0, -1, None, false, None, false)
        .await?;
    let members: Vec<_> = members
        .iter()
        .map(|m| m.as_bytes().expect("bytes"))
        .collect();
    assert_eq!(members.len(), 2);
    assert_ne!(
        members[0][4..],
        members[1][4..],
        "only the process id tells the two claims apart"
    );
    admin.shutdown().await?;
    Ok(())
}

/// Two instances hold equal payloads; one acknowledges, the other dies. With `shared` both claims
/// go by one member, as two processes of the same id write it.
async fn a_claim_survives_the_ack_of_its_twin(key: &str, shared: bool) -> Outcome {
    let Some((_, admin, [queue, processing, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    push(&admin, key, b"same").await?;
    let mut survivor = admin.subscribe_list(reliable(key)).await?;
    let mut stream = Box::pin(survivor.stream());
    let held = timeout(DUE, stream.next()).await?.expect("open")?;
    // The claim of the other instance: its move, then the member it tracks it by.
    push(&admin, key, b"same").await?;
    let _: Value = pool
        .lmove(
            &queue,
            &processing,
            fred::types::lists::LMoveDirection::Right,
            fred::types::lists::LMoveDirection::Left,
        )
        .await?;
    let members: Vec<Value> = pool
        .zrange(&claims, 0, -1, None, false, None, false)
        .await?;
    let mut twin = members[0].as_bytes().expect("bytes").to_vec();
    if !shared {
        twin[3] ^= 1;
    }
    let _: i64 = pool
        .zadd(
            &claims,
            None,
            None,
            false,
            false,
            (0.0, Value::Bytes(twin.into())),
        )
        .await?;
    held.ack().await?;
    drop(stream);
    let back = recovered(&admin, reliable(key)).await?;
    assert_eq!(
        back,
        [b"same".to_vec()],
        "queue {}, processing {}, claims {}",
        llen(&pool, &queue).await,
        llen(&pool, &processing).await,
        zcard(&pool, &claims).await,
    );
    admin.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn live_n1_an_ack_leaves_a_twin_claim_control() -> Outcome {
    a_claim_survives_the_ack_of_its_twin("sweeps.n1.apart", false).await
}

#[tokio::test]
async fn live_n1_an_ack_leaves_a_twin_claim_of_one_name() -> Outcome {
    a_claim_survives_the_ack_of_its_twin("sweeps.n1.shared", true).await
}

/// Every command a list subscription with recovery sends in the releases without the comparison,
/// and nothing beyond.
const RELEASED_RIGHTS: &[&str] = &[
    "-@all",
    "+@connection",
    "+info",
    "+lmove",
    "+blmove",
    "+lrem",
    "+lpush",
    "+zadd",
    "+zrem",
    "+zrangebyscore",
    "+lpos",
    "+pexpire",
];

/// A user who may not compare the processing list with the set still gets new entries and the
/// orphans the set records. The sweep says once which right it lacks, and leaves alone what only
/// the comparison could find.
async fn a_sweep_goes_on_without_a_right(user: &str, rules: &[&str], right: &str) -> Outcome {
    let key = format!("sweeps.{user}");
    let Some((url, admin, [queue, processing, claims])) = list_admin(&key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    push(&admin, &key, b"orphan").await?;
    abandon(&admin, reliable(&key)).await?;
    push(&admin, &key, b"unrecorded").await?;
    move_untracked(&pool, &queue, &processing).await?;
    push(&admin, &key, b"fresh").await?;
    sleep(AGED).await;

    with_user(&url, user, rules, async |broker, _| {
        let log = Log::default();
        let _logged = log.capture();
        let mut consumer = broker.subscribe_list(reliable(&key)).await.expect("open");
        let mut stream = Box::pin(consumer.stream());
        let mut back = BTreeSet::new();
        for _ in 0..2 {
            let message = timeout(DUE, stream.next())
                .await
                .expect("a delivery")
                .expect("open")
                .expect("a read");
            back.insert(message.payload().to_vec());
            message.ack().await.expect("ack");
        }
        assert_eq!(
            back,
            BTreeSet::from([b"fresh".to_vec(), b"orphan".to_vec()])
        );
        assert!(
            timeout(UNTRACKED, stream.next()).await.is_err(),
            "nothing else is found"
        );
        let warned: Vec<String> = log
            .lines()
            .into_iter()
            .filter(|line| line.contains("without a claim is not found"))
            .collect();
        assert_eq!(warned.len(), 1, "{:?}", log.lines());
        assert!(
            warned[0].contains(&format!("right={right:?}")),
            "{warned:?}"
        );
    })
    .await?;
    assert_eq!(
        (llen(&pool, &processing).await, zcard(&pool, &claims).await),
        (1, 0),
        "the unrecorded entry stays"
    );
    admin.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn live_acl_the_rights_of_an_earlier_release_are_enough() -> Outcome {
    a_sweep_goes_on_without_a_right("sweep-released", RELEASED_RIGHTS, "LRANGE").await
}

#[tokio::test]
async fn live_acl_a_sweep_goes_on_without_lrange() -> Outcome {
    a_sweep_goes_on_without_a_right("sweep-no-lrange", &["-lrange"], "LRANGE").await
}

#[tokio::test]
async fn live_acl_a_sweep_goes_on_without_zscan() -> Outcome {
    a_sweep_goes_on_without_a_right("sweep-no-zscan", &["-zscan"], "ZSCAN").await
}

/// A move that put the entry back on the queue and could not take it off the processing list is
/// not made again at every read: that would add a copy each time and deliver nothing.
#[tokio::test]
async fn live_o1_a_half_made_move_waits_for_min_idle() -> Outcome {
    let key = "sweeps.o1.half";
    let Some((url, admin, [queue, _, claims])) = list_admin(key).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    push(&admin, key, b"orphan").await?;
    abandon(&admin, reliable(key)).await?;
    let member = scored(&pool, &claims).await[0].0.clone();
    let _: i64 = pool
        .zadd(&claims, None, None, false, false, (1.0, member))
        .await?;
    with_user(&url, "sweep-no-lrem", &["-lrem"], async |broker, _| {
        let source = reliable(key).min_idle(Duration::from_secs(30));
        let mut consumer = broker.subscribe_list(source).await.expect("open");
        let mut stream = Box::pin(consumer.stream());
        let first = timeout(DUE, stream.next()).await.expect("an answer");
        assert!(first.expect("open").is_err(), "the refusal is reported");
        let second = timeout(DUE, stream.next()).await.expect("an answer");
        let message = second.expect("open").expect("the copy is delivered");
        assert_eq!(message.payload(), b"orphan");
        assert_eq!(llen(&pool, &queue).await, 0, "one copy was made");
    })
    .await?;
    admin.shutdown().await?;
    Ok(())
}

/// Two sweepers lose the answers to their claims of an entry that has been due for an hour, and
/// the client sends each claim again. The steps left over do not postpone the entry by that hour.
#[tokio::test]
async fn live_d2_resent_claims_of_two_sweeps_leave_one_lease() -> Outcome {
    let key = "sweeps.d2.two";
    let due = "sweeps.d2.two.due";
    let Some((url, admin)) = admin(&[key, due]).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    let mut first = admin.subscribe(delayed(key)).await?;
    send(&admin, key, b"retried").await?;
    {
        let mut stream = pin!(first.stream());
        let message = timeout(DUE, stream.next()).await?.expect("open")?;
        message.nack_after(Duration::from_secs(60)).await?;
    }
    drop(first);
    let member = scored(&pool, due).await[0].0.clone();
    let overdue = epoch_ms().floor() - 3_600_000.0;
    let _: i64 = pool
        .zadd(due, None, None, false, false, (overdue, member))
        .await?;

    let proxy = Proxy::start(&url).await;
    let (left, right) = (through(&proxy.url()).await?, through(&proxy.url()).await?);
    let mut left_sweep = left.subscribe(delayed(key)).await?;
    let mut right_sweep = right.subscribe(delayed(key)).await?;
    proxy.hold_replies(Some("INCR"));
    let mut left_stream = Box::pin(left_sweep.stream());
    let mut right_stream = Box::pin(right_sweep.stream());
    tokio::select! {
        _ = left_stream.next() => panic!("the claim is unanswered"),
        _ = right_stream.next() => panic!("the claim is unanswered"),
        // Both steps are in: the score is an hour past the lease.
        () = until(async || scored(&pool, due).await[0].1 > epoch_ms() + 3_000_000.0) => {}
    }
    assert_eq!(proxy.sever("INCR"), 2, "the connections of the sweeps");
    proxy.hold_replies(None);
    let _ = timeout(DUE, async {
        tokio::join!(left_stream.next(), right_stream.next())
    })
    .await;
    let held = scored(&pool, due).await;
    let [(_, score)] = held.as_slice() else {
        panic!("one entry is waiting, not {}", held.len());
    };
    let ahead = score - epoch_ms();
    assert!(ahead <= 30_000.0, "postponed by {ahead} ms");
    left.shutdown().await?;
    right.shutdown().await?;
    admin.shutdown().await?;
    Ok(())
}
