//! What the sweeps of delayed retries and of orphaned list entries leave behind when they are cut
//! between two commands. Live only: the subject is what the server has run by the moment a stream
//! is dropped or a connection is lost.

// A test body runs on its own task; its errors carry no Send.
#![allow(clippy::future_not_send)]
// Each case is one scenario on a test's own task; boxing its futures would only hide the steps.
#![allow(clippy::large_futures)]
#![cfg(feature = "testing")]

use std::collections::BTreeSet;
use std::error::Error;
use std::pin::pin;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fred::clients::Pool;
use fred::interfaces::{
    ClientLike, KeysInterface, ListInterface, SortedSetsInterface, StreamsInterface,
};
use fred::types::Value;
use fred::types::config::{Config, ConnectionConfig, ReconnectPolicy};
use futures::{Stream, StreamExt};
use ruststream::runtime::App;
use ruststream::testing::TestApp;
use ruststream::{Broker, ConnectedBroker, OutgoingMessage, Publisher, Settle, Subscriber};
use ruststream_fred::stream::prelude::*;
use ruststream_fred::{
    ConnectedRedisBroker, DelayedRetry, RedisBroker, RedisList, RedisListPublish,
};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};

use crate::hold_renewal::until;
use crate::live;
use crate::live::proxy::Proxy;

type Outcome = Result<(), Box<dyn Error>>;

const MIN_IDLE: Duration = Duration::from_secs(1);
/// Long enough for a claim to be older than [`MIN_IDLE`].
const AGED: Duration = Duration::from_millis(1300);
const BLOCK: Duration = Duration::from_millis(100);
/// How long a delivery that is due is waited for.
const DUE: Duration = Duration::from_secs(3);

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
        .publish(OutgoingMessage::new(key, body), None)
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

async fn push(broker: &ConnectedRedisBroker, key: &str, body: &[u8]) -> Outcome {
    broker
        .list_publisher(RedisListPublish::new())
        .publish(OutgoingMessage::new(key, body), None)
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
                    // The command the client sends again claims nothing and takes its step back.
                    if attempts.is_none() {
                        timeout(DUE, async {
                            tokio::select! {
                                _ = stream.next() => panic!("the entry is still leased"),
                                () = until(async || proxy.sent("INCR") >= 3) => {}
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
#[outgoing(name = "sweeps.stop")]
struct Stopped {
    id: u64,
}

#[subscriber(RedisStream::new("sweeps.stop").group("workers").block(BLOCK).delayed_retry(DelayedRetry::DurableZset { key: "sweeps.stop.due".to_owned(), ttl: None }))]
async fn stopped(_order: &Stopped) -> HandlerOutcome {
    HandlerOutcome::retry_after(Duration::from_millis(500))
}

fn service(url: &str) -> impl App + use<> {
    RustStream::new(AppInfo::new("sweeps", "0.1.0"))
        .with_broker(RedisBroker::standalone(url), |b| b.include(stopped))
}

/// The service is stopped, or not, while the answer to the sweep's claim is on the way.
async fn a_service_keeps_the_retry_it_was_moving(stop: bool, at: At) -> Outcome {
    let Some((url, admin)) = admin(&["sweeps.stop", "sweeps.stop.due"]).await? else {
        return Ok(());
    };
    let pool = admin.pool_handle()?;
    let proxy = Proxy::start(&url).await;
    let tb = TestApp::start_live(service(&proxy.url())).await?;
    proxy.hold_replies(Some(at.command()));
    tb.broker::<RedisBroker>()
        .message(&Stopped { id: 1 })
        .publish()
        .await?;
    until(async || {
        proxy.sent(at.command()) == 1
            && match at {
                At::Claim => claimed_ahead(&pool, "sweeps.stop.due").await,
                At::Removal => zcard(&pool, "sweeps.stop.due").await == 0,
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
        (
            xlen(&pool, "sweeps.stop").await,
            zcard(&pool, "sweeps.stop.due").await,
        )
    } else {
        proxy.hold_replies(None);
        until(async || xlen(&pool, "sweeps.stop").await > 1).await;
        let kept = (xlen(&pool, "sweeps.stop").await, 0);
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
    a_service_keeps_the_retry_it_was_moving(false, At::Removal).await
}

#[tokio::test]
async fn live_d1_an_ordinary_stop_keeps_the_retry() -> Outcome {
    a_service_keeps_the_retry_it_was_moving(true, At::Removal).await
}

#[tokio::test]
async fn live_d1_an_ordinary_stop_keeps_a_claimed_retry() -> Outcome {
    a_service_keeps_the_retry_it_was_moving(true, At::Claim).await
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
