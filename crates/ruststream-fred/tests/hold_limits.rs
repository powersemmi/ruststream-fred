//! The limits of a held entry in both ways: what a renewal held back on the way still does, and what
//! a lost reply costs.
//!
//! `t0` is the last renewal the server answered, `PERIOD` the pause between two renewals.

// A test body runs on its own task; its errors carry no Send.
#![allow(clippy::future_not_send)]
#![cfg(feature = "testing")]

use std::error::Error;
use std::pin::pin;
use std::time::{Duration, Instant};

use fred::interfaces::{ClientLike, StreamsInterface};
use fred::types::{ClusterHash, CustomCommand, Value};
use futures::{StreamExt, poll};
use ruststream::testing::TestApp;
use ruststream::{
    ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, Settle, Subscriber,
};
use ruststream_fred::stream::prelude::*;
use ruststream_fred::{ConnectedRedisBroker, RedisSubscriber};
use tokio::time::{sleep, timeout};

use crate::hold::{BLOCK, LONG, SLACK, claiming, connect, pending, publish, warnings};
use crate::hold_renewal::{Way, fresh, until};
use crate::live;
use crate::live::log::Log;
use crate::live::proxy::Proxy;

/// Large enough that a fifth of a second of noise decides nothing.
const IDLE: Duration = Duration::from_secs(3);
const PERIOD: Duration = Duration::from_secs(1);
/// A delay no test waits out.
const FAR: Duration = Duration::from_secs(60);

/// A subscription of consumer `a` behind a proxy, and a connection past it.
struct Instance {
    direct: ConnectedRedisBroker,
    proxy: Proxy,
    broker: ConnectedRedisBroker,
    subscriber: RedisSubscriber,
}

impl Instance {
    async fn start(way: Way, url: &str, key: &str) -> Result<Self, Box<dyn Error>> {
        let direct = fresh(url, key).await?;
        let proxy = Proxy::start(url).await;
        let broker = connect(&proxy.url()).await?;
        let source = claiming(key, IDLE).consumer("a").block(BLOCK);
        let subscriber = broker.subscribe(way.of(source)).await?;
        Ok(Self {
            direct,
            proxy,
            broker,
            subscriber,
        })
    }

    async fn stop(self) -> Result<(), Box<dyn Error>> {
        drop(self.subscriber);
        self.broker.shutdown().await?;
        self.direct.shutdown().await?;
        Ok(())
    }
}

/// Claims `id` for consumer `other` if it has been idle for `min_idle`, and says whether it did.
async fn claim_as_other(
    broker: &ConnectedRedisBroker,
    key: &str,
    min_idle: Duration,
    id: &str,
) -> bool {
    let command = CustomCommand::new_static("XCLAIM", ClusterHash::FirstKey, false);
    let min_idle = min_idle.as_millis().to_string();
    let args = vec![key, "workers", "other", &min_idle, id];
    let claimed: Vec<Value> = broker
        .pool_handle()
        .expect("pool")
        .custom(command, args)
        .await
        .expect("xclaim");
    !claimed.is_empty()
}

/// Moves the group back to the start of `key`, where consumer `other` reads the entry again.
async fn move_back_and_read(
    broker: &ConnectedRedisBroker,
    key: &str,
) -> Result<(), Box<dyn Error>> {
    let pool = broker.pool_handle()?;
    let _: () = pool.xgroup_setid(key, "workers", "0").await?;
    let read = CustomCommand::new_static("XREADGROUP", ClusterHash::FirstKey, false);
    let args = vec!["GROUP", "workers", "other", "STREAMS", key, ">"];
    let _: Value = pool.custom(read, args).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_batch_loses_only_the_entry_another_took() -> Result<(), Box<dyn Error>> {
    a_batch_with_one_entry_taken(Way::Commands, "hold.live.batch.commands").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_batch_with_verify_owner_loses_only_the_entry_another_took()
-> Result<(), Box<dyn Error>> {
    a_batch_with_one_entry_taken(Way::VerifyOwner, "hold.live.batch.owner").await
}

/// Two entries share their renewals. One is taken between two rounds: the next round leaves it
/// where it went and still renews the other.
async fn a_batch_with_one_entry_taken(way: Way, key: &'static str) -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let mut a = Instance::start(way, &url, key).await?;
    publish(&a.direct, key, 2).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let mut held = Vec::new();
    for _ in 0..2 {
        held.push(timeout(LONG, stream.next()).await?.expect("delivery")?);
    }
    let ids: Vec<String> = held
        .iter()
        .map(|message| message.id().expect("an id").to_owned())
        .collect();
    for message in held {
        message.nack_after(FAR).await?;
    }
    let settled = a.proxy.sent(way.renewal());
    until(async || a.proxy.sent(way.renewal()) > settled).await;
    sleep(PERIOD / 4).await;

    let renewed = a.proxy.sent(way.renewal());
    assert!(claim_as_other(&a.direct, key, Duration::ZERO, &ids[0]).await);
    let taken = Instant::now();
    until(async || a.proxy.sent(way.renewal()) > renewed).await;
    sleep(SLACK / 5).await;

    let rows = pending(&a.direct, key).await?;
    assert_eq!(rows[0].1, "other", "{rows:?}");
    assert!(
        u128::from(rows[0].2) + 50 >= taken.elapsed().as_millis(),
        "the round reset the idle time of a taken entry: {rows:?}"
    );
    assert_eq!(rows[1].1, "a", "{rows:?}");
    assert!(
        u128::from(rows[1].2) + 200 < taken.elapsed().as_millis(),
        "the round left the other entry out: {rows:?}"
    );
    drop(stream);
    a.stop().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_renewal_held_within_the_limit_takes_nothing_back() -> Result<(), Box<dyn Error>> {
    a_renewal_held_back(
        Way::Commands,
        "hold.live.held.short",
        IDLE + PERIOD / 2,
        "other",
    )
    .await
}

/// The documented limit of the default: a claim held up for longer than a period past `min_idle`
/// finds the entry idle long enough again, and takes it back from the consumer that claimed it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_renewal_held_past_the_limit_takes_the_entry_back() -> Result<(), Box<dyn Error>> {
    a_renewal_held_back(
        Way::Commands,
        "hold.live.held.long",
        IDLE + PERIOD + SLACK,
        "a",
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_renewal_held_past_the_limit_with_verify_owner_takes_nothing_back()
-> Result<(), Box<dyn Error>> {
    a_renewal_held_back(
        Way::VerifyOwner,
        "hold.live.held.owner",
        IDLE + PERIOD + SLACK,
        "other",
    )
    .await
}

/// Every renewal after `t0` waits on the way until `t0 + through`. Another consumer claims the
/// entry at `t0 + min_idle`; `owner` has it once the renewals reached the server.
async fn a_renewal_held_back(
    way: Way,
    key: &'static str,
    through: Duration,
    owner: &str,
) -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let mut a = Instance::start(way, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let id = message.id().expect("an id").to_owned();
    message.nack_after(FAR).await?;
    let t0 = Instant::now();
    let settled = a.proxy.sent(way.renewal());
    a.proxy.stall_command(Some(way.renewal()));

    until(async || claim_as_other(&a.direct, key, IDLE, &id).await).await;
    sleep(through.saturating_sub(t0.elapsed())).await;
    assert!(a.proxy.sent(way.renewal()) > settled, "nothing was held");
    a.proxy.stall_command(None);
    sleep(SLACK / 5).await;

    let rows = pending(&a.direct, key).await?;
    assert_eq!(rows[0].1, owner, "{rows:?}");
    drop(stream);
    a.stop().await
}

/// The group is moved back between the two commands of a round, on an entry idle for a period: the
/// claim goes through sooner than that after the new read, and is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_group_moved_back_within_a_round_is_not_overridden() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.within.round";
    let mut a = Instance::start(Way::Commands, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    message.nack_after(FAR).await?;
    let settled = a.proxy.sent("XCLAIM");
    a.proxy.stall_command(Some("XCLAIM"));
    until(async || a.proxy.sent("XCLAIM") > settled).await;

    move_back_and_read(&a.direct, key).await?;
    let read = Instant::now();
    sleep(PERIOD / 2).await;
    a.proxy.stall_command(None);
    sleep(SLACK / 5).await;

    let rows = pending(&a.direct, key).await?;
    assert_eq!(rows[0].1, "other", "{rows:?}");
    assert!(
        u128::from(rows[0].2) + 50 >= read.elapsed().as_millis(),
        "the round reset the idle time: {rows:?}"
    );
    drop(stream);
    a.stop().await
}

/// The documented limit of the default: right after a delivery the entry has been idle for next to
/// nothing, so a claim sent then overrides a read made between the two commands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_group_moved_back_right_after_the_delivery_loses_the_new_read()
-> Result<(), Box<dyn Error>> {
    a_move_back_right_after_the_delivery(Way::Commands, "hold.live.after.delivery.commands", "a")
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_group_moved_back_right_after_the_delivery_with_verify_owner_keeps_the_new_read()
-> Result<(), Box<dyn Error>> {
    a_move_back_right_after_the_delivery(
        Way::VerifyOwner,
        "hold.live.after.delivery.owner",
        "other",
    )
    .await
}

/// The retry's renewal waits on the way while the group is moved back and another consumer reads
/// the entry, and reaches the server a moment after that read; `owner` has the entry then.
async fn a_move_back_right_after_the_delivery(
    way: Way,
    key: &'static str,
    owner: &str,
) -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let mut a = Instance::start(way, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let before = a.proxy.sent(way.renewal());
    a.proxy.stall_command(Some(way.renewal()));
    let (settled, ()) = tokio::join!(message.nack_after(FAR), async {
        until(async || a.proxy.sent(way.renewal()) > before).await;
        move_back_and_read(&a.direct, key)
            .await
            .expect("moved back");
        sleep(Duration::from_millis(300)).await;
        a.proxy.stall_command(None);
    });
    settled?;

    let rows = pending(&a.direct, key).await?;
    assert_eq!(rows[0].1, owner, "{rows:?}");
    drop(stream);
    a.stop().await
}

/// The settlement's claim is held up on one connection while the others are free. A repeat on
/// another one would let the entry fall due and be claimed, and the first claim would then take it
/// back well within `min_idle`. The settlement fails instead, the entry is nobody else's to claim,
/// and the claim still brings it back once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_repeat_does_not_overtake_a_claim_held_up() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.overtaken";
    let mut a = Instance::start(Way::Commands, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let id = message.id().expect("an id").to_owned();
    a.proxy.stall_one(Some("XCLAIM"));
    let asked = Instant::now();
    let settled = message.nack_after(PERIOD / 2).await;
    assert!(
        !claim_as_other(&a.direct, key, IDLE, &id).await,
        "a repeat overtook the claim"
    );
    assert!(settled.is_err(), "reported a retry the server never got");
    assert!(asked.elapsed() < IDLE, "{:?}", asked.elapsed());
    a.proxy.stall_one(None);

    let again = timeout(LONG, stream.next()).await?.expect("redelivery")?;
    assert_eq!(again.redelivery_count(), Some(2));
    again.ack().await?;
    assert!(timeout(SLACK, stream.next()).await.is_err(), "came twice");
    assert_eq!(pending(&a.direct, key).await?, []);
    drop(stream);
    a.stop().await
}

/// The settlement's question is held up on one connection while the others are free. It only reads,
/// so the repeat may overtake it: it goes through on another client of the pool and the entry is
/// claimed at its delay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_question_held_up_is_repeated_on_another_connection() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.question";
    let delay = PERIOD * 2;
    let mut a = Instance::start(Way::Commands, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let id = message.id().expect("an id").to_owned();
    a.proxy.stall_one(Some("XPENDING"));
    let asked = Instant::now();
    message.nack_after(delay).await?;
    until(async || claim_as_other(&a.direct, key, IDLE, &id).await).await;
    let waited = asked.elapsed();
    assert!(waited + Duration::from_millis(50) >= delay, "{waited:?}");
    assert!(waited < delay + SLACK, "{waited:?}");
    a.proxy.stall_one(None);
    drop(stream);
    a.stop().await
}

/// How many entries one flush retries: their questions fill several reads of the proxy.
const FLUSHED: usize = 200;

#[subscriber(
    RedisStream::claiming("hold.live.flush", IDLE)
        .group("workers")
        .consumer("a")
        .block(BLOCK)
)]
async fn flushed(_entries: &[u32]) -> HandlerOutcome {
    HandlerOutcome::retry_after(PERIOD * 2)
}

/// One connection takes some of a flush's questions and holds up the rest, whose time leaves none
/// to claim what was answered. No claim was sent, so the repeat goes through on another client of
/// the pool and every entry comes back at its delay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_flush_with_questions_held_up_is_repeated_on_another_connection()
-> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.flush";
    let direct = fresh(&url, key).await?;
    let pool = direct.pool_handle()?;
    // Before the entries, so that one read takes them all.
    let _: () = pool.xgroup_create(key, "workers", "0", true).await?;
    let publisher = direct.publisher();
    for _ in 0..FLUSHED {
        publisher
            .publish(OutgoingMessage::new(key, b"1"), None)
            .await?;
    }
    let proxy = Proxy::start(&url).await;
    proxy.stall_one_after("XPENDING", FLUSHED / 2);
    let app = RustStream::new(AppInfo::new("hold", "0.1.0"))
        .with_broker(RedisBroker::standalone(proxy.url()), |b| {
            b.include(flushed.batch(nonzero!(200)).pipeline())
        });
    let tb = TestApp::start_live(app).await?;
    until(async || proxy.sent("XPENDING") > FLUSHED / 2).await;
    let asked = Instant::now();
    until(async || {
        let rows: Vec<(String, String, u64, u64)> = pool
            .xpending(key, "workers", ("-", "+", FLUSHED as u64))
            .await
            .expect("xpending");
        rows.len() == FLUSHED && rows.iter().all(|(.., count)| *count == 2)
    })
    .await;
    let waited = asked.elapsed();
    assert!(
        waited + Duration::from_millis(50) >= PERIOD * 2,
        "{waited:?}"
    );
    assert!(waited < PERIOD * 2 + SLACK, "{waited:?}");
    proxy.stall_one(None);
    tb.shutdown().await?;
    direct.shutdown().await?;
    Ok(())
}

/// The connection breaks under the claim of a settlement, which fails at once while its client
/// still says it is connected. The repeat goes through on another client of the pool and the entry
/// is claimed at its delay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_claim_lost_with_its_connection_is_repeated_on_another() -> Result<(), Box<dyn Error>>
{
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.lost.claim";
    let mut a = Instance::start(Way::Commands, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let id = message.id().expect("an id").to_owned();
    let claimed_before = a.proxy.sent("XCLAIM");
    a.proxy.cut_at_request("XCLAIM");
    let asked = Instant::now();
    message.nack_after(PERIOD / 2).await?;
    assert_eq!(a.proxy.sent("XCLAIM"), claimed_before + 2, "claimed again");
    until(async || claim_as_other(&a.direct, key, IDLE, &id).await).await;
    let waited = asked.elapsed();
    assert!(
        waited + Duration::from_millis(50) >= PERIOD / 2,
        "{waited:?}"
    );
    assert!(waited < PERIOD / 2 + SLACK, "{waited:?}");
    drop(stream);
    a.stop().await
}

/// The client has noticed the broken connection before the claim of a settlement, which then waits
/// for the reconnect and gives up. The repeat goes through on another connection and the entry is
/// claimed at its delay: the claim given up on is not sent any more once its client is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_claim_given_up_on_is_not_sent_after_the_reconnect() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.given.up";
    let mut a = Instance::start(Way::Commands, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let id = message.id().expect("an id").to_owned();
    let (asked_before, claimed_before) = (a.proxy.sent("XPENDING"), a.proxy.sent("XCLAIM"));
    a.proxy.cut_after_reply("XPENDING");
    let mut settled = pin!(message.nack_after(PERIOD / 2));
    // Sends the question and goes no further until it is polled again, so the claim is made
    // only once the client reports the break.
    assert!(poll!(settled.as_mut()).is_pending());
    let pool = a.broker.pool_handle()?;
    until(async || pool.clients().iter().any(|client| !client.is_connected())).await;
    settled.await?;
    assert_eq!(a.proxy.sent("XPENDING"), asked_before + 2, "asked again");
    until(async || claim_as_other(&a.direct, key, IDLE, &id).await).await;

    let accepted = a.proxy.accepted();
    a.proxy.accept();
    until(async || a.proxy.accepted() > accepted).await;
    sleep(SLACK).await;
    assert_eq!(
        a.proxy.sent("XCLAIM"),
        claimed_before + 1,
        "the repeat's claim alone"
    );
    let rows = pending(&a.direct, key).await?;
    assert_eq!(rows[0].1, "other", "{rows:?}");
    drop(stream);
    a.stop().await
}

/// The connection breaks as the settlement's script is sent: it goes through on another client of
/// the pool at once, the entry comes back at its delay, and the lost script is not sent any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_script_lost_with_its_connection_is_repeated_on_another()
-> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.lost.script";
    let mut a = Instance::start(Way::VerifyOwner, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let id = message.id().expect("an id").to_owned();
    let sent_before = a.proxy.sent("EVALSHA");
    a.proxy.cut_at_request("EVALSHA");
    let asked = Instant::now();
    message.nack_after(PERIOD / 2).await?;
    assert!(asked.elapsed() < PERIOD, "{:?}", asked.elapsed());
    assert_eq!(a.proxy.sent("EVALSHA"), sent_before + 2, "run again");
    until(async || claim_as_other(&a.direct, key, IDLE, &id).await).await;
    let waited = asked.elapsed();
    assert!(
        waited + Duration::from_millis(50) >= PERIOD / 2,
        "{waited:?}"
    );
    assert!(waited < PERIOD / 2 + SLACK, "{waited:?}");

    let accepted = a.proxy.accepted();
    a.proxy.accept();
    until(async || a.proxy.accepted() > accepted).await;
    sleep(SLACK).await;
    assert_eq!(a.proxy.sent("EVALSHA"), sent_before + 2, "sent once more");
    drop(stream);
    a.stop().await
}

/// The server drops every connection, and the repeat goes to one that has not noticed yet: it waits
/// for the reconnect instead of failing the settlement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_script_whose_repeat_loses_its_connection_too_waits_for_the_reconnect()
-> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.lost.repeat";
    let mut a = Instance::start(Way::VerifyOwner, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let id = message.id().expect("an id").to_owned();
    let sent_before = a.proxy.sent("EVALSHA");
    a.proxy.cut_at_requests("EVALSHA", 2);
    let delay = PERIOD * 2;
    let asked = Instant::now();
    let (settled, ()) = tokio::join!(message.nack_after(delay), async {
        until(async || a.proxy.sent("EVALSHA") >= sent_before + 2).await;
        a.proxy.accept();
    });
    settled?;
    assert_eq!(a.proxy.sent("EVALSHA"), sent_before + 3, "sent once more");
    until(async || claim_as_other(&a.direct, key, IDLE, &id).await).await;
    let waited = asked.elapsed();
    assert!(waited + Duration::from_millis(50) >= delay, "{waited:?}");
    // Later than asked by the reconnect at most, which the repeat had one period for.
    assert!(waited < delay + PERIOD, "{waited:?}");
    drop(stream);
    a.stop().await
}

/// The connection answers nothing to the settlement's script: it is run again on another client
/// while the settlement still has time, and the entry is due when it was asked to be, the time the
/// first attempt took included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_script_held_up_is_repeated_and_keeps_the_delay() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.held.script";
    let mut a = Instance::start(Way::VerifyOwner, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let id = message.id().expect("an id").to_owned();
    let sent_before = a.proxy.sent("EVALSHA");
    a.proxy.stall_one(Some("EVALSHA"));
    // Longer than one attempt takes, so a repeat that sets the same idle time again is late.
    let delay = PERIOD * 2;
    let asked = Instant::now();
    message.nack_after(delay).await?;
    assert_eq!(a.proxy.sent("EVALSHA"), sent_before + 2, "run again");
    until(async || claim_as_other(&a.direct, key, IDLE, &id).await).await;
    let waited = asked.elapsed();
    assert!(waited + Duration::from_millis(50) >= delay, "{waited:?}");
    assert!(waited < delay + SLACK, "{waited:?}");
    // The stalled connection would never answer the shutdown.
    a.proxy.stall_one(None);
    drop(stream);
    a.stop().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_question_held_up_keeps_a_delay_of_min_idle() -> Result<(), Box<dyn Error>> {
    a_first_attempt_held_up_at_a_delay_of_min_idle(
        Way::Commands,
        "hold.live.held.min.idle.commands",
        "XPENDING",
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_script_held_up_keeps_a_delay_of_min_idle() -> Result<(), Box<dyn Error>> {
    a_first_attempt_held_up_at_a_delay_of_min_idle(
        Way::VerifyOwner,
        "hold.live.held.min.idle.owner",
        "EVALSHA",
    )
    .await
}

/// A delay of exactly `min_idle` leaves no idle time to set at the start, and nothing renews the
/// entry later: the repeat still has to add the time the first attempt took.
async fn a_first_attempt_held_up_at_a_delay_of_min_idle(
    way: Way,
    key: &'static str,
    first: &'static str,
) -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let mut a = Instance::start(way, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let id = message.id().expect("an id").to_owned();
    a.proxy.stall_one(Some(first));
    let asked = Instant::now();
    message.nack_after(IDLE).await?;
    assert!(asked.elapsed() >= PERIOD / 2, "nothing was held up");
    until(async || claim_as_other(&a.direct, key, IDLE, &id).await).await;
    let waited = asked.elapsed();
    assert!(waited + Duration::from_millis(50) >= IDLE, "{waited:?}");
    assert!(waited < IDLE + SLACK, "{waited:?}");
    // The stalled connection would never answer the shutdown.
    a.proxy.stall_one(None);
    drop(stream);
    a.stop().await
}

/// The same on a `reclaim` subscription, whose own reader sleeps until the entry is readable: it
/// counts from the idle time the repeat set, not from the one the first attempt was to set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_script_held_up_wakes_a_reclaiming_reader_in_time() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.held.reclaim";
    let direct = fresh(&url, key).await?;
    let proxy = Proxy::start(&url).await;
    let broker = connect(&proxy.url()).await?;
    let source = RedisStream::reclaim(key, IDLE)
        .group("workers")
        .consumer("a")
        .block(LONG * 4)
        .verify_owner();
    let mut subscriber = broker.subscribe(source).await?;
    publish(&direct, key, 1).await?;
    move_back_and_read(&direct, key).await?;
    // The first sweep takes the entry, and an empty one would sleep out the block.
    sleep(IDLE).await;
    let mut stream = Box::pin(subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    proxy.stall_one(Some("EVALSHA"));
    let delay = PERIOD * 2;
    let asked = Instant::now();
    message.nack_after(delay).await?;
    let again = timeout(LONG, stream.next()).await?.expect("redelivery")?;
    let waited = asked.elapsed();
    assert!(waited + Duration::from_millis(50) >= delay, "{waited:?}");
    assert!(waited < delay + SLACK, "{waited:?}");
    proxy.stall_one(None);
    again.ack().await?;
    drop(stream);
    drop(subscriber);
    broker.shutdown().await?;
    direct.shutdown().await?;
    Ok(())
}

/// Another consumer takes the entry while the settlement's first script is still on its way. The
/// repeat leaves it there, and so does the first script once it arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_script_arriving_late_leaves_a_taken_entry_alone() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.late.script";
    let mut a = Instance::start(Way::VerifyOwner, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let id = message.id().expect("an id").to_owned();
    let sent_before = a.proxy.sent("EVALSHA");
    a.proxy.stall_one(Some("EVALSHA"));
    let (settled, taken) = tokio::join!(message.nack_after(PERIOD * 2), async {
        until(async || a.proxy.sent("EVALSHA") > sent_before).await;
        claim_as_other(&a.direct, key, Duration::ZERO, &id).await
    });
    assert!(taken, "the other consumer takes it");
    settled?;
    let answered_before = a.proxy.answered("EVALSHA");
    a.proxy.stall_one(None);
    until(async || a.proxy.answered("EVALSHA") > answered_before).await;
    let rows = pending(&a.direct, key).await?;
    assert_eq!(rows[0].1, "other", "{rows:?}");
    drop(stream);
    a.stop().await
}

/// How the reply to a claim is lost.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Loss {
    /// It arrives after the command gave up on it.
    Late,
    /// The connection breaks before it arrives.
    Broken,
}

/// The server runs the settlement's claim and its reply is lost: the entry is asked for again,
/// and comes back once, at its delay, shorter and longer than `min_idle`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_settlement_whose_reply_is_late_keeps_the_delay() -> Result<(), Box<dyn Error>> {
    a_settlement_that_loses_its_reply(Loss::Late).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_settlement_whose_connection_breaks_keeps_the_delay() -> Result<(), Box<dyn Error>> {
    a_settlement_that_loses_its_reply(Loss::Broken).await
}

async fn a_settlement_that_loses_its_reply(loss: Loss) -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = match loss {
        Loss::Late => "hold.live.lost.reply.late",
        Loss::Broken => "hold.live.lost.reply.broken",
    };
    for delay in [IDLE / 2, IDLE + PERIOD] {
        let mut a = Instance::start(Way::Commands, &url, key).await?;
        publish(&a.direct, key, 1).await?;
        let mut stream = Box::pin(a.subscriber.stream());
        let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
        // The handler's own work: a claim run a second time finds less idle time than it asks
        // for, and answers that the entry is not there.
        sleep(PERIOD).await;
        let (asked_before, claimed_before) = (a.proxy.sent("XPENDING"), a.proxy.sent("XCLAIM"));
        a.proxy.hold_replies(Some("XCLAIM"));
        let asked = Instant::now();
        let (settled, (), again) = tokio::join!(
            message.nack_after(delay),
            async {
                until(async || a.proxy.sent("XCLAIM") > claimed_before).await;
                match loss {
                    Loss::Late => sleep(PERIOD + SLACK / 2).await,
                    Loss::Broken => {
                        sleep(SLACK / 5).await;
                        assert!(a.proxy.sever("XCLAIM") >= 1);
                    }
                }
                a.proxy.hold_replies(None);
            },
            timeout(LONG * 2, stream.next()),
        );
        let waited = asked.elapsed();
        settled.map_err(|err| format!("a delay of {delay:?}: {err}"))?;
        assert!(a.proxy.sent("XPENDING") >= asked_before + 2, "asked again");
        let again = again?.expect("redelivery")?;
        assert!(waited + Duration::from_millis(50) >= delay, "{waited:?}");
        assert!(waited < delay + SLACK, "{delay:?}: {waited:?}");
        assert_eq!(again.redelivery_count(), Some(2));
        again.ack().await?;
        assert!(timeout(SLACK, stream.next()).await.is_err(), "came twice");
        assert_eq!(pending(&a.direct, key).await?, []);
        drop(stream);
        a.stop().await?;
    }
    Ok(())
}

/// The same for the renewal of a round, which the next round makes good.
#[tokio::test]
async fn live_a_round_whose_reply_is_late_keeps_the_delay() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let log = Log::default();
    let _capture = log.capture();
    let key = "hold.live.lost.round";
    let delay = IDLE + PERIOD * 2;
    let mut a = Instance::start(Way::Commands, &url, key).await?;
    publish(&a.direct, key, 1).await?;
    let mut stream = Box::pin(a.subscriber.stream());
    let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
    let asked = Instant::now();
    message.nack_after(delay).await?;
    let settled = a.proxy.sent("XCLAIM");
    a.proxy.hold_replies(Some("XCLAIM"));
    let ((), again) = tokio::join!(
        async {
            until(async || a.proxy.sent("XCLAIM") > settled).await;
            sleep(PERIOD + SLACK / 2).await;
            a.proxy.hold_replies(None);
        },
        timeout(LONG * 2, stream.next()),
    );
    let waited = asked.elapsed();
    let again = again?.expect("redelivery")?;
    assert!(
        warnings(&log, "renewing held entries failed") >= 1,
        "{:?}",
        log.lines()
    );
    assert!(waited + Duration::from_millis(50) >= delay, "{waited:?}");
    assert!(waited < delay + SLACK, "{waited:?}");
    assert_eq!(again.redelivery_count(), Some(2));
    again.ack().await?;
    assert!(timeout(SLACK, stream.next()).await.is_err(), "came twice");
    assert_eq!(pending(&a.direct, key).await?, []);
    drop(stream);
    a.stop().await
}
