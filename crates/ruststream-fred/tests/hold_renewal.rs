//! The two ways a hold renews the idle time of its entries: commands by default, one script after
//! `RedisStream::verify_owner()`.

// A test body runs on its own task; its errors carry no Send.
#![allow(clippy::future_not_send)]
#![cfg(feature = "testing")]

use std::error::Error;
use std::pin::pin;
use std::time::{Duration, Instant};

use fred::interfaces::{ClientLike, KeysInterface, SortedSetsInterface, StreamsInterface};
use fred::types::{ClusterHash, CustomCommand, Value};
use futures::StreamExt;
use ruststream::testing::InProcess;
use ruststream::{Broker, ConnectedBroker, IncomingMessage, Settle, Subscriber};
use ruststream_fred::stream::prelude::*;
use ruststream_fred::{ConnectedRedisBroker, RedisError};
use tokio::time::timeout;

use crate::hold::{
    BLOCK, LONG, MIN_IDLE, PAST_WIDE, SHORT, SLACK, WIDE, abandon, claiming, connect, delay_queue,
    first_of, kept, pending, publish, reclaiming, warnings,
};
use crate::live;
use crate::live::acl::{acl, with_user};
use crate::live::cluster::{command, moving};
use crate::live::log::Log;
use crate::live::proxy::Proxy;

/// The way a subscription of a test renews what it holds.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Way {
    Commands,
    VerifyOwner,
}

impl Way {
    pub(crate) fn of(self, source: RedisStream) -> RedisStream {
        match self {
            Self::Commands => source,
            Self::VerifyOwner => source.verify_owner(),
        }
    }

    /// The command that sets the idle time.
    pub(crate) const fn renewal(self) -> &'static str {
        match self {
            Self::Commands => "XCLAIM",
            Self::VerifyOwner => "EVALSHA",
        }
    }
}

/// Waits until `done`, which the server or the proxy shows.
pub(crate) async fn until(mut done: impl AsyncFnMut() -> bool) {
    timeout(LONG, async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("never happened");
}

pub(crate) async fn fresh(url: &str, key: &str) -> Result<ConnectedRedisBroker, Box<dyn Error>> {
    let broker = connect(url).await?;
    let _: i64 = broker.pool_handle()?.del(key).await?;
    Ok(broker)
}

/// Holding takes `XPENDING` and `XCLAIM`, so a user without any script right holds too.
#[tokio::test]
async fn live_a_user_without_scripts_holds_an_entry() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let log = Log::default();
    let _capture = log.capture();
    with_user(
        &url,
        "hold-scriptless",
        &["-@scripting"],
        async |broker, admin| {
            let key = "hold.live.scriptless";
            let _: i64 = admin
                .pool_handle()
                .expect("pool")
                .del(key)
                .await
                .expect("del");
            let mut subscriber = broker
                .subscribe(claiming(key, MIN_IDLE))
                .await
                .expect("subscribe");
            let mut stream = Box::pin(subscriber.stream());
            let first = first_of(&broker, key, &mut stream).await.expect("first");
            let asked = Instant::now();
            first.nack_after(SHORT).await.expect("held");
            let again = timeout(SHORT + SLACK, stream.next())
                .await
                .expect("the delay, not min_idle");
            let again = again.expect("delivery").expect("entry");
            assert!(asked.elapsed() + SLACK > SHORT, "{:?}", asked.elapsed());
            assert_eq!(again.redelivery_count(), Some(2));
            again.ack().await.expect("ack");
            assert_eq!(warnings(&log, "hold"), 0, "{:?}", log.lines());
        },
    )
    .await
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
    let direct = fresh(&url, key).await?;
    let proxy = Proxy::start(&url).await;
    let hung = connect(&proxy.url()).await?;
    let mut slow = hung
        .subscribe(claiming(key, MIN_IDLE).verify_owner())
        .await?;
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

/// The reply that brought an entry is held up past `min_idle`, another consumer claims the entry,
/// and only then does the first one retry it: the entry stays where it went.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_an_instance_that_hung_before_the_reply_takes_nothing_back()
-> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.hung";
    let direct = fresh(&url, key).await?;
    let proxy = Proxy::start(&url).await;
    let hung = connect(&proxy.url()).await?;
    let mut slow = hung
        .subscribe(claiming(key, MIN_IDLE).consumer("hung"))
        .await?;
    let mut other = direct
        .subscribe(claiming(key, MIN_IDLE).consumer("other"))
        .await?;
    publish(&direct, key, 1).await?;
    proxy.hold_replies(Some("XREADGROUP"));
    let mut stream = Box::pin(slow.stream());
    let (held, (taken, claimed)) = tokio::join!(stream.next(), async {
        until(async || {
            let rows = pending(&direct, key).await.expect("xpending");
            rows.first().is_some_and(|row| row.1 == "hung")
        })
        .await;
        let taken = timeout(LONG, Box::pin(other.stream()).next())
            .await
            .expect("claimed in time")
            .expect("delivery")
            .expect("entry");
        let claimed = Instant::now();
        tokio::time::sleep(SLACK).await;
        proxy.hold_replies(None);
        (taken, claimed)
    });
    assert_eq!(taken.redelivery_count(), Some(2));
    held.expect("delivery")?.nack_after(LONG).await?;

    let rows = pending(&direct, key).await?;
    assert_eq!((rows[0].1.as_str(), rows[0].3), ("other", 2), "{rows:?}");
    assert!(
        u128::from(rows[0].2) + 50 >= claimed.elapsed().as_millis(),
        "the retry reset the idle time: {rows:?}"
    );
    taken.ack().await?;
    hung.shutdown().await?;
    direct.shutdown().await?;
    Ok(())
}

/// The group is moved back right after a renewal, and another consumer reads the entry before the
/// next one: the next round finds another owner and leaves the entry alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_moved_back_group_ends_the_hold() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let key = "hold.live.moved";
    let direct = fresh(&url, key).await?;
    let proxy = Proxy::start(&url).await;
    let broker = connect(&proxy.url()).await?;
    let mut subscriber = broker
        .subscribe(claiming(key, WIDE).block(BLOCK).consumer("a"))
        .await?;
    publish(&direct, key, 1).await?;
    let mut stream = Box::pin(subscriber.stream());
    let first = stream.next().await.expect("delivery")?;
    first.nack_after(WIDE * 2).await?;
    let settled = proxy.sent("XCLAIM");
    until(async || proxy.sent("XCLAIM") > settled).await;
    tokio::time::sleep(SLACK / 2).await;

    let asked = proxy.sent("XPENDING");
    let pool = direct.pool_handle()?;
    let _: () = pool.xgroup_setid(key, "workers", "0").await?;
    let read = CustomCommand::new_static("XREADGROUP", ClusterHash::FirstKey, false);
    let args = vec!["GROUP", "workers", "other", "STREAMS", key, ">"];
    let _: Value = pool.custom(read, args).await?;
    let taken = Instant::now();
    assert_eq!(proxy.sent("XPENDING"), asked, "read between two rounds");

    until(async || proxy.sent("XPENDING") > asked).await;
    tokio::time::sleep(SLACK).await;
    let rows = pending(&direct, key).await?;
    assert_eq!(rows[0].1, "other", "{rows:?}");
    assert!(
        u128::from(rows[0].2) + 50 >= taken.elapsed().as_millis(),
        "a renewal reset the idle time: {rows:?}"
    );
    broker.shutdown().await?;
    direct.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_renewal_in_flight_leaves_the_new_delivery_its_idle_time()
-> Result<(), Box<dyn Error>> {
    a_renewal_in_flight(Way::Commands, "hold.live.flight.commands").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_renewal_in_flight_with_verify_owner_leaves_the_new_delivery_its_idle_time()
-> Result<(), Box<dyn Error>> {
    a_renewal_in_flight(Way::VerifyOwner, "hold.live.flight.owner").await
}

/// The group is moved back while the last renewal of a held entry is on its way, and the renewal
/// reaches the server after the new delivery did. The new delivery's idle time is its own.
async fn a_renewal_in_flight(way: Way, key: &'static str) -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let direct = fresh(&url, key).await?;
    let proxy = Proxy::start(&url).await;
    let broker = connect(&proxy.url()).await?;
    let mut subscriber = broker
        .subscribe(way.of(claiming(key, WIDE).block(BLOCK)))
        .await?;
    publish(&direct, key, 1).await?;
    let mut stream = Box::pin(subscriber.stream());
    let first = stream.next().await.expect("delivery")?;
    first.nack_after(PAST_WIDE).await?;
    let before = proxy.sent(way.renewal());
    proxy.stall_command(Some(way.renewal()));
    let (came, sent) = tokio::join!(timeout(LONG, stream.next()), async {
        // The first round is due a third of `min_idle` after the retry, and waits that long for
        // its answer.
        tokio::time::sleep(WIDE / 3 + SLACK / 2).await;
        let sent = proxy.sent(way.renewal()) - before;
        let _: () = direct
            .pool_handle()
            .expect("pool")
            .xgroup_setid(key, "workers", "0")
            .await
            .expect("moved back");
        tokio::time::sleep(SLACK).await;
        proxy.stall_command(None);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_many_held_entries_share_their_renewals() -> Result<(), Box<dyn Error>> {
    many_held_entries(Way::Commands, "hold.live.many.commands").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_many_held_entries_with_verify_owner_share_their_renewals()
-> Result<(), Box<dyn Error>> {
    many_held_entries(Way::VerifyOwner, "hold.live.many.owner").await
}

/// A thousand held entries cost their renewals per third of `min_idle`, stay at their count, and a
/// shutdown waits for none of them. By commands a renewal is an `XPENDING` and an `XCLAIM` per
/// entry, pipelined; by the script one command carries many entries.
async fn many_held_entries(way: Way, key: &'static str) -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    let min_idle = Duration::from_millis(1500);
    let proxy = Proxy::start(&url).await;
    let broker = connect(&proxy.url()).await?;
    let _: i64 = broker.pool_handle()?.del(key).await?;
    let mut subscriber = broker.subscribe(way.of(claiming(key, min_idle))).await?;
    publish(&broker, key, 1000).await?;
    let mut stream = Box::pin(subscriber.stream());
    for _ in 0..1000 {
        let message = timeout(LONG, stream.next()).await?.expect("delivery")?;
        message.nack_after(Duration::from_secs(60)).await?;
    }
    let (commands, expected): (&[&str], _) = match way {
        Way::Commands => (&["XPENDING", "XCLAIM"], 5000..=7000),
        Way::VerifyOwner => (&["EVALSHA"], 10..=14),
    };
    let before: Vec<usize> = commands.iter().map(|name| proxy.sent(name)).collect();
    tokio::time::sleep(min_idle * 2).await;
    for (name, before) in commands.iter().zip(before) {
        let sent = proxy.sent(name) - before;
        eprintln!("{sent} {name} for 1000 held entries in six periods of renewal");
        assert!(expected.contains(&sent), "{name}: {sent}");
    }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_renewal_late_on_its_way_costs_no_block() -> Result<(), Box<dyn Error>> {
    a_late_renewal_on_its_way(Way::Commands, "hold.live.late.renewal.commands").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_renewal_late_on_its_way_with_verify_owner_costs_no_block()
-> Result<(), Box<dyn Error>> {
    a_late_renewal_on_its_way(Way::VerifyOwner, "hold.live.late.renewal.owner").await
}

/// The server counts a delay from when the renewal reached it, so on a slow link an entry falls
/// due later than by the service's clock. A `reclaim` reads it then, not a whole `block` later.
async fn a_late_renewal_on_its_way(way: Way, key: &'static str) -> Result<(), Box<dyn Error>> {
    const LATE: Duration = Duration::from_millis(200);
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    let proxy = Proxy::start(&url).await;
    let broker = connect(&proxy.url()).await?;
    // Within `min_idle` the first command sets the due time, past it the last renewal does.
    for delay in [SHORT, MIN_IDLE + SHORT] {
        let _: i64 = broker.pool_handle()?.del(key).await?;
        // The pause between two scans is longer than the test waits.
        let source = RedisStream::reclaim(key, MIN_IDLE)
            .group("workers")
            .block(LONG * 10);
        let mut subscriber = broker.subscribe(way.of(source)).await?;
        abandon(&broker, key).await;
        tokio::time::sleep(MIN_IDLE + SLACK).await;
        let mut stream = Box::pin(subscriber.stream());
        let first = timeout(LONG, stream.next()).await?.expect("delivery")?;
        let asked = Instant::now();
        let stalling = async {
            while asked.elapsed() < delay {
                proxy.stall_command(Some(way.renewal()));
                tokio::time::sleep(LATE).await;
                proxy.stall_command(None);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_held_entry_follows_its_slot() {
    a_held_entry_across_a_move(Way::Commands, "{hold-moves}").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_held_entry_with_verify_owner_follows_its_slot() {
    a_held_entry_across_a_move(Way::VerifyOwner, "{hold-moves-owner}").await;
}

/// The slot of the stream moves while an entry is held, under `verify_owner` to a node that never
/// had the script: the renewals follow it, and the entry comes back once, when it is due, at the
/// right count. The move is made at once: a half-moved slot refuses every command of the crate's,
/// renewals included, so one that stays so longer than `min_idle` leaves an entry to be claimed
/// early.
async fn a_held_entry_across_a_move(way: Way, tag: &'static str) {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    Box::pin(moving(&url.clone(), tag, |slot| async move {
        let key = format!("{tag}orders");
        let hash = ClusterHash::Custom(slot.slot);
        let broker = Broker::connect(RedisBroker::cluster([url]))
            .await
            .expect("connect");
        let pool = broker.pool_handle().expect("pool");
        let _: i64 = pool.del(&key).await.expect("del");
        let mut subscriber = broker
            .subscribe(way.of(reclaiming(&key)))
            .await
            .expect("subscribe");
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
        if way == Way::VerifyOwner {
            let new_node = &slot.masters[slot.target].client;
            let _: Value = command(new_node, &["SCRIPT", "FLUSH"]).await;
        }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_retry_follows_its_moved_slot() {
    a_retry_after_a_move(Way::Commands, "{retry-moves}").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_retry_with_verify_owner_follows_its_moved_slot() {
    a_retry_after_a_move(Way::VerifyOwner, "{retry-moves-owner}").await;
}

/// The slot moves between a delivery and its retry. No client of the pool has the new slot map yet,
/// and the one the retry goes out on reads it from the refusal.
async fn a_retry_after_a_move(way: Way, tag: &'static str) {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    Box::pin(moving(&url.clone(), tag, |slot| async move {
        let key = format!("{tag}orders");
        let broker = Broker::connect(RedisBroker::cluster([url]))
            .await
            .expect("connect");
        let pool = broker.pool_handle().expect("pool");
        let _: i64 = pool.del(&key).await.expect("del");
        let mut subscriber = broker
            .subscribe(way.of(reclaiming(&key)))
            .await
            .expect("subscribe");
        let _: String = pool
            .xadd(&key, false, None::<()>, "*", ("_payload", "{}"))
            .await
            .expect("add");
        let hash = ClusterHash::Custom(slot.slot);
        let read = CustomCommand::new_static("XREADGROUP", hash, false);
        let args = vec!["GROUP", "workers", "gone", "STREAMS", &key, ">"];
        let _: Value = pool.custom(read, args).await.expect("read");
        let mut stream = pin!(subscriber.stream());
        let first = timeout(LONG, stream.next()).await.expect("in time");
        let first = first.expect("delivery").expect("entry");

        slot.begin(slot.source, slot.target).await;
        slot.finish(slot.source, slot.target).await;
        first.nack_after(SHORT).await.expect("held");

        let again = timeout(LONG, stream.next()).await.expect("in time");
        let again = again.expect("delivery").expect("entry");
        assert_eq!(again.redelivery_count(), Some(3));
        again.ack().await.expect("ack");
        broker.shutdown().await.expect("shutdown");
    }))
    .await;
}

/// A user who may not renew retries as the released version does: `reclaim` by a copy, `claiming`
/// by leaving the entry to `min_idle`. The start says which right is missing.
#[tokio::test]
async fn live_a_user_without_the_rights_to_hold_retries_by_the_released_way()
-> Result<(), Box<dyn Error>> {
    let (Some(url), Some(newer)) = (live::url("REDIS_TEST_URL"), live::url("REDIS_84_TEST_URL"))
    else {
        return Ok(());
    };
    for (user, rule, named) in [
        ("hold-no-xclaim", "-xclaim", "no right to run XCLAIM"),
        ("hold-no-xpending", "-xpending", "no right to run XPENDING"),
    ] {
        let log = Log::default();
        let _capture = log.capture();
        // A `reclaim` subscription reads with `XPENDING` itself.
        if rule == "-xclaim" {
            with_user(&url, user, &[rule], async |broker, admin| {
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
        }

        let log = Log::default();
        let _capture = log.capture();
        with_user(&newer, user, &[rule], async |broker, admin| {
            let key = "hold.live.released.claiming";
            let _: i64 = admin
                .pool_handle()
                .expect("pool")
                .del(key)
                .await
                .expect("del");
            let def = claiming(key, MIN_IDLE).block(BLOCK);
            let mut subscriber = broker.subscribe(def).await.expect("subscribe");
            assert_eq!(warnings(&log, named), 1, "{user}: {:?}", log.lines());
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
async fn live_a_user_without_the_rights_to_hold_keeps_the_delay_queue() -> Result<(), Box<dyn Error>>
{
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    with_user(&url, "hold-queue", &["-xclaim"], async |broker, admin| {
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
    })
    .await
}

#[tokio::test]
async fn live_a_refused_renewal_switches_to_the_released_way() -> Result<(), Box<dyn Error>> {
    a_refused_renewal(Way::Commands, "commands", "-xclaim").await
}

#[tokio::test]
async fn live_a_refused_renewal_with_verify_owner_switches_to_the_released_way()
-> Result<(), Box<dyn Error>> {
    a_refused_renewal(Way::VerifyOwner, "owner", "-@scripting").await
}

/// A right taken away while the service runs, which is also where a server that cannot be asked
/// refuses first: the subscription goes over to the released behaviour and says so once.
async fn a_refused_renewal(way: Way, case: &str, revoked: &str) -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    let log = Log::default();
    let _capture = log.capture();
    let user = format!("hold-revoked-{case}");
    let key = format!("hold.live.revoked.{case}");
    with_user(&url, &user, &[], async |broker, admin| {
        let key = key.as_str();
        let _: i64 = admin
            .pool_handle()
            .expect("pool")
            .del(key)
            .await
            .expect("del");
        let mut subscriber = broker
            .subscribe(way.of(reclaiming(key)))
            .await
            .expect("subscribe");
        let mut stream = Box::pin(subscriber.stream());
        abandon(admin, key).await;
        abandon(admin, key).await;
        let mut held = Vec::new();
        for _ in 0..2 {
            let next = timeout(LONG, stream.next()).await.expect("in time");
            held.push(next.expect("delivery").expect("entry"));
        }
        acl(admin, &["SETUSER", &user, revoked])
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

/// `verify_owner` is asked for by name, so a user who may not run it does not start at all.
#[tokio::test]
async fn live_verify_owner_without_a_right_fails_the_start() -> Result<(), Box<dyn Error>> {
    let (Some(url), Some(newer)) = (live::url("REDIS_TEST_URL"), live::url("REDIS_84_TEST_URL"))
    else {
        return Ok(());
    };
    for (user, rule, named) in [
        ("owner-no-scripts", "-@scripting", "'eval'"),
        ("owner-no-load", "-script|load", "'script|load'"),
        ("owner-no-evalsha", "-evalsha", "EVALSHA"),
        ("owner-no-xclaim", "-xclaim", "XCLAIM"),
    ] {
        for (url, claims) in [(&url, false), (&newer, true)] {
            with_user(url, user, &[rule], async |broker, _| {
                let key = "hold.live.owner.refused";
                let source = if claims {
                    claiming(key, MIN_IDLE)
                } else {
                    reclaiming(key)
                };
                let Err(refused) = broker.subscribe(source.verify_owner()).await else {
                    panic!("{user}: started");
                };
                assert!(
                    matches!(refused, RedisError::InvalidOptions(_)),
                    "{refused}"
                );
                let refused = refused.to_string();
                assert!(refused.contains(named), "{user}: {refused}");
                assert!(refused.contains("verify_owner()"), "{user}: {refused}");
            })
            .await?;
        }
    }
    Ok(())
}

/// A subscription to new entries holds none, so it has no owner to verify.
#[tokio::test]
async fn verify_owner_on_new_entries_is_refused_in_process() -> Result<(), Box<dyn Error>> {
    let broker = RedisBroker::standalone("redis://localhost:6379")
        .connect_in_process()
        .await?;
    let source = RedisStream::new("hold.owner.fresh")
        .group("workers")
        .verify_owner();
    let Err(refused) = broker.subscribe(source).await else {
        panic!("started");
    };
    assert!(
        matches!(refused, RedisError::InvalidOptions(_)),
        "{refused}"
    );
    assert!(refused.to_string().contains("verify_owner()"), "{refused}");
    broker.shutdown().await?;
    Ok(())
}

/// The group's pending entries, without their idle time.
async fn entries(
    broker: &ConnectedRedisBroker,
    key: &str,
) -> Result<Vec<(String, String, u64)>, Box<dyn Error>> {
    let rows = pending(broker, key).await?;
    Ok(rows.into_iter().map(|row| (row.0, row.1, row.3)).collect())
}

/// What the default asks at the start reads and claims nothing.
#[tokio::test]
async fn live_the_start_touches_no_pending_entry() -> Result<(), Box<dyn Error>> {
    let (Some(url), Some(newer)) = (live::url("REDIS_TEST_URL"), live::url("REDIS_84_TEST_URL"))
    else {
        return Ok(());
    };
    let key = "hold.live.untouched";
    for (url, source) in [(url, reclaiming(key)), (newer, claiming(key, MIN_IDLE))] {
        let broker = fresh(&url, key).await?;
        let _: () = broker
            .pool_handle()?
            .xgroup_create(key, "workers", "0", true)
            .await?;
        abandon(&broker, key).await;
        let before = entries(&broker, key).await?;
        assert_eq!(before.len(), 1, "{before:?}");

        let subscriber = broker.subscribe(source).await?;
        assert_eq!(entries(&broker, key).await?, before);
        drop(subscriber);
        broker.shutdown().await?;
    }
    Ok(())
}
