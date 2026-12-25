//! Publishing and consuming while the cluster moves a slot.
//!
//! In process there is no cluster, so these run live only, on the cluster of the stand
//! (`REDIS_CLUSTER_TEST_URL`). Every test moves a slot of its own hash tag and puts it back.

use std::collections::HashSet;
use std::panic;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use fred::interfaces::KeysInterface;
use fred::types::Value;
use futures::{Stream, StreamExt};
use ruststream::Outgoing;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, Settle, Subscriber, SubscriptionSource,
};
use ruststream_fred::prelude::*;
use ruststream_fred::{ConnectedRedisBroker, RedisListPublisher, RedisPublisher};
use ruststream_fred::{PubSubMode, RedisMessage, RedisPubSubPublish};
use serde::Serialize;
use tokio::time::{Instant, sleep, timeout, timeout_at};

use crate::live;
use crate::live::cluster::{command, moving};
use crate::live::log::Log;

const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Serialize, Outgoing)]
struct Note {
    n: u64,
}

#[derive(Clone)]
enum Producer {
    Stream(RedisPublisher),
    List(RedisListPublisher),
}

impl Producer {
    async fn publish(&self, key: &str, n: u64) -> Result<(), String> {
        let note = Note { n };
        let sent = async {
            match self {
                Self::Stream(out) => out
                    .message(&note)
                    .to(key)
                    .publish()
                    .await
                    .map_err(|err| format!("{err:?}")),
                Self::List(out) => out
                    .message(&note)
                    .to(key)
                    .publish()
                    .await
                    .map_err(|err| format!("{err:?}")),
            }
        };
        timeout(PATIENCE, sent)
            .await
            .map_err(|_| "no answer".to_owned())?
    }
}

/// Publishes beside a node under load while another key of the same client is answered with
/// `ASK`: a refused publish is reported to its own caller, and never as stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replies_stay_with_their_callers_while_an_ask_is_answered() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let tag = "{redirects-mixed}";
    let asked = format!("{tag}k");
    moving(&url.clone(), tag, |slot| async move {
        let loaded = slot.tag_on(slot.target, "redirects-load").await;
        let refused = format!("{loaded}:string");
        let _: Value = command(&slot.masters[slot.target].client, &["SET", &refused, "x"]).await;
        let _: Value = command(&slot.masters[slot.source].client, &["SET", &asked, "x"]).await;
        slot.begin(slot.source, slot.target).await;

        for _trial in 0..10 {
            let broker = Broker::connect(RedisBroker::cluster([url.clone()]))
                .await
                .expect("connect");
            let publisher = Producer::Stream(broker.publisher());
            let stop = Arc::new(AtomicBool::new(false));
            let callers: Vec<_> = (0..64)
                .map(|caller| {
                    let (publisher, stop) = (publisher.clone(), Arc::clone(&stop));
                    let bad = caller % 4 == 3;
                    let key = if bad {
                        refused.clone()
                    } else {
                        format!("{loaded}:{caller}")
                    };
                    tokio::spawn(async move {
                        let mut n = 0;
                        while !stop.load(Ordering::Relaxed) {
                            match publisher.publish(&key, n).await {
                                Ok(()) => assert!(!bad, "a refused publish was reported stored"),
                                Err(err) => {
                                    assert!(bad && err.contains("WRONGTYPE"), "{key}: {err}");
                                }
                            }
                            n += 1;
                        }
                    })
                })
                .collect();
            // The load runs on both sides of the `ASK`: these pauses shape it, nothing waits on
            // them.
            sleep(Duration::from_millis(100)).await;
            let answer = publisher.publish(&asked, 0).await;
            sleep(Duration::from_millis(100)).await;
            stop.store(true, Ordering::Relaxed);
            for caller in callers {
                if let Err(failed) = caller.await {
                    panic::resume_unwind(failed.into_panic());
                }
            }
            let err = answer.expect_err("the slot is moving");
            assert!(err.contains("Too many redirections"), "{err}");
            timeout(PATIENCE, broker.shutdown())
                .await
                .expect("shutdown answered")
                .expect("shutdown");
        }
    })
    .await;
}

/// Publishes to `key` before, during and after a move of its slot, and reads through the
/// subscription `source` opens everything that was reported stored.
async fn goes_on<S>(tag: &'static str, source: S, producer: fn(&ConnectedRedisBroker) -> Producer)
where
    S: SubscriptionSource<ConnectedRedisBroker>,
{
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let key = format!("{tag}k");
    moving(&url.clone(), tag, |slot| async move {
        let broker = Broker::connect(RedisBroker::cluster([url]))
            .await
            .expect("connect");
        let publisher = producer(&broker);
        let mut subscriber = source.subscribe(&broker).await.expect("subscribe");
        let mut stream = std::pin::pin!(subscriber.stream());
        let mut stored = HashSet::new();
        let mut seen = HashSet::new();
        for phase in 0..3_u64 {
            match phase {
                1 => slot.begin(slot.source, slot.target).await,
                2 => slot.finish(slot.source, slot.target).await,
                _ => {}
            }
            let deadline = Instant::now() + PATIENCE;
            'sent: for n in phase * 10..phase * 10 + 10 {
                // While the slot moves a publish may fail; before and after it has to get through.
                loop {
                    match publisher.publish(&key, n).await {
                        Ok(()) => {
                            stored.insert(n);
                            break;
                        }
                        Err(_) if phase == 1 => break 'sent,
                        Err(err) => {
                            assert!(Instant::now() < deadline, "phase {phase}: {err}");
                        }
                    }
                }
            }
            while !stored.is_subset(&seen) {
                assert!(Instant::now() < deadline, "phase {phase}: not delivered");
                let message = timeout(PATIENCE, stream.next())
                    .await
                    .unwrap_or_else(|_| panic!("phase {phase}: the subscription went silent"))
                    .expect("the subscription ended");
                // A read the moving slot refuses is an error on the stream; the next one goes on.
                let Ok(message) = message else { continue };
                let digits: String = String::from_utf8_lossy(message.payload())
                    .chars()
                    .filter(char::is_ascii_digit)
                    .collect();
                seen.insert(digits.parse::<u64>().expect("a note"));
                let _ = message.ack().await;
            }
        }
        timeout(PATIENCE, broker.shutdown())
            .await
            .expect("shutdown answered")
            .expect("shutdown");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_subscription_goes_on_after_the_move() {
    let tag = "{redirects-stream}";
    let source = RedisStream::new(format!("{tag}k"))
        .group("redirects")
        .consumer("c1")
        .block(Duration::from_millis(200));
    Box::pin(goes_on(tag, source, |broker| {
        Producer::Stream(broker.publisher())
    }))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_subscription_goes_on_after_the_move() {
    let tag = "{redirects-list}";
    let source = RedisList::new(format!("{tag}k")).block(Duration::from_millis(200));
    Box::pin(goes_on(tag, source, |broker| {
        Producer::List(broker.list_publisher(RedisListPublish::new()))
    }))
    .await;
}

/// How long the slot stays on its way while a subscription reads it: long enough for the pause
/// between failed reads to grow to its ceiling.
const ON_ITS_WAY: Duration = Duration::from_secs(14);

/// The longest pause between failed reads, and the margin of one publish and one read.
const CEILING: Duration = Duration::from_secs(7);

/// Reads a subscription while the slot of its key is on its way, and after: the reads wait, say so
/// once, and an entry stored after the move is read within the pause's ceiling.
async fn reads_wait<S>(
    tag: &'static str,
    source: S,
    producer: fn(&ConnectedRedisBroker) -> Producer,
) where
    S: SubscriptionSource<ConnectedRedisBroker>,
{
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let key = format!("{tag}k");
    let log = Log::default();
    let _logging = log.capture();
    moving(&url.clone(), tag, |slot| async move {
        let broker = Broker::connect(RedisBroker::cluster([url]))
            .await
            .expect("connect");
        let publisher = producer(&broker);
        let mut subscriber = source.subscribe(&broker).await.expect("subscribe");
        let mut stream = std::pin::pin!(subscriber.stream());

        slot.begin(slot.source, slot.target).await;
        let end = Instant::now() + ON_ITS_WAY;
        let mut failures = Vec::new();
        while let Ok(item) = timeout_at(end, stream.next()).await {
            let item = item.expect("the subscription ended");
            failures.push(item.err().expect("nothing is stored").to_string());
        }
        // One report, and one more for each way the failure changed.
        assert!((1..=3).contains(&failures.len()), "{failures:?}");
        slot.finish(slot.source, slot.target).await;

        let moved = Instant::now();
        // The first publish of a client after the move may be refused once.
        while let Err(err) = publisher.publish(&key, 1).await {
            assert!(moved.elapsed() < PATIENCE, "{err}");
        }
        let message = delivery_within(&mut stream, CEILING)
            .await
            .unwrap_or_else(|| panic!("not read within {CEILING:?}: {:#?}", log.lines()));
        assert_eq!(note_of(&message), 1);
        let _ = message.ack().await;
        let said: Vec<String> = log
            .lines()
            .into_iter()
            .filter(|line| line.contains("reads "))
            .collect();
        assert!((2..=4).contains(&said.len()), "{said:#?}");
        assert!(said[0].contains("reads are failing"), "{said:#?}");
        assert!(
            said.last().is_some_and(|line| line.contains("work again")),
            "{said:#?}"
        );
        // Pauses of 0.1 s doubling to 5 s fit eight reads into those seconds, and a ninth after.
        let failed: u32 = said
            .last()
            .and_then(|line| line.rsplit_once("failed_reads="))
            .and_then(|(_, count)| count.parse().ok())
            .expect("the count of failed reads");
        assert!((7..=10).contains(&failed), "{said:#?}");
        timeout(PATIENCE, broker.shutdown())
            .await
            .expect("shutdown answered")
            .expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn a_stream_read_waits_while_its_slot_is_on_the_way() {
    let tag = "{redirects-stream-wait}";
    let source = RedisStream::new(format!("{tag}k"))
        .group("redirects")
        .consumer("c1")
        .block(Duration::from_millis(200));
    Box::pin(reads_wait(tag, source, |broker| {
        Producer::Stream(broker.publisher())
    }))
    .await;
}

#[tokio::test]
async fn a_list_read_waits_while_its_slot_is_on_the_way() {
    let tag = "{redirects-list-wait}";
    let source = RedisList::new(format!("{tag}k")).block(Duration::from_millis(200));
    Box::pin(reads_wait(tag, source, |broker| {
        Producer::List(broker.list_publisher(RedisListPublish::new()))
    }))
    .await;
}

/// The number in a delivered [`Note`].
fn note_of(message: &impl IncomingMessage) -> u64 {
    let digits: String = String::from_utf8_lossy(message.payload())
        .chars()
        .filter(char::is_ascii_digit)
        .collect();
    digits.parse().expect("a note")
}

/// Polls a subscription until the deadline, or until it delivers: a moving slot refuses reads and
/// sweeps with errors on the stream, and those do not end it.
async fn delivery_within<S, M, E>(stream: &mut S, within: Duration) -> Option<M>
where
    S: Stream<Item = Result<M, E>> + Unpin,
{
    let deadline = Instant::now() + within;
    loop {
        match timeout(
            deadline.saturating_duration_since(Instant::now()),
            stream.next(),
        )
        .await
        {
            Ok(Some(Ok(message))) => return Some(message),
            Ok(Some(Err(_))) => {}
            Ok(None) => panic!("the subscription ended"),
            Err(_) => return None,
        }
    }
}

/// How long a test lets a subscription sweep while the slot it writes to refuses it.
const SWEEPS: Duration = Duration::from_secs(1);
/// Longer than one publish and one read take, shorter than [`SWEEPS`].
const DUE_AFTER: Duration = Duration::from_millis(300);

/// Which part of a move the sweep meets.
#[derive(Clone, Copy)]
enum Met {
    /// The slot is handed over and no client of the broker has heard of it.
    Finished,
    /// The slot is on its way, so both owners refuse what the other one holds.
    Moving,
}

/// A delayed retry whose queue stays where it is while the slot of its stream moves: the sweep
/// takes the entry out of the queue and then writes it to the stream.
async fn a_delayed_retry_outlives(tag: &'static str, queue: &'static str, met: Met) {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let key = format!("{tag}k");
    assert_ne!(
        fred::util::redis_keyslot(key.as_bytes()),
        fred::util::redis_keyslot(queue.as_bytes())
    );
    Box::pin(moving(&url.clone(), tag, |slot| async move {
        let broker = Broker::connect(RedisBroker::cluster([url]))
            .await
            .expect("connect");
        let source = RedisStream::new(key.clone())
            .group("redirects")
            .consumer("c1")
            .block(Duration::from_millis(100))
            .delayed_retry(DelayedRetry::DurableZset {
                key: queue.to_owned(),
                ttl: None,
            });
        let mut subscriber = source.subscribe(&broker).await.expect("subscribe");
        let mut stream = std::pin::pin!(subscriber.stream());
        Producer::Stream(broker.publisher())
            .publish(&key, 7)
            .await
            .expect("publish");
        let message = delivery_within(&mut stream, PATIENCE)
            .await
            .expect("delivered");
        message.nack_after(DUE_AFTER).await.expect("scheduled");

        slot.begin(slot.source, slot.target).await;
        if matches!(met, Met::Finished) {
            slot.finish(slot.source, slot.target).await;
            // The entry comes due before the subscription is polled again: this is the age of the
            // entry, nothing waits on it.
            sleep(DUE_AFTER * 2).await;
        }
        let mut redelivered = delivery_within(&mut stream, SWEEPS).await;
        if matches!(met, Met::Moving) {
            slot.finish(slot.source, slot.target).await;
        }
        if redelivered.is_none() {
            redelivered = delivery_within(&mut stream, PATIENCE).await;
        }
        let redelivered = redelivered.expect("the delayed retry is delivered");
        assert_eq!(note_of(&redelivered), 7);
        redelivered.ack().await.expect("ack");
        timeout(PATIENCE, broker.shutdown())
            .await
            .expect("shutdown answered")
            .expect("shutdown");
    }))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_retry_is_not_lost_to_a_finished_move() {
    Box::pin(a_delayed_retry_outlives(
        "{redirects-due-done}",
        "redirects-due-done-queue",
        Met::Finished,
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_retry_is_not_lost_to_a_move_in_progress() {
    Box::pin(a_delayed_retry_outlives(
        "{redirects-due-moving}",
        "redirects-due-moving-queue",
        Met::Moving,
    ))
    .await;
}

/// The sweep of a reliable list finds an entry idle for too long while the slot of the list is
/// moving: the processing list is still on the old owner, and the main list, empty and so absent,
/// is asked for on the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_orphan_is_not_lost_to_a_move_in_progress() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let tag = "{redirects-orphan}";
    let key = format!("{tag}k");
    Box::pin(moving(&url.clone(), tag, |slot| async move {
        let broker = Broker::connect(RedisBroker::cluster([url]))
            .await
            .expect("connect");
        let source = RedisList::new(key.clone())
            .reliable()
            .recovery_zset("redirects-orphan-claims")
            .min_idle(DUE_AFTER)
            .block(Duration::from_millis(100));
        let mut subscriber = source.subscribe(&broker).await.expect("subscribe");
        let mut stream = std::pin::pin!(subscriber.stream());
        Producer::List(broker.list_publisher(RedisListPublish::new()))
            .publish(&key, 7)
            .await
            .expect("publish");
        // Claimed and never settled, as by a consumer that died.
        let _held = delivery_within(&mut stream, PATIENCE)
            .await
            .expect("delivered");
        slot.mark(slot.source, slot.target).await;
        // The claim grows idle before the subscription is polled again: this is its age, nothing
        // waits on it.
        sleep(DUE_AFTER * 2).await;
        let mut redelivered = delivery_within(&mut stream, SWEEPS).await;
        slot.finish(slot.source, slot.target).await;
        if redelivered.is_none() {
            redelivered = delivery_within(&mut stream, PATIENCE).await;
        }
        let redelivered = redelivered.expect("the orphan is delivered again");
        assert_eq!(note_of(&redelivered), 7);
        redelivered.ack().await.expect("ack");
        timeout(PATIENCE, broker.shutdown())
            .await
            .expect("shutdown answered")
            .expect("shutdown");
    }))
    .await;
}

/// The connections of a broker's pool: each reads the slot map of the cluster for itself.
const POOL: usize = 4;

/// Runs `prepare` on a broker, hands the slot of `tag` over without the broker hearing of it, and
/// runs `first` on what `prepare` left: the first commands to meet the move.
async fn after_a_move<T, P, F>(tag: &'static str, prepare: P, first: F)
where
    P: AsyncFnOnce(&ConnectedRedisBroker, &str) -> T,
    F: AsyncFnOnce(&ConnectedRedisBroker, &str, T),
{
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let key = format!("{tag}k");
    Box::pin(moving(&url.clone(), tag, |slot| async move {
        let broker = Broker::connect(RedisBroker::cluster([url]))
            .await
            .expect("connect");
        let prepared = Box::pin(prepare(&broker, &key)).await;
        slot.begin(slot.source, slot.target).await;
        slot.finish(slot.source, slot.target).await;
        Box::pin(first(&broker, &key, prepared)).await;
        timeout(PATIENCE, broker.shutdown())
            .await
            .expect("shutdown answered")
            .expect("shutdown");
    }))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_publish_follows_a_finished_move() {
    after_a_move(
        "{redirects-first-list}",
        async |_, _| {},
        async |broker, key, ()| {
            for policy in [
                RedisListPublish::new(),
                RedisListPublish::new().ttl(Duration::from_mins(1)),
            ] {
                let out = Producer::List(broker.list_publisher(policy));
                // Every connection of the pool meets the move on its own.
                for n in 0..POOL as u64 {
                    out.publish(key, n).await.expect("published");
                }
            }
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sharded_publish_follows_a_finished_move() {
    after_a_move(
        "{redirects-first-sharded}",
        async |_, _| {},
        async |broker, key, ()| {
            let out = broker.pubsub_publisher(RedisPubSubPublish::new().mode(PubSubMode::Sharded));
            for n in 0..POOL as u64 {
                out.message(&Note { n })
                    .to(key)
                    .publish()
                    .await
                    .expect("published");
            }
        },
    )
    .await;
}

/// The entry of a stream publish is the client's once sent, so the crate does not send it again:
/// each connection of the pool refuses one publish at most, and says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_publish_fails_once_per_connection_after_a_finished_move() {
    after_a_move(
        "{redirects-first-xadd}",
        async |_, _| {},
        async |broker, key, ()| {
            let out = Producer::Stream(broker.publisher());
            let mut failed = 0;
            for n in 0..3 * POOL as u64 {
                failed += usize::from(out.publish(key, n).await.is_err());
            }
            assert!((1..=POOL).contains(&failed), "{failed} publishes failed");
        },
    )
    .await;
}

fn settled_stream(key: &str) -> RedisStream {
    RedisStream::new(key)
        .group("redirects")
        .consumer("c1")
        .block(Duration::from_millis(100))
        .delayed_retry(DelayedRetry::DurableZset {
            key: "redirects-first-queue".to_owned(),
            ttl: Some(Duration::from_mins(1)),
        })
}

/// One delivery of a stream, held over the move.
async fn held_entry(broker: &ConnectedRedisBroker, key: &str) -> RedisMessage {
    let mut subscriber = settled_stream(key)
        .subscribe(broker)
        .await
        .expect("subscribe");
    let publisher = Producer::Stream(broker.publisher());
    publisher.publish(key, 1).await.expect("publish");
    let mut stream = std::pin::pin!(subscriber.stream());
    delivery_within(&mut stream, PATIENCE)
        .await
        .expect("delivered")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_ack_follows_a_finished_move() {
    after_a_move(
        "{redirects-first-xack}",
        held_entry,
        async |_, _, message| {
            message.ack().await.expect("ack");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_requeue_follows_a_finished_move() {
    after_a_move(
        "{redirects-first-requeue}",
        held_entry,
        async |_, _, message| {
            message.nack(true).await.expect("requeue");
        },
    )
    .await;
}

/// The queue of the delayed retry is on the slot that moves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_retry_is_scheduled_after_a_finished_move() {
    after_a_move(
        "{redirects-first-due}",
        async |broker, key| {
            let mut subscriber = RedisStream::new(format!("elsewhere:{key}"))
                .group("redirects")
                .consumer("c1")
                .delayed_retry(DelayedRetry::DurableZset {
                    key: format!("{key}:queue"),
                    ttl: Some(Duration::from_mins(1)),
                })
                .subscribe(broker)
                .await
                .expect("subscribe");
            let publisher = Producer::Stream(broker.publisher());
            publisher
                .publish(&format!("elsewhere:{key}"), 1)
                .await
                .expect("publish");
            let mut stream = std::pin::pin!(subscriber.stream());
            delivery_within(&mut stream, PATIENCE)
                .await
                .expect("delivered")
        },
        async |_, _, message| {
            message.nack_after(PATIENCE).await.expect("scheduled");
        },
    )
    .await;
}

/// The first delivery after the move, with no refusal on the stream before it.
async fn first_delivery<S, M>(subscriber: &mut S) -> M
where
    S: Subscriber<Message = M>,
    S::Error: std::fmt::Debug,
{
    let mut stream = std::pin::pin!(subscriber.stream());
    timeout(PATIENCE, stream.next())
        .await
        .expect("delivered in time")
        .expect("the subscription goes on")
        .expect("no refusal reaches the subscription")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_read_follows_a_finished_move() {
    after_a_move(
        "{redirects-first-read}",
        async |broker, key| {
            let subscriber = RedisStream::new(key)
                .group("redirects")
                .consumer("c1")
                .block(Duration::from_millis(100))
                .subscribe(broker)
                .await
                .expect("subscribe");
            Producer::Stream(broker.publisher())
                .publish(key, 1)
                .await
                .expect("publish");
            subscriber
        },
        async |_, _, mut subscriber| {
            let message = first_delivery(&mut subscriber).await;
            message.ack().await.expect("ack");
        },
    )
    .await;
}

/// The reads of a reliable list and its settles: the claim, the ack and the requeue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_read_and_its_settles_follow_a_finished_move() {
    for (tag, requeue) in [
        ("{redirects-first-lrem}", false),
        ("{redirects-first-lpush}", true),
    ] {
        after_a_move(
            tag,
            async |broker, key| {
                let mut subscriber = RedisList::new(key)
                    .reliable()
                    .recovery_zset(format!("{key}:claims"))
                    .min_idle(PATIENCE)
                    .block(Duration::from_millis(100))
                    .subscribe(broker)
                    .await
                    .expect("subscribe");
                let publisher = Producer::List(broker.list_publisher(RedisListPublish::new()));
                publisher.publish(key, 1).await.expect("publish");
                publisher.publish(key, 2).await.expect("publish");
                let held = first_delivery(&mut subscriber).await;
                (subscriber, held)
            },
            async |_, _, (mut subscriber, held)| {
                if requeue {
                    held.nack(true).await.expect("requeue");
                } else {
                    held.ack().await.expect("ack");
                }
                let message = first_delivery(&mut subscriber).await;
                message.ack().await.expect("ack");
            },
        )
        .await;
    }
}

/// The claim has moved the entry before the recovery set, on a slot of its own, refuses to track
/// it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_the_recovery_set_refuses_is_delivered() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let tag = "{redirects-track}";
    Box::pin(moving(&url.clone(), tag, |slot| async move {
        let broker = Broker::connect(RedisBroker::cluster([url]))
            .await
            .expect("connect");
        let key = "redirects-tracked-list";
        // What an earlier run left unread would be claimed before the slot moves.
        let pool = broker.pool_handle().expect("live pool");
        for left in [key.to_owned(), format!("{{{key}}}:processing")] {
            let _: i64 = pool.del(left).await.expect("del");
        }
        let mut subscriber = RedisList::new(key)
            .reliable()
            .processing(format!("{{{key}}}:processing"))
            .recovery_zset(format!("{tag}claims"))
            .min_idle(PATIENCE)
            .block(Duration::from_secs(2))
            .subscribe(&broker)
            .await
            .expect("subscribe");
        let mut stream = std::pin::pin!(subscriber.stream());
        let move_under_the_read = async {
            // The sweep has passed and the claim is blocked on the empty list by now: this shapes
            // the order, nothing waits on it.
            sleep(DUE_AFTER).await;
            slot.mark(slot.source, slot.target).await;
            Producer::List(broker.list_publisher(RedisListPublish::new()))
                .publish(key, 1)
                .await
                .expect("publish");
        };
        let (message, ()) = tokio::join!(
            delivery_within(&mut stream, SWEEPS * 3),
            move_under_the_read
        );
        let message = message.expect("delivered");
        message.ack().await.ok();
        timeout(PATIENCE, broker.shutdown())
            .await
            .expect("shutdown answered")
            .expect("shutdown");
    }))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_reclaim_follows_a_finished_move() {
    after_a_move(
        "{redirects-first-xautoclaim}",
        async |broker, key| {
            // One consumer takes the entry and leaves it unsettled for another to reclaim.
            let mut taking = RedisStream::new(key)
                .group("redirects")
                .consumer("c1")
                .block(Duration::from_millis(100))
                .subscribe(broker)
                .await
                .expect("subscribe");
            let reclaiming = RedisStream::reclaim(key, Duration::from_millis(1))
                .group("redirects")
                .consumer("c2")
                .block(Duration::from_millis(100))
                .subscribe(broker)
                .await
                .expect("subscribe");
            Producer::Stream(broker.publisher())
                .publish(key, 1)
                .await
                .expect("publish");
            drop(first_delivery(&mut taking).await);
            reclaiming
        },
        async |_, _, mut subscriber| {
            let message = first_delivery(&mut subscriber).await;
            message.ack().await.expect("ack");
        },
    )
    .await;
}

/// The subscription's connection is its own and reads the slot map as it opens, so the first
/// `SSUBSCRIBE` after a finished move goes to the new owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_sharded_subscribe_after_a_finished_move_delivers() {
    after_a_move(
        "{redirects-first-ssubscribe}",
        async |_, _| (),
        async |broker, key, ()| {
            let mut subscriber = RedisPubSub::new(key)
                .mode(PubSubMode::Sharded)
                .subscribe(broker)
                .await
                .expect("subscribe");
            broker
                .pubsub_publisher(RedisPubSubPublish::new().mode(PubSubMode::Sharded))
                .message(&Note { n: 1 })
                .to(key)
                .publish()
                .await
                .expect("publish");
            let message = first_delivery(&mut subscriber).await;
            assert_eq!(note_of(&message), 1);
        },
    )
    .await;
}
