//! Pub/Sub subscriptions while the cluster changes under them.
//!
//! In process there is no cluster, so these run live only, on the cluster of the stand
//! (`REDIS_CLUSTER_TEST_URL`). Every test puts the cluster back as it found it.

use std::collections::HashSet;
use std::panic::{self, AssertUnwindSafe};
use std::pin::{Pin, pin};
use std::time::Duration;

use fred::interfaces::ClientLike;
use fred::prelude::{Client, Config, ConnectionConfig, Pool, ServerConfig};
use fred::types::Value;
use futures::{FutureExt, Stream, StreamExt};
use ruststream::{Broker, ConnectedBroker, IncomingMessage, Subscriber};
use ruststream_fred::prelude::*;
use ruststream_fred::{ConnectedRedisBroker, PubSubMode, RedisError, RedisPubSubMessage};
use tokio::time::{Instant, sleep, timeout};

use crate::live;
use crate::live::cluster::{Move, Node, command, drained, failed_over, hung, masters, moving};
use crate::live::log::Log;

/// How long a subscription may stay without messages after its node changed.
const PATIENCE: Duration = Duration::from_secs(20);

type Delivery = Result<RedisPubSubMessage, RedisError>;

async fn connect(url: &str) -> ConnectedRedisBroker {
    Broker::connect(RedisBroker::cluster([url.to_owned()]))
        .await
        .expect("connect")
}

async fn publish(node: &Client, verb: &str, channel: &str, body: &str) {
    let _: Value = command(node, &[verb, channel, body]).await;
}

/// Publishes `body` until the subscription delivers it.
async fn arrives<S>(node: &Client, channel: &str, body: &str, stream: &mut Pin<&mut S>)
where
    S: Stream<Item = Delivery>,
{
    let deadline = Instant::now() + PATIENCE;
    while Instant::now() < deadline {
        publish(node, "SPUBLISH", channel, body).await;
        while let Ok(delivery) = timeout(Duration::from_millis(200), stream.next()).await {
            let delivery = delivery.expect("open stream").expect("delivery");
            if delivery.payload() == body.as_bytes() {
                return;
            }
        }
    }
    panic!("`{body}` never arrived on {channel}");
}

/// The payloads delivered until the subscription has been quiet for a second.
async fn rest<S>(stream: &mut Pin<&mut S>) -> Vec<Vec<u8>>
where
    S: Stream<Item = Delivery>,
{
    let mut got = Vec::new();
    while let Ok(Some(delivery)) = timeout(Duration::from_secs(1), stream.next()).await {
        got.push(delivery.expect("delivery").payload().to_vec());
    }
    got
}

/// Publishes one message and expects it once.
async fn arrives_once<S>(node: &Client, channel: &str, stream: &mut Pin<&mut S>)
where
    S: Stream<Item = Delivery>,
{
    // What is left of the earlier publishes goes first.
    rest(stream).await;
    publish(node, "SPUBLISH", channel, "once").await;
    assert_eq!(rest(stream).await, [b"once".to_vec()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sharded_subscription_goes_on_after_its_slot_moved() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let tag = "{resubscribe-moved}";
    let channel = format!("{tag}events");
    moving(&url.clone(), tag, |slot| async move {
        let broker = connect(&url).await;
        let def = RedisPubSub::new(&channel).mode(PubSubMode::Sharded);
        let mut subscriber = broker.subscribe_pubsub(def).await.expect("subscribe");
        let mut stream = pin!(subscriber.stream());
        let owner = &slot.masters[slot.source].client;
        arrives(owner, &channel, "before", &mut stream).await;

        slot.finish(slot.source, slot.target).await;

        let owner = &slot.masters[slot.target].client;
        arrives(owner, &channel, "after", &mut stream).await;
        arrives_once(owner, &channel, &mut stream).await;
        broker.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sharded_subscription_goes_on_after_a_failover() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let tag = "{resubscribe-failover}";
    let channel = format!("{tag}events");
    let shard = Move::of(&url, tag).await;
    let broker = connect(&url).await;
    let def = RedisPubSub::new(&channel).mode(PubSubMode::Sharded);
    let mut subscriber = broker.subscribe_pubsub(def).await.expect("subscribe");
    let mut stream = pin!(subscriber.stream());
    let owner = &shard.masters[shard.source].client;
    arrives(owner, &channel, "before", &mut stream).await;

    failed_over(&url, tag, |new_master| async move {
        arrives(&new_master, &channel, "after", &mut stream).await;
        arrives_once(&new_master, &channel, &mut stream).await;
    })
    .await;
    broker.shutdown().await.expect("shutdown");
}

/// A master that hangs, or whose host is gone, closes no connection, so nothing but the check itself
/// can notice that another node took its place. The tag's slot is on another node than the one the
/// broker is configured with, which has to answer for the new map to be read.
///
/// A pool without a reconnection policy, which knows the hanging node alone, has nobody to ask. Its
/// subscription is there again once the node is: a failed read of the map would end its client.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sharded_subscription_goes_on_after_its_node_hangs() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let tag = "{resubscribe-hung}";
    let channel = format!("{tag}events");
    let broker = connect(&url).await;
    let def = RedisPubSub::new(&channel).mode(PubSubMode::Sharded);
    let mut subscriber = broker.subscribe_pubsub(def).await.expect("subscribe");
    let mut stream = pin!(subscriber.stream());

    let shard = Move::of(&url, tag).await;
    let owner = &shard.masters[shard.source];
    let config = Config {
        server: ServerConfig::new_clustered(vec![("127.0.0.1", owner.port)]),
        ..Config::default()
    };
    let connection = ConnectionConfig {
        max_redirections: 0,
        ..ConnectionConfig::default()
    };
    let pool = Pool::new(config, None, Some(connection), None, 1).expect("pool");
    let alone = Broker::connect(RedisBroker::from_pool(pool))
        .await
        .expect("connect");
    let def = RedisPubSub::new(&channel).mode(PubSubMode::Sharded);
    let mut waiting = alone.subscribe_pubsub(def).await.expect("subscribe");
    let mut waiting = pin!(waiting.stream());

    // Longer than the election and `PATIENCE` together, so it cannot come back by the node waking.
    let events = channel.as_str();
    hung(&url, tag, 45, |new_master| async move {
        arrives(&new_master, events, "after", &mut stream).await;
        arrives_once(&new_master, events, &mut stream).await;
    })
    .await;
    arrives(&owner.client, &channel, "awake", &mut waiting).await;
    alone.shutdown().await.expect("shutdown");
    broker.shutdown().await.expect("shutdown");
}

/// The connections `node` holds, as the fields of their `CLIENT LIST` lines.
async fn connections(node: &Node) -> Vec<Vec<(String, String)>> {
    let list: String = command(&node.client, &["CLIENT", "LIST"]).await;
    list.lines()
        .map(|line| {
            line.split(' ')
                .filter_map(|field| field.split_once('='))
                .map(|(key, value)| (key.to_owned(), value.to_owned()))
                .collect()
        })
        .collect()
}

fn field<'a>(connection: &'a [(String, String)], key: &str) -> &'a str {
    connection
        .iter()
        .find(|(name, _)| name == key)
        .map_or("", |(_, value)| value)
}

/// The ids of the connections of `node`.
async fn ids(node: &Node) -> HashSet<String> {
    let all = connections(node).await;
    all.iter().map(|c| field(c, "id").to_owned()).collect()
}

/// The masters that hold a subscription of the kind `count` counts, once per connection.
async fn holders(masters: &[Node], count: &str) -> Vec<usize> {
    let mut on = Vec::new();
    for (at, master) in masters.iter().enumerate() {
        for connection in connections(master).await {
            if !matches!(field(&connection, count), "" | "0") {
                on.push(at);
            }
        }
    }
    on
}

/// A classic subscription hangs on the master that owns the slot of its client's id, which no one
/// outside the client knows. So the test hands nearly every slot of that master to another one,
/// then drops another connection of the client: it reads the new slot map and subscribes again.
async fn delivered_once_after_a_reconnect<S, Fut>(
    url: &str,
    count: &str,
    channel: &str,
    subscribe: impl FnOnce() -> Fut,
) where
    Fut: Future<Output = S>,
    S: Subscriber<Message = RedisPubSubMessage, Error = RedisError>,
{
    let masters = masters(url).await;
    let mut before = Vec::new();
    for master in &masters {
        before.push(ids(master).await);
    }
    let held = holders(&masters, count).await.len();
    let mut subscriber = subscribe().await;
    let mut stream = pin!(subscriber.stream());
    let holding = holders(&masters, count).await;
    assert_eq!(holding.len(), held + 1, "one new subscription: {holding:?}");
    let from = holding[holding.len() - 1];
    let to = (from + 1) % masters.len();
    let other = (from + 2) % masters.len();

    drained(url, &masters, from, to, || async {
        // Every connection opened since the subscribe began is the subscription's own client.
        let opened: Vec<String> = ids(&masters[other])
            .await
            .difference(&before[other])
            .cloned()
            .collect();
        let mut dropped = 0;
        for id in opened {
            let kill = ["CLIENT", "KILL", "ID", &id];
            let killed: u64 = command(&masters[other].client, &kill).await;
            dropped += killed;
        }
        assert!(dropped > 0, "no connection of the client to drop");
        // Room for the second subscription a repeat on the new owner would make.
        let settled = Instant::now() + Duration::from_secs(5);
        while holders(&masters, count).await.len() < held + 2 && Instant::now() < settled {
            sleep(Duration::from_millis(100)).await;
        }
        publish(&masters[other].client, "PUBLISH", channel, "once").await;
        assert_eq!(rest(&mut stream).await, [b"once".to_vec()]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_channel_subscription_delivers_once_after_a_reconnect() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let channel = "resubscribe.channel";
    let broker = connect(&url).await;
    delivered_once_after_a_reconnect(&url, "sub", channel, || async {
        let def = RedisPubSub::new(channel);
        broker.subscribe_pubsub(def).await.expect("subscribe")
    })
    .await;
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pattern_subscription_delivers_once_after_a_reconnect() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let broker = connect(&url).await;
    let channel = "resubscribe.pattern.one";
    delivered_once_after_a_reconnect(&url, "psub", channel, || async {
        let def = RedisPubSubPattern::new("resubscribe.pattern.*");
        let subscribed = broker.subscribe_pubsub_pattern(def).await;
        subscribed.expect("subscribe")
    })
    .await;
    broker.shutdown().await.expect("shutdown");
}

/// The calls, the refused ones included, `node` counted of `command`.
async fn calls(node: &Client, command_name: &str) -> u64 {
    let stats: String = command(node, &["INFO", "commandstats"]).await;
    let prefix = format!("cmdstat_{command_name}:");
    let Some(line) = stats.lines().find_map(|line| line.strip_prefix(&prefix)) else {
        return 0;
    };
    line.split(',')
        .filter_map(|field| field.split_once('='))
        .filter(|(key, _)| matches!(*key, "calls" | "rejected_calls"))
        .filter_map(|(_, value)| value.parse::<u64>().ok())
        .sum()
}

/// Drops every connection to `node` opened since `before` was read, and says how many.
async fn drop_since(node: &Node, before: &HashSet<String>) -> u64 {
    let mut dropped = 0;
    for id in ids(node).await.difference(before) {
        let killed: u64 = command(&node.client, &["CLIENT", "KILL", "ID", id]).await;
        dropped += killed;
    }
    dropped
}

/// After a failover the replica still takes the subscription. A reconnect elsewhere then shows the
/// client the new primary, and the subscription moves there without leaving a second one behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sharded_subscription_delivers_once_after_a_failover_and_a_reconnect() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let tag = "{resubscribe-once}";
    let channel = format!("{tag}events");
    let shard = Move::of(&url, tag).await;
    let other = &shard.masters[(shard.source + 1) % shard.masters.len()];
    let before = ids(other).await;
    let broker = connect(&url).await;
    let def = RedisPubSub::new(&channel).mode(PubSubMode::Sharded);
    let mut subscriber = broker.subscribe_pubsub(def).await.expect("subscribe");
    let mut stream = pin!(subscriber.stream());
    let owner = &shard.masters[shard.source].client;
    arrives(owner, &channel, "before", &mut stream).await;

    failed_over(&url, tag, |new_master| async move {
        arrives(&new_master, &channel, "after", &mut stream).await;
        assert!(
            drop_since(other, &before).await > 0,
            "no connection of the client to drop"
        );
        arrives(&new_master, &channel, "reconnected", &mut stream).await;
        // One period of the repeat, for a second subscription to show.
        sleep(Duration::from_secs(6)).await;
        arrives_once(&new_master, &channel, &mut stream).await;
    })
    .await;
    broker.shutdown().await.expect("shutdown");
}

/// A repeat the server refuses is tried again, ever less often, and is logged once. The log is the
/// test thread's, so the runtime has that one thread.
#[tokio::test]
async fn a_refused_repeat_is_tried_again_with_a_growing_pause() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let log = Log::default();
    let _capture = log.capture();
    let tag = "{resubscribe-refused}";
    let channel = format!("{tag}events");
    moving(&url.clone(), tag, |slot| async move {
        let broker = connect(&url).await;
        let def = RedisPubSub::new(&channel).mode(PubSubMode::Sharded);
        let mut subscriber = broker.subscribe_pubsub(def).await.expect("subscribe");
        let mut stream = pin!(subscriber.stream());
        let owner = &slot.masters[slot.source].client;
        arrives(owner, &channel, "before", &mut stream).await;

        let new_owner = &slot.masters[slot.target].client;
        // Which node is asked depends on how old the client's map is, so every master counts.
        let asked = async || {
            let mut asked = 0;
            for master in &slot.masters {
                asked += calls(&master.client, "ssubscribe").await;
            }
            asked
        };
        let earlier = asked().await;
        let permit = async |rule: &str| {
            for master in &slot.masters {
                let _: Value = command(&master.client, &["ACL", "SETUSER", "default", rule]).await;
            }
        };
        permit("-ssubscribe").await;
        let refused = AssertUnwindSafe(async {
            slot.finish(slot.source, slot.target).await;
            sleep(Duration::from_secs(12)).await;
            asked().await - earlier
        })
        .catch_unwind()
        .await;
        permit("+ssubscribe").await;
        let refused = refused.unwrap_or_else(|failed| panic::resume_unwind(failed));
        assert!((3..=20).contains(&refused), "{refused} attempts");

        arrives(new_owner, &channel, "after", &mut stream).await;
        let lines = log.lines();
        let count = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
        assert_eq!(count("could not subscribe again"), 1, "{lines:?}");
        assert_eq!(count("subscribes again"), 1, "{lines:?}");
        assert_eq!(count("taken away"), 1, "{lines:?}");
        broker.shutdown().await.expect("shutdown");
    })
    .await;
}

/// The user the next test adds, allowed everything but `CLIENT INFO`.
const QUIET: (&str, &str) = ("resubscribe-quiet", "quiet-secret");

/// Sends `ACL <args>` to every node of the stand's cluster, the replicas included.
async fn on_every_node(url: &str, args: &[&str]) {
    let host = url.rsplit_once(':').expect("host:port").0;
    for port in 7000..7006 {
        let config = Config::from_url(&format!("redis://{host}:{port}")).expect("node url");
        let node = Client::new(config, None, None, None);
        node.init().await.expect("node is up");
        let _: Value = command(&node, &[&["ACL"], args].concat()).await;
        node.quit().await.expect("quit");
    }
}

/// A user who may not ask `CLIENT INFO` is subscribed all the same, and only told of a real loss.
/// The log is the test thread's, so the runtime has that one thread.
#[tokio::test]
async fn a_subscription_that_may_not_ask_the_server_goes_on_after_its_slot_moved() {
    let Some(url) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let log = Log::default();
    let _capture = log.capture();
    let tag = "{resubscribe-quiet}";
    let channel = format!("{tag}events");
    let password = format!(">{}", QUIET.1);
    let rules = [
        "SETUSER",
        QUIET.0,
        "reset",
        "on",
        &password,
        "~*",
        "&*",
        "+@all",
        "-client|info",
    ];
    on_every_node(&url, &rules).await;
    let ran = AssertUnwindSafe(moving(&url.clone(), tag, |slot| {
        let (url, log) = (url.clone(), log.clone());
        async move {
            let broker = RedisBroker::cluster([url]).credentials(QUIET.0, QUIET.1);
            let broker = Broker::connect(broker).await.expect("connect");
            let def = RedisPubSub::new(&channel).mode(PubSubMode::Sharded);
            let mut subscriber = broker.subscribe_pubsub(def).await.expect("subscribe");
            let mut stream = pin!(subscriber.stream());
            let owner = &slot.masters[slot.source].client;
            arrives(owner, &channel, "before", &mut stream).await;

            // Longer than a period of the check, with nothing happening.
            sleep(Duration::from_secs(7)).await;
            let idle = log.lines();
            assert!(
                !idle.iter().any(|line| line.starts_with("WARN")),
                "{idle:?}"
            );

            slot.finish(slot.source, slot.target).await;

            let owner = &slot.masters[slot.target].client;
            arrives(owner, &channel, "after", &mut stream).await;
            arrives_once(owner, &channel, &mut stream).await;
            // Another period, in which the loss is not reported again.
            sleep(Duration::from_secs(6)).await;
            let lines = log.lines();
            let count = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
            assert_eq!(count("taken away"), 1, "{lines:?}");
            broker.shutdown().await.expect("shutdown");
        }
    }))
    .catch_unwind()
    .await;
    on_every_node(&url, &["DELUSER", QUIET.0]).await;
    ran.unwrap_or_else(|failed| panic::resume_unwind(failed));
}

/// Only a cluster moves a subscription, so a single server is asked nothing while it idles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_server_is_asked_nothing_while_a_subscription_idles() {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return;
    };
    let watcher = Client::new(Config::from_url(&url).expect("url"), None, None, None);
    watcher.init().await.expect("connect");
    let broker = Broker::connect(RedisBroker::standalone(url))
        .await
        .expect("connect");
    let sharded = RedisPubSub::new("resubscribe.idle").mode(PubSubMode::Sharded);
    let _sharded = broker.subscribe_pubsub(sharded).await.expect("subscribe");
    let pattern = RedisPubSubPattern::new("resubscribe.idle.*");
    let _pattern = broker
        .subscribe_pubsub_pattern(pattern)
        .await
        .expect("subscribe");

    let commands = ["client|info", "ssubscribe", "psubscribe"];
    let mut before = Vec::new();
    for name in commands {
        before.push(calls(&watcher, name).await);
    }
    // Longer than the period a cluster's sharded subscription is checked at.
    sleep(Duration::from_secs(7)).await;
    for (name, before) in commands.into_iter().zip(before) {
        assert_eq!(calls(&watcher, name).await, before, "{name}");
    }
    broker.shutdown().await.expect("shutdown");
    watcher.quit().await.expect("quit");
}
