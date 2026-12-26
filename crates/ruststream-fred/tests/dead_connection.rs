//! One connection of the pool goes down and stays down: settlements and publishes go on on the
//! others. Live only, as in process there is no connection to lose.

use std::time::Duration;

use fred::clients::Pool;
use fred::interfaces::{ClientLike, KeysInterface};
use fred::types::config::{Config, PerformanceConfig, ReconnectPolicy};
use futures::StreamExt;
use ruststream::{Broker, ConnectedBroker, Settle, Subscriber, SubscriptionSource};
use ruststream_fred::prelude::*;
use serde::Serialize;
use tokio::task::yield_now;
use tokio::time::timeout;

use crate::live;
use crate::live::proxy::Proxy;

const PATIENCE: Duration = Duration::from_secs(5);

/// More than the pool has connections, so a plain round robin meets each of them.
const COUNT: u64 = 8;

#[derive(Outgoing, Serialize)]
struct Note {
    n: u64,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settlements_and_publishes_go_on_beside_a_dead_connection() {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let broker = Broker::connect(RedisBroker::standalone(proxy.url()))
        .await
        .expect("connect");
    let pool = broker.pool_handle().expect("live pool");
    let (jobs, done) = ("dead-connection.jobs", "dead-connection.done");
    let _: i64 = pool
        .del(vec![jobs, done, "dead-connection.done.stream"])
        .await
        .expect("del");
    let mut subscriber = RedisStream::new(jobs)
        .group("dead-connection")
        .consumer("c1")
        .block(Duration::from_millis(100))
        .subscribe(&broker)
        .await
        .expect("subscribe");
    let stream_out = broker.publisher();
    let list_out = broker.list_publisher(RedisListPublish::new());
    for n in 0..COUNT {
        stream_out
            .message(&Note { n })
            .to(jobs)
            .publish()
            .await
            .expect("publish");
    }
    let mut held = Vec::new();
    {
        let mut stream = std::pin::pin!(subscriber.stream());
        while held.len() < usize::try_from(COUNT).expect("small") {
            held.push(
                timeout(PATIENCE, stream.next())
                    .await
                    .expect("delivery in time")
                    .expect("the stream goes on")
                    .expect("delivered"),
            );
        }
    }

    // The pool's connections were the first the proxy accepted.
    proxy.cut(0);
    timeout(PATIENCE, async {
        while pool.clients().iter().all(ClientLike::is_connected) {
            yield_now().await;
        }
    })
    .await
    .expect("the client sees its connection gone");

    for (n, message) in held.into_iter().enumerate() {
        timeout(PATIENCE, message.ack())
            .await
            .unwrap_or_else(|_| panic!("ack {n} waits for a dead connection"))
            .expect("ack");
    }
    for n in 0..COUNT {
        let listed = timeout(PATIENCE, list_out.message(&Note { n }).to(done).publish()).await;
        let Ok(listed) = listed else {
            panic!("list publish {n} waits for a dead connection");
        };
        listed.map_err(|err| err.to_string()).expect("publish");
        let note = Note { n };
        let to = format!("{done}.stream");
        let streamed = timeout(PATIENCE, stream_out.message(&note).to(to).publish()).await;
        let Ok(streamed) = streamed else {
            panic!("stream publish {n} waits for a dead connection");
        };
        streamed.map_err(|err| err.to_string()).expect("publish");
    }
    timeout(PATIENCE, broker.shutdown())
        .await
        .expect("shutdown answered")
        .expect("shutdown");
}

/// A command that times out answers a pipeline once, not once per command: the publish that arms
/// the queue's expiry fails with an error, as every other publish does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_publish_with_a_ttl_fails_when_its_command_times_out() {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let performance = PerformanceConfig {
        default_command_timeout: Duration::from_millis(200),
        ..PerformanceConfig::default()
    };
    let config = Config::from_url(&proxy.url()).expect("url");
    let reconnect = ReconnectPolicy::new_constant(0, 50);
    let pool = Pool::new(config, Some(performance), None, Some(reconnect), 1).expect("pool");
    let broker = Broker::connect(RedisBroker::from_pool(pool))
        .await
        .expect("connect");
    let out = broker.list_publisher(RedisListPublish::new().ttl(Duration::from_mins(1)));
    proxy.cut(0);
    let note = Note { n: 1 };
    let sent = out.message(&note).to("dead-connection.ttl").publish();
    let answer = timeout(PATIENCE, sent).await.expect("answered");
    assert!(answer.is_err(), "nothing reached the server");
}
