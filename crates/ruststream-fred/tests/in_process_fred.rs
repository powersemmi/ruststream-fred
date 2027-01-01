//! The broker's in-process mode: what `connect_in_process` connects, driven directly where the
//! transport is the subject, and through the `TestApp` harness where the production app is.
//!
//! The direct cases open subscriptions and publishers on the connected form the harness connects,
//! to keep failures localised, and hold the in-process server to what Redis does: consumer groups
//! share a stream's entries between their consumers and each group reads every entry, a list hands
//! each element to one consumer and keeps what nobody has popped yet, Pub/Sub reaches every channel
//! and pattern subscription and keeps nothing, and a write of the wrong type is refused. The
//! harness cases run a service's app unchanged and address the broker by its production type.
//! What only a server can show is covered against a live Redis in `tests/integration_fred.rs`.

#![cfg(feature = "testing")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use fred::interfaces::{KeysInterface, ListInterface, SortedSetsInterface, StreamsInterface};
use fred::types::sorted_sets::Ordering as ZOrdering;
use fred::types::{Expiration, SetOptions};
use futures::{Stream, StreamExt};
use ruststream::runtime::{App, AppInfo, HandlerOutcome, PublishExt, RustStream};
use ruststream::subscriber;
use ruststream::testing::{InProcess, TestApp, TestableBroker, expect_published};
use ruststream::{
    AckError, AddressedCopies, BatchSubscriber, ConnectedBroker, HeaderMap, IncomingMessage,
    NamedCopies, Outgoing, Partitioned, RawMessage, RedeliveryAddressed, Serialized, Settle,
    Subscribe, Subscriber, SubscriptionSource, TransactionalPublisher, nonzero,
};
use ruststream_fred::{
    ConnectedRedisBroker, PARTITION_KEY_HEADER, RedisBroker, RedisError, RedisList,
    RedisListPublish, RedisMessage, RedisPubSub, RedisPubSubPattern, RedisPubSubPatternAtomic,
    RedisPubSubPatternPipeline, RedisPubSubPublish, RedisPublishSteps, RedisStream, StreamStart,
};
use serde::{Deserialize, Serialize};

use crate::lent::lent;

use crate::raw::Raw;
use ruststream::runtime::PublishError;

const WAIT: Duration = Duration::from_secs(1);

/// How long a case waits to be sure nothing arrives.
const QUIET: Duration = Duration::from_millis(50);

/// The address the service's broker is built with; the in-process mode dials nothing.
const URL: &str = "redis://localhost:6379";

/// The transition the harness connects through: the production broker, connected in process.
async fn connected() -> ConnectedRedisBroker {
    RedisBroker::standalone(URL)
        .connect_in_process()
        .await
        .expect("connect in process")
}

async fn next_payload<S, M>(stream: &mut S) -> Vec<u8>
where
    S: Stream<Item = Result<M, RedisError>> + Unpin,
    M: Settle,
{
    let msg = next_message(stream).await;
    let payload = msg.payload().to_vec();
    msg.ack().await.ok();
    payload
}

/// The undrained counterpart of [`next_payload`], for cases that assert on headers before settling.
async fn next_message<S, M>(stream: &mut S) -> M
where
    S: Stream<Item = Result<M, RedisError>> + Unpin,
{
    tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("delivery within timeout")
        .expect("stream has next")
        .expect("delivery ok")
}

/// Whether `stream` stays quiet for a while.
async fn stays_quiet<S, M>(stream: &mut S) -> bool
where
    S: Stream<Item = Result<M, RedisError>> + Unpin,
{
    tokio::time::timeout(QUIET, stream.next()).await.is_err()
}

/// A message declaring a header contract: the shape whose publish leaves the builder's headers
/// position occupied, so the partition key cannot ride there.
#[derive(Outgoing, Serialize, Deserialize)]
#[outgoing(name = "orders.keyed", headers = OrderMeta)]
struct KeyedOrder {
    id: u64,
}

#[derive(Serialize, Deserialize)]
struct OrderMeta {
    region: String,
}

/// An opaque payload for the partition-key cases: they assert on the header the step resolves
/// into, not on what a codec would make of the body, so the bytes leave as they are.
#[derive(Outgoing, Serialized)]
struct Payload(Vec<u8>);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pub_sub_round_trip_through_broker_traits() {
    let broker = connected().await;

    let mut subscriber = broker
        .subscribe(RedisStream::new("orders").group("workers"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher();

    publisher
        .message(&Raw::new(b"o1"))
        .to("orders")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    let got = next_payload(&mut stream).await;
    assert_eq!(got, b"o1");
    drop(stream);

    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn distinct_keys_are_isolated() {
    let broker = connected().await;
    let mut orders = broker
        .subscribe(RedisStream::new("orders").group("workers"))
        .await
        .expect("subscribe orders");
    let mut events = broker
        .subscribe(RedisStream::new("events").group("workers"))
        .await
        .expect("subscribe events");
    let publisher = broker.publisher();

    publisher
        .message(&Raw::new(b"o"))
        .to("orders")
        .publish()
        .await
        .expect("publish o");
    publisher
        .message(&Raw::new(b"e"))
        .to("events")
        .publish()
        .await
        .expect("publish e");

    let mut orders_stream = Box::pin(orders.stream());
    assert_eq!(next_payload(&mut orders_stream).await, b"o");

    let mut events_stream = Box::pin(events.stream());
    assert_eq!(next_payload(&mut events_stream).await, b"e");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nack_requeue_redelivers_to_same_subscriber() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe(RedisStream::new("orders").group("workers"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher();

    publisher
        .message(&Raw::new(b"once"))
        .to("orders")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    let first = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("first delivery")
        .expect("stream has next")
        .expect("ok");
    first.nack(true).await.expect("nack requeue");

    let second = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("redelivery")
        .expect("stream has next")
        .expect("ok");
    assert_eq!(second.payload(), b"once");
    second.ack().await.expect("ack");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn headers_are_propagated_to_subscribers() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe(RedisStream::new("orders").group("workers"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher();

    let mut headers = HeaderMap::new();
    headers.insert("content-type", "application/json");
    headers.insert("correlation-id", "abc-1");
    publisher
        .message(&Raw::new(b"{}"))
        .to("orders")
        .with_headers(headers)
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    let msg = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("delivery")
        .expect("stream has next")
        .expect("ok");
    assert_eq!(msg.headers().content_type(), Some("application/json"));
    assert_eq!(msg.headers().correlation_id(), Some("abc-1"));
    msg.ack().await.expect("ack");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expect_published_observes_publishes() {
    let broker = connected().await;
    let publisher = broker.publisher();
    publisher
        .message(&Raw::new(b"first"))
        .to("events")
        .publish()
        .await
        .expect("publish first");
    publisher
        .message(&Raw::new(b"second"))
        .to("events")
        .publish()
        .await
        .expect("publish second");
    let observed = expect_published(&broker, "events", 2, Duration::from_secs(1)).await;
    assert_eq!(observed.len(), 2);
    assert_eq!(observed[0].payload(), b"first");
    assert_eq!(observed[1].payload(), b"second");
    broker.shutdown().await.expect("shutdown");
}

// The Subscriber contract (and the conformance helpers) re-enter `stream()` per call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_can_be_reentered() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe(RedisStream::new("orders").group("workers"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher();

    publisher
        .message(&Raw::new(b"one"))
        .to("orders")
        .publish()
        .await
        .expect("publish one");
    {
        let mut stream = Box::pin(subscriber.stream());
        assert_eq!(next_payload(&mut stream).await, b"one");
    }

    publisher
        .message(&Raw::new(b"two"))
        .to("orders")
        .publish()
        .await
        .expect("publish two");
    let mut stream = Box::pin(subscriber.stream());
    assert_eq!(next_payload(&mut stream).await, b"two");
}

/// Writing the header at the call site stays the portable spelling: no step ran, so the publisher
/// leaves the map alone and the delivery reports what the sender wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partition_key_header_is_surfaced() {
    let broker = connected().await;
    let mut sub = broker
        .subscribe(RedisStream::new("events").group("workers"))
        .await
        .expect("subscribe");

    let mut headers = HeaderMap::new();
    headers.insert(PARTITION_KEY_HEADER, "tenant-a");

    broker
        .publisher()
        .message(&Raw::new(b"payload"))
        .to("events")
        .with_headers(headers)
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(sub.stream());
    let msg = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("delivery")
        .expect("item")
        .expect("ok");

    assert_eq!(
        Partitioned::partition_key(&msg),
        Some(b"tenant-a".as_slice())
    );
    msg.ack().await.ok();
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partition_key_absent_yields_none() {
    let broker = connected().await;
    let mut sub = broker
        .subscribe(RedisStream::new("events.bare").group("workers"))
        .await
        .expect("subscribe");

    broker
        .publisher()
        .message(&Raw::new(b"payload"))
        .to("events.bare")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(sub.stream());
    let msg = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("delivery")
        .expect("item")
        .expect("ok");

    assert_eq!(Partitioned::partition_key(&msg), None);
    msg.ack().await.ok();
    broker.shutdown().await.expect("shutdown");
}

/// The step is the publish-side counterpart of `Partitioned`: what it sets is what the delivery
/// reports, with no hand-built header map at the call site.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partition_key_step_carries_the_header() {
    let broker = connected().await;
    let mut sub = broker
        .subscribe(RedisStream::new("keyed.plain").group("workers"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher();

    publisher
        .message(&Payload(b"payload".to_vec()))
        .to("keyed.plain")
        .partition_key("tenant-a")
        .publish()
        .await
        .expect("publish");

    let msg = next_message(&mut Box::pin(sub.stream())).await;
    assert_eq!(
        Partitioned::partition_key(&msg),
        Some(b"tenant-a".as_slice())
    );
    // The runtime's keyed lanes read the key through `IncomingMessage`, not through the
    // capability, so the two have to agree or `workers(n, by_key)` sees nothing.
    assert_eq!(
        IncomingMessage::partition_key(&msg),
        Some(b"tenant-a".as_slice())
    );
    msg.ack().await.ok();
    broker.shutdown().await.expect("shutdown");
}

/// The reason the step exists: a message declaring a header contract fills the builder's single
/// headers position with that contract, so a partition key has nowhere else to go. As an option
/// it travels beside the contract instead of competing for that position.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partition_key_step_composes_with_a_header_contract() {
    let broker = connected().await;
    let mut sub = broker
        .subscribe(RedisStream::new("orders.keyed").group("workers"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher();

    publisher
        .message(&KeyedOrder { id: 7 })
        .with_headers(&OrderMeta {
            region: "eu".into(),
        })
        .partition_key("tenant-a")
        .publish()
        .await
        .expect("publish");

    let msg = next_message(&mut Box::pin(sub.stream())).await;
    assert_eq!(
        Partitioned::partition_key(&msg),
        Some(b"tenant-a".as_slice())
    );
    // The contract travelled untouched next to the key.
    assert_eq!(msg.headers().get_str("region"), Some("eu"));
    msg.ack().await.ok();
    broker.shutdown().await.expect("shutdown");
}

/// The key is resolved into the headers the publish already carries, so naming unrelated headers
/// at the call site leaves both the key and those entries in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partition_key_step_survives_unrelated_call_site_headers() {
    let broker = connected().await;
    let mut sub = broker
        .subscribe(RedisStream::new("keyed.map").group("workers"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher();

    let mut headers = HeaderMap::new();
    headers.insert("trace-id", "abc");

    publisher
        .message(&Payload(b"payload".to_vec()))
        .with_headers(headers)
        .to("keyed.map")
        .partition_key("tenant-b")
        .publish()
        .await
        .expect("publish");

    let msg = next_message(&mut Box::pin(sub.stream())).await;
    assert_eq!(msg.headers().get_str("trace-id"), Some("abc"));
    assert_eq!(
        Partitioned::partition_key(&msg),
        Some(b"tenant-b".as_slice())
    );
    msg.ack().await.ok();
    broker.shutdown().await.expect("shutdown");
}

/// The step wins: a header map may be a contract the message type declares, while the step names
/// this one message and nothing else, so the resolved key is written over what the map carried.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_step_overrides_a_call_site_partition_key() {
    let broker = connected().await;
    let mut sub = broker
        .subscribe(RedisStream::new("keyed.override").group("workers"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher();

    let mut headers = HeaderMap::new();
    headers.insert(PARTITION_KEY_HEADER, "call-site");

    publisher
        .message(&Payload(b"payload".to_vec()))
        .with_headers(headers)
        .to("keyed.override")
        .partition_key("stepped")
        .publish()
        .await
        .expect("publish");

    let msg = next_message(&mut Box::pin(sub.stream())).await;
    assert_eq!(
        Partitioned::partition_key(&msg),
        Some(b"stepped".as_slice())
    );
    msg.ack().await.ok();
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_drains_in_publish_order() {
    let broker = connected().await;
    let publisher = broker.publisher();
    let mut sub = broker
        .subscribe(RedisStream::new("batch.order").group("workers"))
        .await
        .expect("subscribe");

    let count = 5u8;
    for i in 0..count {
        publisher
            .message(&Raw::new([i]))
            .to("batch.order")
            .publish()
            .await
            .expect("publish");
    }

    // Opened smaller than the run, so the assertion below reads the contract rather than the
    // publish count: a batch never carries more than the size the subscription named.
    let mut batches = lent(sub.batches(nonzero!(3)));
    let batch = tokio::time::timeout(WAIT, batches.next())
        .await
        .expect("batch within timeout")
        .expect("stream has next")
        .expect("ok batch");

    assert!(!batch.is_empty(), "batch must contain at least one message");
    assert!(batch.len() <= 3, "a batch must not exceed its size");
    for (i, msg) in batch.into_iter().enumerate() {
        assert_eq!(msg.payload(), &[u8::try_from(i).expect("count fits u8")]);
        msg.ack().await.ok();
    }
    broker.shutdown().await.expect("shutdown");
}

// Same re-entry contract as `stream()`: dropping the batch stream and calling `batches()` again
// must keep working.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batches_can_be_reentered() {
    let broker = connected().await;
    let publisher = broker.publisher();
    let mut sub = broker
        .subscribe(RedisStream::new("batch.reenter").group("workers"))
        .await
        .expect("subscribe");

    publisher
        .message(&Raw::new(b"one"))
        .to("batch.reenter")
        .publish()
        .await
        .expect("publish");
    {
        let mut batches = lent(sub.batches(nonzero!(8)));
        let batch = tokio::time::timeout(WAIT, batches.next())
            .await
            .expect("batch within timeout")
            .expect("stream has next")
            .expect("ok batch");
        assert_eq!(
            batch.first().map(|m| m.payload().to_vec()),
            Some(b"one".to_vec())
        );
        for msg in batch {
            msg.ack().await.ok();
        }
    }

    publisher
        .message(&Raw::new(b"two"))
        .to("batch.reenter")
        .publish()
        .await
        .expect("publish");
    let mut batches = lent(sub.batches(nonzero!(8)));
    let batch = tokio::time::timeout(WAIT, batches.next())
        .await
        .expect("batch within timeout")
        .expect("stream has next")
        .expect("ok batch");
    assert_eq!(
        batch.first().map(|m| m.payload().to_vec()),
        Some(b"two".to_vec())
    );
    for msg in batch {
        msg.ack().await.ok();
    }
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transaction_buffers_until_commit() {
    let broker = connected().await;
    let mut sub = broker
        .subscribe(RedisStream::new("tx").group("workers"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher();

    publisher.begin_transaction().await.expect("begin");
    publisher
        .message(&Raw::new(b"first"))
        .to("tx")
        .publish()
        .await
        .expect("publish first");
    publisher
        .message(&Raw::new(b"second"))
        .to("tx")
        .publish()
        .await
        .expect("publish second");

    // Nothing is visible before commit.
    let observed = expect_published(&broker, "tx", 1, Duration::from_millis(50)).await;
    assert_eq!(
        observed,
        Vec::<RawMessage>::new(),
        "buffered messages must not be visible"
    );

    publisher.commit().await.expect("commit");

    let mut stream = Box::pin(sub.stream());
    assert_eq!(next_payload(&mut stream).await, b"first");
    assert_eq!(next_payload(&mut stream).await, b"second");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transaction_abort_discards_buffer() {
    let broker = connected().await;
    let publisher = broker.publisher();

    publisher.begin_transaction().await.expect("begin");
    publisher
        .message(&Raw::new(b"discarded"))
        .to("tx")
        .publish()
        .await
        .expect("publish");
    publisher.abort().await.expect("abort");

    let observed = expect_published(&broker, "tx", 1, Duration::from_millis(50)).await;
    assert_eq!(
        observed,
        Vec::<RawMessage>::new(),
        "aborted messages must be discarded"
    );
}

// The `TransactionalPublisher` contract requires misuse to surface as an error rather than a
// silent no-op; the in-process publisher mirrors the real one here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transaction_misuse_errors() {
    let broker = connected().await;
    let publisher = broker.publisher();

    assert!(matches!(
        publisher.commit().await,
        Err(RedisError::NoTransaction)
    ));
    assert!(matches!(
        publisher.abort().await,
        Err(RedisError::NoTransaction)
    ));

    publisher.begin_transaction().await.expect("begin");
    assert!(matches!(
        publisher.begin_transaction().await,
        Err(RedisError::TransactionBusy)
    ));
    // The rejected second begin must leave the open transaction intact.
    publisher
        .message(&Raw::new(b"kept"))
        .to("tx.misuse")
        .publish()
        .await
        .expect("publish inside the open transaction");
    publisher.commit().await.expect("commit");

    let observed = expect_published(&broker, "tx.misuse", 1, Duration::from_millis(50)).await;
    assert_eq!(observed.len(), 1);
}

// The owned kind mirrors the real publisher: independent buffers, invisible until each commits,
// with the handle still publishing directly meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_transactions_are_independent() {
    let broker = connected().await;
    let publisher = broker.publisher();

    let mut orders = publisher
        .owned_transaction()
        .await
        .expect("open orders txn");
    let mut audit = publisher.owned_transaction().await.expect("open audit txn");
    orders
        .message(&Raw::new(b"o1"))
        .to("owned.orders")
        .publish()
        .await
        .expect("buffer o1");
    orders
        .message(&Raw::new(b"o2"))
        .to("owned.orders")
        .publish()
        .await
        .expect("buffer o2");
    audit
        .message(&Raw::new(b"a1"))
        .to("owned.audit")
        .publish()
        .await
        .expect("buffer a1");

    // A direct publish through the same handle is unaffected by the open transactions.
    publisher
        .message(&Raw::new(b"direct"))
        .to("owned.orders")
        .publish()
        .await
        .expect("direct publish");
    let observed = expect_published(&broker, "owned.orders", 2, Duration::from_millis(50)).await;
    assert_eq!(
        observed.len(),
        1,
        "only the direct publish is visible before commit"
    );
    assert_eq!(observed[0].payload(), b"direct");

    orders.commit().await.expect("commit orders");
    let observed = expect_published(&broker, "owned.orders", 3, WAIT).await;
    let payloads: Vec<&[u8]> = observed.iter().map(RawMessage::payload).collect();
    assert_eq!(payloads, [b"direct".as_slice(), b"o1", b"o2"]);

    // Settling one transaction leaves the other untouched.
    let audit_before = expect_published(&broker, "owned.audit", 1, Duration::from_millis(50)).await;
    assert_eq!(audit_before, Vec::<RawMessage>::new());
    audit.commit().await.expect("commit audit");
    let audit_after = expect_published(&broker, "owned.audit", 1, WAIT).await;
    assert_eq!(audit_after.len(), 1);
    assert_eq!(audit_after[0].payload(), b"a1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_transaction_abort_discards_the_buffer() {
    let broker = connected().await;
    let publisher = broker.publisher();

    let mut txn = publisher.owned_transaction().await.expect("open txn");
    txn.message(&Raw::new(b"discarded"))
        .to("owned.abort")
        .publish()
        .await
        .expect("buffer");
    txn.abort().await.expect("abort");

    let observed = expect_published(&broker, "owned.abort", 1, Duration::from_millis(50)).await;
    assert_eq!(
        observed,
        Vec::<RawMessage>::new(),
        "aborted messages must be discarded"
    );
}

// What Redis does with a stream, a list and a channel, which the in-process server keeps.

/// Two consumers of one group share the stream: each entry reaches one of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumers_of_one_group_share_the_entries() {
    let broker = connected().await;
    let mut first = broker
        .subscribe(RedisStream::new("shared").group("workers").consumer("a"))
        .await
        .expect("subscribe a");
    let mut second = broker
        .subscribe(RedisStream::new("shared").group("workers").consumer("b"))
        .await
        .expect("subscribe b");
    broker
        .publisher()
        .message(&Raw::new(b"once"))
        .to("shared")
        .publish()
        .await
        .expect("publish");

    let mut first = Box::pin(first.stream());
    let mut second = Box::pin(second.stream());
    let delivered = tokio::select! {
        msg = first.next() => msg,
        msg = second.next() => msg,
    }
    .expect("stream has next")
    .expect("delivery ok");
    assert_eq!(delivered.payload(), b"once");
    delivered.ack().await.expect("ack");
    assert!(stays_quiet(&mut first).await && stays_quiet(&mut second).await);
}

/// In process a group's new entries go to its earliest open subscription, which is the one the
/// broker's routing names, and to the next one once it closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_earliest_consumer_of_a_group_takes_its_new_entries() {
    let broker = connected().await;
    let mut first = broker
        .subscribe(RedisStream::new("led").group("workers").consumer("a"))
        .await
        .expect("subscribe a");
    let mut second = broker
        .subscribe(RedisStream::new("led").group("workers").consumer("b"))
        .await
        .expect("subscribe b");
    let publisher = broker.publisher();
    publisher
        .message(&Raw::new(b"to a"))
        .to("led")
        .publish()
        .await
        .expect("publish");

    let mut second = Box::pin(second.stream());
    assert!(
        stays_quiet(&mut second).await,
        "the later consumer took the entry"
    );
    assert_eq!(next_payload(&mut Box::pin(first.stream())).await, b"to a");

    drop(first);
    publisher
        .message(&Raw::new(b"to b"))
        .to("led")
        .publish()
        .await
        .expect("publish");
    assert_eq!(next_payload(&mut second).await, b"to b");
}

/// Every group reads every entry of the stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_group_reads_every_entry() {
    let broker = connected().await;
    let mut billing = broker
        .subscribe(RedisStream::new("fanned").group("billing"))
        .await
        .expect("subscribe billing");
    let mut shipping = broker
        .subscribe(RedisStream::new("fanned").group("shipping"))
        .await
        .expect("subscribe shipping");
    broker
        .publisher()
        .message(&Raw::new(b"o"))
        .to("fanned")
        .publish()
        .await
        .expect("publish");

    assert_eq!(next_payload(&mut Box::pin(billing.stream())).await, b"o");
    assert_eq!(next_payload(&mut Box::pin(shipping.stream())).await, b"o");
}

/// The stream keeps its entries: a group created at the beginning reads what was written before
/// it existed, and a group created at the tail does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_group_starts_where_its_descriptor_says() {
    let broker = connected().await;
    broker
        .publisher()
        .message(&Raw::new(b"old"))
        .to("history")
        .publish()
        .await
        .expect("publish before any group");

    let mut replaying = broker
        .subscribe(
            RedisStream::new("history")
                .group("replay")
                .start_id(StreamStart::Beginning),
        )
        .await
        .expect("subscribe replay");
    let mut tail = broker
        .subscribe(RedisStream::new("history").group("tail"))
        .await
        .expect("subscribe tail");

    assert_eq!(
        next_payload(&mut Box::pin(replaying.stream())).await,
        b"old"
    );
    assert!(stays_quiet(&mut Box::pin(tail.stream())).await);
}

/// An entry delivered and never acknowledged stays pending on the fresh tail: nothing reads it
/// again, and a claiming consumer of the group takes it once it has been idle long enough.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unacknowledged_entry_stays_pending_until_claimed() {
    let broker = connected().await;
    let mut fresh = broker
        .subscribe(
            RedisStream::new("pending")
                .group("workers")
                .consumer("fresh"),
        )
        .await
        .expect("subscribe fresh");
    broker
        .publisher()
        .message(&Raw::new(b"stuck"))
        .to("pending")
        .publish()
        .await
        .expect("publish");
    {
        let mut stream = Box::pin(fresh.stream());
        let msg: RedisMessage = next_message(&mut stream).await;
        drop(msg);
        assert!(
            stays_quiet(&mut stream).await,
            "the fresh tail reads it once"
        );
    }

    let mut reclaim = broker
        .subscribe(
            RedisStream::reclaim("pending", Duration::from_millis(20))
                .group("workers")
                .consumer("rescuer"),
        )
        .await
        .expect("subscribe reclaim");
    let msg: RedisMessage = next_message(&mut Box::pin(reclaim.stream())).await;
    assert_eq!(msg.payload(), b"stuck");
    assert_eq!(
        msg.redelivery_count(),
        Some(2),
        "delivered twice, counting this one"
    );
    msg.ack().await.expect("ack");
}

/// A list keeps what nobody popped, and hands each element to one consumer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_keeps_its_elements_and_hands_each_to_one_consumer() {
    let broker = connected().await;
    let jobs = broker.list_publisher(RedisListPublish::new());
    jobs.message(&Raw::new(b"early"))
        .to("queue")
        .publish()
        .await
        .expect("publish before any consumer");

    let mut first = SubscriptionSource::subscribe(RedisList::new("queue"), &broker)
        .await
        .expect("subscribe first");
    let mut second = SubscriptionSource::subscribe(RedisList::new("queue"), &broker)
        .await
        .expect("subscribe second");
    let mut first = Box::pin(first.stream());
    let mut second = Box::pin(second.stream());

    let popped = tokio::select! {
        msg = first.next() => msg,
        msg = second.next() => msg,
    }
    .expect("stream has next")
    .expect("delivery ok");
    assert_eq!(popped.payload(), b"early");
    assert!(stays_quiet(&mut first).await && stays_quiet(&mut second).await);
}

/// A pattern subscription reads every channel its glob matches, and a channel subscription only
/// its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pattern_subscription_reads_every_matching_channel() {
    let broker = connected().await;
    let mut glob = SubscriptionSource::subscribe(RedisPubSubPattern::new("events.*"), &broker)
        .await
        .expect("psubscribe");
    let mut exact = SubscriptionSource::subscribe(RedisPubSub::new("events.eu"), &broker)
        .await
        .expect("subscribe");
    let events = broker.pubsub_publisher(RedisPubSubPublish::new());
    events
        .message(&Raw::new(b"eu"))
        .to("events.eu")
        .publish()
        .await
        .expect("publish eu");
    events
        .message(&Raw::new(b"us"))
        .to("events.us")
        .publish()
        .await
        .expect("publish us");
    events
        .message(&Raw::new(b"elsewhere"))
        .to("orders.eu")
        .publish()
        .await
        .expect("publish elsewhere");

    let mut glob = Box::pin(glob.stream());
    let first = next_message(&mut glob).await;
    assert_eq!((first.channel(), first.from_pattern()), ("events.eu", true));
    let second = next_message(&mut glob).await;
    assert_eq!(second.channel(), "events.us");
    assert!(stays_quiet(&mut glob).await);

    let mut exact = Box::pin(exact.stream());
    let only = next_message(&mut exact).await;
    assert_eq!((only.channel(), only.from_pattern()), ("events.eu", false));
    assert!(stays_quiet(&mut exact).await);
}

/// A message published while nobody listens is gone, as on a server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pubsub_keeps_nothing_for_a_late_subscriber() {
    let broker = connected().await;
    broker
        .pubsub_publisher(RedisPubSubPublish::new())
        .message(&Raw::new(b"lost"))
        .to("late")
        .publish()
        .await
        .expect("publish");
    let mut sub = SubscriptionSource::subscribe(RedisPubSub::new("late"), &broker)
        .await
        .expect("subscribe");
    assert!(stays_quiet(&mut Box::pin(sub.stream())).await);
}

/// A subscription holds what arrives before its handler reads, up to its buffer; past it the
/// oldest is lost, as the client's own buffer loses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pubsub_holds_its_buffer_for_a_handler_that_falls_behind() {
    let broker = connected().await;
    let mut sub =
        SubscriptionSource::subscribe(RedisPubSub::new("burst").buffer(nonzero!(4)), &broker)
            .await
            .expect("subscribe");
    let publisher = broker.pubsub_publisher(RedisPubSubPublish::new());
    for index in 0..5_u8 {
        publisher
            .message(&Raw::new([index].as_slice()))
            .to("burst")
            .publish()
            .await
            .expect("publish");
    }
    let mut stream = Box::pin(sub.stream());
    for index in 1..5_u8 {
        assert_eq!(next_payload(&mut stream).await, vec![index]);
    }
    assert!(stays_quiet(&mut stream).await);
}

/// An entry another producer wrote, without this crate's body field, arrives as the JSON object of
/// its fields instead of an empty payload.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_foreign_stream_entry_arrives_as_its_fields() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe(RedisStream::new("foreign").group("workers"))
        .await
        .expect("subscribe");

    let _: String = broker
        .pool_handle()
        .expect("pool")
        .xadd(
            "foreign",
            false,
            None::<()>,
            "*",
            vec![("__data__", r#"{"id":1}"#), ("source", "faststream")],
        )
        .await
        .expect("xadd");

    let mut stream = Box::pin(subscriber.stream());
    let msg = next_message(&mut stream).await;
    assert_eq!(
        msg.payload(),
        br#"{"__data__":"{\"id\":1}","source":"faststream"}"#,
    );
    assert_eq!(msg.headers(), &HeaderMap::new());
    msg.ack().await.expect("ack");
}

/// A name is one Redis type: a list write to a stream is refused, and a stream write to a list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_of_the_wrong_type_is_refused() {
    let broker = connected().await;
    broker
        .publisher()
        .message(&Raw::new(b"x"))
        .to("typed.stream")
        .publish()
        .await
        .expect("xadd");
    let err = broker
        .list_publisher(RedisListPublish::new())
        .message(&Raw::new(b"x"))
        .to("typed.stream")
        .publish()
        .await
        .expect_err("an LPUSH to a stream");
    assert!(format!("{err}").contains("WRONGTYPE"), "got {err}");

    broker
        .list_publisher(RedisListPublish::new())
        .message(&Raw::new(b"x"))
        .to("typed.list")
        .publish()
        .await
        .expect("lpush");
    let err = broker
        .publisher()
        .message(&Raw::new(b"x"))
        .to("typed.list")
        .publish()
        .await
        .expect_err("an XADD to a list");
    assert!(format!("{err}").contains("WRONGTYPE"), "got {err}");
}

/// `SET` replaces a key of any type, as the server does; its `GET` reads only a string, and an
/// expiry that is not positive is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_replaces_any_key_and_refuses_a_bad_expiry() {
    let broker = connected().await;
    let pool = broker.pool_handle().expect("pool");
    let _: i64 = pool.lpush("held", "x").await.expect("lpush");
    let err = pool
        .set::<Option<String>, _, _>("held", "y", None, None, true)
        .await
        .expect_err("SET GET on a list");
    assert!(err.to_string().contains("WRONGTYPE"), "got {err}");
    let (): () = pool
        .set("held", "y", None, None, false)
        .await
        .expect("SET replaces a list");
    let value: String = pool.get("held").await.expect("get");
    assert_eq!(value, "y");

    for expiry in [Expiration::EX(0), Expiration::PX(-5)] {
        let err = pool
            .set::<(), _, _>("ttl", "v", Some(expiry), None, false)
            .await
            .expect_err("an expiry that is not positive");
        assert!(err.to_string().contains("invalid expire time"), "got {err}");
    }
    let exists: i64 = pool.exists("ttl").await.expect("exists");
    assert_eq!(exists, 0);
}

/// `ZADD GT` and `LT` move an existing member's score only in their direction, and still add a
/// new member.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zadd_moves_a_score_only_in_the_direction_it_names() {
    let broker = connected().await;
    let pool = broker.pool_handle().expect("pool");
    let _: i64 = pool
        .zadd("scores", None, None, false, false, (5.0, "m"))
        .await
        .expect("zadd");
    let zadd = async |ordering, score: f64, member: &str| -> i64 {
        pool.zadd("scores", None, Some(ordering), true, false, (score, member))
            .await
            .expect("zadd")
    };
    assert_eq!(
        zadd(ZOrdering::GreaterThan, 3.0, "m").await,
        0,
        "GT keeps a higher score"
    );
    assert_eq!(
        zadd(ZOrdering::LessThan, 7.0, "m").await,
        0,
        "LT keeps a lower score"
    );
    assert_eq!(zadd(ZOrdering::GreaterThan, 9.0, "m").await, 1);
    assert_eq!(
        zadd(ZOrdering::LessThan, 1.0, "new").await,
        1,
        "a new member is added"
    );
    let score: f64 = pool.zscore("scores", "m").await.expect("zscore");
    assert!((score - 9.0).abs() < f64::EPSILON, "got {score}");
}

/// `ZADD XX INCR` moves an existing member's score on and answers the new one, and answers nothing
/// for a member that is gone, which stays gone: the claim of a sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zadd_incr_steps_an_existing_member_alone() {
    let broker = connected().await;
    let pool = broker.pool_handle().expect("pool");
    let _: i64 = pool
        .zadd("claimed", None, None, false, false, (5.0, "m"))
        .await
        .expect("zadd");
    let step = async |by: f64, member: &str| -> Option<f64> {
        pool.zadd(
            "claimed",
            Some(SetOptions::XX),
            None,
            false,
            true,
            (by, member),
        )
        .await
        .expect("zadd")
    };
    assert_eq!(step(10.0, "m").await, Some(15.0));
    assert_eq!(step(-3.0, "m").await, Some(12.0));
    assert_eq!(step(10.0, "gone").await, None);
    let held: u64 = pool.zcard("claimed").await.expect("zcard");
    assert_eq!(held, 1);
}

/// A sharded publish reaches the sharded subscriptions only. The classic side listens through a
/// pattern: one service cannot read a channel name both ways, which the route table refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sharded_publish_reaches_the_sharded_subscriptions_only() {
    let broker = connected().await;
    let mut classic = SubscriptionSource::subscribe(RedisPubSubPattern::new("shard?"), &broker)
        .await
        .expect("psubscribe");
    let mut sharded = SubscriptionSource::subscribe(
        RedisPubSub::new("shards").mode(ruststream_fred::PubSubMode::Sharded),
        &broker,
    )
    .await
    .expect("ssubscribe");
    broker
        .pubsub_publisher(RedisPubSubPublish::new().mode(ruststream_fred::PubSubMode::Sharded))
        .message(&Raw::new(b"s"))
        .to("shards")
        .publish()
        .await
        .expect("spublish");

    assert_eq!(next_payload(&mut Box::pin(sharded.stream())).await, b"s");
    assert!(stays_quiet(&mut Box::pin(classic.stream())).await);
}

/// Where a publish is delivered, as the harness asks the broker in both modes: a stream entry
/// once per consumer group, a list element once, and a channel message once per subscription of
/// the channel and once per matching pattern subscription. Subscriptions sharing a name are told
/// apart by nothing else, so the first of them is owed each delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_is_owed_by_what_redis_routes_it_to() {
    let broker = connected().await;
    let _billing_a = broker
        .subscribe(RedisStream::new("orders").group("billing").consumer("a"))
        .await
        .expect("subscribe");
    let _billing_b = broker
        .subscribe(RedisStream::new("orders").group("billing").consumer("b"))
        .await
        .expect("subscribe");
    let _audit = broker
        .subscribe(RedisStream::new("orders").group("audit"))
        .await
        .expect("subscribe");
    let _jobs = SubscriptionSource::subscribe(RedisList::new("jobs"), &broker)
        .await
        .expect("subscribe");
    let _eu = SubscriptionSource::subscribe(RedisPubSub::new("events.eu"), &broker)
        .await
        .expect("subscribe");
    let _eu_again = SubscriptionSource::subscribe(RedisPubSub::new("events.eu"), &broker)
        .await
        .expect("subscribe");
    let _glob = SubscriptionSource::subscribe(RedisPubSubPattern::new("events.*"), &broker)
        .await
        .expect("psubscribe");
    let names = [
        "orders",
        "orders",
        "orders",
        "jobs",
        "events.eu",
        "events.eu",
        "events.*",
    ];

    assert_eq!(broker.routes("orders", &names), [0, 0], "one per group");
    assert_eq!(broker.routes("jobs", &names), [3], "one consumer");
    assert_eq!(
        broker.routes("events.eu", &names),
        [4, 4, 6],
        "every channel subscription and the matching pattern"
    );
    assert_eq!(
        broker.routes("events.us", &names),
        [6],
        "a name nothing reads exactly reaches the patterns"
    );
    assert_eq!(broker.routes("elsewhere", &names), Vec::<usize>::new());
}

// What the transport refuses. Each is contract behaviour the conformance suites check in process;
// these cases name them, so a regression reads as itself.

/// A handle that outlived the connection refuses instead of writing to a server nobody reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publisher_errors_after_shutdown() {
    let broker = connected().await;
    let publisher = broker.publisher();
    publisher
        .message(&Raw::new(b"before"))
        .to("post.shutdown")
        .publish()
        .await
        .expect("publish before shutdown");

    broker.shutdown().await.expect("shutdown");

    let err = publisher
        .message(&Raw::new(b"after"))
        .to("post.shutdown")
        .publish()
        .await
        .expect_err("publishing through a handle aliasing a closed connection must error");
    let PublishError::Publish { source, message } = err else {
        panic!("the publisher refused the message, got {err}");
    };
    assert!(matches!(source, RedisError::ShutDown), "got {source}");
    let unsent = message.expect("a refusal before the body is sealed hands it back");
    assert_eq!(unsent.destination(), "post.shutdown");
    assert_eq!(
        unsent.payload().map(AsRef::as_ref),
        Some(b"after".as_slice())
    );
}

/// Pub/Sub cannot acknowledge on a real server, so it does not acknowledge here either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pubsub_delivery_cannot_be_settled() {
    let broker = connected().await;
    let mut sub = SubscriptionSource::subscribe(RedisPubSub::new("unsettleable.pubsub"), &broker)
        .await
        .expect("subscribe");

    broker
        .pubsub_publisher(RedisPubSubPublish::new())
        .message(&Raw::new(b"e"))
        .to("unsettleable.pubsub")
        .publish()
        .await
        .expect("publish");

    let msg = next_message(&mut Box::pin(sub.stream())).await;
    assert!(matches!(msg.ack().await, Err(AckError::Unsupported)));
}

/// A simple list is at-most-once for the same reason, and a refused requeue does not redeliver.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_simple_list_delivery_cannot_be_settled_or_requeued() {
    let broker = connected().await;
    let mut sub = SubscriptionSource::subscribe(RedisList::new("unsettleable.list"), &broker)
        .await
        .expect("subscribe");

    broker
        .list_publisher(RedisListPublish::new())
        .message(&Raw::new(b"j"))
        .to("unsettleable.list")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(sub.stream());
    let msg = next_message(&mut stream).await;
    assert!(matches!(msg.nack(true).await, Err(AckError::Unsupported)));
    assert!(
        stays_quiet(&mut stream).await,
        "a refused requeue must not redeliver"
    );
}

/// The forms that settle on a server settle here: a requeue on a reliable list pushes the element
/// back, where the next pop takes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reliable_list_requeues_onto_its_queue() {
    let broker = connected().await;
    let mut sub =
        SubscriptionSource::subscribe(RedisList::new("settleable.list").reliable(), &broker)
            .await
            .expect("subscribe");
    broker
        .list_publisher(RedisListPublish::new())
        .message(&Raw::new(b"x"))
        .to("settleable.list")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(sub.stream());
    let first = next_message(&mut stream).await;
    first.nack(true).await.expect("a reliable list requeues");
    let again = next_message(&mut stream).await;
    assert_eq!(again.payload(), b"x");
    again.ack().await.expect("a reliable list acknowledges");
    assert!(stays_quiet(&mut stream).await);
}

// Where a retry copy is published. Every descriptor that names one destination answers with its
// key or channel, and the conformance ladders hold that answer to its promise. The one that reads
// many, a pattern subscription, declares `NamedCopies` instead, so the mount site owes a
// destination and nothing here has an address to check.

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_addressed_descriptor_reports_where_a_retry_copy_goes() {
    let broker = connected().await;

    for (reported, expected) in [
        (
            RedisStream::new("orders")
                .group("workers")
                .redelivery_address(&broker)
                .await,
            "orders",
        ),
        (
            RedisStream::reclaim("orders", Duration::from_secs(30))
                .group("workers")
                .redelivery_address(&broker)
                .await,
            "orders",
        ),
        (
            RedisStream::claiming("orders", Duration::from_secs(30))
                .group("workers")
                .redelivery_address(&broker)
                .await,
            "orders",
        ),
        (
            RedisList::new("jobs")
                .reliable()
                .redelivery_address(&broker)
                .await,
            "jobs",
        ),
        (
            RedisPubSub::new("notifications")
                .redelivery_address(&broker)
                .await,
            "notifications",
        ),
    ] {
        assert_eq!(
            reported
                .expect("reporting an address must not fail")
                .as_str(),
            expected,
        );
    }
}

/// The by-name form takes the broker's own answer, so `#[subscriber("orders")]` needs nothing
/// from the mount site either: the key is both what it reads and what a copy is written to.
#[test]
fn a_bare_name_addresses_its_own_copies() {
    fn addressed<C: Subscribe<Copies = AddressedCopies>>() {}
    addressed::<ConnectedRedisBroker>();
}

/// A pattern reads many channels and a glob is not a channel a `PUBLISH` can name, so the
/// descriptor declares that the mount site names the destination.
#[test]
fn a_pattern_leaves_the_destination_to_the_mount_site() {
    fn named<C, S>()
    where
        C: ConnectedBroker,
        S: SubscriptionSource<C, Copies = NamedCopies>,
    {
    }
    named::<ConnectedRedisBroker, RedisPubSubPattern>();
    named::<ConnectedRedisBroker, RedisPubSubPatternPipeline>();
    named::<ConnectedRedisBroker, RedisPubSubPatternAtomic>();
}

// The harness cases: the service's app, run in process.

/// The request of the harness cases. It is injected through the publish builder, so it derives
/// `Outgoing`; declaring no name of its own leaves the stream key to the injecting call.
#[derive(Serialize, Deserialize, PartialEq, Debug, Outgoing)]
struct Order {
    id: u64,
}

/// A reply that fixes its own destination: every `Confirmation` this service sends goes to the
/// `confirmations` stream, so the subscriber clause names nothing.
#[derive(Serialize, Deserialize, PartialEq, Debug, Outgoing)]
#[outgoing(name = "confirmations")]
struct Confirmation {
    id: u64,
}

/// A reply that declares no destination: the mount site's `reply("..")` is the one that applies.
#[derive(Serialize, Deserialize, PartialEq, Debug, Outgoing)]
struct Receipt {
    id: u64,
}

/// An event the service announces on a channel its pattern subscription reads.
#[derive(Serialize, Deserialize, PartialEq, Debug, Outgoing)]
#[outgoing(name = "events.eu")]
struct Announced {
    id: u64,
}

#[subscriber(RedisStream::new("orders.confirmed").group("workers"), reply)]
async fn confirm_order(order: &Order) -> Confirmation {
    Confirmation { id: order.id }
}

#[subscriber(RedisStream::new("orders.receipted").group("workers"), reply("receipts"))]
async fn receipt_for_order(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber(RedisStream::new("orders").group("workers"))]
async fn ack_order(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

/// Counts how many times the retry handler ran, so the test can wire it as typed app state.
#[derive(Clone, Default)]
struct Attempts(Arc<AtomicUsize>);

#[subscriber(RedisStream::new("retry").group("workers"))]
async fn retry_then_ack(order: &Order, ctx: &mut Context<'_, (), Attempts>) -> HandlerOutcome {
    let _ = order;
    if ctx.state().0.fetch_add(1, Ordering::SeqCst) == 0 {
        HandlerOutcome::retry()
    } else {
        HandlerOutcome::ack()
    }
}

#[subscriber(RedisList::new("jobs").reliable())]
async fn drain_job(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[subscriber(RedisPubSub::new("notifications"))]
async fn note_notification(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

/// Two consumers of one group on `shared`, and a second group on it.
#[subscriber(RedisStream::new("shared").group("workers").consumer("a"))]
async fn shared_a(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[subscriber(RedisStream::new("shared").group("workers").consumer("b"))]
async fn shared_b(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[subscriber(RedisStream::new("shared").group("audit"))]
async fn shared_audit(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

/// Announces every order on the `events.eu` channel.
#[subscriber(RedisStream::new("orders.announced").group("workers"), reply)]
async fn announce(order: &Order) -> Announced {
    Announced { id: order.id }
}

#[subscriber(RedisPubSubPattern::new("events.*"))]
async fn glob_events(event: &Announced) -> HandlerOutcome {
    let _ = event;
    HandlerOutcome::ack()
}

/// The service's app: what `main` runs, and what the harness cases hand the harness.
fn app() -> impl App {
    RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(|()| async { Ok::<_, std::convert::Infallible>(Attempts::default()) })
        .with_broker(RedisBroker::standalone(URL), |b| {
            b.include(ack_order)
                .include(retry_then_ack)
                .include(confirm_order)
                .include(receipt_for_order)
                .include(drain_job)
                .include(note_notification)
                .include(shared_a)
                .include(shared_b)
                .include(shared_audit)
                .include(announce)
                .out_reply(RedisPubSubPublish::new())
                .include(glob_events)
                .out_retry(RedisPubSubPublish::new())
                .to("events.retry")
        })
}

// A name only a pattern subscription reads reaches it: the harness publishes it to the channel,
// where an `XADD` would reach no pattern at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_only_a_pattern_reads_reaches_the_pattern() {
    let tb = TestApp::start(app()).await.expect("start");

    tb.broker::<RedisBroker>()
        .publish("events.us", &Announced { id: 5 })
        .await
        .expect("publish");

    tb.broker::<RedisBroker>()
        .subscriber("events.*")
        .assert_called_once()
        .with(&Announced { id: 5 });

    tb.shutdown().await.expect("shutdown");
}

// The harness installs its coordinator into the in-process server, so `publish` drives the
// reaction to quiescence (every delivery counted in flight released) before returning.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_app_drives_the_in_process_server_to_quiescence() {
    let tb = TestApp::start(app()).await.expect("start");

    tb.broker::<RedisBroker>()
        .publish("orders", &Order { id: 1 })
        .await
        .expect("publish must drive the reaction to quiescence");

    tb.broker::<RedisBroker>()
        .subscriber("orders")
        .assert_called_once()
        .with(&Order { id: 1 })
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("shutdown");
}

// A requeue appends a copy of the entry, so the harness still reaches quiescence: the second
// delivery's ack balances the count. The handler is called exactly twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_app_requeue_stays_balanced() {
    let tb = TestApp::start(app()).await.expect("start");

    tb.broker::<RedisBroker>()
        .publish("retry", &Order { id: 7 })
        .await
        .expect("publish must drive the requeue reaction to quiescence");

    tb.broker::<RedisBroker>()
        .subscriber("retry")
        .assert_called(2)
        .settled(HandlerOutcome::ack());
    // The copy is a second entry on the stream, as on a server.
    tb.broker::<RedisBroker>()
        .published::<Order>("retry")
        .assert_called(2);

    tb.shutdown().await.expect("shutdown");
}

// The reply type declares `confirmations`, so the `XADD` goes there and the attribute's clause
// carries no name at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_lands_on_the_stream_its_type_declares() {
    let tb = TestApp::start(app()).await.expect("start");

    tb.broker::<RedisBroker>()
        .message(&Order { id: 1 })
        .to("orders.confirmed")
        .publish()
        .await
        .expect("publish");

    tb.broker::<RedisBroker>()
        .subscriber("orders.confirmed")
        .assert_called_once();
    tb.broker::<RedisBroker>()
        .published::<Confirmation>("confirmations")
        .assert_called_once()
        .with(&Confirmation { id: 1 });

    tb.shutdown().await.expect("shutdown");
}

// The reply type declares nothing, so the stream key comes from the mount site's
// `reply("receipts")`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_without_a_declared_stream_lands_where_the_mount_site_says() {
    let tb = TestApp::start(app()).await.expect("start");

    tb.broker::<RedisBroker>()
        .message(&Order { id: 2 })
        .to("orders.receipted")
        .publish()
        .await
        .expect("publish");

    tb.broker::<RedisBroker>()
        .subscriber("orders.receipted")
        .assert_called_once();
    tb.broker::<RedisBroker>()
        .published::<Receipt>("receipts")
        .assert_called_once()
        .with(&Receipt { id: 2 });

    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_app_mounts_a_list_descriptor() {
    let tb = TestApp::start(app()).await.expect("start");

    tb.broker::<RedisBroker>()
        .publish("jobs", &Order { id: 3 })
        .await
        .expect("publish");

    tb.broker::<RedisBroker>()
        .subscriber("jobs")
        .assert_called_once()
        .with(&Order { id: 3 })
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_app_mounts_a_pubsub_descriptor() {
    let tb = TestApp::start(app()).await.expect("start");

    tb.broker::<RedisBroker>()
        .publish("notifications", &Order { id: 5 })
        .await
        .expect("publish");

    tb.broker::<RedisBroker>()
        .subscriber("notifications")
        .assert_called_once()
        .with(&Order { id: 5 })
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("shutdown");
}

// One entry of `shared` reaches one of the two consumers of `workers` and the one of `audit`: two
// deliveries in all, recorded under the stream's name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_app_delivers_once_per_consumer_group() {
    let tb = TestApp::start(app()).await.expect("start");

    tb.broker::<RedisBroker>()
        .publish("shared", &Order { id: 6 })
        .await
        .expect("publish");

    tb.broker::<RedisBroker>()
        .subscriber("shared")
        .assert_called(2)
        .with(&Order { id: 6 });

    tb.shutdown().await.expect("shutdown");
}

// The announcement is a `PUBLISH` on `events.eu`, which the `events.*` pattern subscription reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_app_mounts_a_pattern_descriptor() {
    let tb = TestApp::start(app()).await.expect("start");

    tb.broker::<RedisBroker>()
        .publish("orders.announced", &Order { id: 8 })
        .await
        .expect("publish");

    tb.broker::<RedisBroker>()
        .subscriber("events.*")
        .assert_called_once()
        .with(&Announced { id: 8 });

    tb.shutdown().await.expect("shutdown");
}

// A descriptor a real server would refuse at startup is refused here too, or the harness
// green-lights a service that cannot deploy.

#[subscriber(RedisStream::new("ungrouped"))]
async fn ungrouped(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[subscriber(RedisList::new("orphans").recovery_zset("orphans.claims"))]
async fn recover_orphan(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_without_a_group_is_refused_in_process_too() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .with_broker(RedisBroker::standalone(URL), |b| b.include(ungrouped));
    let err = TestApp::start(app)
        .await
        .expect_err("the subscription must be refused at startup");
    assert!(
        format!("{err}").contains("requires a consumer group"),
        "got {err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_recovery_without_min_idle_is_refused_in_process_too() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .with_broker(RedisBroker::standalone(URL), |b| b.include(recover_orphan));
    let err = TestApp::start(app)
        .await
        .expect_err("the subscription must be refused at startup");
    assert!(format!("{err}").contains("needs a min_idle"), "got {err}");
}

/// The comparison of the processing list with the recovery set runs on the in-process server too:
/// an entry no claim tracks comes back, equal payloads once each. A read there waits for an entry,
/// so later entries are what wake it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_untracked_entry_is_recovered_in_process() {
    let broker = connected().await;
    let pool = broker.pool_handle().expect("pool");
    for body in ["same", "same", "other"] {
        let _: i64 = pool
            .lpush("untracked.processing", body)
            .await
            .expect("lpush");
    }
    let mut consumer = broker
        .subscribe_list(
            RedisList::new("untracked")
                .reliable()
                .min_idle(Duration::from_millis(100))
                .recovery_zset("untracked.claims")
                .block(Duration::from_millis(20)),
        )
        .await
        .expect("subscribe");
    let mut stream = Box::pin(consumer.stream());
    let mut bodies = Vec::new();
    for tick in 0..3 {
        let _: i64 = pool.lpush("untracked", "tick").await.expect("lpush");
        // The first two wakes look, the third finds the tracked entries due.
        let owed = if tick == 2 { 4 } else { 1 };
        for _ in 0..owed {
            let message: ruststream_fred::list::RedisListMessage = next_message(&mut stream).await;
            bodies.push(message.payload().to_vec());
            message.ack().await.expect("ack");
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    bodies.retain(|body| body != b"tick");
    bodies.sort();
    assert_eq!(bodies, [&b"other"[..], b"same", b"same"]);
    let left: u64 = pool.llen("untracked.processing").await.expect("llen");
    let claims: u64 = pool.zcard("untracked.claims").await.expect("zcard");
    assert_eq!((left, claims), (0, 0));
}

/// A pattern registration that names no destination for its copies refuses to start, because the
/// descriptor addresses none itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pattern_registration_without_a_destination_refuses_to_start() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .with_broker(RedisBroker::standalone(URL), |b| b.include(glob_events));
    let err = TestApp::start(app)
        .await
        .expect_err("the registration must be refused at startup");
    assert!(
        format!("{err}").contains("names no destination"),
        "got {err}"
    );
}

/// A reclaim that still holds an earlier batch learns the counts of the next one: the entries in
/// flight come first in the consumer's pending list and must not take the places of the new ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reclaim_counts_the_entries_behind_those_in_flight() {
    let broker = connected().await;
    let mut fresh = broker
        .subscribe(RedisStream::new("held").group("workers").consumer("dead"))
        .await
        .expect("subscribe fresh");
    let mut reclaim = broker
        .subscribe(
            RedisStream::reclaim("held", Duration::from_millis(200))
                .group("workers")
                .consumer("rescuer")
                .block(Duration::from_millis(20)),
        )
        .await
        .expect("subscribe reclaim");
    let mut fresh = Box::pin(fresh.stream());

    for body in [b"1", b"2", b"3", b"4"] {
        broker
            .publisher()
            .message(&Raw::new(body))
            .to("held")
            .publish()
            .await
            .expect("publish");
        // Taken by a worker that never settles it.
        drop(next_message::<_, RedisMessage>(&mut fresh).await);
    }
    tokio::time::sleep(Duration::from_millis(250)).await;

    let mut batches = lent(reclaim.batches(nonzero!(2)));
    let first = tokio::time::timeout(WAIT, batches.next())
        .await
        .expect("batch within timeout")
        .expect("stream has next")
        .expect("batch ok");
    let second = tokio::time::timeout(WAIT, batches.next())
        .await
        .expect("batch within timeout")
        .expect("stream has next")
        .expect("batch ok");
    let counts: Vec<_> = first
        .iter()
        .chain(&second)
        .map(IncomingMessage::redelivery_count)
        .collect();
    assert_eq!(counts, [Some(2); 4]);
}
