//! A seek of a subscription beside its own read: every entry the server hands out from the
//! position the seek set reaches the subscription, and at once.
//!
//! The order is forced, never raced: a read blocks on the server before the seek, or the proxy
//! holds the reply of one of the two commands.

use std::collections::HashSet;
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fred::interfaces::{ClientLike, StreamsInterface};
use fred::types::{CustomCommand, Value};
use futures::{Stream, StreamExt, poll};
use ruststream::runtime::{App, AppInfo, RustStream, Workers};
#[cfg(feature = "testing")]
use ruststream::testing::TestApp;
use ruststream::{
    BatchSubscriber, Broker, IncomingMessage, Seekable, Seeker, Settle, Subscriber, nonzero,
};
use ruststream_fred::context::{PipelineContext, StreamContext, keys};
use ruststream_fred::stream::prelude::*;
use ruststream_fred::{
    ConnectedRedisBroker, EntryId, RedisBroker, RedisError, RedisGroupPosition, RedisGroupSeeker,
    RedisMessage, RedisSubscriber,
};
use tokio::sync::Notify;
use tokio::time::{Instant, timeout};

use crate::lent::lent;
use crate::live;
use crate::live::acl::with_user;
use crate::live::log::Log;
use crate::live::proxy::Proxy;

use crate::raw::Raw;
use ruststream::runtime::PublishExt;

/// Longer than any test waits, so a read blocked on the server is still the same read when the
/// seek and the publish have happened.
const BLOCK: Duration = Duration::from_secs(20);
const MIN_IDLE: Duration = Duration::from_secs(3);
const QUIET: Duration = Duration::from_millis(1500);
/// Long enough to see an entry that waited `MIN_IDLE` come back.
const QUIET_CLAIM: Duration = Duration::from_secs(5);
const WAIT: Duration = Duration::from_secs(10);
const HISTORY: usize = 100;
const GROUP: &str = "workers";
const CONSUMER: &str = "worker";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Form {
    New,
    Claiming,
    Reclaim,
}

fn descriptor(form: Form, key: &str) -> RedisStream {
    match form {
        Form::New => RedisStream::new(key),
        Form::Claiming => RedisStream::claiming(key, MIN_IDLE),
        Form::Reclaim => RedisStream::reclaim(key, MIN_IDLE),
    }
    .group(GROUP)
    .consumer(CONSUMER)
    .block(if form == Form::Reclaim {
        Duration::from_millis(50)
    } else {
        BLOCK
    })
}

fn unique_key(base: &str) -> String {
    static RUN: OnceLock<u128> = OnceLock::new();
    let run = RUN.get_or_init(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("a clock after the epoch")
            .as_nanos()
    });
    format!("ruststream-it.seek_race.{base}.{run}")
}

async fn connected(url: &str) -> ConnectedRedisBroker {
    RedisBroker::standalone(url)
        .connect()
        .await
        .expect("connect to redis")
}

async fn command(watcher: &ConnectedRedisBroker, name: &'static str, args: Vec<String>) -> Value {
    let args: Vec<Value> = args.into_iter().map(Value::from).collect();
    watcher
        .pool_handle()
        .expect("live pool")
        .next()
        .custom(CustomCommand::new_static(name, None, false), args)
        .await
        .expect("command")
}

async fn publish(watcher: &ConnectedRedisBroker, key: &str, payload: &str) {
    watcher
        .publisher()
        .message(&Raw::new(payload.as_bytes()))
        .to(key)
        .publish()
        .await
        .expect("publish");
}

async fn pending(watcher: &ConnectedRedisBroker, key: &str) -> Vec<(String, String, u64, u64)> {
    watcher
        .pool_handle()
        .expect("live pool")
        .xpending(key, GROUP, (0_u64, "-", "+", 1000_u64))
        .await
        .expect("xpending")
}

/// Repeats `check` until it holds, one round trip to the server at a time.
async fn until(what: &str, mut check: impl AsyncFnMut() -> bool) {
    timeout(WAIT, async {
        while !check().await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never saw {what}"));
}

async fn blocked(watcher: &ConnectedRedisBroker) -> bool {
    let info = command(watcher, "INFO", vec!["clients".to_owned()]).await;
    info.as_string()
        .expect("info is text")
        .lines()
        .any(|line| line.trim_end() == "blocked_clients:1")
}

async fn cursor(watcher: &ConnectedRedisBroker, key: &str) -> String {
    let rows: Vec<std::collections::HashMap<String, Value>> = watcher
        .pool_handle()
        .expect("live pool")
        .xinfo_groups(key)
        .await
        .expect("xinfo groups");
    rows[0]["last-delivered-id"].as_string().expect("an id")
}

type Deliveries<'a> = Pin<Box<dyn Stream<Item = Vec<RedisMessage>> + Send + 'a>>;

fn deliveries(sub: &mut RedisSubscriber, batch: Option<NonZeroUsize>) -> Deliveries<'_> {
    match batch {
        Some(size) => Box::pin(lent(sub.batches(size)).map(|batch| batch.expect("batch"))),
        None => Box::pin(sub.stream().map(|message| vec![message.expect("delivery")])),
    }
}

/// What reached the subscription: the payload, the delivery count, and the time since the start.
struct Seen {
    payload: String,
    count: Option<u64>,
    after: Duration,
}

async fn settle(messages: Vec<RedisMessage>, start: Instant, seen: &mut Vec<Seen>) {
    for message in messages {
        seen.push(Seen {
            payload: String::from_utf8_lossy(message.payload()).into_owned(),
            count: message.redelivery_count(),
            after: start.elapsed(),
        });
        message.ack().await.expect("ack");
    }
}

/// Everything delivered until the subscription stays quiet for `quiet`.
async fn collect(stream: &mut Deliveries<'_>, quiet: Duration) -> Vec<Seen> {
    let start = Instant::now();
    let mut seen = Vec::new();
    while let Ok(Some(messages)) = timeout(quiet, stream.next()).await {
        settle(messages, start, &mut seen).await;
    }
    seen
}

fn verdict(label: &str, expected: &[String], seen: &[Seen], still_pending: usize) {
    let got: HashSet<&str> = seen.iter().map(|one| one.payload.as_str()).collect();
    let missing = expected
        .iter()
        .filter(|payload| !got.contains(payload.as_str()))
        .count();
    let late: Vec<&Seen> = seen.iter().filter(|one| one.after >= MIN_IDLE).collect();
    let counts: HashSet<Option<u64>> = late.iter().map(|one| one.count).collect();
    let latest = seen.iter().map(|one| one.after).max().unwrap_or_default();
    eprintln!(
        "{label}: expected {} delivered {} missing {missing} late {} (delivery counts {counts:?}) \
         latest {latest:?} pending {still_pending}",
        expected.len(),
        seen.len(),
        late.len(),
    );
    assert_eq!(missing, 0, "{label}: entries the seek swallowed");
    assert_eq!(late.len(), 0, "{label}: entries that waited for min_idle");
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum To {
    /// No seek: the control.
    Nowhere,
    Beginning,
    End,
}

/// The read blocks on the server, then the seek moves the group and returns, then an entry is
/// published, which the blocked read answers from the new position.
async fn a_read_blocked_across_a_seek(form: Form, batch: Option<NonZeroUsize>, to: To) {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let key = unique_key(&format!("blocked.{form:?}.{}.{to:?}", batch.is_some()));
    let broker = connected(&url).await;
    let mut sub = broker
        .subscribe(descriptor(form, &key))
        .await
        .expect("subscribe");
    let seeker = sub.seeker();
    let history: Vec<String> = (0..HISTORY).map(|n| format!("h{n}")).collect();
    for payload in &history {
        publish(&watcher, &key, payload).await;
    }
    let mut stream = deliveries(&mut sub, batch);
    let mut first = Vec::new();
    while first.len() < HISTORY {
        let messages = timeout(WAIT, stream.next()).await.expect("history");
        settle(messages.expect("open"), Instant::now(), &mut first).await;
    }

    let quiet = if form == Form::Claiming {
        QUIET_CLAIM
    } else {
        QUIET
    };
    let (seen, ()) = tokio::join!(collect(&mut stream, quiet), async {
        until("the read blocked", async || blocked(&watcher).await).await;
        match to {
            To::Nowhere => {}
            To::Beginning => seeker
                .seek(RedisGroupPosition::beginning())
                .await
                .expect("seek"),
            To::End => seeker.seek(RedisGroupPosition::end()).await.expect("seek"),
        }
        publish(&watcher, &key, "new").await;
    });
    let mut expected = if to == To::Beginning {
        history
    } else {
        Vec::new()
    };
    expected.push("new".to_owned());
    let left = pending(&watcher, &key).await.len();
    verdict(
        &format!("blocked {form:?} batch={} {to:?}", batch.is_some()),
        &expected,
        &seen,
        left,
    );
}

/// The server moves the group and then answers a read, while the seek's own reply is still on
/// the way.
async fn a_read_answered_before_the_seek_returns(form: Form, batch: Option<NonZeroUsize>) {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let proxy = Proxy::start(&url).await;
    let broker = connected(&proxy.url()).await;
    let key = unique_key(&format!("returning.{form:?}.{}", batch.is_some()));
    let mut sub = broker
        .subscribe(descriptor(form, &key))
        .await
        .expect("subscribe");
    let seeker = sub.seeker();
    let history: Vec<String> = (0..HISTORY).map(|n| format!("h{n}")).collect();
    for payload in &history {
        publish(&watcher, &key, payload).await;
    }
    let mut stream = deliveries(&mut sub, batch);
    let mut first = Vec::new();
    while first.len() < HISTORY {
        let messages = timeout(WAIT, stream.next()).await.expect("history");
        settle(messages.expect("open"), Instant::now(), &mut first).await;
    }

    proxy.hold_replies(Some("SETID"));
    let mut moving = pin!(seeker.seek(RedisGroupPosition::beginning()));
    tokio::select! {
        _ = &mut moving => panic!("the reply was held"),
        () = until("the group moved", async || cursor(&watcher, &key).await == "0-0") => {}
    }
    let start = Instant::now();
    let head = {
        let mut next = pin!(stream.next());
        // The read goes out and is answered, and what it took waits for the seek's outcome.
        tokio::select! {
            _ = &mut next => panic!("delivered before the seek's outcome was known"),
            () = until("the read answered", async || cursor(&watcher, &key).await != "0-0") => {}
        }
        proxy.hold_replies(None);
        moving.await.expect("seek");
        timeout(WAIT, next)
            .await
            .expect("a delivery")
            .expect("open")
    };
    let mut seen = Vec::new();
    settle(head, start, &mut seen).await;
    let quiet = if form == Form::Claiming {
        QUIET_CLAIM
    } else {
        QUIET
    };
    seen.extend(collect(&mut stream, quiet).await);
    let left = pending(&watcher, &key).await.len();
    verdict(
        &format!("returning {form:?} batch={}", batch.is_some()),
        &history,
        &seen,
        left,
    );
}

/// Control: the server answers the read before it moves the group, and the answer arrives after
/// the seek. The rewind hands the dropped entry out again.
async fn a_read_the_server_answered_before_the_seek(form: Form, batch: Option<NonZeroUsize>) {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let proxy = Proxy::start(&url).await;
    let broker = connected(&proxy.url()).await;
    let key = unique_key(&format!("served.{form:?}.{}", batch.is_some()));
    let mut sub = broker
        .subscribe(descriptor(form, &key))
        .await
        .expect("subscribe");
    let seeker = sub.seeker();
    let history: Vec<String> = (0..HISTORY).map(|n| format!("h{n}")).collect();
    for payload in &history {
        publish(&watcher, &key, payload).await;
    }
    let mut stream = deliveries(&mut sub, batch);
    let mut first = Vec::new();
    while first.len() < HISTORY {
        let messages = timeout(WAIT, stream.next()).await.expect("history");
        settle(messages.expect("open"), Instant::now(), &mut first).await;
    }

    let (seen, ()) = tokio::join!(collect(&mut stream, QUIET), async {
        until("the read blocked", async || blocked(&watcher).await).await;
        proxy.hold_replies(Some("XREADGROUP"));
        publish(&watcher, &key, "new").await;
        until("the read served", async || {
            pending(&watcher, &key).await.len() == 1
        })
        .await;
        seeker
            .seek(RedisGroupPosition::beginning())
            .await
            .expect("seek");
        proxy.hold_replies(None);
    });
    let mut expected = history;
    expected.push("new".to_owned());
    let left = pending(&watcher, &key).await.len();
    verdict(
        &format!("served-before {form:?} batch={}", batch.is_some()),
        &expected,
        &seen,
        left,
    );
}

/// A reclaim scan the server has answered, held on the way back while the subscription seeks.
async fn a_reclaim_scan_across_a_seek(batch: Option<NonZeroUsize>, to: To) {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let proxy = Proxy::start(&url).await;
    let broker = connected(&proxy.url()).await;
    let key = unique_key(&format!("reclaim.{}.{to:?}", batch.is_some()));
    let mut sub = broker
        .subscribe(descriptor(Form::Reclaim, &key))
        .await
        .expect("subscribe");
    let seeker = sub.seeker();
    // Ten entries another consumer took and left, idle far past `min_idle`.
    let entries: Vec<String> = (0..10).map(|n| format!("e{n}")).collect();
    proxy.hold_replies(Some("XAUTOCLAIM"));
    for payload in &entries {
        publish(&watcher, &key, payload).await;
    }
    let read = ["GROUP", GROUP, "dead", "STREAMS", &key, ">"].map(str::to_owned);
    command(&watcher, "XREADGROUP", read.to_vec()).await;
    let mut claim = [key.as_str(), GROUP, "dead", "0"]
        .map(str::to_owned)
        .to_vec();
    claim.extend(pending(&watcher, &key).await.into_iter().map(|row| row.0));
    claim.extend(["IDLE", "60000", "JUSTID"].map(str::to_owned));
    command(&watcher, "XCLAIM", claim).await;

    let mut stream = deliveries(&mut sub, batch);
    let (seen, ()) = tokio::join!(collect(&mut stream, QUIET_CLAIM), async {
        until("the entries claimed", async || {
            pending(&watcher, &key)
                .await
                .iter()
                .all(|row| row.1 == CONSUMER)
        })
        .await;
        if to == To::End {
            seeker.seek(RedisGroupPosition::end()).await.expect("seek");
        }
        proxy.hold_replies(None);
    });
    let left = pending(&watcher, &key).await.len();
    verdict(
        &format!("reclaim batch={} {to:?}", batch.is_some()),
        &entries,
        &seen,
        left,
    );
}

/// What a restart of the service brings back of the entries a seek swallowed.
async fn after_a_restart(batch: Option<NonZeroUsize>) {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let key = unique_key(&format!("restart.{}", batch.is_some()));
    let broker = connected(&url).await;
    let mut sub = broker
        .subscribe(descriptor(Form::New, &key))
        .await
        .expect("subscribe");
    let seeker = sub.seeker();
    let mut stream = deliveries(&mut sub, batch);
    // What the running subscription gets counts as delivered; the rest is asked of a restarted one.
    let (mut seen, ()) = tokio::join!(collect(&mut stream, QUIET), async {
        until("the read blocked", async || blocked(&watcher).await).await;
        seeker.seek(RedisGroupPosition::end()).await.expect("seek");
        publish(&watcher, &key, "new").await;
    });
    drop(stream);
    drop(sub);
    ruststream::ConnectedBroker::shutdown(broker)
        .await
        .expect("shutdown");

    let broker = connected(&url).await;
    let mut sub = broker
        .subscribe(descriptor(Form::New, &key))
        .await
        .expect("subscribe again");
    let mut stream = deliveries(&mut sub, batch);
    seen.extend(collect(&mut stream, QUIET).await);
    let left = pending(&watcher, &key).await.len();
    verdict(
        &format!("restart batch={}", batch.is_some()),
        &["new".to_owned()],
        &seen,
        left,
    );
}

/// Two seeks at once: the second waits for the first, so the group ends where the last one put it.
async fn two_seeks_at_once() {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let proxy = Proxy::start(&url).await;
    let broker = connected(&proxy.url()).await;
    let key = unique_key("two");
    let mut sub = broker
        .subscribe(descriptor(Form::New, &key))
        .await
        .expect("subscribe");
    let seeker = sub.seeker();
    publish(&watcher, &key, "old").await;
    let mut stream = deliveries(&mut sub, None);
    let first = timeout(WAIT, stream.next()).await.expect("history");
    settle(first.expect("open"), Instant::now(), &mut Vec::new()).await;

    proxy.hold_replies(Some("SETID"));
    let mut back = pin!(seeker.seek(RedisGroupPosition::beginning()));
    let mut ahead = pin!(seeker.seek(RedisGroupPosition::after(EntryId::new(u64::MAX, 0))));
    tokio::select! {
        _ = &mut back => panic!("the reply was held"),
        () = until("the group moved", async || cursor(&watcher, &key).await == "0-0") => {}
    }
    assert!(
        timeout(QUIET, &mut ahead).await.is_err(),
        "the second seek waits"
    );
    assert_eq!(cursor(&watcher, &key).await, "0-0", "and has sent nothing");
    proxy.hold_replies(None);
    back.await.expect("the first seek");
    ahead.await.expect("the second seek");
    assert_eq!(cursor(&watcher, &key).await, format!("{}-0", u64::MAX));
    let seen = collect(&mut stream, QUIET).await;
    assert!(seen.is_empty(), "the last move skips the history");
}

/// A stream that was polled while a seek was under way, and then left alone, keeps no later
/// seek waiting.
async fn a_seek_beside_a_stream_left_waiting() {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let proxy = Proxy::start(&url).await;
    let broker = connected(&proxy.url()).await;
    let key = unique_key("left");
    let mut sub = broker
        .subscribe(descriptor(Form::New, &key))
        .await
        .expect("subscribe");
    let seeker = sub.seeker();
    publish(&watcher, &key, "one").await;
    publish(&watcher, &key, "two").await;
    let mut stream = deliveries(&mut sub, None);
    let first = timeout(WAIT, stream.next()).await.expect("history");
    settle(first.expect("open"), Instant::now(), &mut Vec::new()).await;

    proxy.hold_replies(Some("SETID"));
    let mut back = pin!(seeker.seek(RedisGroupPosition::beginning()));
    tokio::select! {
        _ = &mut back => panic!("the reply was held"),
        () = until("the group moved", async || cursor(&watcher, &key).await == "0-0") => {}
    }
    // "two" is in hand, and the stream judges it once the seek ends.
    let mut left = pin!(stream.next());
    assert!(
        poll!(&mut left).is_pending(),
        "the stream waits for the seek"
    );
    proxy.hold_replies(None);
    back.await.expect("the first seek");
    timeout(WAIT, seeker.seek(RedisGroupPosition::beginning()))
        .await
        .expect("the second seek resolves")
        .expect("the second seek");
}

/// A user refused the read of the tail still seeks to the end, and is told once which right it
/// lacks.
async fn a_seek_to_the_end_without_the_right_to_read_the_tail() {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let log = Log::default();
    let _capture = log.capture();
    with_user(
        &url,
        "seek-no-xrevrange",
        &["-xrevrange"],
        async |broker, admin| {
            let key = unique_key("unread");
            let mut sub = broker
                .subscribe(descriptor(Form::New, &key))
                .await
                .expect("subscribe");
            let seeker = sub.seeker();
            publish(admin, &key, "old").await;
            seeker.seek(RedisGroupPosition::end()).await.expect("seek");
            publish(admin, &key, "new").await;
            let mut stream = deliveries(&mut sub, None);
            let seen = collect(&mut stream, QUIET).await;
            let seen: Vec<&str> = seen.iter().map(|one| one.payload.as_str()).collect();
            assert_eq!(seen, ["new"]);
            seeker.seek(RedisGroupPosition::end()).await.expect("seek");
        },
    )
    .await
    .expect("the user");
    let named = log
        .lines()
        .iter()
        .filter(|line| line.starts_with("WARN") && line.contains("XREVRANGE"))
        .count();
    assert_eq!(named, 1, "{:?}", log.lines());
}

/// An entry appended after the seek to the end read the stream's tail, and before it moved the
/// group, is delivered.
async fn an_entry_added_while_seeking_to_the_end() {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let proxy = Proxy::start(&url).await;
    let broker = connected(&proxy.url()).await;
    let key = unique_key("between");
    let mut sub = broker
        .subscribe(descriptor(Form::New, &key))
        .await
        .expect("subscribe");
    let seeker = sub.seeker();
    proxy.hold_replies(Some("XREVRANGE"));
    let mut moving = pin!(seeker.seek(RedisGroupPosition::end()));
    // The stream is empty, and the answer that says so is on its way.
    assert!(
        timeout(QUIET, &mut moving).await.is_err(),
        "the reply was held"
    );
    publish(&watcher, &key, "between").await;
    proxy.hold_replies(None);
    moving.await.expect("seek");
    let mut stream = deliveries(&mut sub, None);
    let seen = collect(&mut stream, QUIET).await;
    let seen: Vec<&str> = seen.iter().map(|one| one.payload.as_str()).collect();
    assert_eq!(seen, ["between"]);
}

/// A seek still waiting for its turn when the broker shuts down is refused, not left waiting.
async fn a_seek_waiting_its_turn_at_the_shutdown() {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let proxy = Proxy::start(&url).await;
    let broker = connected(&proxy.url()).await;
    let key = unique_key("shutdown");
    let sub = broker
        .subscribe(descriptor(Form::New, &key))
        .await
        .expect("subscribe");
    let seeker = sub.seeker();

    proxy.hold_replies(Some("SETID"));
    let mut first = pin!(seeker.seek(RedisGroupPosition::beginning()));
    let mut second = pin!(seeker.seek(RedisGroupPosition::end()));
    tokio::select! {
        _ = &mut first => panic!("the reply was held"),
        () = until("the group moved", async || cursor(&watcher, &key).await == "0-0") => {}
    }
    assert!(poll!(&mut second).is_pending(), "the second seek waits");
    let mut closing = pin!(ruststream::ConnectedBroker::shutdown(broker));
    assert!(poll!(&mut closing).is_pending(), "the reply was held");
    proxy.hold_replies(None);
    let (closed, _, refused) = timeout(WAIT, async { tokio::join!(closing, first, second) })
        .await
        .expect("the waiting seek resolves");
    closed.expect("shutdown");
    assert!(matches!(refused, Err(RedisError::ShutDown)), "{refused:?}");
}

/// The newest entry was written by another program, under a field name that is no text. A seek to
/// the end steps over it as over any other.
async fn a_seek_to_the_end_over_a_foreign_entry() {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let key = unique_key("foreign");
    let mut sub = watcher
        .subscribe(descriptor(Form::New, &key))
        .await
        .expect("subscribe");
    let field = Value::Bytes(vec![0xff, 0xfe].into());
    let _: Value = watcher
        .pool_handle()
        .expect("live pool")
        .custom(
            CustomCommand::new_static("XADD", None, false),
            vec![key.as_str().into(), "*".into(), field, "x".into()],
        )
        .await
        .expect("xadd");
    sub.seeker()
        .seek(RedisGroupPosition::end())
        .await
        .expect("seek");
    publish(&watcher, &key, "new").await;
    let mut stream = deliveries(&mut sub, None);
    let seen = collect(&mut stream, QUIET).await;
    let seen: Vec<&str> = seen.iter().map(|one| one.payload.as_str()).collect();
    assert_eq!(seen, ["new"]);
}

/// A seek whose future was dropped may have moved the group. A read beside it is not judged by
/// the seek before it, which is no longer where the group stands.
async fn a_dropped_seek_after_a_confirmed_one() {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let proxy = Proxy::start(&url).await;
    let broker = connected(&proxy.url()).await;
    let key = unique_key("dropped");
    let mut sub = broker
        .subscribe(descriptor(Form::New, &key))
        .await
        .expect("subscribe");
    let seeker = sub.seeker();
    publish(&watcher, &key, "old").await;
    let mut stream = deliveries(&mut sub, None);
    let first = timeout(WAIT, stream.next()).await.expect("history");
    settle(first.expect("open"), Instant::now(), &mut Vec::new()).await;

    let (seen, ()) = tokio::join!(collect(&mut stream, QUIET), async {
        until("the read blocked", async || blocked(&watcher).await).await;
        seeker.seek(RedisGroupPosition::end()).await.expect("seek");
        proxy.hold_replies(Some("SETID"));
        tokio::select! {
            _ = seeker.seek(RedisGroupPosition::beginning()) => panic!("the reply was held"),
            () = until("the group moved", async || cursor(&watcher, &key).await == "0-0") => {}
        }
        proxy.hold_replies(None);
        publish(&watcher, &key, "new").await;
    });
    let seen: Vec<&str> = seen.iter().map(|one| one.payload.as_str()).collect();
    assert_eq!(seen, ["old", "new"]);
}

#[cfg(feature = "testing")]
#[derive(Clone, Default)]
struct Moved(Arc<Mutex<Vec<String>>>);

#[cfg(feature = "testing")]
#[subscriber(RedisStream::new("seek.in-process").group("workers"))]
async fn skipping(order: &Order, ctx: &mut Context<'_, StreamContext, Moved>) -> HandlerOutcome {
    ctx.state().0.lock().expect("log").push(order.what.clone());
    if order.what == "seek" {
        let seeker = ctx.context(keys::SeekHandle);
        seeker.seek(RedisGroupPosition::end()).await.expect("seek");
    }
    HandlerOutcome::ack()
}

/// The harness settles with what the seek dropped out of the subscription's buffer.
#[cfg(feature = "testing")]
#[tokio::test]
async fn in_process_a_seek_drops_what_the_read_holds_and_the_harness_settles() {
    let handled = Moved::default();
    let state = handled.clone();
    let app = RustStream::new(AppInfo::new("seek", "0.1.0"))
        .on_startup(move |()| async move { Ok::<_, Infallible>(state) })
        .with_broker(RedisBroker::standalone("redis://localhost:6379"), |b| {
            b.include(skipping)
        });
    let tb = TestApp::start(app).await.expect("start");
    let redis = tb.broker::<RedisBroker>();
    let order = |what: &str| Order {
        what: what.to_owned(),
    };
    let (seek, dropped) = (order("seek"), order("dropped"));
    // Both are on the stream before the subscription reads, so one read takes them.
    let (first, second) = timeout(WAIT, async {
        tokio::join!(
            redis.message(&seek).to("seek.in-process").publish(),
            redis.message(&dropped).to("seek.in-process").publish(),
        )
    })
    .await
    .expect("settled");
    first.expect("publish");
    second.expect("publish");
    assert_eq!(*handled.0.lock().expect("log"), ["seek"]);
    tb.shutdown().await.expect("shutdown");
}

#[derive(Clone, Default)]
struct Probe(Arc<ProbeState>);

#[derive(Default)]
struct ProbeState {
    entered: Notify,
    go: Notify,
    sought: Notify,
    handled: Mutex<Vec<String>>,
    after: Notify,
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Outgoing)]
struct Order {
    what: String,
}

/// The handler moves its own subscription to the end of the stream, when the test says.
async fn seek_to_end(order: &Order, probe: Probe, seeker: &RedisGroupSeeker) -> HandlerOutcome {
    if order.what == "seek" {
        probe.0.entered.notify_one();
        probe.0.go.notified().await;
        seeker.seek(RedisGroupPosition::end()).await.expect("seek");
        probe.0.sought.notify_one();
    } else {
        probe
            .0
            .handled
            .lock()
            .expect("log")
            .push(order.what.clone());
        probe.0.after.notify_one();
    }
    HandlerOutcome::ack()
}

static SERVICE_KEY: Mutex<String> = Mutex::new(String::new());

fn service_key() -> String {
    SERVICE_KEY.lock().expect("key").clone()
}

#[subscriber(RedisStream::new(service_key()).group("workers").block(BLOCK))]
async fn seeking(order: &Order, ctx: &mut Context<'_, StreamContext, Probe>) -> HandlerOutcome {
    seek_to_end(order, ctx.state().clone(), ctx.context(keys::SeekHandle)).await
}

#[subscriber(RedisStream::claiming(service_key(), MIN_IDLE).group("workers").block(BLOCK))]
async fn seeking_claiming(
    order: &Order,
    ctx: &mut Context<'_, StreamContext, Probe>,
) -> HandlerOutcome {
    seek_to_end(order, ctx.state().clone(), ctx.context(keys::SeekHandle)).await
}

fn service(url: &str, workers: usize, probe: Probe) -> impl App<State = Probe> {
    let workers = Workers::pool(NonZeroUsize::new(workers).expect("workers"));
    RustStream::new(AppInfo::new("seek", "0.1.0"))
        .on_startup(move |()| async move { Ok::<_, Infallible>(probe) })
        .with_broker(RedisBroker::standalone(url), |b| {
            b.include(seeking).workers(workers)
        })
}

fn claiming_service(url: &str, workers: usize, probe: Probe) -> impl App<State = Probe> {
    let workers = Workers::pool(NonZeroUsize::new(workers).expect("workers"));
    RustStream::new(AppInfo::new("seek", "0.1.0"))
        .on_startup(move |()| async move { Ok::<_, Infallible>(probe) })
        .with_broker(RedisBroker::standalone(url), |b| {
            b.include(seeking_claiming).workers(workers)
        })
}

/// A service whose handler seeks, then receives one entry published after the seek returned.
// The start of a pipelined app is not `Send`, and the test drives it on its own task.
#[allow(clippy::future_not_send)]
async fn a_handler_that_seeks(form: Form, workers: usize, windowed: bool) {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return;
    };
    let watcher = connected(&url).await;
    let key = unique_key(&format!("service.{form:?}.{workers}.{windowed}"));
    SERVICE_KEY.lock().expect("key").clone_from(&key);
    let probe = Probe::default();
    let running = match form {
        _ if windowed => {
            pipelined_service(&url, workers, probe.clone())
                .start()
                .await
        }
        Form::Claiming => claiming_service(&url, workers, probe.clone()).start().await,
        _ => service(&url, workers, probe.clone()).start().await,
    }
    .expect("start");
    let send = async |what: &str| {
        let body = serde_json::to_string(&Order {
            what: what.to_owned(),
        })
        .expect("encode");
        publish(&watcher, &key, &body).await;
    };
    send("seek").await;
    probe.0.entered.notified().await;
    // With a second worker the dispatcher reads on beside the handler.
    if workers > 1 {
        until("the read blocked", async || blocked(&watcher).await).await;
    }
    probe.0.go.notify_one();
    probe.0.sought.notified().await;
    let start = Instant::now();
    send("after").await;
    let arrived = timeout(QUIET_CLAIM, probe.0.after.notified()).await;
    let after = start.elapsed();
    let left = pending(&watcher, &key).await.len();
    eprintln!(
        "service {form:?} workers={workers} pipelined={windowed}: delivered {} after {after:?} pending {left}",
        arrived.is_ok()
    );
    running.shutdown().await.expect("shutdown");
    assert!(
        arrived.is_ok(),
        "the entry published after the seek is lost"
    );
    assert!(after < MIN_IDLE, "the entry waited {after:?}");
}

/// A pipelined delivery carries no seek handle, so its handler can only move the group by the
/// command itself.
#[subscriber(RedisStream::new(service_key()).group("workers").block(BLOCK))]
async fn pipelined(order: &Order, ctx: &mut Context<'_, PipelineContext, Probe>) -> HandlerOutcome {
    let probe = ctx.state().clone();
    if order.what == "seek" {
        probe.0.entered.notify_one();
        probe.0.go.notified().await;
        let pool = ctx.context(keys::FredPool);
        let () = pool
            .xgroup_setid(service_key(), GROUP, "$")
            .await
            .expect("moved");
        probe.0.sought.notify_one();
    } else {
        probe
            .0
            .handled
            .lock()
            .expect("log")
            .push(order.what.clone());
        probe.0.after.notify_one();
    }
    HandlerOutcome::ack()
}

fn pipelined_service(url: &str, workers: usize, probe: Probe) -> impl App<State = Probe> {
    let workers = Workers::pool(NonZeroUsize::new(workers).expect("workers"));
    RustStream::new(AppInfo::new("seek", "0.1.0"))
        .on_startup(move |()| async move { Ok::<_, Infallible>(probe) })
        .with_broker(RedisBroker::standalone(url), |b| {
            b.include(pipelined.pipeline()).workers(workers)
        })
}

macro_rules! cases {
    ($($name:ident: $body:expr;)*) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            $body.await;
        }
    )*};
}

cases! {
    new_blocked_no_seek: a_read_blocked_across_a_seek(Form::New, None, To::Nowhere);
    new_blocked_seek_beginning: a_read_blocked_across_a_seek(Form::New, None, To::Beginning);
    new_blocked_seek_end: a_read_blocked_across_a_seek(Form::New, None, To::End);
    claiming_blocked_no_seek: a_read_blocked_across_a_seek(Form::Claiming, None, To::Nowhere);
    claiming_blocked_seek_beginning: a_read_blocked_across_a_seek(Form::Claiming, None, To::Beginning);
    claiming_blocked_seek_end: a_read_blocked_across_a_seek(Form::Claiming, None, To::End);
    batch_blocked_no_seek: a_read_blocked_across_a_seek(Form::New, Some(nonzero!(64)), To::Nowhere);
    batch_blocked_seek_beginning: a_read_blocked_across_a_seek(Form::New, Some(nonzero!(64)), To::Beginning);
    batch_claiming_blocked_seek_beginning: a_read_blocked_across_a_seek(Form::Claiming, Some(nonzero!(64)), To::Beginning);
    new_returning: a_read_answered_before_the_seek_returns(Form::New, None);
    claiming_returning: a_read_answered_before_the_seek_returns(Form::Claiming, None);
    batch_returning: a_read_answered_before_the_seek_returns(Form::New, Some(nonzero!(64)));
    new_served_before: a_read_the_server_answered_before_the_seek(Form::New, None);
    claiming_served_before: a_read_the_server_answered_before_the_seek(Form::Claiming, None);
    batch_served_before: a_read_the_server_answered_before_the_seek(Form::New, Some(nonzero!(64)));
    reclaim_scan_no_seek: a_reclaim_scan_across_a_seek(None, To::Nowhere);
    reclaim_scan_seek: a_reclaim_scan_across_a_seek(None, To::End);
    reclaim_batch_scan_seek: a_reclaim_scan_across_a_seek(Some(nonzero!(64)), To::End);
    two_seeks_take_turns: two_seeks_at_once();
    seek_beside_a_stream_left_waiting: a_seek_beside_a_stream_left_waiting();
    seek_to_the_end_without_xrevrange: a_seek_to_the_end_without_the_right_to_read_the_tail();
    entry_added_while_seeking_to_the_end: an_entry_added_while_seeking_to_the_end();
    seek_waiting_its_turn_at_the_shutdown: a_seek_waiting_its_turn_at_the_shutdown();
    seek_to_the_end_over_a_foreign_entry: a_seek_to_the_end_over_a_foreign_entry();
    dropped_seek_after_a_confirmed_one: a_dropped_seek_after_a_confirmed_one();
    new_restart: after_a_restart(None);
    batch_restart: after_a_restart(Some(nonzero!(64)));
    service_new_one_worker: a_handler_that_seeks(Form::New, 1, false);
    service_new_two_workers: a_handler_that_seeks(Form::New, 2, false);
    service_claiming_one_worker: a_handler_that_seeks(Form::Claiming, 1, false);
    service_claiming_two_workers: a_handler_that_seeks(Form::Claiming, 2, false);
    service_pipelined_two_workers: a_handler_that_seeks(Form::New, 2, true);
}
