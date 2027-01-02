//! A subscription that reads an envelope of the service's own: everything the default publisher
//! writes to its name is written in that envelope, with the subscription's value of it.

#![cfg(feature = "testing")]

use std::error::Error;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruststream::codec::{CborCodec, Codec, CodecError};
use ruststream::runtime::PublishExt;
use ruststream::testing::{InProcess, TestApp};
use ruststream::{BytesMut, HeaderMap, Outgoing, Publisher, Serialized};
use ruststream_fred::envelope::{Envelope, FrameCodec, Framed, Location, SealError};
use ruststream_fred::pipeline::RedisPipelineSteps;
use ruststream_fred::stream::prelude::*;
use ruststream_fred::{
    ConnectedRedisBroker, RedisBroker, RedisEnvelopeExt, RedisList, RedisListPublish, RedisPubSub,
    RedisPubSubPublish, RedisPublish, RedisStream,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

type Failure = Box<dyn Error + Send + Sync>;

const URL: &str = "redis://localhost:6379";
const STEP: Duration = Duration::from_millis(400);
const BLOCK: Duration = Duration::from_millis(50);

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
struct Order {
    id: u64,
}

const ORDER: Order = Order { id: 7 };

#[derive(Outgoing, Serialized)]
struct Raw(Vec<u8>);

/// The values an envelope was asked to read, as their bytes.
#[derive(Debug, Clone, Default)]
struct Journal(Arc<Mutex<Vec<Vec<u8>>>>);

impl Journal {
    fn records(&self) -> Vec<Vec<u8>> {
        self.0.lock().expect("the journal is not poisoned").clone()
    }

    /// Every value read through this envelope was written by a value of `tenant`.
    fn assert_all_of(&self, tenant: &str) {
        let records = self.records();
        assert!(!records.is_empty(), "nothing was read");
        let head = format!("TEN:{tenant}|");
        for record in records {
            assert!(
                record.starts_with(head.as_bytes()),
                "not of {head}: {:?}",
                String::from_utf8_lossy(&record)
            );
        }
    }
}

/// An envelope of the service's own, with a value: `TEN:<tenant>|k=v;|<payload>`. It is strict:
/// the value of another tenant, or of another envelope, reads whole and does not decode.
#[derive(Debug, Clone)]
struct Tenant {
    name: &'static str,
    journal: Journal,
}

impl Tenant {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            journal: Journal::default(),
        }
    }

    fn journal(&self) -> Journal {
        self.journal.clone()
    }

    /// The header block of a value of this tenant, and where its payload starts.
    fn split<'a>(&self, value: &'a [u8]) -> Option<(&'a [u8], usize)> {
        let head = format!("TEN:{}|", self.name);
        let rest = value.strip_prefix(head.as_bytes())?;
        let end = rest.iter().position(|byte| *byte == b'|')?;
        Some((&rest[..end], head.len() + end + 1))
    }
}

impl Envelope for Tenant {
    const CONTENT_TYPE: &'static str = "application/json";

    fn locate(&self, value: &[u8]) -> Location {
        self.journal
            .0
            .lock()
            .expect("the journal is not poisoned")
            .push(value.to_vec());
        self.split(value).map_or(Location::Bare, |(_, start)| {
            Location::Within(start..value.len())
        })
    }

    fn headers(&self, value: &[u8]) -> Option<HeaderMap> {
        let mut headers = HeaderMap::new();
        if let Some((block, _)) = self.split(value) {
            for pair in String::from_utf8_lossy(block).split_terminator(';') {
                let (name, text) = pair.split_once('=')?;
                headers.insert(name.to_owned(), text.to_owned());
            }
        }
        Some(headers)
    }

    fn seal(
        &self,
        payload: &[u8],
        headers: &HeaderMap,
        value: &mut Vec<u8>,
    ) -> Result<(), SealError> {
        value.extend_from_slice(format!("TEN:{}|", self.name).as_bytes());
        for (name, text) in headers.iter() {
            value.extend_from_slice(name.as_bytes());
            value.push(b'=');
            value.extend_from_slice(text);
            value.push(b';');
        }
        value.push(b'|');
        value.extend_from_slice(payload);
        Ok(())
    }
}

ruststream::register_testable_broker!(RedisBroker<Tenant>);

/// Writes the payload alone, as long as it has seals left.
#[derive(Debug, Clone)]
struct Quota {
    seals: Arc<AtomicUsize>,
    allowed: usize,
}

impl Quota {
    fn new(allowed: usize) -> Self {
        Self {
            seals: Arc::default(),
            allowed,
        }
    }
}

impl Envelope for Quota {
    const CONTENT_TYPE: &'static str = "application/json";
    const CARRIES_HEADERS: bool = false;

    fn locate(&self, _value: &[u8]) -> Location {
        Location::Bare
    }

    fn headers(&self, _value: &[u8]) -> Option<HeaderMap> {
        Some(HeaderMap::new())
    }

    fn seal(&self, payload: &[u8], _: &HeaderMap, value: &mut Vec<u8>) -> Result<(), SealError> {
        if self.seals.fetch_add(1, Ordering::SeqCst) < self.allowed {
            value.extend_from_slice(payload);
            return Ok(());
        }
        Err(SealError::Encode("the quota is spent".into()))
    }
}

/// A codec of the service's own, which writes CBOR.
#[derive(Debug, Clone, Copy)]
struct HouseCbor;

impl Codec for HouseCbor {
    const CONTENT_TYPE: &'static str = "application/cbor";

    type Frame<'a> = <CborCodec as Codec>::Frame<'a>;

    fn encode<T: Serialize>(&self, value: &T) -> Result<BytesMut, CodecError> {
        CborCodec.encode(value)
    }

    fn decode<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, CodecError> {
        CborCodec.decode(bytes)
    }

    fn frame<'a>(&'a self, payload: &'a [u8]) -> Result<Self::Frame<'a>, CodecError> {
        CborCodec.frame(payload)
    }
}

impl FrameCodec for HouseCbor {}

/// How many deliveries the handler under test has seen.
#[derive(Clone, Default)]
struct Calls(Arc<AtomicUsize>);

impl Calls {
    fn next(&self) -> usize {
        self.0.fetch_add(1, Ordering::SeqCst)
    }
}

macro_rules! app {
    ($broker:expr, |$b:ident| $mount:expr) => {
        RustStream::new(AppInfo::new("own", "0.1.0"))
            .on_startup(|()| async { Ok::<_, std::convert::Infallible>(Calls::default()) })
            .with_broker($broker, |$b| $mount)
    };
}

/// Publishes `ORDER` into `$to`, lets the delays pass and expects `$calls` deliveries on `t`.
macro_rules! delivers {
    ($app:expr, $broker:ty, $to:literal, $calls:literal) => {{
        let tb = TestApp::start($app).await?;
        tb.broker::<$broker>()
            .message(&ORDER)
            .to($to)
            .publish()
            .await?;
        for _ in 0..4 {
            tb.advance(STEP).await?;
        }
        tb.broker::<$broker>()
            .subscriber("t")
            .assert_called($calls)
            .with(&ORDER);
        tb.shutdown().await?;
    }};
}

#[subscriber(RedisStream::new("in").group("feed").block(BLOCK), reply("t"))]
async fn feeder(order: &Order) -> Order {
    Order { id: order.id }
}

/// The handlers of one subscription form, reading `t`.
macro_rules! handlers {
    ($($source:tt)+) => {
        #[subscriber($($source)+)]
        async fn later(order: &Order, ctx: &mut Context<'_, (), Calls>) -> HandlerOutcome {
            let _ = order;
            if ctx.state().next() == 0 {
                return HandlerOutcome::retry_after(Duration::from_millis(100));
            }
            HandlerOutcome::ack()
        }

        #[subscriber($($source)+)]
        async fn always(order: &Order) -> HandlerOutcome {
            let _ = order;
            HandlerOutcome::retry()
        }

        #[subscriber($($source)+)]
        async fn once(order: &Order, ctx: &mut Context<'_, (), Calls>) -> HandlerOutcome {
            let _ = order;
            if ctx.state().next() == 0 {
                return HandlerOutcome::retry();
            }
            HandlerOutcome::ack()
        }

        #[subscriber($($source)+)]
        async fn reader(order: &Order) -> HandlerOutcome {
            let _ = order;
            HandlerOutcome::ack()
        }
    };
}

/// The ways the default publisher writes to the name a subscription reads. The first value is
/// written by a policy that names the subscription's envelope, so that only the copy is under
/// test.
macro_rules! copies {
    ($module:ident, $broker:ty, $make:expr, $policy:ident) => {
        mod $module {
            use super::*;

            macro_rules! fed {
                ($test:ident, $handler:ident, $calls:literal, |$m:ident| $steps:expr) => {
                    #[tokio::test(start_paused = true)]
                    async fn $test() -> Result<(), Failure> {
                        let own = Tenant::new("b");
                        let journal = own.journal();
                        let app = app!($make, |b| {
                            let fed = b
                                .include(feeder)
                                .out_reply(<$policy>::default().envelope(own.clone()));
                            let $m = fed.include($handler.envelope(own.clone()));
                            $steps
                        });
                        delivers!(app, $broker, "in", $calls);
                        journal.assert_all_of("b");
                        Ok(())
                    }
                };
            }

            fed!(a_delayed_copy_comes_back, later, 2, |m| m);
            fed!(every_attempt_of_a_cap_is_read, always, 3, |m| m
                .max_attempts(nonzero!(3u32)));
            fed!(a_dead_letter_into_the_same_name_is_read, once, 2, |m| m
                .dead_letter("t"));

            #[tokio::test(start_paused = true)]
            async fn a_reply_of_another_handler_is_read() -> Result<(), Failure> {
                let own = Tenant::new("b");
                let journal = own.journal();
                let app = app!($make, |b| b
                    .include(feeder)
                    .include(reader.envelope(own.clone())));
                delivers!(app, $broker, "in", 1);
                journal.assert_all_of("b");
                Ok(())
            }

            #[tokio::test(start_paused = true)]
            async fn a_value_the_test_writes_is_read() -> Result<(), Failure> {
                let own = Tenant::new("b");
                let journal = own.journal();
                let app = app!($make, |b| b.include(reader.envelope(own.clone())));
                delivers!(app, $broker, "t", 1);
                journal.assert_all_of("b");
                Ok(())
            }
        }
    };
}

/// The two brokers a service's own envelope differs from: one of another type, one of the same
/// type with another value.
macro_rules! form {
    ($form:ident, $policy:ident, $($source:tt)+) => {
        mod $form {
            use super::*;

            handlers!($($source)+);

            copies!(broker_of_another_type, RedisBroker, RedisBroker::standalone(URL), $policy);
            copies!(
                broker_with_another_value,
                RedisBroker<Tenant>,
                RedisBroker::standalone(URL).envelope(Tenant::new("a")),
                $policy
            );

            /// A subscription that names no envelope reads the broker's value, its fields
            /// included.
            #[tokio::test(start_paused = true)]
            async fn a_subscription_that_names_none_gets_the_brokers_value()
            -> Result<(), Failure> {
                let broker_envelope = Tenant::new("a");
                let journal = broker_envelope.journal();
                let app = app!(
                    RedisBroker::standalone(URL).envelope(broker_envelope),
                    |b| b.include(later)
                );
                delivers!(app, RedisBroker<Tenant>, "t", 2);
                journal.assert_all_of("a");
                Ok(())
            }

            #[tokio::test(start_paused = true)]
            async fn a_copy_through_a_codec_of_the_service_comes_back() -> Result<(), Failure> {
                let app = app!(RedisBroker::standalone(URL), |b| b
                    .include(later.envelope(Framed::new(HouseCbor))));
                delivers!(app, RedisBroker, "t", 2);
                Ok(())
            }

            /// The envelope's own refusal loses the copy: nothing else writes the name.
            #[tokio::test(start_paused = true)]
            async fn a_copy_the_envelope_refuses_is_not_written() -> Result<(), Failure> {
                let quota = Quota::new(1);
                let seals = Arc::clone(&quota.seals);
                let app = app!(RedisBroker::standalone(URL), |b| b
                    .include(later.envelope(quota)));
                delivers!(app, RedisBroker, "t", 1);
                assert_eq!(seals.load(Ordering::SeqCst), 2, "the value and its copy");
                Ok(())
            }
        }
    };
}

form!(
    stream,
    RedisPublish,
    RedisStream::new("t").group("g").block(BLOCK)
);
form!(list, RedisListPublish, RedisList::new("t").block(BLOCK));
form!(channel, RedisPubSubPublish, RedisPubSub::new("t"));

mod pipelined {
    use super::*;

    handlers!(RedisStream::new("t").group("g").block(BLOCK));

    #[tokio::test(start_paused = true)]
    async fn a_delayed_copy_comes_back() -> Result<(), Failure> {
        let own = Tenant::new("b");
        let journal = own.journal();
        let app = app!(RedisBroker::standalone(URL), |b| b
            .include(later.pipeline().envelope(own.clone())));
        delivers!(app, RedisBroker, "t", 2);
        journal.assert_all_of("b");
        Ok(())
    }
}

/// Two groups on one stream. The name holds one envelope value for the default publisher: the
/// one of the subscription that opened first.
mod two_groups {
    use super::*;

    #[subscriber(RedisStream::new("t").group("first").block(BLOCK))]
    async fn first(order: &Order) -> HandlerOutcome {
        let _ = order;
        HandlerOutcome::ack()
    }

    #[subscriber(RedisStream::new("t").group("second").block(BLOCK))]
    async fn second(order: &Order) -> HandlerOutcome {
        let _ = order;
        HandlerOutcome::ack()
    }

    /// Writes one value into `t` and expects both groups to have read one of `tenant`.
    macro_rules! written_as {
        ($app:expr, $broker:ty, $tenant:literal, [$($journal:expr),+]) => {{
            let tb = TestApp::start($app).await?;
            tb.broker::<$broker>()
                .message(&ORDER)
                .to("t")
                .publish()
                .await?;
            tb.settle().await?;
            $($journal.assert_all_of($tenant);)+
            tb.shutdown().await?;
        }};
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_of_two_values_of_one_type_writes() -> Result<(), Failure> {
        let (a, b) = (Tenant::new("a"), Tenant::new("b"));
        let (read_by_a, read_by_b) = (a.journal(), b.journal());
        let app = app!(RedisBroker::standalone(URL), |broker| broker
            .include(first.envelope(a))
            .include(second.envelope(b)));
        written_as!(app, RedisBroker, "a", [read_by_a, read_by_b]);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn an_inherited_value_before_a_named_one_starts_and_writes() -> Result<(), Failure> {
        let (a, b) = (Tenant::new("a"), Tenant::new("b"));
        let (read_by_a, read_by_b) = (a.journal(), b.journal());
        let app = app!(RedisBroker::standalone(URL).envelope(a), |broker| broker
            .include(first)
            .include(second.envelope(b)));
        written_as!(app, RedisBroker<Tenant>, "a", [read_by_a, read_by_b]);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_named_value_before_an_inherited_one_starts_and_writes() -> Result<(), Failure> {
        let (a, b) = (Tenant::new("a"), Tenant::new("b"));
        let (read_by_a, read_by_b) = (a.journal(), b.journal());
        let app = app!(RedisBroker::standalone(URL).envelope(a), |broker| broker
            .include(first.envelope(b))
            .include(second));
        written_as!(app, RedisBroker<Tenant>, "b", [read_by_a, read_by_b]);
        Ok(())
    }

    /// Envelopes of two types on one name are refused, as before.
    #[tokio::test]
    async fn two_types_on_one_name_are_refused() {
        let broker = connected().await;
        let _first = broker
            .subscribe(
                RedisStream::new("jobs")
                    .group("a")
                    .envelope(Tenant::new("a")),
            )
            .await
            .expect("the name is free");
        for refused in [
            broker
                .subscribe(RedisStream::new("jobs").group("b").envelope(Quota::new(0)))
                .await
                .map(drop),
            broker
                .subscribe(RedisStream::new("jobs").group("c"))
                .await
                .map(drop),
        ] {
            let refused = refused.expect_err("another envelope").to_string();
            assert!(refused.contains("Tenant"), "{refused}");
        }
    }
}

/// A dead-letter name another subscription reads, through a value of its own. Only the reader
/// reads the name, so its value writes it, whichever of the two opened first.
mod dead_letter_reader {
    use super::*;

    macro_rules! moved {
        ($module:ident, $($source:tt)+) => {
            mod $module {
                use super::*;

                #[subscriber($($source)+)]
                async fn fails(order: &Order) -> HandlerOutcome {
                    let _ = order;
                    HandlerOutcome::retry()
                }

                moved!(@reader $module);

                #[tokio::test(start_paused = true)]
                async fn a_named_value_before_the_reader() -> Result<(), Failure> {
                    let reader = Tenant::new("b");
                    let journal = reader.journal();
                    let app = app!(RedisBroker::standalone(URL), |b| b
                        .include(fails.envelope(Tenant::new("a")))
                        .dead_letter("t")
                        .include(dead.envelope(reader)));
                    delivers!(app, RedisBroker, "in", 1);
                    journal.assert_all_of("b");
                    Ok(())
                }

                #[tokio::test(start_paused = true)]
                async fn an_inherited_value_before_the_reader() -> Result<(), Failure> {
                    let reader = Tenant::new("b");
                    let journal = reader.journal();
                    let app = app!(
                        RedisBroker::standalone(URL).envelope(Tenant::new("a")),
                        |b| b
                            .include(fails)
                            .dead_letter("t")
                            .include(dead.envelope(reader))
                    );
                    delivers!(app, RedisBroker<Tenant>, "in", 1);
                    journal.assert_all_of("b");
                    Ok(())
                }

                #[tokio::test(start_paused = true)]
                async fn the_reader_before_a_named_value() -> Result<(), Failure> {
                    let reader = Tenant::new("b");
                    let journal = reader.journal();
                    let app = app!(RedisBroker::standalone(URL), |b| b
                        .include(dead.envelope(reader))
                        .include(fails.envelope(Tenant::new("a")))
                        .dead_letter("t"));
                    delivers!(app, RedisBroker, "in", 1);
                    journal.assert_all_of("b");
                    Ok(())
                }
            }
        };
        (@reader stream) => { moved!(@dead RedisStream::new("t").group("g").block(BLOCK)); };
        (@reader list) => { moved!(@dead RedisList::new("t").block(BLOCK)); };
        (@reader channel) => { moved!(@dead RedisPubSub::new("t")); };
        (@dead $($source:tt)+) => {
            #[subscriber($($source)+)]
            async fn dead(order: &Order) -> HandlerOutcome {
                let _ = order;
                HandlerOutcome::ack()
            }
        };
    }

    moved!(stream, RedisStream::new("in").group("g").block(BLOCK));
    moved!(list, RedisList::new("in").block(BLOCK));
    moved!(channel, RedisPubSub::new("in"));
}

/// The same copies against a server: one of each form, on a broker of another envelope.
mod on_redis {
    use fred::prelude::*;

    use super::*;
    use crate::live;

    macro_rules! round_trip {
        ($test:ident, $($source:tt)+) => {
            #[subscriber($($source)+)]
            async fn $test(order: &Order, ctx: &mut Context<'_, (), Calls>) -> HandlerOutcome {
                let _ = order;
                if ctx.state().next() == 0 {
                    return HandlerOutcome::retry_after(Duration::from_millis(100));
                }
                HandlerOutcome::ack()
            }
        };
    }

    round_trip!(
        on_a_stream,
        RedisStream::new("own.stream").group("g").block(BLOCK)
    );
    round_trip!(on_a_list, RedisList::new("own.list").block(BLOCK));
    round_trip!(on_a_channel, RedisPubSub::new("own.channel"));

    macro_rules! live_copy {
        ($test:ident, $handler:ident, $name:literal) => {
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $test() -> Result<(), Failure> {
                let Some(url) = live::url("REDIS_TEST_URL") else {
                    return Ok(());
                };
                let client = Builder::from_config(Config::from_url(&url)?).build()?;
                client.init().await?;
                let _: i64 = client.del($name).await?;
                client.quit().await?;

                let own = Tenant::new("b");
                let journal = own.journal();
                let app = app!(RedisBroker::standalone(url), |b| b
                    .include($handler.envelope(own.clone())));
                let tb = TestApp::start_live(app).await?;
                tb.broker::<RedisBroker>()
                    .message(&ORDER)
                    .to($name)
                    .publish()
                    .await?;
                for _ in 0..4 {
                    tb.advance(STEP).await?;
                }
                tb.broker::<RedisBroker>()
                    .subscriber($name)
                    .assert_called(2)
                    .with(&ORDER);
                journal.assert_all_of("b");
                tb.shutdown().await?;
                Ok(())
            }
        };
    }

    live_copy!(live_a_stream_copy_comes_back, on_a_stream, "own.stream");
    live_copy!(live_a_list_copy_comes_back, on_a_list, "own.list");
    live_copy!(live_a_channel_copy_comes_back, on_a_channel, "own.channel");
}

async fn connected() -> ConnectedRedisBroker {
    RedisBroker::standalone(URL)
        .connect_in_process()
        .await
        .expect("the in-process broker connects")
}

/// A subscription given up while its connection opens reads nothing, so it leaves its name free
/// for a subscription of another form.
#[tokio::test]
async fn a_list_that_does_not_open_leaves_its_name_free() -> Result<(), Failure> {
    let broker = connected().await;
    {
        let mut opening = pin!(broker.subscribe_list(RedisList::new("jobs")));
        assert!(
            futures::poll!(opening.as_mut()).is_pending(),
            "the connection of the subscription is still opening"
        );
    }

    broker
        .subscribe(RedisStream::new("jobs").group("g"))
        .await?;
    Ok(())
}

#[tokio::test]
async fn the_publisher_answers_for_the_envelope_and_reports_its_refusal() -> Result<(), Failure> {
    let broker = connected().await;
    let publisher = broker.default_publisher();
    let _subscriber = broker
        .subscribe(RedisStream::new("jobs").group("g").envelope(Quota::new(0)))
        .await?;

    assert!(!publisher.carries_headers("jobs"));
    assert!(publisher.carries_headers("other"));
    let refused = publisher
        .message(&Raw(b"body".to_vec()))
        .to("jobs")
        .publish()
        .await
        .expect_err("the envelope refuses")
        .to_string();
    for words in ["jobs", "the quota is spent"] {
        assert!(refused.contains(words), "no {words:?} in: {refused}");
    }
    Ok(())
}

/// A name only a pattern subscription reads: a test's value is in that subscription's envelope.
mod pattern {
    use ruststream_fred::RedisPubSubPattern;

    use super::*;

    #[subscriber(RedisPubSubPattern::new("t.*"))]
    async fn matched(order: &Order) -> HandlerOutcome {
        let _ = order;
        HandlerOutcome::ack()
    }

    #[tokio::test(start_paused = true)]
    async fn a_value_the_test_writes_is_read() -> Result<(), Failure> {
        let own = Tenant::new("b");
        let journal = own.journal();
        let app = app!(RedisBroker::standalone(URL), |b| b
            .include(matched.envelope(own.clone()))
            .out_retry(RedisPubSubPublish::default().envelope(own))
            .to("t.retry"));
        let tb = TestApp::start(app).await?;
        tb.broker::<RedisBroker>()
            .message(&ORDER)
            .to("t.eu")
            .publish()
            .await?;
        tb.settle().await?;
        journal.assert_all_of("b");
        tb.broker::<RedisBroker>()
            .subscriber("t.*")
            .assert_called(1)
            .with(&ORDER);
        tb.broker::<RedisBroker>()
            .published::<Order>("t.eu")
            .assert_called_once()
            .with(&ORDER);
        tb.shutdown().await?;
        Ok(())
    }
}
