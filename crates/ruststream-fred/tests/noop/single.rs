//! One attempt needs no count: `max_attempts(1)`, a lone `dead_letter(..)` and both start and act
//! on a subscription that reads the payload alone. A cap over one does not, whatever publisher the
//! retry copies are named.

use super::*;
use ruststream_fred::envelope::RustStream as OwnFrame;

macro_rules! one_attempt {
    (
        $module:ident, $name:literal, $to:literal, $dead:literal,
        [$($source:tt)+], [$($window:tt)*], [$($retry:tt)*]
    ) => {
        mod $module {
            use super::*;

            #[subscriber($($source)+)]
            async fn again(order: &Order) -> HandlerOutcome {
                let _ = order;
                HandlerOutcome::retry()
            }

            #[subscriber($($source)+)]
            async fn later(order: &Order) -> HandlerOutcome {
                let _ = order;
                HandlerOutcome::retry_after(DELAY)
            }

            /// Publishes one order, waits out any copy, and finds it handed over once.
            async fn once<S>(tb: &TestApp<S>) -> Result<(), Failure>
            where
                S: Send + Sync + 'static,
            {
                tb.broker::<RedisBroker<NoOp>>()
                    .message(&Order { id: 1 })
                    .to($to)
                    .publish()
                    .await?;
                tb.advance(DELAY + SLACK).await?;
                tb.broker::<RedisBroker<NoOp>>()
                    .subscriber($name)
                    .assert_called_once();
                Ok(())
            }

            fn arrived<S>(tb: &TestApp<S>)
            where
                S: Send + Sync + 'static,
            {
                tb.broker::<RedisBroker<NoOp>>()
                    .published::<Order>($dead)
                    .assert_called_once()
                    .with(&Order { id: 1 });
            }

            #[tokio::test(start_paused = true)]
            async fn one_attempt_drops() -> Result<(), Failure> {
                let app = app!(noop(URL), |b| b
                    .include(again $($window)*)
                    .max_attempts(nonzero!(1u32))
                    $($retry)*);
                let tb = TestApp::start(app).await?;
                once(&tb).await?;
                tb.shutdown().await?;
                Ok(())
            }

            #[tokio::test(start_paused = true)]
            async fn one_attempt_drops_later() -> Result<(), Failure> {
                let app = app!(noop(URL), |b| b
                    .include(later $($window)*)
                    .max_attempts(nonzero!(1u32))
                    $($retry)*);
                let tb = TestApp::start(app).await?;
                once(&tb).await?;
                tb.shutdown().await?;
                Ok(())
            }

            #[tokio::test(start_paused = true)]
            async fn a_lone_dead_letter_arrives() -> Result<(), Failure> {
                let app = app!(noop(URL), |b| b
                    .include(again $($window)*)
                    .dead_letter($dead)
                    $($retry)*);
                let tb = TestApp::start(app).await?;
                once(&tb).await?;
                arrived(&tb);
                tb.shutdown().await?;
                Ok(())
            }

            #[tokio::test(start_paused = true)]
            async fn a_lone_dead_letter_arrives_later() -> Result<(), Failure> {
                let app = app!(noop(URL), |b| b
                    .include(later $($window)*)
                    .dead_letter($dead)
                    $($retry)*);
                let tb = TestApp::start(app).await?;
                once(&tb).await?;
                arrived(&tb);
                tb.shutdown().await?;
                Ok(())
            }

            #[tokio::test(start_paused = true)]
            async fn one_attempt_with_a_dead_letter_arrives() -> Result<(), Failure> {
                let app = app!(noop(URL), |b| b
                    .include(again $($window)*)
                    .max_attempts(nonzero!(1u32))
                    .dead_letter($dead)
                    $($retry)*);
                let tb = TestApp::start(app).await?;
                once(&tb).await?;
                arrived(&tb);
                tb.shutdown().await?;
                Ok(())
            }

            #[tokio::test(start_paused = true)]
            async fn one_attempt_with_a_dead_letter_arrives_later() -> Result<(), Failure> {
                let app = app!(noop(URL), |b| b
                    .include(later $($window)*)
                    .max_attempts(nonzero!(1u32))
                    .dead_letter($dead)
                    $($retry)*);
                let tb = TestApp::start(app).await?;
                once(&tb).await?;
                arrived(&tb);
                tb.shutdown().await?;
                Ok(())
            }

            #[tokio::test(start_paused = true)]
            async fn three_attempts_are_refused() {
                let app = app!(noop(URL), |b| b
                    .include(again $($window)*)
                    .max_attempts(nonzero!(3u32))
                    $($retry)*);
                let text = refusal(TestApp::start(app).await);
                assert!(text.contains("nothing counts the attempts"), "{text}");
                assert_payload_alone(&text);
            }
        }
    };
}

/// A cap of three over a publisher that writes headers: the copy carries a count this subscription
/// never reads back.
macro_rules! framed_copies_are_refused {
    ($test:ident, [$($source:tt)+], [$($window:tt)*], $policy:expr $(, $to:literal)?) => {
        #[tokio::test(start_paused = true)]
        async fn $test() {
            #[subscriber($($source)+)]
            async fn framed(order: &Order) -> HandlerOutcome {
                let _ = order;
                HandlerOutcome::retry()
            }

            let app = app!(noop(URL), |b| b
                .include(framed $($window)*)
                .max_attempts(nonzero!(3u32))
                .out_retry($policy)
                $(.to($to))?);
            let text = refusal(TestApp::start(app).await);
            assert!(text.contains("nothing counts the attempts"), "{text}");
            assert_payload_alone(&text);
        }
    };
}

use super::count::assert_payload_alone;

one_attempt!(
    group_stream,
    "noop.one.stream",
    "noop.one.stream",
    "noop.one.stream.dead",
    [RedisStream::new("noop.one.stream").group("g").block(BLOCK)],
    [],
    []
);
one_attempt!(
    list,
    "noop.one.list",
    "noop.one.list",
    "noop.one.list.dead",
    [RedisList::new("noop.one.list").block(BLOCK)],
    [],
    []
);
one_attempt!(
    reliable,
    "noop.one.reliable",
    "noop.one.reliable",
    "noop.one.reliable.dead",
    [RedisList::new("noop.one.reliable").reliable().block(BLOCK)],
    [],
    []
);
one_attempt!(
    pubsub,
    "noop.one.pubsub",
    "noop.one.pubsub",
    "noop.one.pubsub.dead",
    [RedisPubSub::new("noop.one.pubsub")],
    [],
    []
);
one_attempt!(
    pattern,
    "noop.one.pattern.*",
    "noop.one.pattern.a",
    "noop.one.dead.pattern",
    [RedisPubSubPattern::new("noop.one.pattern.*")],
    [],
    [.out_retry(RedisPubSubPublish::new().envelope(NoOp)).to("noop.one.retry")]
);
one_attempt!(
    stream_window,
    "noop.one.stream.window",
    "noop.one.stream.window",
    "noop.one.stream.window.dead",
    [RedisStream::new("noop.one.stream.window").group("g").block(BLOCK)],
    [.pipeline()],
    []
);
one_attempt!(
    list_window,
    "noop.one.list.window",
    "noop.one.list.window",
    "noop.one.list.window.dead",
    [RedisList::new("noop.one.list.window").reliable().block(BLOCK)],
    [.pipeline()],
    []
);
one_attempt!(
    pubsub_window,
    "noop.one.pubsub.window",
    "noop.one.pubsub.window",
    "noop.one.pubsub.window.dead",
    [RedisPubSub::new("noop.one.pubsub.window")],
    [.pipeline()],
    []
);
one_attempt!(
    pattern_window,
    "noop.one.window.*",
    "noop.one.window.a",
    "noop.one.dead.window",
    [RedisPubSubPattern::new("noop.one.window.*")],
    [.pipeline()],
    [.out_retry(RedisPubSubPublish::new().envelope(NoOp)).to("noop.one.retry")]
);

framed_copies_are_refused!(
    a_framed_copy_of_a_stream_is_refused,
    [RedisStream::new("noop.framed").group("g").block(BLOCK)],
    [],
    <stream::Publish>::default().envelope(OwnFrame)
);
framed_copies_are_refused!(
    a_framed_copy_of_a_list_is_refused,
    [RedisList::new("noop.framed").block(BLOCK)],
    [],
    RedisListPublish::new().envelope(OwnFrame)
);
framed_copies_are_refused!(
    a_framed_copy_of_a_reliable_list_is_refused,
    [RedisList::new("noop.framed").reliable().block(BLOCK)],
    [],
    RedisListPublish::new().envelope(OwnFrame)
);
framed_copies_are_refused!(
    a_framed_copy_of_a_channel_is_refused,
    [RedisPubSub::new("noop.framed")],
    [],
    RedisPubSubPublish::new().envelope(OwnFrame)
);
framed_copies_are_refused!(
    a_framed_copy_of_a_pattern_is_refused,
    [RedisPubSubPattern::new("noop.framed.*")],
    [],
    RedisPubSubPublish::new().envelope(OwnFrame),
    "noop.framed.retry"
);
framed_copies_are_refused!(
    a_framed_copy_of_a_stream_window_is_refused,
    [RedisStream::new("noop.framed").group("g").block(BLOCK)],
    [.pipeline()],
    <stream::Publish>::default().envelope(OwnFrame)
);
framed_copies_are_refused!(
    a_framed_copy_of_a_list_window_is_refused,
    [RedisList::new("noop.framed").reliable().block(BLOCK)],
    [.pipeline()],
    RedisListPublish::new().envelope(OwnFrame)
);
framed_copies_are_refused!(
    a_framed_copy_of_a_channel_window_is_refused,
    [RedisPubSub::new("noop.framed")],
    [.pipeline()],
    RedisPubSubPublish::new().envelope(OwnFrame)
);
framed_copies_are_refused!(
    a_framed_copy_of_a_pattern_window_is_refused,
    [RedisPubSubPattern::new("noop.framed.*")],
    [.pipeline()],
    RedisPubSubPublish::new().envelope(OwnFrame),
    "noop.framed.retry"
);

#[subscriber("noop.bare")]
async fn bare(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry()
}

fn bare_noop() -> RedisBroker<NoOp> {
    noop(URL).default_group("g")
}

#[tokio::test(start_paused = true)]
async fn a_bare_name_with_one_attempt_drops() -> Result<(), Failure> {
    let app = app!(bare_noop(), |b| b
        .include(bare)
        .max_attempts(nonzero!(1u32)));
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .message(&Order { id: 1 })
        .to("noop.bare")
        .publish()
        .await?;
    tb.broker::<RedisBroker<NoOp>>()
        .subscriber("noop.bare")
        .assert_called_once();
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_bare_name_with_a_lone_dead_letter_arrives() -> Result<(), Failure> {
    let app = app!(bare_noop(), |b| b
        .include(bare)
        .dead_letter("noop.bare.dead"));
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .message(&Order { id: 1 })
        .to("noop.bare")
        .publish()
        .await?;
    tb.broker::<RedisBroker<NoOp>>()
        .subscriber("noop.bare")
        .assert_called_once();
    tb.broker::<RedisBroker<NoOp>>()
        .published::<Order>("noop.bare.dead")
        .assert_called_once()
        .with(&Order { id: 1 });
    tb.shutdown().await?;
    Ok(())
}

/// A bare name has no reason of its own, so the core gives its own for a payload read alone.
fn assert_bare_refusal(text: &str) {
    for word in ["reads the payload alone", "a format with headers"] {
        assert!(text.contains(word), "no {word:?} in: {text}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_cap_on_a_bare_name_is_refused() {
    let app = app!(bare_noop(), |b| b
        .include(bare)
        .max_attempts(nonzero!(3u32)));
    assert_bare_refusal(&refusal(TestApp::start(app).await));
}

#[tokio::test(start_paused = true)]
async fn a_framed_copy_of_a_bare_name_is_refused() {
    let app = app!(bare_noop(), |b| b
        .include(bare)
        .max_attempts(nonzero!(3u32))
        .out_retry(<stream::Publish>::default().envelope(OwnFrame)));
    assert_bare_refusal(&refusal(TestApp::start(app).await));
}

#[subscriber(
    RedisStream::new("noop.one.delayed")
        .group("g")
        .block(BLOCK)
        .delayed_retry(delay_queue())
)]
async fn delayed_again(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

// The delay queue holds the message itself, so a `retry_after` under a lone dead letter goes back
// through it, uncounted (core #985 changes it).
#[tokio::test(start_paused = true)]
async fn a_lone_dead_letter_leaves_a_delay_queue_holding_the_message() -> Result<(), Failure> {
    let app = app!(noop(URL), |b| b
        .include(delayed_again)
        .dead_letter("noop.one.delayed.dead"));
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .message(&Order { id: 1 })
        .to("noop.one.delayed")
        .publish()
        .await?;
    for _ in 0..3 {
        tb.advance(DELAY + SLACK).await?;
    }
    let called = tb
        .broker::<RedisBroker<NoOp>>()
        .subscriber("noop.one.delayed")
        .received_raw()
        .len();
    assert!(called > 2, "the message did not come back: {called}");
    tb.broker::<RedisBroker<NoOp>>()
        .published::<Order>("noop.one.delayed.dead")
        .assert_not_called();
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn one_attempt_ends_a_delay_queue_message_at_its_first_failure() -> Result<(), Failure> {
    let app = app!(noop(URL), |b| b
        .include(delayed_again)
        .max_attempts(nonzero!(1u32))
        .dead_letter("noop.one.delayed.dead"));
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .message(&Order { id: 1 })
        .to("noop.one.delayed")
        .publish()
        .await?;
    for _ in 0..3 {
        tb.advance(DELAY + SLACK).await?;
    }
    tb.broker::<RedisBroker<NoOp>>()
        .subscriber("noop.one.delayed")
        .assert_called_once();
    tb.broker::<RedisBroker<NoOp>>()
        .published::<Order>("noop.one.delayed.dead")
        .assert_called_once()
        .with(&Order { id: 1 });
    tb.shutdown().await?;
    Ok(())
}

// A subscription in the broker's own envelope that reads the dead letter of another one.
#[subscriber(RedisList::new("noop.one.read").block(BLOCK))]
async fn read_source(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry()
}

#[subscriber(RedisList::new("noop.one.read.dead").block(BLOCK))]
async fn read_dead(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[tokio::test(start_paused = true)]
async fn a_dead_letter_read_in_the_broker_envelope() {
    let app = app!(noop(URL), |b| b
        .include(read_source)
        .dead_letter("noop.one.read.dead")
        .include(read_dead));
    match TestApp::start(app).await {
        Ok(tb) => {
            tb.broker::<RedisBroker<NoOp>>()
                .message(&Order { id: 1 })
                .to("noop.one.read")
                .publish()
                .await
                .expect("publish");
            tb.broker::<RedisBroker<NoOp>>()
                .subscriber("noop.one.read.dead")
                .assert_called_once()
                .with(&Order { id: 1 });
            tb.shutdown().await.expect("shutdown");
        }
        Err(err) => panic!("refused: {err}"),
    }
}
