//! Retries without a cap, and what a retry copy keeps.

use super::*;

macro_rules! starts_without_a_cap {
    ($test:ident, $handler:ident, $name:literal) => {
        #[tokio::test(start_paused = true)]
        async fn $test() -> Result<(), Failure> {
            let tb = TestApp::start(app!(noop(URL), |b| b.include($handler))).await?;
            tb.broker::<RedisBroker<NoOp>>()
                .message(&Order { id: 1 })
                .to($name)
                .publish()
                .await?;
            tb.broker::<RedisBroker<NoOp>>()
                .subscriber($name)
                .assert_called_once()
                .settled(HandlerOutcome::ack());
            tb.shutdown().await?;
            Ok(())
        }
    };
}

starts_without_a_cap!(a_noop_group_stream_starts, stream_ack, "noop.stream");
starts_without_a_cap!(a_noop_list_starts, list_ack, "noop.list");
starts_without_a_cap!(a_noop_reliable_list_starts, reliable_ack, "noop.reliable");
starts_without_a_cap!(noop_pubsub_starts, pubsub_ack, "noop.pubsub");

macro_rules! later {
    ($handler:ident, $($source:tt)+) => {
        #[subscriber($($source)+)]
        async fn $handler(order: &Order) -> HandlerOutcome {
            let _ = order;
            HandlerOutcome::retry_after(DELAY)
        }
    };
}

later!(
    stream_later,
    RedisStream::new("noop.stream").group("g").block(BLOCK)
);
later!(list_later, RedisList::new("noop.list").block(BLOCK));
later!(
    reliable_later,
    RedisList::new("noop.reliable").reliable().block(BLOCK)
);
later!(pubsub_later, RedisPubSub::new("noop.pubsub"));

/// The delayed copy the framework publishes reaches the handler again through a payload alone.
macro_rules! retry_after_comes_back {
    ($test:ident, $handler:ident, $name:literal) => {
        #[tokio::test(start_paused = true)]
        async fn $test() -> Result<(), Failure> {
            let tb = TestApp::start(app!(noop(URL), |b| b.include($handler))).await?;
            tb.broker::<RedisBroker<NoOp>>()
                .message(&Order { id: 1 })
                .to($name)
                .publish()
                .await?;
            tb.advance(DELAY).await?;
            tb.broker::<RedisBroker<NoOp>>()
                .subscriber($name)
                .assert_called(2)
                .with(&Order { id: 1 });
            tb.shutdown().await?;
            Ok(())
        }
    };
}

retry_after_comes_back!(
    retry_after_comes_back_on_a_noop_group_stream,
    stream_later,
    "noop.stream"
);
retry_after_comes_back!(
    retry_after_comes_back_on_a_noop_list,
    list_later,
    "noop.list"
);
retry_after_comes_back!(
    retry_after_comes_back_on_a_noop_reliable_list,
    reliable_later,
    "noop.reliable"
);
retry_after_comes_back!(
    retry_after_comes_back_on_noop_pubsub,
    pubsub_later,
    "noop.pubsub"
);

macro_rules! once_more {
    ($handler:ident, $($source:tt)+) => {
        #[subscriber($($source)+)]
        async fn $handler(order: &Order, ctx: &mut Context<'_, (), Calls>) -> HandlerOutcome {
            let _ = order;
            if ctx.state().next() == 0 {
                HandlerOutcome::retry()
            } else {
                HandlerOutcome::ack()
            }
        }
    };
}

once_more!(
    stream_once_more,
    RedisStream::new("noop.stream").group("g").block(BLOCK)
);
once_more!(
    reliable_once_more,
    RedisList::new("noop.reliable").reliable().block(BLOCK)
);

macro_rules! retry_comes_back {
    ($test:ident, $handler:ident, $name:literal) => {
        #[tokio::test(start_paused = true)]
        async fn $test() -> Result<(), Failure> {
            let tb = TestApp::start(app!(noop(URL), |b| b.include($handler))).await?;
            tb.broker::<RedisBroker<NoOp>>()
                .message(&Order { id: 1 })
                .to($name)
                .publish()
                .await?;
            tb.broker::<RedisBroker<NoOp>>()
                .subscriber($name)
                .assert_called(2);
            tb.shutdown().await?;
            Ok(())
        }
    };
}

retry_comes_back!(
    retry_comes_back_on_a_noop_group_stream,
    stream_once_more,
    "noop.stream"
);
retry_comes_back!(
    retry_comes_back_on_a_noop_reliable_list,
    reliable_once_more,
    "noop.reliable"
);

#[tokio::test(start_paused = true)]
async fn a_delay_queue_brings_a_noop_message_back() -> Result<(), Failure> {
    let tb = TestApp::start(app!(noop(URL), |b| b.include(delayed_later))).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .message(&Order { id: 1 })
        .to("noop.delayed")
        .publish()
        .await?;
    tb.advance(DELAY + SLACK).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .subscriber("noop.delayed")
        .assert_called(2)
        .with(&Order { id: 1 });
    tb.shutdown().await?;
    Ok(())
}

/// A retry copy leaves without the headers the layer wrote, and the core says so.
#[tokio::test(start_paused = true)]
async fn a_retry_copy_under_a_header_layer_arrives_without_its_headers() -> Result<(), Failure> {
    let log = Log::of("ruststream::dispatch");
    let _capture = log.capture();
    let app = layered!(noop(URL), |b| b.include(advised)).logger(TracingLogger);
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .message(&Order { id: 1 })
        .to("noop.advised")
        .publish()
        .await?;
    tb.advance(DELAY).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .subscriber("noop.advised")
        .assert_called(2)
        .with(&Order { id: 1 });
    let lines = log.lines().join("\n");
    assert!(
        lines.contains("without the headers a publish layer left on it"),
        "{lines}"
    );
    tb.shutdown().await?;
    Ok(())
}

/// A publisher that writes headers, named for the retry copies of a subscription that reads
/// `NoOp`: the service starts, and the copy arrives as a whole frame in place of the payload.
#[tokio::test(start_paused = true)]
async fn a_retry_publisher_with_headers_hands_a_noop_subscription_the_whole_frame()
-> Result<(), Failure> {
    let app = app!(noop(URL), |b| b
        .include(advised)
        .out_retry(RedisListPublish::new().envelope(FastStream)));
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .message(&Order { id: 1 })
        .to("noop.advised")
        .publish()
        .await?;
    tb.advance(DELAY).await?;
    let received = tb
        .broker::<RedisBroker<NoOp>>()
        .subscriber("noop.advised")
        .received_raw();
    let [first, copy] = &received[..] else {
        panic!("two deliveries expected: {received:?}");
    };
    assert_eq!(&first[..], br#"{"id":1}"#);
    // The copy is the frame: longer than the order, which it carries inside.
    assert!(
        copy.len() > first.len(),
        "the copy is the payload alone: {copy:?}"
    );
    tb.shutdown().await?;
    Ok(())
}

/// A publisher of each form that writes no headers says so, and a retry copy through it leaves
/// without the count header it could not write.
macro_rules! copy_through {
    ($test:ident, $handler:ident, [$($source:tt)*], $name:literal, $policy:expr) => {
        #[subscriber($($source)*)]
        async fn $handler(_order: &Order, ctx: &mut Context<'_, (), Calls>) -> HandlerOutcome {
            if ctx.state().next() == 0 {
                HandlerOutcome::retry_after(DELAY)
            } else {
                HandlerOutcome::ack()
            }
        }

        #[tokio::test(start_paused = true)]
        async fn $test() -> Result<(), Failure> {
            let app = app!(noop(URL), |b| b.include($handler).out_retry($policy));
            let tb = TestApp::start(app).await?;
            tb.broker::<RedisBroker<NoOp>>()
                .message(&Order { id: 1 })
                .to($name)
                .publish()
                .await?;
            tb.advance(DELAY).await?;
            tb.broker::<RedisBroker<NoOp>>()
                .subscriber($name)
                .assert_called(2)
                .with(&Order { id: 1 });
            tb.shutdown().await?;
            Ok(())
        }
    };
}

copy_through!(
    a_retry_copy_through_a_noop_list_publisher_arrives,
    through_list,
    [RedisList::new("noop.through.list").block(BLOCK)],
    "noop.through.list",
    RedisListPublish::new().envelope(NoOp)
);
copy_through!(
    a_retry_copy_through_a_noop_channel_publisher_arrives,
    through_channel,
    [RedisPubSub::new("noop.through.channel")],
    "noop.through.channel",
    RedisPubSubPublish::new().envelope(NoOp)
);
copy_through!(
    a_retry_copy_through_a_noop_stream_publisher_arrives,
    through_stream,
    [RedisStream::new("noop.through.stream")
        .group("g")
        .block(BLOCK)],
    "noop.through.stream",
    <stream::Publish>::default().envelope(NoOp)
);
