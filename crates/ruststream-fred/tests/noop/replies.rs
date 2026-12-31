//! Replies, publish layers and headers.

use super::*;

#[subscriber(RedisList::new("noop.in").block(BLOCK), reply("noop.out"))]
async fn answer(order: &Order) -> Order {
    Order { id: order.id }
}

#[subscriber(RedisList::new("noop.enveloped.in").block(BLOCK), reply("noop.enveloped.out"))]
async fn answer_enveloped(order: &Order) -> Order {
    Order { id: order.id }
}

/// A layer belongs to the router of the handlers whose replies carry headers.
#[tokio::test(start_paused = true)]
async fn a_layer_on_a_router_stamps_the_enveloped_replies_alone() -> Result<(), Failure> {
    let app = RustStream::new(AppInfo::new("noop", "0.1.0")).with_broker(
        RedisBroker::standalone(URL),
        |b| {
            let stamped = Router::new().publish_layer(Stamp);
            b.include_router(
                stamped
                    .include(answer_enveloped)
                    .out_reply(RedisListPublish::new())
                    .build(),
            )
            .include(answer.envelope(NoOp))
            .out_reply(RedisListPublish::new().envelope(NoOp))
        },
    );
    let tb = TestApp::start(app).await?;
    let redis = tb.broker::<RedisBroker>();
    redis
        .message(&Order { id: 1 })
        .to("noop.in")
        .publish()
        .await?;
    redis
        .message(&Order { id: 2 })
        .to("noop.enveloped.in")
        .publish()
        .await?;
    redis
        .published::<Order>("noop.out")
        .assert_called_once()
        .with(&Order { id: 1 });
    redis
        .published::<Order>("noop.enveloped.out")
        .assert_called_once()
        .with(&Order { id: 2 })
        .with_header("stamp", "1");
    tb.shutdown().await?;
    Ok(())
}

/// A layer on the app does not stop a service with a subscription that reads `NoOp`.
#[tokio::test(start_paused = true)]
async fn a_common_layer_over_a_noop_subscription_starts() -> Result<(), Failure> {
    let app = layered!(noop(URL), |b| b.include(list_ack));
    TestApp::start(app).await?.shutdown().await?;
    Ok(())
}

/// A reply through `NoOp` under the layer is refused at the send, with the policy named too.
#[tokio::test(start_paused = true)]
async fn a_named_noop_reply_under_a_header_layer_is_refused_at_the_send() -> Result<(), Failure> {
    let log = Log::of("ruststream::dispatch");
    let _capture = log.capture();
    let app = layered!(RedisBroker::standalone(URL), |b| b
        .include(answer.envelope(NoOp))
        .out_reply(RedisListPublish::new().envelope(NoOp)))
    .logger(TracingLogger);
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker>()
        .message(&Order { id: 1 })
        .to("noop.in")
        .publish()
        .await?;
    tb.broker::<RedisBroker>()
        .subscriber("noop.in")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.broker::<RedisBroker>()
        .published::<Order>("noop.out")
        .assert_not_called();
    let lines = log.lines().join("\n");
    assert!(
        lines.contains("the envelope carries no headers, and the message has the header `stamp`"),
        "{lines}"
    );
    tb.shutdown().await?;
    Ok(())
}

// --- the way out for a `NoOp` input: a reply's own header comes from a transform on the reply ----

/// Writes the header the reply has to carry.
#[derive(Debug, Clone, Copy)]
struct Signed;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Signed {
    type Destination = Reads;

    fn apply(&self, out: &mut OutMessage<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {
        out.headers_mut().insert("signed", "1");
    }
}

#[subscriber(RedisList::new("noop.way.in").block(BLOCK), reply("noop.way.out"))]
async fn signs(order: &Order) -> Order {
    Order { id: order.id }
}

/// Puts the order back once, so the reply leaves on the second call, from the retry copy.
#[subscriber(RedisList::new("noop.way.in").block(BLOCK), reply("noop.way.out"))]
async fn signs_later(
    order: &Order,
    ctx: &mut Context<'_, (), Calls>,
) -> Result<Order, HandlerOutcome> {
    if ctx.state().next() == 0 {
        return Err(HandlerOutcome::retry_after(DELAY));
    }
    Ok(Order { id: order.id })
}

/// [`signs`] by hand.
struct Signs;

impl Handle<Order, Order, (), (), Calls> for Signs {
    // `Handle::handle` is an `async fn` by contract, and this body awaits nothing.
    #[allow(clippy::unused_async_trait_impl)]
    async fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_, (), Calls>,
    ) -> Result<Order, HandlerOutcome> {
        Ok(Order { id: order.id })
    }
}

/// [`signs_later`] by hand.
struct SignsLater;

impl Handle<Order, Order, (), (), Calls> for SignsLater {
    // `Handle::handle` is an `async fn` by contract, and this body awaits nothing.
    #[allow(clippy::unused_async_trait_impl)]
    async fn handle(
        &self,
        order: &Order,
        _outs: &(),
        ctx: &mut Context<'_, (), Calls>,
    ) -> Result<Order, HandlerOutcome> {
        if ctx.state().next() == 0 {
            return Err(HandlerOutcome::retry_after(DELAY));
        }
        Ok(Order { id: order.id })
    }
}

fn way_in() -> RedisList<NoOp> {
    RedisList::new("noop.way.in").block(BLOCK).envelope(NoOp)
}

/// The app's layer sits on the router of the replies with headers, and the `NoOp` subscription
/// outside it signs its reply itself.
macro_rules! way_out {
    ($test:ident, $signed:expr, $calls:literal) => {
        #[tokio::test(start_paused = true)]
        async fn $test() -> Result<(), Failure> {
            let app = app!(RedisBroker::standalone(URL), |b| {
                let stamped = Router::new().publish_layer(Stamp);
                b.include_router(
                    stamped
                        .include(answer_enveloped)
                        .out_reply(RedisListPublish::new())
                        .build(),
                )
                .include($signed)
                .out_reply(RedisListPublish::new())
                .transform(Signed)
            });
            let tb = TestApp::start(app).await?;
            tb.broker::<RedisBroker>()
                .message(&Order { id: 1 })
                .to("noop.way.in")
                .publish()
                .await?;
            tb.advance(DELAY).await?;
            tb.broker::<RedisBroker>()
                .subscriber("noop.way.in")
                .assert_called($calls)
                .with(&Order { id: 1 });
            tb.broker::<RedisBroker>()
                .published::<Order>("noop.way.out")
                .assert_called_once()
                .with(&Order { id: 1 })
                .with_header("signed", "1");
            tb.shutdown().await?;
            Ok(())
        }
    };
}

way_out!(
    a_transform_signs_the_reply_of_a_noop_subscription,
    signs.envelope(NoOp),
    1
);
way_out!(
    a_transform_signs_the_reply_after_a_noop_retry_copy,
    signs_later.envelope(NoOp),
    2
);
way_out!(
    a_transform_signs_the_reply_by_hand,
    subscriber(way_in(), Signs)
        .reply()
        .to("noop.way.out")
        .build(),
    1
);
way_out!(
    a_transform_signs_the_reply_after_a_retry_copy_by_hand,
    subscriber(way_in(), SignsLater)
        .reply()
        .to("noop.way.out")
        .build(),
    2
);

#[derive(OutSlot)]
#[publishes(Order)]
struct Side;

/// Acknowledges only where the publish with a header of its own was refused.
#[subscriber(RedisList::new("noop.in").block(BLOCK))]
async fn stamps_itself(order: &Order, Out(side): Out<impl Publisher, Side>) -> HandlerOutcome {
    let headers = std::iter::once(("own", "1")).collect::<HeaderMap>();
    let sent = side
        .message(order)
        .to("noop.out")
        .with_headers(headers)
        .publish()
        .await;
    if sent.is_err() {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::drop()
    }
}

#[tokio::test(start_paused = true)]
async fn a_header_the_handler_writes_is_refused() -> Result<(), Failure> {
    let app = app!(noop(URL), |b| b
        .include(stamps_itself)
        .out(Side, RedisListPublish::new())
        .build());
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .message(&Order { id: 1 })
        .to("noop.in")
        .publish()
        .await?;
    tb.broker::<RedisBroker<NoOp>>()
        .subscriber("noop.in")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.broker::<RedisBroker<NoOp>>()
        .published::<Order>("noop.out")
        .assert_not_called();
    tb.shutdown().await?;
    Ok(())
}

// --- the default publisher and a subscription included later ------------------------------------

#[subscriber(RedisList::new("noop.in").block(BLOCK), reply("noop.target"))]
async fn to_target(order: &Order) -> Order {
    Order { id: order.id }
}

#[subscriber(RedisList::new("noop.target").block(BLOCK))]
async fn target(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

/// A reply into the name of a `NoOp` subscription included after the replying one is written in
/// that subscription's envelope.
#[tokio::test(start_paused = true)]
async fn a_reply_reaches_a_noop_subscription_included_later() -> Result<(), Failure> {
    let app = app!(RedisBroker::standalone(URL), |b| b
        .include(to_target.envelope(NoOp))
        .include(target.envelope(NoOp)));
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker>()
        .message(&Order { id: 1 })
        .to("noop.in")
        .publish()
        .await?;
    tb.broker::<RedisBroker>()
        .subscriber("noop.target")
        .assert_called_once()
        .with(&Order { id: 1 });
    tb.shutdown().await?;
    Ok(())
}

/// The reply is refused when it is sent: the input is acknowledged and the logger the app selected
/// is told that the reply was not published.
#[tokio::test(start_paused = true)]
async fn a_header_layer_before_a_later_noop_subscription_fails_at_the_publish()
-> Result<(), Failure> {
    let log = Log::of("ruststream::dispatch");
    let _capture = log.capture();
    let app = app!(RedisBroker::standalone(URL), |b| b
        .include_router(
            Router::new()
                .publish_layer(Stamp)
                .include(to_target)
                .build()
        )
        .include(target.envelope(NoOp)))
    .logger(TracingLogger);
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker>()
        .message(&Order { id: 1 })
        .to("noop.in")
        .publish()
        .await?;
    tb.broker::<RedisBroker>()
        .subscriber("noop.in")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.broker::<RedisBroker>()
        .subscriber("noop.target")
        .assert_not_called();
    let lines = log.lines();
    // The list's own acknowledgement, which it has none of, is warned about after it.
    let refused = lines.first().expect("the publish was reported");
    for word in [
        "WARN",
        "publishing the message failed and is not repeated",
        "subscription=noop.in",
        "destination=noop.target",
        "the envelope carries no headers, and the message has the header `stamp`",
    ] {
        assert!(refused.contains(word), "no {word:?} in: {refused}");
    }
    tb.shutdown().await?;
    Ok(())
}
