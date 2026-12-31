//! What a cap or a dead letter does: Redis counts on claiming and reclaim, a retry header counts
//! where the envelope carries one, and a cap over one is refused where neither does.

use super::*;

macro_rules! counted_cap {
    ($test:ident, $broker:expr, $ty:ty, $handler:ident, $run:ident) => {
        #[tokio::test(start_paused = true)]
        async fn $test() -> Result<(), Failure> {
            let app = app!($broker, |b| b
                .include(seed)
                .include($handler)
                .max_attempts(nonzero!(3u32)));
            let tb = TestApp::start(app).await?;
            $run::<<$ty as Enveloped>::Env, _>(&tb).await?;
            tb.shutdown().await?;
            Ok(())
        }
    };
}

macro_rules! counted_dead_letter {
    ($test:ident, $broker:expr, $ty:ty, $handler:expr, $run:ident, $reader:ident, $dead:literal) => {
        #[tokio::test(start_paused = true)]
        async fn $test() -> Result<(), Failure> {
            let app = app!($broker, |b| b
                .include(seed)
                .include($handler)
                .max_attempts(nonzero!(3u32))
                .dead_letter($dead)
                .include($reader));
            let tb = TestApp::start(app).await?;
            $run::<<$ty as Enveloped>::Env, _>(&tb).await?;
            tb.broker::<$ty>()
                .published::<Order>($dead)
                .assert_called_once();
            tb.broker::<$ty>().subscriber($dead).assert_called_once();
            tb.shutdown().await?;
            Ok(())
        }
    };
}

counted_cap!(
    claiming_on_noop_keeps_its_cap,
    noop(URL),
    RedisBroker<NoOp>,
    claiming_never,
    run_claiming
);
counted_cap!(
    claiming_on_the_default_envelope_keeps_its_cap,
    RedisBroker::standalone(URL),
    RedisBroker,
    claiming_never,
    run_claiming
);
counted_cap!(
    reclaim_on_noop_keeps_its_cap,
    noop(URL),
    RedisBroker<NoOp>,
    reclaim_never,
    run_reclaim
);
counted_cap!(
    reclaim_on_the_default_envelope_keeps_its_cap,
    RedisBroker::standalone(URL),
    RedisBroker,
    reclaim_never,
    run_reclaim
);
counted_dead_letter!(
    claiming_on_noop_moves_the_payload_to_the_dead_letter,
    noop(URL),
    RedisBroker<NoOp>,
    claiming_never,
    run_claiming,
    claiming_dead,
    "noop.claiming.dead"
);
counted_dead_letter!(
    claiming_on_the_default_envelope_moves_to_the_dead_letter,
    RedisBroker::standalone(URL),
    RedisBroker,
    claiming_never,
    run_claiming,
    claiming_dead,
    "noop.claiming.dead"
);
counted_dead_letter!(
    reclaim_on_noop_moves_the_payload_to_the_dead_letter,
    noop(URL),
    RedisBroker<NoOp>,
    reclaim_never,
    run_reclaim,
    reclaim_dead,
    "noop.reclaim.dead"
);
counted_dead_letter!(
    reclaim_on_the_default_envelope_moves_to_the_dead_letter,
    RedisBroker::standalone(URL),
    RedisBroker,
    reclaim_never,
    run_reclaim,
    reclaim_dead,
    "noop.reclaim.dead"
);
counted_dead_letter!(
    a_windowed_claiming_on_noop_keeps_its_cap_and_dead_letter,
    noop(URL),
    RedisBroker<NoOp>,
    claiming_never.pipeline(),
    run_claiming,
    claiming_dead,
    "noop.claiming.dead"
);

counted_dead_letter!(
    a_windowed_claiming_on_the_default_envelope_keeps_its_cap_and_dead_letter,
    RedisBroker::standalone(URL),
    RedisBroker,
    claiming_never.pipeline(),
    run_claiming,
    claiming_dead,
    "noop.claiming.dead"
);

/// A subscription that reads the payload alone is shown the way out of its own: no publisher of
/// the retry copies is one.
pub(super) fn assert_payload_alone(text: &str) {
    for word in ["reads the payload alone", "an envelope with headers"] {
        assert!(text.contains(word), "no {word:?} in: {text}");
    }
    assert!(!text.contains(".out_retry"), "{text}");
}

macro_rules! refused_without_a_count {
    ($test:ident, $handler:ident, $name:literal, [$($word:literal),+]) => {
        #[tokio::test(start_paused = true)]
        async fn $test() {
            let capped = app!(noop(URL), |b| b.include($handler).max_attempts(nonzero!(3u32)));
            let text = refusal(TestApp::start(capped).await);
            for word in ["nothing counts the attempts", $name, $($word),+] {
                assert!(text.contains(word), "no {word:?} in: {text}");
            }
            assert_payload_alone(&text);
        }
    };
}

refused_without_a_count!(
    a_cap_on_a_noop_group_stream_is_refused,
    stream_ack,
    "noop.stream",
    ["RedisStream::new", "claiming", "reclaim"]
);
refused_without_a_count!(
    a_cap_on_a_noop_list_is_refused,
    list_ack,
    "noop.list",
    ["list element"]
);
refused_without_a_count!(
    a_cap_on_a_noop_reliable_list_is_refused,
    reliable_ack,
    "noop.reliable",
    ["list element"]
);
refused_without_a_count!(
    a_cap_on_noop_pubsub_is_refused,
    pubsub_ack,
    "noop.pubsub",
    ["Pub/Sub message"]
);

/// A pattern names its retry destination at the mount site, so it is mounted apart.
#[subscriber(RedisPubSubPattern::new("noop.pattern.*"))]
async fn pattern_ack(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[tokio::test(start_paused = true)]
async fn a_cap_on_a_noop_pattern_is_refused() {
    let app = app!(noop(URL), |b| b
        .include(pattern_ack)
        .max_attempts(nonzero!(3u32))
        .out_retry(RedisPubSubPublish::new().envelope(NoOp))
        .to("noop.pattern.retry"));
    assert_payload_alone(&refusal(TestApp::start(app).await));
}

// A window counts where its subscription counts.
macro_rules! a_window_is_refused_without_a_count {
    ($test:ident, $handler:ident) => {
        #[tokio::test(start_paused = true)]
        async fn $test() {
            let app = app!(noop(URL), |b| b
                .include($handler.pipeline())
                .max_attempts(nonzero!(3u32)));
            assert_payload_alone(&refusal(TestApp::start(app).await));
        }
    };
}

a_window_is_refused_without_a_count!(a_cap_on_a_noop_stream_window_is_refused, stream_ack);
a_window_is_refused_without_a_count!(a_cap_on_a_noop_list_window_is_refused, list_ack);
a_window_is_refused_without_a_count!(a_cap_on_a_noop_pubsub_window_is_refused, pubsub_ack);

#[tokio::test(start_paused = true)]
async fn a_cap_on_a_noop_pattern_window_is_refused() {
    let app = app!(noop(URL), |b| b
        .include(pattern_ack.pipeline())
        .max_attempts(nonzero!(3u32))
        .out_retry(RedisPubSubPublish::new().envelope(NoOp))
        .to("noop.pattern.retry"));
    assert_payload_alone(&refusal(TestApp::start(app).await));
}

#[tokio::test(start_paused = true)]
async fn a_cap_on_a_claiming_window_starts() -> Result<(), Failure> {
    let app = app!(noop(URL), |b| b
        .include(claiming_never.pipeline())
        .max_attempts(nonzero!(3u32)));
    TestApp::start(app).await?.shutdown().await?;
    Ok(())
}

macro_rules! refused_with_a_publisher_without_headers {
    ($test:ident, $handler:ident, $mode:literal, $policy:expr $(, $to:literal)?) => {
        #[tokio::test(start_paused = true)]
        async fn $test() {
            let app = app!(RedisBroker::standalone(URL), |b| b
                .include($handler)
                .max_attempts(nonzero!(3u32))
                .out_retry($policy)
                $(.to($to))?);
            let text = refusal(TestApp::start(app).await);
            for word in [
                "nothing counts the attempts",
                $mode,
                "a publisher that writes headers with `.out_retry(policy)`",
            ] {
                assert!(text.contains(word), "no {word:?} in: {text}");
            }
            assert!(!text.contains("reads the payload alone"), "{text}");
        }
    };
}

refused_with_a_publisher_without_headers!(
    a_new_stream_with_headers_names_the_publisher,
    stream_ack,
    "`RedisStream::new`",
    <stream::Publish>::default().envelope(NoOp)
);
refused_with_a_publisher_without_headers!(
    a_list_with_headers_names_the_publisher,
    list_ack,
    "list element",
    RedisListPublish::new().envelope(NoOp)
);
refused_with_a_publisher_without_headers!(
    a_channel_with_headers_names_the_publisher,
    pubsub_ack,
    "Pub/Sub message",
    RedisPubSubPublish::new().envelope(NoOp)
);
refused_with_a_publisher_without_headers!(
    a_pattern_with_headers_names_the_publisher,
    pattern_ack,
    "Pub/Sub message",
    RedisPubSubPublish::new().envelope(NoOp),
    "noop.pattern.retry"
);

/// An envelope of a service that says nothing of headers, so it carries them.
#[derive(Debug, Clone, Copy, Default)]
struct Headed(FastStream);

impl Envelope for Headed {
    const CONTENT_TYPE: &'static str = "application/octet-stream";

    fn locate(&self, value: &[u8]) -> Location {
        self.0.locate(value)
    }

    fn headers(&self, value: &[u8]) -> Option<HeaderMap> {
        self.0.headers(value)
    }

    fn seal(
        &self,
        payload: &[u8],
        headers: &HeaderMap,
        value: &mut Vec<u8>,
    ) -> Result<(), SealError> {
        self.0.seal(payload, headers, value)
    }
}

/// An envelope of a service that says it carries no headers.
#[derive(Debug, Clone, Copy, Default)]
struct Headless(NoOp);

impl Envelope for Headless {
    const CONTENT_TYPE: &'static str = "application/octet-stream";
    const CARRIES_HEADERS: bool = false;

    fn locate(&self, value: &[u8]) -> Location {
        self.0.locate(value)
    }

    fn headers(&self, value: &[u8]) -> Option<HeaderMap> {
        self.0.headers(value)
    }

    fn seal(
        &self,
        payload: &[u8],
        headers: &HeaderMap,
        value: &mut Vec<u8>,
    ) -> Result<(), SealError> {
        self.0.seal(payload, headers, value)
    }
}

ruststream::register_testable_broker!(RedisBroker<Headed>);
ruststream::register_testable_broker!(RedisBroker<Headless>);

#[subscriber(RedisList::new("noop.own").block(BLOCK))]
async fn own_never(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry()
}

#[tokio::test(start_paused = true)]
async fn an_envelope_that_says_nothing_counts_in_a_header() -> Result<(), Failure> {
    let broker = RedisBroker::standalone(URL).envelope(Headed::default());
    let app = app!(broker, |b| b
        .include(own_never)
        .max_attempts(nonzero!(3u32)));
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker<Headed>>()
        .message(&Order { id: 1 })
        .to("noop.own")
        .publish()
        .await?;
    tb.broker::<RedisBroker<Headed>>()
        .subscriber("noop.own")
        .assert_called(3);
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_envelope_that_carries_no_headers_refuses_a_cap() {
    let broker = RedisBroker::standalone(URL).envelope(Headless::default());
    let app = app!(broker, |b| b
        .include(own_never)
        .max_attempts(nonzero!(3u32)));
    let text = refusal(TestApp::start(app).await);
    for word in [
        "nothing counts the attempts",
        "noop.own",
        "reads the payload alone",
    ] {
        assert!(text.contains(word), "no {word:?} in: {text}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_delay_queue_counts_on_the_default_envelope() -> Result<(), Failure> {
    let app = app!(RedisBroker::standalone(URL), |b| b
        .include(delayed_later)
        .max_attempts(nonzero!(2u32)));
    let tb = TestApp::start(app).await?;
    tb.broker::<RedisBroker>()
        .message(&Order { id: 1 })
        .to("noop.delayed")
        .publish()
        .await?;
    for _ in 0..4 {
        tb.advance(DELAY + SLACK).await?;
    }
    tb.broker::<RedisBroker>()
        .subscriber("noop.delayed")
        .assert_called(2);
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_cap_over_a_noop_delay_queue_is_refused() {
    let app = app!(noop(URL), |b| b
        .include(delayed_later)
        .max_attempts(nonzero!(2u32)));
    let text = refusal(TestApp::start(app).await);
    assert!(text.contains("nothing counts the attempts"), "{text}");
}
