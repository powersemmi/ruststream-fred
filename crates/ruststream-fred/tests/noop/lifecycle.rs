//! The lifecycle contract on each form this envelope opens, and with it the promise of headers:
//! a subscription that reads `NoOp` says it reads none, one that reads the broker's envelope
//! delivers them.

// A method path does not satisfy the higher-ranked closure the suite asks for.
#![allow(clippy::redundant_closure_for_method_calls)]

use super::*;
use ruststream::conformance::harness::{self, InProcessBroker};
use ruststream_fred::pipeline::OpensWindow;

/// Room for the lifecycle's burst, which is more than `fred` buffers by default.
const BURST: std::num::NonZeroUsize = nonzero!(64usize);

fn stream(key: &str) -> RedisStream {
    RedisStream::new(key).group("conformance").block(BLOCK)
}

fn list(key: &str) -> RedisList {
    RedisList::new(key).block(BLOCK)
}

fn reliable(key: &str) -> RedisList {
    RedisList::new(key).reliable().block(BLOCK)
}

fn channel(name: &str) -> RedisPubSub {
    RedisPubSub::new(name).buffer(BURST)
}

fn pattern(name: &str) -> RedisPubSubPattern {
    RedisPubSubPattern::new(name).buffer(BURST)
}

macro_rules! lifecycle {
    ($in_process:ident, $live:ident, $broker:expr, $source:expr, $publisher:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $in_process() {
            Box::pin(harness::lifecycle(
                || InProcessBroker::new($broker(URL)),
                $source,
                $publisher,
            ))
            .await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $live() {
            let Some(url) = live::url("REDIS_TEST_URL") else {
                return;
            };
            Box::pin(harness::lifecycle(
                move || $broker(&url),
                $source,
                $publisher,
            ))
            .await;
        }
    };
}

fn bare_broker(url: &str) -> RedisBroker<NoOp> {
    noop(url).default_group("conformance")
}

fn framed_broker(url: &str) -> RedisBroker {
    RedisBroker::standalone(url).default_group("conformance")
}

lifecycle!(
    in_process_noop_stream,
    live_noop_stream,
    bare_broker,
    stream,
    |connected| connected.publisher()
);
lifecycle!(
    in_process_noop_list,
    live_noop_list,
    bare_broker,
    list,
    |connected| connected.list_publisher(RedisListPublish::new())
);
lifecycle!(
    in_process_noop_reliable_list,
    live_noop_reliable_list,
    bare_broker,
    reliable,
    |connected| connected.list_publisher(RedisListPublish::new())
);
lifecycle!(
    in_process_noop_pubsub,
    live_noop_pubsub,
    bare_broker,
    channel,
    |connected| connected.pubsub_publisher(RedisPubSubPublish::new())
);
lifecycle!(
    in_process_noop_pattern,
    live_noop_pattern,
    bare_broker,
    pattern,
    |connected| connected.pubsub_publisher(RedisPubSubPublish::new())
);
lifecycle!(
    in_process_noop_stream_window,
    live_noop_stream_window,
    bare_broker,
    |key| stream(key).open_window(),
    |connected| connected.publisher()
);
lifecycle!(
    in_process_noop_list_window,
    live_noop_list_window,
    bare_broker,
    |key| reliable(key).open_window(),
    |connected| connected.list_publisher(RedisListPublish::new())
);
lifecycle!(
    in_process_noop_pubsub_window,
    live_noop_pubsub_window,
    bare_broker,
    |name| channel(name).open_window(),
    |connected| connected.pubsub_publisher(RedisPubSubPublish::new())
);
lifecycle!(
    in_process_noop_pattern_window,
    live_noop_pattern_window,
    bare_broker,
    |name| pattern(name).open_window(),
    |connected| connected.pubsub_publisher(RedisPubSubPublish::new())
);

// On the broker's own envelope, the forms the crate's conformance tests leave to these.
lifecycle!(
    in_process_framed_plain_list,
    live_framed_plain_list,
    framed_broker,
    list,
    |connected| connected.list_publisher(RedisListPublish::new())
);
lifecycle!(
    in_process_framed_stream_window,
    live_framed_stream_window,
    framed_broker,
    |key| stream(key).open_window(),
    |connected| connected.publisher()
);
lifecycle!(
    in_process_framed_list_window,
    live_framed_list_window,
    framed_broker,
    |key| reliable(key).open_window(),
    |connected| connected.list_publisher(RedisListPublish::new())
);
lifecycle!(
    in_process_framed_pubsub_window,
    live_framed_pubsub_window,
    framed_broker,
    |name| channel(name).open_window(),
    |connected| connected.pubsub_publisher(RedisPubSubPublish::new())
);
lifecycle!(
    in_process_framed_pattern_window,
    live_framed_pattern_window,
    framed_broker,
    |name| pattern(name).open_window(),
    |connected| connected.pubsub_publisher(RedisPubSubPublish::new())
);
