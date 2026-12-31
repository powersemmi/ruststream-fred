//! One attempt against a live server: the handler runs once, and the dead letter is read whole by
//! a subscription of its own.

use super::on_redis::clear;
use super::*;

macro_rules! live_one_attempt {
    ($module:ident, $name:literal, $dead:literal, [$($source:tt)+], [$($reader:tt)+]) => {
        mod $module {
            use super::*;

            #[subscriber($($source)+)]
            async fn again(order: &Order) -> HandlerOutcome {
                let _ = order;
                HandlerOutcome::retry()
            }

            #[subscriber($($reader)+)]
            async fn read(order: &Order) -> HandlerOutcome {
                let _ = order;
                HandlerOutcome::ack()
            }

            async fn once<S>(tb: &TestApp<S>) -> Result<(), Failure>
            where
                S: Send + Sync + 'static,
            {
                tb.broker::<RedisBroker<NoOp>>()
                    .message(&Order { id: 1 })
                    .to($name)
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
                let received = tb
                    .broker::<RedisBroker<NoOp>>()
                    .subscriber($dead)
                    .assert_called_once()
                    .received_raw();
                assert_eq!(&received[0][..], br#"{"id":1}"#);
            }

            // One test, so the cases of a form take their turns on its keys.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn live_one_attempt_drops_or_reaches_the_dead_letter() -> Result<(), Failure> {
                let Some(url) = live::url("REDIS_TEST_URL") else {
                    return Ok(());
                };
                clear(&url, &[$name, $dead]).await?;
                let tb = TestApp::start_live(app!(noop(&url), |b| b
                    .include(again)
                    .max_attempts(nonzero!(1u32))))
                .await?;
                once(&tb).await?;
                tb.shutdown().await?;

                clear(&url, &[$name, $dead]).await?;
                let tb = TestApp::start_live(app!(noop(&url), |b| b
                    .include(again)
                    .dead_letter($dead)
                    .include(read)))
                .await?;
                once(&tb).await?;
                arrived(&tb);
                tb.shutdown().await?;

                clear(&url, &[$name, $dead]).await?;
                let tb = TestApp::start_live(app!(noop(&url), |b| b
                    .include(again)
                    .max_attempts(nonzero!(1u32))
                    .dead_letter($dead)
                    .include(read)))
                .await?;
                once(&tb).await?;
                arrived(&tb);
                tb.shutdown().await?;
                Ok(())
            }
        }
    };
}

live_one_attempt!(
    group_stream,
    "noop.live.stream",
    "noop.live.stream.dead",
    [RedisStream::new("noop.live.stream").group("g").block(BLOCK)],
    [RedisStream::new("noop.live.stream.dead")
        .group("g")
        .block(BLOCK)]
);
live_one_attempt!(
    list,
    "noop.live.list",
    "noop.live.list.dead",
    [RedisList::new("noop.live.list").block(BLOCK)],
    [RedisList::new("noop.live.list.dead").block(BLOCK)]
);
live_one_attempt!(
    reliable,
    "noop.live.reliable",
    "noop.live.reliable.dead",
    [RedisList::new("noop.live.reliable").reliable().block(BLOCK)],
    [RedisList::new("noop.live.reliable.dead").block(BLOCK)]
);
live_one_attempt!(
    pubsub,
    "noop.live.pubsub",
    "noop.live.pubsub.dead",
    [RedisPubSub::new("noop.live.pubsub")],
    [RedisPubSub::new("noop.live.pubsub.dead")]
);
