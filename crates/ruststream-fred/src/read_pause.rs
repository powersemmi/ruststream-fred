//! The wait before the next read of a subscription whose reads fail.
//!
//! The runtime polls a subscription again as soon as it yields a failure, so a server that refuses
//! every read, or is away, would be asked as fast as it answers. Every read of a stream or list
//! subscription goes through a [`ReadPause`]: a failed one delays the next, each time twice as long
//! up to a ceiling, and a read that works, an empty one included, ends the delay. A Pub/Sub
//! subscription reads nothing: the server sends it what there is.

use std::time::Duration;

use tokio::time::Instant;
use tracing::{info, warn};

use crate::connection::Connection;
use crate::error::RedisError;

/// The wait after the first failed read.
pub(crate) const FIRST_WAIT: Duration = Duration::from_millis(100);

/// The longest wait between two reads, and so the longest a subscription takes to notice that
/// they work again.
pub(crate) const LONGEST_WAIT: Duration = Duration::from_secs(5);

/// What a subscription keeps between its reads. Nothing while they work.
#[derive(Default)]
pub(crate) struct ReadPause(Option<Box<Failing>>);

/// A run of failed reads.
struct Failing {
    /// When the next read may go out. A deadline, not a duration, so a `next()` that is dropped
    /// and called again waits only for what is left.
    until: Instant,
    wait: Duration,
    /// The failure last yielded to the caller.
    reported: String,
    reads: u64,
}

impl ReadPause {
    /// Waits out what the last failed read left, or until the shutdown.
    pub(crate) async fn wait(&self, connection: &Connection) {
        if let Some(failing) = &self.0 {
            // Boxed to keep the timer out of the future of every read that works.
            Box::pin(connection.sleep_until_or_closed(failing.until)).await;
        }
    }

    /// Takes the outcome of a read and returns what the subscription yields for it.
    ///
    /// The first failure is yielded, and so is one unlike the last yielded. A repeat becomes an
    /// empty read: the caller reads again, after the wait.
    pub(crate) fn note<T>(
        &mut self,
        subscription: &str,
        read: Result<T, RedisError>,
    ) -> Result<T, RedisError>
    where
        T: Default,
    {
        match read {
            Ok(value) => {
                if let Some(failing) = self.0.take() {
                    info!(
                        subscription,
                        failed_reads = failing.reads,
                        "reads work again"
                    );
                }
                Ok(value)
            }
            // The shutdown is the subscription's end, not a read to try again.
            Err(RedisError::ShutDown) => Err(RedisError::ShutDown),
            Err(error) => self.failed(subscription, error).map(|()| T::default()),
        }
    }

    /// Puts off the next read, and returns `error` when it is news.
    #[cold]
    fn failed(&mut self, subscription: &str, error: RedisError) -> Result<(), RedisError> {
        let text = error.to_string();
        let now = Instant::now();
        let Some(failing) = &mut self.0 else {
            self.0 = Some(Box::new(Failing {
                until: now + FIRST_WAIT,
                wait: FIRST_WAIT,
                reported: text,
                reads: 1,
            }));
            warn!(
                subscription,
                %error,
                "reads are failing; trying again, less often the longer they fail"
            );
            return Err(error);
        };
        failing.wait = LONGEST_WAIT.min(failing.wait * 2);
        failing.until = now + failing.wait;
        failing.reads += 1;
        if failing.reported == text {
            return Ok(());
        }
        failing.reported = text;
        warn!(subscription, %error, "reads are failing with another error");
        Err(error)
    }
}

#[cfg(all(test, feature = "testing"))]
mod tests {
    use std::num::NonZeroUsize;
    use std::pin::pin;
    use std::time::Duration;

    use fred::interfaces::{KeysInterface, StreamsInterface};
    use futures::StreamExt;
    use ruststream::testing::InProcess;
    use ruststream::{BatchStream, BatchSubscriber, ConnectedBroker, Subscriber};
    use tokio::time::{Instant, timeout, timeout_at};

    use crate::broker::{ConnectedRedisBroker, RedisBroker};
    use crate::captured_log::Log;
    use crate::error::RedisError;
    use crate::list::RedisList;
    use crate::stream::RedisStream;

    const MANY: usize = 1000;

    /// The reads that fit ten seconds of failure: at 0, 0.1, 0.3, 0.7, 1.5, 3.1 and 6.3 seconds.
    const READS_IN_TEN_SECONDS: usize = 7;

    async fn connected() -> ConnectedRedisBroker {
        RedisBroker::standalone("redis://127.0.0.1:6379")
            .connect_in_process()
            .await
            .expect("connect")
    }

    /// Makes `key` a value no read of a stream or a list can be answered on, and has `command`
    /// refused from now on.
    async fn break_reads(broker: &ConnectedRedisBroker, key: &str, command: &'static str) {
        let pool = broker.pool_handle().expect("live pool");
        let _: () = pool.del(key).await.expect("del");
        let _: () = pool
            .set(key, "not a queue", None, None, false)
            .await
            .expect("set");
        broker.in_process("refuse").refuse(command, MANY);
    }

    fn reads(broker: &ConnectedRedisBroker, command: &str) -> usize {
        MANY - broker.in_process("refusals").refusals_left(command)
    }

    /// Polls `items` for ten seconds and returns how many failures it yielded.
    async fn ten_seconds_of<S, M>(items: S) -> usize
    where
        S: futures::Stream<Item = Result<M, RedisError>>,
    {
        let mut items = pin!(items);
        let end = Instant::now() + Duration::from_secs(10);
        let mut failures = 0;
        // Bounded, so that a subscription that never waits ends the test instead of hanging it.
        while failures < MANY {
            match timeout_at(end, items.next()).await {
                Ok(Some(Err(_))) => failures += 1,
                Ok(_) => panic!("nothing can be delivered"),
                Err(_) => break,
            }
        }
        failures
    }

    macro_rules! each_form {
        ($($name:ident: $command:literal, $open:ident($source:expr);)*) => {$(
            #[tokio::test(start_paused = true)]
            async fn $name() {
                let broker = connected().await;
                let mut subscription = broker.$open($source).await.expect("subscribe");
                break_reads(&broker, "jobs", $command).await;
                assert_eq!(ten_seconds_of(subscription.stream()).await, 1, "one report");
                assert_eq!(reads(&broker, $command), READS_IN_TEN_SECONDS);
            }
        )*};
    }

    each_form! {
        a_failing_fresh_stream_waits: "XREADGROUP",
            subscribe(RedisStream::new("jobs").group("workers"));
        a_failing_claiming_stream_waits: "XREADGROUP",
            subscribe(RedisStream::claiming("jobs", Duration::from_secs(30)).group("workers"));
        a_failing_reclaim_waits: "XAUTOCLAIM",
            subscribe(RedisStream::reclaim("jobs", Duration::from_secs(30)).group("workers"));
        a_failing_simple_list_waits: "BRPOP", subscribe_list(RedisList::new("jobs"));
        a_failing_reliable_list_waits: "BLMOVE",
            subscribe_list(RedisList::new("jobs").reliable());
    }

    /// The failures a batch subscription yields, as the items of a stream.
    fn fills<B, E, Slot>(batches: B) -> impl futures::Stream<Item = Result<(), E>>
    where
        B: BatchStream<Slot, Error = E>,
        Slot: Default,
    {
        let mut batches = Box::pin(batches);
        let mut slot = Slot::default();
        futures::stream::poll_fn(move |cx| batches.as_mut().poll_fill(cx, &mut slot))
    }

    macro_rules! each_batch_form {
        ($($name:ident: $command:literal, $open:ident($source:expr);)*) => {$(
            #[tokio::test(start_paused = true)]
            async fn $name() {
                let broker = connected().await;
                let mut subscription = broker.$open($source).await.expect("subscribe");
                break_reads(&broker, "jobs", $command).await;
                let size = NonZeroUsize::new(4).expect("non-zero");
                assert_eq!(ten_seconds_of(fills(subscription.batches(size))).await, 1);
                assert_eq!(reads(&broker, $command), READS_IN_TEN_SECONDS);
            }
        )*};
    }

    each_batch_form! {
        a_failing_batch_read_of_a_stream_waits: "XREADGROUP",
            subscribe(RedisStream::new("jobs").group("workers"));
        a_failing_batch_read_of_a_list_waits: "BLMOVE",
            subscribe_list(RedisList::new("jobs").reliable());
    }

    /// A stream dropped mid-pause, as a `select!` drops one, does not start the pause over.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_stream_keeps_the_pause() {
        let broker = connected().await;
        let mut subscription = broker
            .subscribe(RedisStream::new("jobs").group("workers"))
            .await
            .expect("subscribe");
        break_reads(&broker, "jobs", "XREADGROUP").await;
        assert!(matches!(
            pin!(subscription.stream()).next().await,
            Some(Err(_))
        ));
        // Ten seconds in steps of 47 ms, none of which ends where a pause does: a stream dropped
        // on that very tick would drop a read already sent.
        for _ in 0..212 {
            let next = timeout(Duration::from_millis(47), async {
                pin!(subscription.stream()).next().await.is_some()
            });
            assert!(next.await.is_err());
        }
        assert_eq!(reads(&broker, "XREADGROUP"), READS_IN_TEN_SECONDS);
    }

    #[tokio::test(start_paused = true)]
    async fn the_pause_stops_growing_at_five_seconds() {
        let broker = connected().await;
        let mut subscription = broker
            .subscribe(RedisStream::new("jobs").group("workers"))
            .await
            .expect("subscribe");
        break_reads(&broker, "jobs", "XREADGROUP").await;
        let mut items = pin!(subscription.stream());
        assert!(matches!(items.next().await, Some(Err(_))));
        assert!(timeout(Duration::from_mins(1), items.next()).await.is_err());
        // The seven reads of the first ten seconds, then one every five from 11.3 to 56.3.
        assert_eq!(reads(&broker, "XREADGROUP"), READS_IN_TEN_SECONDS + 10);
    }

    #[tokio::test(start_paused = true)]
    async fn the_log_says_when_reads_fail_and_when_they_work_again_and_the_pause_starts_over() {
        let log = Log::default();
        let _logging = log.capture();
        let broker = connected().await;
        let mut subscription = broker
            .subscribe(RedisStream::new("jobs").group("workers"))
            .await
            .expect("subscribe");
        let pool = broker.pool_handle().expect("live pool");
        let entry = vec![("_payload", "1")];
        let _: String = pool
            .xadd("jobs", false, None, "*", entry.clone())
            .await
            .expect("xadd");
        broker.in_process("refuse").refuse("XREADGROUP", MANY);
        let mut items = pin!(subscription.stream());
        assert!(matches!(items.next().await, Some(Err(_))));
        assert!(
            timeout(Duration::from_secs(10), items.next())
                .await
                .is_err()
        );
        let logged = log.lines();
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert!(
            logged[0].starts_with("WARN") && logged[0].contains("subscription=\"jobs\""),
            "{logged:?}"
        );

        // A read that works ends the streak.
        broker.in_process("accept").accept_all();
        assert!(matches!(items.next().await, Some(Ok(_))));
        let logged = log.lines();
        assert_eq!(logged.len(), 2, "{logged:?}");
        assert!(
            logged[1].starts_with("INFO")
                && logged[1].contains("work again")
                && logged[1].contains("subscription=\"jobs\""),
            "{logged:?}"
        );

        // The next failure is reported at once, and its pause is the first one again.
        let _: String = pool
            .xadd("jobs", false, None, "*", entry)
            .await
            .expect("xadd");
        broker.in_process("refuse").refuse("XREADGROUP", MANY);
        let failed_at = Instant::now();
        // The entry the first read prefetched is gone, so this one reads.
        assert!(matches!(items.next().await, Some(Err(_))));
        assert_eq!(failed_at.elapsed(), Duration::ZERO);
        assert!(
            timeout(Duration::from_millis(150), items.next())
                .await
                .is_err()
        );
        assert_eq!(reads(&broker, "XREADGROUP"), 2);
    }

    /// An error unlike the one reported is news, so it is reported too.
    #[tokio::test(start_paused = true)]
    async fn a_different_failure_is_reported() {
        let broker = connected().await;
        let mut subscription = broker
            .subscribe(RedisStream::new("jobs").group("workers"))
            .await
            .expect("subscribe");
        break_reads(&broker, "jobs", "XREADGROUP").await;
        let mut items = pin!(subscription.stream());
        let refused = items.next().await.expect("an item");
        // The refusals stop, and the key of the wrong type answers for itself.
        broker.in_process("accept").accept_all();
        let wrong_type = timeout(Duration::from_secs(10), items.next())
            .await
            .expect("the other failure is yielded")
            .expect("an item");
        let (Err(refused), Err(wrong_type)) = (refused, wrong_type) else {
            panic!("both reads fail");
        };
        assert_ne!(refused.to_string(), wrong_type.to_string());
    }

    #[tokio::test(start_paused = true)]
    async fn a_shutdown_ends_the_pause() {
        let broker = connected().await;
        let mut subscription = broker
            .subscribe(RedisStream::new("jobs").group("workers"))
            .await
            .expect("subscribe");
        break_reads(&broker, "jobs", "XREADGROUP").await;
        let mut items = pin!(subscription.stream());
        assert!(matches!(items.next().await, Some(Err(_))));
        let started = Instant::now();
        let (item, ()) = tokio::join!(items.next(), async {
            // Inside the pause that runs from 1.5 to 3.1 seconds.
            tokio::time::sleep(Duration::from_secs(2)).await;
            broker.shutdown().await.expect("shutdown");
        });
        assert!(matches!(item, Some(Err(RedisError::ShutDown))));
        assert_eq!(started.elapsed(), Duration::from_secs(2));
    }
}
