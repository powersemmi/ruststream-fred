//! The cases Redis itself decides, against a live server.

use super::*;

pub(super) async fn clear(url: &str, keys: &[&str]) -> Result<(), Failure> {
    let client = Builder::from_config(Config::from_url(url)?).build()?;
    client.init().await?;
    let _: i64 = client.del(keys.to_vec()).await?;
    client.quit().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_claiming_on_noop_moves_the_payload_to_the_dead_letter() -> Result<(), Failure> {
    let Some(url) = live::url("REDIS_84_TEST_URL") else {
        return Ok(());
    };
    clear(&url, &["noop.claiming", "noop.claiming.dead"]).await?;
    let app = app!(noop(&url), |b| b
        .include(claiming_never)
        .max_attempts(nonzero!(3u32))
        .dead_letter("noop.claiming.dead")
        .include(claiming_dead));
    let tb = TestApp::start_live(app).await?;
    run_claiming::<NoOp, _>(&tb).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .subscriber("noop.claiming.dead")
        .assert_called_once();
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_reclaim_on_noop_moves_the_payload_to_the_dead_letter() -> Result<(), Failure> {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    clear(&url, &["noop.seed", "noop.reclaim", "noop.reclaim.dead"]).await?;
    let app = app!(noop(&url), |b| b
        .include(seed)
        .include(reclaim_never)
        .max_attempts(nonzero!(3u32))
        .dead_letter("noop.reclaim.dead")
        .include(reclaim_dead));
    let tb = TestApp::start_live(app).await?;
    run_reclaim::<NoOp, _>(&tb).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .subscriber("noop.reclaim.dead")
        .assert_called_once();
    tb.shutdown().await?;
    Ok(())
}

#[subscriber(RedisStream::reclaim("noop.unheld", IDLE).group("g").block(BLOCK))]
async fn unheld(order: &Order, ctx: &mut Context<'_, (), Counts>) -> HandlerOutcome {
    let _ = order;
    let count = ctx.headers().get_str("redis-delivery-count");
    ctx.state().push(count.unwrap_or_default());
    HandlerOutcome::retry()
}

#[subscriber(RedisStream::reclaim("noop.unheld.window", IDLE).group("g").block(BLOCK))]
async fn unheld_windowed(order: &Order, ctx: &mut Context<'_, (), Counts>) -> HandlerOutcome {
    let _ = order;
    let count = ctx.headers().get_str("redis-delivery-count");
    ctx.state().push(count.unwrap_or_default());
    HandlerOutcome::retry()
}

#[subscriber(RedisStream::reclaim("noop.unheld.later", IDLE).group("g").block(BLOCK))]
async fn unheld_later(order: &Order, ctx: &mut Context<'_, (), Counts>) -> HandlerOutcome {
    let _ = order;
    let count = ctx.headers().get_str("redis-delivery-count");
    ctx.state().push(count.unwrap_or_default());
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(RedisStream::reclaim("noop.unheld.later.window", IDLE).group("g").block(BLOCK))]
async fn unheld_later_windowed(order: &Order, ctx: &mut Context<'_, (), Counts>) -> HandlerOutcome {
    let _ = order;
    let count = ctx.headers().get_str("redis-delivery-count");
    ctx.state().push(count.unwrap_or_default());
    HandlerOutcome::retry_after(DELAY)
}

/// The count each delivery reported.
#[derive(Clone, Default)]
struct Counts(Arc<Mutex<Vec<String>>>);

impl Counts {
    fn push(&self, count: &str) {
        self.0.lock().expect("counts").push(count.to_owned());
    }
}

/// A user who may not renew: a retry on `reclaim` is a copy, which an envelope without headers
/// cannot write, so none is tried. The entry stays pending, Redis goes on counting, and the cap
/// acts on its count. The warning at the start says so, and no settle is reported as failed.
macro_rules! unheld_cap {
    ($test:ident, $handler:expr, $key:literal, $dead:literal, $user:literal) => {
        // The log is captured on the test's own thread, so the service runs there.
        #[tokio::test]
        async fn $test() -> Result<(), Failure> {
            let Some(url) = live::url("REDIS_TEST_URL") else {
                return Ok(());
            };
            with_user(&url, $user, &["-xclaim"], async |_, admin| {
                let log = Log::of("ruststream");
                let _capture = log.capture();
                let pool = admin.pool_handle().expect("pool");
                let _: i64 = pool.del(vec![$key, $dead]).await.expect("del");
                abandon(admin, $key).await;
                let counts = Counts::default();
                let state = counts.clone();
                let broker = RedisBroker::standalone(&url)
                    .credentials($user, password())
                    .envelope(NoOp);
                let app = RustStream::new(AppInfo::new("noop", "0.1.0"))
                    .on_startup(move |()| async move { Ok::<_, std::convert::Infallible>(state) })
                    .with_broker(broker, |b| {
                        b.include($handler)
                            .max_attempts(nonzero!(3u32))
                            .dead_letter($dead)
                    })
                    .logger(TracingLogger);
                let tb = TestApp::start_live(app).await.expect("start");
                tb.advance(IDLE * 4 + SLACK).await.expect("advance");
                tb.shutdown().await.expect("shutdown");
                assert_eq!(*counts.0.lock().expect("counts"), ["2", "3"]);
                let dead: u64 = pool.xlen($dead).await.expect("xlen");
                let kept: u64 = pool.xlen($key).await.expect("xlen");
                assert_eq!((kept, pending(admin, $key).await, dead), (1, 0, 1));
                let lines = log.lines();
                let unheld: Vec<_> = lines
                    .iter()
                    .filter(|line| line.contains("a retry on this subscription holds nothing"))
                    .collect();
                assert_eq!(unheld.len(), 1, "{lines:#?}");
                assert!(
                    !lines.iter().any(|line| line.contains("ack / nack failed")),
                    "{lines:#?}"
                );
                assert!(unheld[0].contains("stays pending"), "{unheld:?}");
            })
            .await
            .map_err(|err| err.to_string())?;
            Ok(())
        }
    };
}

unheld_cap!(
    live_reclaim_on_noop_without_the_right_to_renew_still_caps,
    unheld,
    "noop.unheld",
    "noop.unheld.dead",
    "noop-no-xclaim"
);
unheld_cap!(
    live_a_windowed_reclaim_on_noop_without_the_right_to_renew_still_caps,
    unheld_windowed.pipeline(),
    "noop.unheld.window",
    "noop.unheld.window.dead",
    "noop-no-xclaim-window"
);

unheld_cap!(
    live_a_delayed_reclaim_on_noop_without_the_right_to_renew_still_caps,
    unheld_later,
    "noop.unheld.later",
    "noop.unheld.later.dead",
    "noop-no-xclaim-later"
);
unheld_cap!(
    live_a_delayed_windowed_reclaim_on_noop_without_the_right_to_renew_still_caps,
    unheld_later_windowed.pipeline(),
    "noop.unheld.later.window",
    "noop.unheld.later.window.dead",
    "noop-no-xclaim-later-window"
);

/// Appends an entry and leaves it pending on a consumer that is gone.
async fn abandon(admin: &ConnectedRedisBroker, key: &str) {
    let pool = admin.pool_handle().expect("pool");
    let group = CustomCommand::new_static("XGROUP", ClusterHash::FirstKey, false);
    let args = vec!["CREATE", key, "g", "$", "MKSTREAM"];
    let _: Value = pool.custom(group, args).await.expect("group");
    let _: String = pool
        .xadd(key, false, None::<()>, "*", ("_payload", "{\"id\":1}"))
        .await
        .expect("seed");
    let read = CustomCommand::new_static("XREADGROUP", ClusterHash::FirstKey, false);
    let args = vec!["GROUP", "g", "gone", "COUNT", "1", "STREAMS", key, ">"];
    let _: Value = pool.custom(read, args).await.expect("read");
}

/// How many entries of `key` are pending in the group.
async fn pending(admin: &ConnectedRedisBroker, key: &str) -> usize {
    let command = CustomCommand::new_static("XPENDING", ClusterHash::FirstKey, false);
    let rows: Vec<Value> = admin
        .pool_handle()
        .expect("pool")
        .custom(command, vec![key, "g", "-", "+", "10"])
        .await
        .expect("xpending");
    rows.len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_a_delay_queue_brings_a_noop_message_back() -> Result<(), Failure> {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return Ok(());
    };
    clear(&url, &["noop.delayed", "noop.delayed.queue"]).await?;
    let tb = TestApp::start_live(app!(noop(&url), |b| b.include(delayed_later))).await?;
    tb.broker::<RedisBroker<NoOp>>()
        .message(&Order { id: 1 })
        .to("noop.delayed")
        .publish()
        .await?;
    tb.advance(DELAY + SLACK).await?;
    let called = tb
        .broker::<RedisBroker<NoOp>>()
        .subscriber("noop.delayed")
        .received_raw()
        .len();
    assert!(called >= 2, "the message did not come back: {called}");
    tb.shutdown().await?;
    Ok(())
}
