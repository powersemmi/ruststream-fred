//! The claiming read mode, driven through the application harness.
//!
//! `RedisStream::claiming` reads new entries and re-reads the group's stale pending ones in a
//! single `XREADGROUP ... CLAIM`, and every delivery carries the server's own idle time and
//! delivery count. Those two counters are the subject here: a fresh entry reports neither, an
//! entry the handler did not finish comes back once it has been idle long enough with its count
//! raised, and a handler that watches the count stops retrying on its own.
//!
//! The in-process server answers the mode the way Redis does, so these cases are the in-process
//! twins of the live ones in `tests/integration_fred.rs`.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]
#![cfg(feature = "testing")]

use std::time::Duration;

use fred::interfaces::StreamsInterface;
use ruststream::testing::TestApp;
use ruststream_fred::context::{StreamContext, keys};
use ruststream_fred::stream::prelude::*;
use ruststream_fred::{DELIVERY_COUNT_HEADER, IDLE_MS_HEADER};
use serde::{Deserialize, Serialize};

/// The address the service's broker is built with; the in-process mode dials nothing.
const URL: &str = "redis://localhost:6379";

/// How long an entry has to sit in the pending entries list before the subscription claims it
/// back. Well above any handler runtime, as the mode requires.
const MIN_IDLE: Duration = Duration::from_secs(30);

/// The cap the capped handler gives up at: the third delivery is the last one it asks for.
const MAX_DELIVERIES: u64 = 2;

#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
}

/// The same message on the stream the capped handler reads.
#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "flaky")]
struct FlakyOrder {
    id: u64,
}

/// What a delivery reported about itself, published so the test can read it back.
#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "orders.seen")]
struct Seen {
    id: u64,
    delivery_count: u64,
    idle_ms: u64,
}

#[derive(OutSlot)]
#[publishes(Seen)]
struct Audit;

/// Retries its first delivery and acknowledges the claim that comes back, reporting the two
/// counters it saw each time.
#[subscriber(RedisStream::claiming("orders", MIN_IDLE).group("workers"))]
async fn handle_order(
    order: &Order,
    ctx: &mut Context<'_>,
    Out(audit): Out<impl Publisher, Audit>,
) -> HandlerOutcome {
    let seen = Seen {
        id: order.id,
        delivery_count: counter(ctx, DELIVERY_COUNT_HEADER),
        idle_ms: counter(ctx, IDLE_MS_HEADER),
    };
    let first = seen.delivery_count == 0;
    if audit.message(&seen).publish().await.is_err() {
        return HandlerOutcome::drop();
    }
    if first {
        HandlerOutcome::retry()
    } else {
        HandlerOutcome::ack()
    }
}

/// Gives up once the server says the entry has been delivered `MAX_DELIVERIES` times: the count a
/// claim raises is the retry counter, so the cap is an ordinary `if` in the body.
#[subscriber(RedisStream::claiming("flaky", MIN_IDLE).group("workers"))]
async fn handle_flaky(
    order: &FlakyOrder,
    ctx: &mut Context<'_>,
    Out(audit): Out<impl Publisher, Audit>,
) -> HandlerOutcome {
    let seen = Seen {
        id: order.id,
        delivery_count: counter(ctx, DELIVERY_COUNT_HEADER),
        idle_ms: counter(ctx, IDLE_MS_HEADER),
    };
    let give_up = seen.delivery_count >= MAX_DELIVERIES;
    if audit.message(&seen).publish().await.is_err() {
        return HandlerOutcome::drop();
    }
    if give_up {
        HandlerOutcome::drop()
    } else {
        HandlerOutcome::retry()
    }
}

/// The stream of the handler that gives its own entry an idle time.
#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "retimed")]
struct RetimedOrder {
    id: u64,
}

/// How long the retimed entry has left to wait, far under `min_idle`.
const LEFT: Duration = Duration::from_secs(5);

/// On its first delivery sets the entry's idle time, so it falls due [`LEFT`] from now, and leaves
/// it pending.
#[subscriber(RedisStream::claiming("retimed", MIN_IDLE).group("workers").consumer("worker-1"))]
async fn handle_retimed(
    order: &RetimedOrder,
    ctx: &mut Context<'_, StreamContext>,
) -> HandlerOutcome {
    let _ = order.id;
    if counter(ctx, DELIVERY_COUNT_HEADER) > 0 {
        return HandlerOutcome::ack();
    }
    let idle = u64::try_from(MIN_IDLE.abs_diff(LEFT).as_millis()).expect("a short idle time");
    let entry = ctx.context(keys::EntryId);
    let claimed: Result<Vec<String>, _> = ctx
        .context(keys::FredPool)
        .xclaim(
            "retimed",
            "workers",
            "worker-1",
            0,
            entry.to_string(),
            Some(idle),
            None,
            None,
            false,
            true,
        )
        .await;
    assert_eq!(claimed.expect("claimed").len(), 1);
    HandlerOutcome::retry()
}

/// One counter of a claiming delivery. Reading it is also the assertion that it is there: every
/// delivery of this mode carries both, so a missing one is the defect the test is looking for.
fn counter<Kind, AppState>(ctx: &Context<'_, Kind, AppState>, name: &str) -> u64 {
    ctx.headers()
        .get_str(name)
        .unwrap_or_else(|| panic!("a claiming delivery must carry the {name} header"))
        .parse()
        .unwrap_or_else(|err| panic!("the {name} header must be a number: {err}"))
}

/// The service every case runs against: three claiming subscriptions, two of them reporting what
/// they saw.
fn app() -> impl App<State = ()> {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
        RedisBroker::standalone(URL),
        |b| {
            b.include(handle_order)
                .out(Audit, Publish)
                .build()
                .include(handle_flaky)
                .out(Audit, Publish)
                .build()
                .include(handle_impatient)
                .include(handle_retimed)
        },
    )
}

async fn start() -> TestApp<()> {
    TestApp::start(app()).await.expect("start")
}

/// A fresh entry has never been claimed, so the server reports no idle time and no earlier
/// delivery. A handler written against the reclaim path reads the same two headers here.
#[tokio::test(start_paused = true)]
async fn a_fresh_entry_reports_no_idle_time_and_no_earlier_delivery() {
    let tb = start().await;

    tb.broker::<RedisBroker>()
        .message(&Order { id: 7 })
        .publish()
        .await
        .expect("publish");

    tb.broker::<RedisBroker>()
        .subscriber("orders")
        .assert_called_once();
    tb.broker::<RedisBroker>()
        .published::<Seen>("orders.seen")
        .with(&Seen {
            id: 7,
            delivery_count: 0,
            idle_ms: 0,
        });

    tb.shutdown().await.expect("shutdown");
}

/// A retry on this mode leaves the entry in the pending entries list instead of appending a copy,
/// so the entry comes back through the subscription's own next read: not before it has been idle
/// `min_idle`, and then with the delivery count one higher.
#[tokio::test(start_paused = true)]
async fn an_entry_left_pending_comes_back_with_its_delivery_count_raised() {
    let tb = start().await;

    tb.broker::<RedisBroker>()
        .message(&Order { id: 7 })
        .publish()
        .await
        .expect("publish");
    tb.broker::<RedisBroker>()
        .subscriber("orders")
        .assert_called_once()
        .settled(HandlerOutcome::retry());

    // Half the threshold is not the threshold: the entry is still someone's to finish.
    tb.advance(MIN_IDLE / 2).await.expect("advance");
    tb.broker::<RedisBroker>()
        .subscriber("orders")
        .assert_called(1);

    // The other half: the entry has now been idle exactly `min_idle`, and the claim reports the
    // idle time the read found.
    tb.advance(MIN_IDLE / 2).await.expect("advance");
    tb.broker::<RedisBroker>()
        .subscriber("orders")
        .assert_called(2);
    tb.broker::<RedisBroker>()
        .published::<Seen>("orders.seen")
        .with(&Seen {
            id: 7,
            delivery_count: 1,
            idle_ms: 30_000,
        });

    tb.shutdown().await.expect("shutdown");
}

/// The delivery count is the retry counter of this mode, so a handler caps its own retries by
/// reading it. Once the handler gives up, nothing comes back however long the clock runs.
#[tokio::test(start_paused = true)]
async fn a_handler_stops_retrying_at_the_delivery_count_it_caps_on() {
    let tb = start().await;

    tb.broker::<RedisBroker>()
        .message(&FlakyOrder { id: 3 })
        .publish()
        .await
        .expect("publish");
    for _ in 0..3 {
        tb.advance(MIN_IDLE).await.expect("advance");
    }

    tb.broker::<RedisBroker>()
        .subscriber("flaky")
        .assert_called(3);
    assert_eq!(
        tb.broker::<RedisBroker>()
            .published::<Seen>("orders.seen")
            .decoded()
            .iter()
            .map(|seen| seen.delivery_count)
            .collect::<Vec<_>>(),
        [0, 1, 2],
        "each claim raises the count the handler caps on",
    );

    tb.shutdown().await.expect("shutdown");
}

/// The same stream under a handler that asks for a delay shorter than the mode can give.
#[derive(Debug, Deserialize, Outgoing, PartialEq, Serialize)]
#[outgoing(name = "impatient")]
struct ImpatientOrder {
    id: u64,
}

/// Asks for a two-second delay on every delivery. The pending entries list is the only timer this
/// mode has, so what the subscription can honour is its own `min_idle`.
#[subscriber(RedisStream::claiming("impatient", MIN_IDLE).group("workers"))]
async fn handle_impatient(order: &ImpatientOrder) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(SHORT_DELAY)
}

/// Shorter than `MIN_IDLE`, which is what makes the rounding visible.
const SHORT_DELAY: Duration = Duration::from_secs(2);

/// A delayed retry on this mode is Redis's own: the entry stays pending and comes back on
/// `min_idle`, so a shorter delay rounds up to it and nothing is published to the stream.
#[tokio::test(start_paused = true)]
async fn a_delay_shorter_than_min_idle_rounds_up_to_it() {
    let tb = start().await;

    tb.broker::<RedisBroker>()
        .message(&ImpatientOrder { id: 4 })
        .publish()
        .await
        .expect("publish");
    tb.broker::<RedisBroker>()
        .subscriber("impatient")
        .assert_called_once();

    // The delay the handler asked for has passed, the threshold the mode works to has not.
    tb.advance(SHORT_DELAY).await.expect("advance");
    tb.broker::<RedisBroker>()
        .subscriber("impatient")
        .assert_called(1);

    tb.advance(MIN_IDLE).await.expect("advance");
    tb.broker::<RedisBroker>()
        .subscriber("impatient")
        .assert_called(2);
    // The entry itself came back: the copy path would have written a second one here.
    tb.broker::<RedisBroker>()
        .published::<ImpatientOrder>("impatient")
        .assert_called_once();

    tb.shutdown().await.expect("shutdown");
}

/// An entry whose idle time a claim moved forward is one the harness waits for at its new due
/// time: settling does not wait for it, and advancing to that time delivers it.
#[tokio::test(start_paused = true)]
async fn an_entry_given_an_idle_time_comes_due_when_the_rest_of_min_idle_has_passed() {
    let tb = start().await;

    tb.broker::<RedisBroker>()
        .message(&RetimedOrder { id: 1 })
        .publish()
        .await
        .expect("publish");
    tb.broker::<RedisBroker>()
        .subscriber("retimed")
        .assert_called_once()
        .settled(HandlerOutcome::retry());

    tb.advance(LEFT.abs_diff(Duration::from_millis(100)))
        .await
        .expect("advance");
    tb.broker::<RedisBroker>()
        .subscriber("retimed")
        .assert_called(1);

    tb.advance(Duration::from_millis(100))
        .await
        .expect("advance");
    tb.broker::<RedisBroker>()
        .subscriber("retimed")
        .assert_called(2);

    tb.shutdown().await.expect("shutdown");
}
