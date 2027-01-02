//! An envelope without headers: what a retry, a cap, a dead letter and a publish layer do through
//! it. The broker says so through [`Envelope::CARRIES_HEADERS`], and a claiming or reclaiming
//! stream says that Redis counts its deliveries.

#![cfg(feature = "testing")]

use std::error::Error;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fred::prelude::*;
use fred::types::{ClusterHash, CustomCommand};
use ruststream::diagnostics::TracingLogger;
use ruststream::runtime::{
    ContextKind, Outgoing as OutMessage, PublishLayer, PublishNext, PublishPipeline,
    PublishTransform, Reads,
};
use ruststream::schemars::{self, JsonSchema};
use ruststream::testing::{TestApp, TestError};
use ruststream_fred::context::{StreamContext, keys};
use ruststream_fred::envelope::{Location, SealError};
use ruststream_fred::prelude::*;
use ruststream_fred::{ConnectedRedisBroker, DelayedRetry, Envelope, NoOp, RedisEnvelopeExt};
use serde::{Deserialize, Serialize};

use crate::live;
use crate::live::acl::{password, with_user};
use crate::live::log::Log;

const URL: &str = "redis://localhost:6379";
const IDLE: Duration = Duration::from_millis(200);
const DELAY: Duration = Duration::from_millis(100);
const BLOCK: Duration = Duration::from_millis(20);
const SLACK: Duration = Duration::from_millis(300);

type Failure = Box<dyn Error + Send + Sync>;

#[derive(Debug, Deserialize, JsonSchema, Outgoing, PartialEq, Serialize)]
struct Order {
    id: u64,
}

/// How many deliveries the handler under test has seen.
#[derive(Clone, Default)]
struct Calls(Arc<AtomicUsize>);

impl Calls {
    fn next(&self) -> usize {
        self.0.fetch_add(1, Ordering::SeqCst)
    }
}

/// The envelope a broker type names.
trait Enveloped {
    type Env: Envelope;
}

impl<Env: Envelope> Enveloped for RedisBroker<Env> {
    type Env = Env;
}

fn noop(url: &str) -> RedisBroker<NoOp> {
    RedisBroker::standalone(url).envelope(NoOp)
}

macro_rules! app {
    ($broker:expr, |$b:ident| $mount:expr) => {
        RustStream::new(AppInfo::new("noop", "0.1.0"))
            .on_startup(|()| async { Ok::<_, std::convert::Infallible>(Calls::default()) })
            .with_broker($broker, |$b| $mount)
    };
}

/// The same with [`Stamp`] on the app.
macro_rules! layered {
    ($broker:expr, |$b:ident| $mount:expr) => {
        RustStream::new(AppInfo::new("noop", "0.1.0"))
            .publish_layer(Stamp)
            .on_startup(|()| async { Ok::<_, std::convert::Infallible>(Calls::default()) })
            .with_broker($broker, |$b| $mount)
    };
}

/// The text the start is refused with.
fn refusal<S>(started: Result<TestApp<S>, TestError>) -> String {
    match started {
        Ok(_) => panic!("the service started"),
        Err(err) => err.to_string(),
    }
}

#[subscriber(RedisStream::claiming("noop.claiming", IDLE).group("g").block(BLOCK))]
async fn claiming_never(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry()
}

#[subscriber(RedisStream::reclaim("noop.reclaim", IDLE).group("g").block(BLOCK))]
async fn reclaim_never(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry()
}

#[subscriber(RedisStream::new("noop.claiming.dead").group("operators").block(BLOCK))]
async fn claiming_dead(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[subscriber(RedisStream::new("noop.reclaim.dead").group("operators").block(BLOCK))]
async fn reclaim_dead(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

/// Leaves one entry of `noop.reclaim` pending on a consumer that is gone, which is all a
/// `reclaim` subscription reads.
#[subscriber(RedisStream::new("noop.seed").group("g").block(BLOCK))]
async fn seed(_order: &Order, ctx: &mut Context<'_, StreamContext>) -> HandlerOutcome {
    let pool = ctx.context(keys::FredPool).clone();
    let _: String = pool
        .xadd(
            "noop.reclaim",
            false,
            None::<()>,
            "*",
            ("_payload", "{\"id\":1}"),
        )
        .await
        .expect("seed");
    let read = CustomCommand::new_static("XREADGROUP", ClusterHash::FirstKey, false);
    let args = vec![
        "GROUP",
        "g",
        "gone",
        "COUNT",
        "1",
        "STREAMS",
        "noop.reclaim",
        ">",
    ];
    let _: Value = pool.custom(read, args).await.expect("read");
    HandlerOutcome::ack()
}

/// Publishes one order and waits out every claim back a cap of three allows.
async fn run_claiming<Env, S>(tb: &TestApp<S>) -> Result<(), Failure>
where
    Env: Envelope,
    S: Send + Sync + 'static,
{
    tb.broker::<RedisBroker<Env>>()
        .message(&Order { id: 1 })
        .to("noop.claiming")
        .publish()
        .await?;
    for _ in 0..4 {
        tb.advance(IDLE + SLACK).await?;
    }
    tb.broker::<RedisBroker<Env>>()
        .subscriber("noop.claiming")
        .assert_called(3);
    Ok(())
}

/// Seeds one pending entry and waits out every claim a cap of three allows: Redis counts the
/// reading that left it pending, so the handler runs twice.
async fn run_reclaim<Env, S>(tb: &TestApp<S>) -> Result<(), Failure>
where
    Env: Envelope,
    S: Send + Sync + 'static,
{
    tb.broker::<RedisBroker<Env>>()
        .message(&Order { id: 0 })
        .to("noop.seed")
        .publish()
        .await?;
    for _ in 0..4 {
        tb.advance(IDLE + SLACK).await?;
    }
    tb.broker::<RedisBroker<Env>>()
        .subscriber("noop.reclaim")
        .assert_called(2);
    Ok(())
}

#[subscriber(RedisStream::new("noop.stream").group("g").block(BLOCK))]
async fn stream_ack(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[subscriber(RedisList::new("noop.list").block(BLOCK))]
async fn list_ack(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[subscriber(RedisList::new("noop.reliable").reliable().block(BLOCK))]
async fn reliable_ack(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[subscriber(RedisPubSub::new("noop.pubsub"))]
async fn pubsub_ack(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

fn delay_queue() -> DelayedRetry {
    DelayedRetry::DurableZset {
        key: "noop.delayed.queue".to_owned(),
        ttl: None,
    }
}

#[subscriber(
    RedisStream::new("noop.delayed")
        .group("g")
        .block(BLOCK)
        .delayed_retry(delay_queue())
)]
async fn delayed_later(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry_after(DELAY)
}

/// Writes a header on every message that has none.
#[derive(Debug, Clone, Copy)]
struct Stamp;

impl PublishLayer for Stamp {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut OutMessage<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Failure> {
        if out.headers().get("stamp").is_none() {
            out.headers_mut().insert("stamp", "1");
        }
        next.run(out).await
    }
}

/// Puts the order back once, as a copy the runtime publishes.
#[subscriber(RedisList::new("noop.advised").block(BLOCK))]
async fn advised(order: &Order, ctx: &mut Context<'_, (), Calls>) -> HandlerOutcome {
    let _ = order;
    if ctx.state().next() == 0 {
        HandlerOutcome::retry_after(DELAY)
    } else {
        HandlerOutcome::ack()
    }
}

// The modules come after the macros, which are in scope from their definition on.
mod count;
mod lifecycle;
mod on_redis;
mod replies;
mod retries;
mod single;
mod single_live;
