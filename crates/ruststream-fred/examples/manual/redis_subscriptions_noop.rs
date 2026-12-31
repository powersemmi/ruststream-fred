//! The service of `examples/redis_subscriptions_noop.rs` written without the macros: bare JSON
//! in, a reply that names its origin out. Each scenario is a test.
//!
//! ```text
//! cargo test --example manual_redis_subscriptions_noop --features testing
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::error::Error;
use std::future::{Future, ready};

use ruststream::runtime::{
    ContextKind, Outgoing as OutMessage, PublishLayer, PublishNext, PublishPipeline,
    PublishTransform, Reads,
};
use ruststream::schemars::{self, JsonSchema};
use ruststream_fred::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
struct LegacyOrder {
    id: u64,
}

// `#[outgoing(name = "orders.legacy")]` by hand.
impl OutgoingDestination for LegacyOrder {
    type Form = FixedName;

    const DESTINATION: &'static str = "orders.legacy";
}

impl MessageHeaders for LegacyOrder {
    type Contract = NoHeaders;
}

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
struct Order {
    id: u64,
}

// `#[outgoing(name = "orders.billing")]` by hand.
impl OutgoingDestination for Order {
    type Form = FixedName;

    const DESTINATION: &'static str = "orders.billing";
}

impl MessageHeaders for Order {
    type Contract = NoHeaders;
}

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
struct Invoice {
    order: u64,
}

// `#[outgoing(name = "invoices")]` by hand.
impl OutgoingDestination for Invoice {
    type Form = FixedName;

    const DESTINATION: &'static str = "invoices";
}

impl MessageHeaders for Invoice {
    type Contract = NoHeaders;
}

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
struct Accepted {
    order: u64,
}

// `#[outgoing(name = "accepted")]` by hand.
impl OutgoingDestination for Accepted {
    type Form = FixedName;

    const DESTINATION: &'static str = "accepted";
}

impl MessageHeaders for Accepted {
    type Contract = NoHeaders;
}

// --8<-- [start:noop]
/// Names the service in the `origin` header: a publish layer on a router, a transform on one
/// reply.
#[derive(Debug, Clone, Copy)]
struct Origin(&'static str);

impl PublishLayer for Origin {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut OutMessage<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if out.headers().get("origin").is_none() {
            out.headers_mut().insert("origin", self.0);
        }
        next.run(out).await
    }
}

impl<K: ContextKind, Options> PublishTransform<K, Options> for Origin {
    type Destination = Reads;

    fn apply(&self, out: &mut OutMessage<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {
        out.headers_mut().insert("origin", self.0);
    }
}

/// Reads orders in the broker's envelope.
struct Bill;

impl Handle<Order, Invoice> for Bill {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Invoice, HandlerOutcome>> {
        ready(Ok(Invoice { order: order.id }))
    }
}

/// Reads orders a producer writes as bare JSON.
struct Accept;

impl Handle<LegacyOrder, Accepted> for Accept {
    fn handle(
        &self,
        order: &LegacyOrder,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Accepted, HandlerOutcome>> {
        ready(Ok(Accepted { order: order.id }))
    }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(
        RedisBroker::standalone("redis://localhost:6379"),
        |b| {
            let bill = subscriber(RedisList::new("orders.billing"), Bill).reply();
            let accept = subscriber(RedisList::new("orders.legacy").envelope(NoOp), Accept).reply();
            // The layer covers the replies of this router alone.
            let enveloped = Router::new()
                .publish_layer(Origin("billing"))
                .include(bill.build())
                .out_reply(RedisListPublish::new())
                .build();
            // The `NoOp` subscription signs its own reply.
            b.include_router(enveloped)
                .include(accept.build())
                .out_reply(RedisListPublish::new())
                .transform(Origin("billing"))
        },
    )
}
// --8<-- [end:noop]

// The scenarios are the tests below; the command in the header runs them.
fn main() {}

#[cfg(test)]
mod tests {
    use ruststream::testing::TestApp;

    use super::*;

    /// A bare order is answered, and the reply names its origin.
    #[tokio::test]
    async fn a_bare_order_is_answered_with_an_origin() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<RedisBroker>();

        broker.message(&LegacyOrder { id: 1 }).publish().await?;

        broker
            .published::<Accepted>("accepted")
            .assert_called_once()
            .with(&Accepted { order: 1 })
            .with_header("origin", "billing");
        tb.shutdown().await?;
        Ok(())
    }

    /// An order in the broker's envelope is answered through the router's layer.
    #[tokio::test]
    async fn an_enveloped_order_is_answered_with_an_origin() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<RedisBroker>();

        broker.message(&Order { id: 2 }).publish().await?;

        broker
            .published::<Invoice>("invoices")
            .assert_called_once()
            .with(&Invoice { order: 2 })
            .with_header("origin", "billing");
        tb.shutdown().await?;
        Ok(())
    }
}
