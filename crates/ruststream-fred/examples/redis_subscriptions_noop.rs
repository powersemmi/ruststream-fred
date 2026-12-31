//! A service that reads one list of bare JSON and another in the broker's envelope, and names the
//! origin of every reply in a header. Each scenario is a test.
//!
//! ```text
//! cargo test --example redis_subscriptions_noop --features testing
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::error::Error;

use ruststream::runtime::{
    ContextKind, Outgoing as OutMessage, PublishLayer, PublishNext, PublishPipeline,
    PublishTransform, Reads,
};
use ruststream_fred::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders.legacy")]
struct LegacyOrder {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders.billing")]
struct Order {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "invoices")]
struct Invoice {
    order: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "accepted")]
struct Accepted {
    order: u64,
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
#[subscriber(RedisList::new("orders.billing"), reply)]
async fn bill(order: &Order) -> Invoice {
    Invoice { order: order.id }
}

/// Reads orders a producer writes as bare JSON.
#[subscriber(RedisList::new("orders.legacy"), reply)]
async fn accept(order: &LegacyOrder) -> Accepted {
    Accepted { order: order.id }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(
        RedisBroker::standalone("redis://localhost:6379"),
        |b| {
            // The layer covers the replies of this router alone.
            let enveloped = Router::new()
                .publish_layer(Origin("billing"))
                .include(bill)
                .out_reply(RedisListPublish::new())
                .build();
            // The `NoOp` subscription signs its own reply.
            b.include_router(enveloped)
                .include(accept.envelope(NoOp))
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
