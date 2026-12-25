//! The service of the Running in production guide, written without the macros: the handler is a
//! type with an `impl Handle`, mounted with the `subscriber` constructor, and `main` is written by
//! hand.
//!
//! ```text
//! docker compose -f docker-compose.test.yml up -d --wait redis-auth
//! REDIS_URL=redis://127.0.0.1:6385 REDIS_USERNAME=worker REDIS_PASSWORD=workerpass \
//!     cargo run --example manual_guide_production --features testing,ruststream/logging -- run
//! ```

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]
// The sentinel broker is the alternative a deployment picks; its test uses it.
#![cfg_attr(not(test), allow(dead_code))]

use std::future::{Future, ready};
use std::process::ExitCode;
use std::{env, io};

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use ruststream_fred::stream::prelude::*;
use serde::{Deserialize, Serialize};

// --8<-- [start:broker]
/// Where Redis is and who the service is, as the deployment provides them.
struct Deployment {
    url: String,
    username: String,
    password: String,
}

impl Deployment {
    /// An unset variable is an error that names it, never an empty setting.
    fn from_env() -> io::Result<Self> {
        let read = |name: &str| {
            env::var(name).map_err(|_| io::Error::new(io::ErrorKind::NotFound, name.to_owned()))
        };
        Ok(Self {
            url: read("REDIS_URL")?,
            username: read("REDIS_USERNAME")?,
            password: read("REDIS_PASSWORD")?,
        })
    }
}

fn broker(deployment: Deployment) -> RedisBroker {
    RedisBroker::standalone(deployment.url)
        .credentials(deployment.username, deployment.password)
        .pool(8)
}
// --8<-- [end:broker]

// --8<-- [start:sentinel]
/// The primary `orders` as two sentinels report it, with the ACL user the deployment provides.
fn sentinel_broker(username: String, password: String) -> RedisBroker {
    RedisBroker::sentinel(
        "orders",
        ["sentinel-1.internal:26379", "sentinel-2.internal:26379"],
    )
    .credentials(username, password)
    .pool(8)
}
// --8<-- [end:sentinel]

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "confirmations")]
struct Confirmation {
    order_id: u64,
}

// --8<-- [start:service]
struct Confirm;

impl Handle<Order, Confirmation> for Confirm {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Confirmation, HandlerOutcome>> {
        tracing::info!(order.id, "order confirmed");
        ready(Ok(Confirmation { order_id: order.id }))
    }
}

fn service(broker: RedisBroker) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| {
        let orders = RedisStream::new("orders").group("orders-svc");
        b.include(subscriber(orders, Confirm).reply().build())
            .out_reply(Publish)
    })
}

fn app() -> impl App<State = ()> {
    let deployment = Deployment::from_env()
        .expect("REDIS_URL, REDIS_USERNAME and REDIS_PASSWORD describe the server");
    service(broker(deployment))
}

fn main() -> ExitCode {
    run_main(app)
}
// --8<-- [end:service]

#[cfg(test)]
#[path = "../../../tests/live/mod.rs"]
mod live;

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_fred::stream::prelude::*;

    use super::{Confirmation, Deployment, Order, broker, live, sentinel_broker, service};

    fn deployment(url: &str, password: &str) -> Deployment {
        Deployment {
            url: url.to_owned(),
            username: "worker".to_owned(),
            password: password.to_owned(),
        }
    }

    /// The body every mode runs.
    async fn confirms_an_order(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
        tb.broker::<RedisBroker>()
            .message(&Order { id: 1 })
            .publish()
            .await?;

        tb.broker::<RedisBroker>()
            .published::<Confirmation>("confirmations")
            .assert_called_once()
            .with(&Confirmation { order_id: 1 });
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_production_configuration_runs_in_process() -> Result<(), Box<dyn Error>> {
        let broker = broker(deployment("redis://redis.internal:6379", "s3cret-pa55"));
        confirms_an_order(TestApp::start(service(broker)).await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_sentinel_configuration_runs_in_process() -> Result<(), Box<dyn Error>> {
        let broker = sentinel_broker("worker".to_owned(), "s3cret-pa55".to_owned());
        confirms_an_order(TestApp::start(service(broker)).await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_acl_user_authenticates() -> Result<(), Box<dyn Error>> {
        let Some(url) = live::url("REDIS_AUTH_TEST_URL") else {
            return Ok(());
        };
        let broker = broker(deployment(&url, "workerpass"));
        confirms_an_order(TestApp::start_live(service(broker)).await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wrong_password_does_not_start() {
        let Some(url) = live::url("REDIS_AUTH_TEST_URL") else {
            return;
        };
        let broker = broker(deployment(&url, "not-the-password"));

        assert!(TestApp::start_live(service(broker)).await.is_err());
    }
}
