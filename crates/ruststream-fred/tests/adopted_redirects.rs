//! A cluster pool the service built itself and left following redirects is warned about at startup.
//!
//! The in-process mode never dials the adopted pool, so these cases run live.

use fred::clients::Pool;
use fred::types::config::{Config, ConnectionConfig};
use ruststream::{Broker, ConnectedBroker};
use ruststream_fred::prelude::*;

use crate::live;
use crate::live::log::Log;

/// What the broker's startup logs over a pool of `url` that follows `max_redirections`.
async fn startup_log(url: &str, max_redirections: u32) -> String {
    let log = Log::default();
    let _logging = log.capture();
    let connection = ConnectionConfig {
        max_redirections,
        ..ConnectionConfig::default()
    };
    let config = Config::from_url(url).expect("url");
    let pool = Pool::new(config, None, Some(connection), None, 1).expect("pool");
    let broker = Broker::connect(RedisBroker::from_pool(pool))
        .await
        .expect("connect");
    broker.shutdown().await.expect("shutdown");
    log.lines().join("\n")
}

#[tokio::test]
async fn a_cluster_pool_that_follows_redirects_is_warned_about() {
    let Some(node) = live::url("REDIS_CLUSTER_TEST_URL") else {
        return;
    };
    let url = format!("redis-cluster://{node}");
    let logged = startup_log(&url, 5).await;
    assert!(
        logged.contains("WARN") && logged.contains("max_redirections"),
        "the setting is named: {logged}"
    );
    let logged = startup_log(&url, 0).await;
    assert!(!logged.contains("max_redirections"), "{logged}");
}

#[tokio::test]
async fn a_single_server_pool_is_not_warned_about() {
    let Some(url) = live::url("REDIS_TEST_URL") else {
        return;
    };
    let logged = startup_log(&url, 5).await;
    assert!(!logged.contains("max_redirections"), "{logged}");
}
