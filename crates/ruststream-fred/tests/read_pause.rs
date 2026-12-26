//! A service whose reads fail for a while, on the harness: the reads wait on the runtime's clock,
//! which `TestApp` drives, and go on once the server answers again.

#![cfg(feature = "testing")]

use std::time::Duration;

use fred::interfaces::KeysInterface;
use ruststream::runtime::{AppInfo, Ctx, HandlerOutcome, RustStream};
use ruststream::testing::TestApp;
use ruststream::{Deserialized, Outgoing, Serialized, subscriber};
use ruststream_fred::context::keys;
use ruststream_fred::{RedisBroker, RedisList};

use crate::live::log::Log;

#[derive(Deserialized)]
struct Raw<'a>(&'a [u8]);

#[derive(Outgoing, Serialized)]
struct Payload(Vec<u8>);

/// Puts a value no pop can be answered on under the queue's name, and takes it away again.
#[subscriber(RedisList::new("breaker"))]
async fn breaker(order: &Raw<'_>, Ctx(pool): Ctx<keys::FredPool>) -> HandlerOutcome {
    let done: Result<(), _> = if order.0 == b"break" {
        pool.set("jobs", "not a queue", None, None, false).await
    } else {
        pool.del("jobs").await
    };
    if done.is_ok() {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::drop()
    }
}

#[subscriber(RedisList::new("jobs"))]
async fn job(_job: &Raw<'_>) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// The lines the crate logged about the `jobs` subscription.
fn about_jobs(log: &Log) -> Vec<String> {
    log.lines()
        .into_iter()
        .filter(|line| line.contains("subscription=\"jobs\""))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_service_reads_again_after_its_reads_failed() {
    let log = Log::default();
    let _logging = log.capture();
    let app = RustStream::new(AppInfo::new("jobs", "0.1.0"))
        .with_broker(RedisBroker::standalone("redis://localhost:6379"), |b| {
            b.include(breaker).include(job)
        });
    let tb = TestApp::start(app).await.expect("start");

    tb.broker::<RedisBroker>()
        .message(&Payload(b"break".to_vec()))
        .to("breaker")
        .publish()
        .await
        .expect("publish");
    // Each `advance` passes the pause, 100 ms at first and then twice as long each time. The
    // margin is for the timer, which counts in whole milliseconds.
    for pause in [110, 210, 410] {
        tb.advance(Duration::from_millis(pause))
            .await
            .expect("advance");
    }
    let logged = about_jobs(&log);
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert!(logged[0].contains("WRONGTYPE"), "{logged:?}");

    tb.broker::<RedisBroker>()
        .message(&Payload(b"repair".to_vec()))
        .to("breaker")
        .publish()
        .await
        .expect("publish");
    tb.broker::<RedisBroker>()
        .message(&Payload(b"1".to_vec()))
        .to("jobs")
        .publish()
        .await
        .expect("publish");
    tb.broker::<RedisBroker>()
        .subscriber("jobs")
        .assert_called_once()
        .with_raw(b"1")
        .settled(HandlerOutcome::ack());
    let logged = about_jobs(&log);
    assert_eq!(logged.len(), 2, "{logged:?}");
    // `advance` released reads that were waiting, and no more than one each: the one that found
    // the queue broken, and at most one per call. A call may return before the read it released
    // has run, so the count can fall one short of four.
    let failed: u32 = logged[1]
        .rsplit_once("failed_reads=")
        .expect("the count of failed reads")
        .1
        .parse()
        .expect("a number");
    assert!(logged[1].contains("work again"), "{logged:?}");
    assert!((2..=4).contains(&failed), "{logged:?}");

    tb.shutdown().await.expect("shutdown");
}
