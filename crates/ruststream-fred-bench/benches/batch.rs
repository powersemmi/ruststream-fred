// The harness macros generate the group module, its items and the paths between them, and a
// benchmark function takes its setup value by value because the harness owns the drop; the
// crate's lints are written for the library surface, not for generated benchmark scaffolding.
// The generated measured section holds the harness's perf lock until it ends, on purpose.
#![allow(
    missing_docs,
    unused_qualifications,
    unreachable_pub,
    clippy::must_use_candidate,
    clippy::needless_pass_by_value,
    clippy::significant_drop_tightening
)]
//! Consuming a stream in batches of 64: one `XREADGROUP` with a `COUNT` of 64 fetches a batch,
//! the handler gets a slice, and the runtime settles every delivery in it.

mod common;

use std::hint::black_box;

use common::{Latch, MESSAGES, Order, Pending};
use gungraun::{library_benchmark, library_benchmark_group, main};
use ruststream_fred::prelude::*;

#[subscriber(RedisStream::new(common::INPUT).group("workers"))]
async fn consume(orders: &[Order], ctx: &mut Context<'_, (), Latch>) -> HandlerOutcome {
    for order in orders {
        black_box((order.id, order.quantity));
        ctx.state().arrived();
    }
    HandlerOutcome::ack()
}

fn app(messages: usize) -> Pending {
    common::pending(messages, |b| b.include(consume.batch(nonzero!(64))))
}

// Twice MESSAGES deliveries allocated 59,940 to 59,942 blocks over six runs, the client's
// allocations as much as the crate's. The floor is the highest, stated over a thousand deliveries,
// plus a 0.1% margin of 60 blocks; one more allocation per delivery would add 2,000.
#[library_benchmark(config = common::config_every(29_971, 1_000, 60))]
#[bench::first(app(1))]
#[bench::base(app(MESSAGES))]
#[bench::twice(app(2 * MESSAGES))]
fn service(app: Pending) {
    common::start_and_drain(app);
}

library_benchmark_group!(name = batch_group; benchmarks = service);
main!(library_benchmark_groups = batch_group);
