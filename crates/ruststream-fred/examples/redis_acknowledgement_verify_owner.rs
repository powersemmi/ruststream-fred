//! A delayed retry on a claiming stream whose waiting entry is checked and extended in one step on
//! the server.
//!
//! ```text
//! cargo test --example redis_acknowledgement_verify_owner --features testing
//! docker run -p 6379:6379 redis:8.4
//! cargo run --example redis_acknowledgement_verify_owner --features testing,ruststream/logging -- run
//! ```

use std::convert::Infallible;
use std::time::Duration;

use ruststream_fred::stream::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "transfers")]
struct Transfer {
    id: u64,
    amount_cents: i64,
}

// A stand-in for a bank client that is busy with some transfers: wired once at startup, injected
// into handlers through `State`.
#[derive(Clone)]
struct Bank {
    endpoint: String,
}

impl Bank {
    async fn send(&self, transfer: &Transfer) -> Result<(), String> {
        tokio::task::yield_now().await;
        if transfer.amount_cents % 10 == 7 {
            return Err(format!("{} is busy", self.endpoint));
        }
        Ok(())
    }
}

// `#[derive(FromRef)]` makes each state field injectable with `State<FieldType>`.
#[derive(FromRef)]
struct AppState {
    bank: Bank,
}

/// How long an unfinished transfer stays pending before the subscription claims it back.
const MIN_IDLE: Duration = Duration::from_secs(30);

/// How long a transfer the bank was busy for waits before it is sent again.
const RECHECK: Duration = Duration::from_secs(300);

// --8<-- [start:verify_owner]
/// A transfer the bank was busy for waits five minutes, pending all along. The subscription extends
/// it only while it is still its own.
#[subscriber(
    RedisStream::claiming("transfers", MIN_IDLE)
        .group("treasury")
        .verify_owner()
)]
async fn send_transfer(transfer: &Transfer, State(bank): State<Bank>) -> HandlerOutcome {
    match bank.send(transfer).await {
        Ok(()) => HandlerOutcome::ack(),
        Err(err) => {
            tracing::warn!(transfer.id, %err, "transfer failed, retrying later");
            HandlerOutcome::retry_after(RECHECK)
        }
    }
}

#[ruststream::app]
fn app() -> impl App<State = AppState> {
    RustStream::new(AppInfo::new("treasury", "0.1.0"))
        .on_startup(async move |()| {
            let bank = Bank {
                endpoint: "https://bank.internal".into(),
            };
            Ok::<_, Infallible>(AppState { bank })
        })
        .with_broker(RedisBroker::standalone("redis://localhost:6379"), |b| {
            b.include(send_transfer)
                .max_attempts(nonzero!(5u32))
                .dead_letter("transfers.failed")
        })
}
// --8<-- [end:verify_owner]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_fred::stream::prelude::*;

    use super::{RECHECK, Transfer, app};

    /// The bank is busy for every amount ending in 7.
    const BUSY: Transfer = Transfer {
        id: 7,
        amount_cents: 1_007,
    };

    #[tokio::test(start_paused = true)]
    async fn a_held_transfer_returns_after_the_delay() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<RedisBroker>().message(&BUSY).publish().await?;
        tb.broker::<RedisBroker>()
            .subscriber("transfers")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(RECHECK));

        // Far past `MIN_IDLE`, the entry still waits and the stream holds nothing new.
        tb.advance(RECHECK / 2).await?;
        tb.broker::<RedisBroker>()
            .subscriber("transfers")
            .assert_called_once();

        tb.advance(RECHECK / 2).await?;
        tb.broker::<RedisBroker>()
            .subscriber("transfers")
            .assert_called(2)
            .with(&BUSY);
        tb.broker::<RedisBroker>()
            .published::<Transfer>("transfers")
            .assert_called_once();
        Ok(())
    }
}
