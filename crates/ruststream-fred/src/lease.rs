//! The claim a sweep takes on a member of its sorted set.
//!
//! The member stays in the set while what it stands for is being written, and is removed after.
//! The claim only moves its score on, so a sweep that ends half way (a stopped subscription, a
//! dead process, a lost answer) leaves the entry to the next sweep once the lease is over.

use std::time::Duration;

use bytes::Bytes;
use fred::clients::Pool;
use fred::error::Error;
use fred::interfaces::SortedSetsInterface;
use fred::types::SetOptions;
use fred::types::sorted_sets::Ordering;
use tracing::debug;

use crate::connection::pick;
use crate::redirect;

/// The score a claim taken at `now_ms` for `lease` moves a member to, in epoch milliseconds.
#[allow(
    clippy::cast_precision_loss,
    reason = "epoch-ms < 2^53 is exact in f64"
)]
pub(crate) fn until(now_ms: u64, lease: Duration) -> f64 {
    // A claim has to move the score, or two sweepers would both read their own step in it.
    let lease = u64::try_from(lease.as_millis()).unwrap_or(u64::MAX).max(1);
    now_ms.saturating_add(lease) as f64
}

/// Claims the due `member`, read with the score `score`, until `until`. `true` when the claim is
/// this caller's: it writes what the member stands for and then removes the member.
///
/// `ZADD XX INCR` answers the score after the step. It is `until` for the first sweeper alone:
/// another one reads more, and so does a command the client sent again after a lost answer. They
/// lower the score to their own `until`, so neither the steps of many instances nor the ones a
/// lost connection repeated add up, and a member that is gone stays gone.
pub(crate) async fn claim(
    pool: &Pool,
    key: &str,
    member: &Bytes,
    score: f64,
    until: f64,
) -> Result<bool, Error> {
    let step = until - score;
    let Some(moved) = advance(pool, key, member, step).await? else {
        return Ok(false);
    };
    // Scores are whole milliseconds below 2^53, so the sum is exact.
    #[allow(clippy::float_cmp, reason = "integers in f64, added exactly")]
    let ours = moved == until;
    if !ours {
        cap(pool, key, member, until).await?;
    }
    Ok(ours)
}

/// Gives back a claim taken from the score `score` until `until`, after the write it was taken for
/// returned an error: the next sweep tries again at once.
///
/// A failure to give it back changes only when that is, as the lease ends by itself.
pub(crate) async fn release(pool: &Pool, key: &str, member: &Bytes, score: f64, until: f64) {
    if let Err(error) = advance(pool, key, member, score - until).await {
        debug!(queue = key, %error, "a claim stays until its lease ends");
    }
}

/// Lowers the score of `member` to `until`, when it is above. Unlike a step back, this undoes a
/// step whose answer was lost too, and may run twice.
async fn cap(pool: &Pool, key: &str, member: &Bytes, until: f64) -> Result<(), Error> {
    let client = pick(pool);
    redirect::once(|| {
        client.zadd::<(), _, _>(
            key,
            Some(SetOptions::XX),
            Some(Ordering::LessThan),
            false,
            false,
            (until, member.clone()),
        )
    })
    .await
}

/// Moves the score of `member` by `step` and answers the new one, or nothing when the member is
/// gone.
async fn advance(pool: &Pool, key: &str, member: &Bytes, step: f64) -> Result<Option<f64>, Error> {
    let client = pick(pool);
    redirect::once(|| {
        client.zadd::<Option<f64>, _, _>(
            key,
            Some(SetOptions::XX),
            None,
            false,
            true,
            (step, member.clone()),
        )
    })
    .await
}
