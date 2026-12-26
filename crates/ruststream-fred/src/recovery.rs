//! Orphan recovery for reliable lists, backed by an opt-in ZSET watchdog.
//!
//! A reliable list ([`RedisList::reliable`](crate::RedisList::reliable)) `LMOVE`s each entry to a
//! processing list and `LREM`s it on settle. Redis lists have no native idle/pending tracking, so a
//! consumer that dies after the `LMOVE` but before settling strands its entry on the processing list
//! forever.
//!
//! This module adds a watchdog, **opt-in and OFF by default**: when a subscription names a recovery
//! ZSET key with [`RedisList::recovery_zset`](crate::RedisList::recovery_zset) (and a
//! [`min_idle`](crate::RedisList::min_idle)), each claimed entry is recorded in the ZSET keyed by a
//! per-claim member (score = claim time). A sweeper folded into the subscriber's read loop moves
//! entries idle longer than `min_idle` back onto the main list with `LPUSH`, where a live consumer
//! re-claims them. The sweeper also compares the processing list with the ZSET, and tracks an
//! entry that has no member: one whose consumer stopped between the move and the `ZADD`, or whose
//! set expired.
//!
//! Each claim is a distinct ZSET member (a random number of the process plus a counter prefix the
//! raw value), so two in-flight entries with byte-identical values are tracked and recovered
//! separately rather than collapsing into one, whichever instances claimed them. Recovery is
//! at-least-once: if `min_idle` is shorter than a legitimate handler runtime, a still-running entry
//! can be recovered and reprocessed, so set it above the longest handler runtime, exactly as for the
//! Streams reclaim path.
//!
//! Streams remain the recommended durable path; this is the lightweight upgrade for reliable lists.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use fred::clients::Pool;
use fred::error::Error;
use fred::interfaces::{ClientLike, KeysInterface, ListInterface, SortedSetsInterface};
use fred::types::{ClusterHash, CustomCommand, SetOptions, Value};
use ruststream::AckError;
use tokio::time::Instant;
use tracing::warn;

use crate::connection::pick;
use crate::error::RedisError;
use crate::hold::refused_for_rights;
use crate::lease;
use crate::loopback::Loopback;
use crate::redirect;

/// How many orphaned entries one sweep pass recovers before yielding back to the read loop.
const SWEEP_BATCH: i64 = 128;
/// How many elements one command of a look at the processing list or at the recovery set asks for.
const PAGE: i64 = 128;
/// How many members one `ZADD` of a comparison writes.
const MARKS_PER_COMMAND: usize = 128;
/// The next comparison waits this many times what the last one took, so that a very long processing
/// list takes no more than this share of the subscription's time.
const COMPARE_SHARE: u32 = 20;
/// Length of the per-claim uniqueness salt. A release that salted with a 4-byte process id and an
/// 8-byte counter used the same length, so the instances of a rolling update read each other's
/// members.
const SALT_LEN: usize = 12;

/// Resolved recovery settings a reliable-list subscriber and its ack handles carry. Cheap to clone.
#[derive(Debug, Clone)]
pub(crate) struct RecoveryConfig {
    pub(crate) zset_key: String,
    pub(crate) min_idle: Duration,
    pub(crate) ttl: Option<Duration>,
    /// The connection the set lives on, whose clock the scores are read off in process.
    pub(crate) loopback: Loopback,
}

/// Current wall-clock time as epoch milliseconds (the ZSET score space).
#[cfg_attr(
    feature = "testing",
    allow(dead_code, reason = "the loopback reads the clock under `testing`")
)]
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Epoch-millisecond timestamps stay well under 2^53, so representing one as the f64 score a ZSET
/// uses is lossless in practice.
#[allow(
    clippy::cast_precision_loss,
    reason = "epoch-ms < 2^53 is exact in f64"
)]
fn as_score(ms: u64) -> f64 {
    ms as f64
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Positive millisecond count for `PEXPIRE`, clamped up to 1 (a `PEXPIRE 0` deletes the key).
fn ttl_millis(ttl: Duration) -> i64 {
    i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX).max(1)
}

/// Builds a unique ZSET member for a claim: the salt, then the raw list value. The salt keeps two
/// byte-identical values from collapsing into a single member.
fn claim_member(value: &[u8]) -> Vec<u8> {
    // The process starts counting at a random 96-bit number. A process id tells nothing apart
    // where every instance is process 1 of its container, and `RandomState` is seeded by the
    // system.
    static START: LazyLock<u128> = LazyLock::new(|| {
        let half = |part: u64| u128::from(RandomState::new().hash_one(part));
        half(0) << 64 | half(1)
    });
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let salt = START.wrapping_add(u128::from(n)).to_be_bytes();
    let mut buf = Vec::with_capacity(SALT_LEN + value.len());
    buf.extend_from_slice(&salt[salt.len() - SALT_LEN..]);
    buf.extend_from_slice(value);
    buf
}

/// The salt of a member a comparison adds starts with this; the number that follows tells apart
/// the copies of one value.
const MARK: [u8; 4] = [0xFF; 4];

/// The member a comparison tracks the copy `number` of `value` by.
fn marked_member(number: u64, value: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(SALT_LEN + value.len());
    buf.extend_from_slice(&MARK);
    buf.extend_from_slice(&number.to_be_bytes());
    buf.extend_from_slice(value);
    buf
}

/// The number of a member a comparison added.
fn mark_of(member: &[u8]) -> Option<u64> {
    let number = member.strip_prefix(&MARK)?.get(..SALT_LEN - MARK.len())?;
    Some(u64::from_be_bytes(number.try_into().ok()?))
}

/// Recovers the raw list value from a claim member (drops the [`SALT_LEN`]-byte salt).
fn value_from_member(member: &[u8]) -> Option<&[u8]> {
    member.get(SALT_LEN..)
}

fn broker_err(err: Error) -> AckError {
    AckError::Broker(Box::new(err))
}

/// The ZSET member and score a claim is tracked by, for a claim recorded inside a pipeline.
impl RecoveryConfig {
    /// The same set on the connection `loopback` names.
    pub(crate) fn on(mut self, loopback: &Loopback) -> Self {
        self.loopback.clone_from(loopback);
        self
    }

    /// The wall clock the claims are scored and swept against, in epoch milliseconds: the
    /// system's, or in process the in-process server's.
    fn now_ms(&self) -> u64 {
        #[cfg(feature = "testing")]
        {
            self.loopback.now_ms()
        }
        #[cfg(not(feature = "testing"))]
        {
            let _ = &self.loopback;
            now_ms()
        }
    }

    /// The score and the member a fresh claim of `value` is tracked by.
    pub(crate) fn tracked(&self, value: &[u8]) -> (f64, Vec<u8>) {
        (as_score(self.now_ms()), claim_member(value))
    }

    /// The expiry re-armed on the recovery ZSET with every claim, in milliseconds.
    pub(crate) fn ttl_millis(&self) -> Option<i64> {
        self.ttl.map(ttl_millis)
    }
}

/// Records a freshly claimed entry in the recovery ZSET (score = now), refreshing the optional TTL.
///
/// Returns the ZSET member to stash on the ack handle, so settlement removes exactly this claim.
pub(crate) async fn record_claim(
    pool: &Pool,
    cfg: &RecoveryConfig,
    value: &[u8],
) -> Result<Vec<u8>, RedisError> {
    let member = claim_member(value);
    let client = pick(pool);
    let score = as_score(cfg.now_ms());
    redirect::once(|| {
        client.zadd::<(), _, _>(
            cfg.zset_key.as_str(),
            None,
            None,
            false,
            false,
            (score, member.clone()),
        )
    })
    .await
    .map_err(RedisError::stream)?;
    if let Some(ttl) = cfg.ttl {
        redirect::once(|| client.pexpire::<(), _>(cfg.zset_key.as_str(), ttl_millis(ttl), None))
            .await
            .map_err(RedisError::stream)?;
    }
    Ok(member)
}

/// Drops a settled claim's tracking from the recovery ZSET. Best-effort: a claim already swept by
/// the watchdog is simply absent.
pub(crate) async fn forget(pool: &Pool, zset_key: &str, member: &[u8]) -> Result<(), AckError> {
    let client = pick(pool);
    redirect::once(|| client.zrem::<(), _, _>(zset_key, member.to_vec()))
        .await
        .map_err(broker_err)?;
    Ok(())
}

/// What a subscription keeps between its looks at the processing list.
#[derive(Debug, Default)]
pub(crate) struct Watch {
    /// When the lists are compared next, in the clock of the scores.
    next_ms: u64,
    /// Per value, how many of its copies the last comparison found without a member.
    suspects: HashMap<u64, usize>,
    /// Hashes the values, so a comparison does not keep the payloads it reads.
    hasher: RandomState,
    /// The server denied the user a command of the comparison, which no repeat changes.
    blind: bool,
}

/// A command of the comparison that failed, and why.
type Failed = (&'static str, Error);

impl Watch {
    /// Stops comparing when the user has no right to a command of the comparison. Any other failure
    /// is the read's.
    #[cold]
    fn give_up(&mut self, queue: &str, (command, error): Failed) -> Result<(), RedisError> {
        if !refused_for_rights(&error) {
            return Err(RedisError::stream(error));
        }
        self.blind = true;
        self.suspects = HashMap::new();
        warn!(
            subscription = queue,
            right = command,
            %error,
            "the recovery sweep no longer compares the processing list with the set: an entry \
             without a claim is not found, and a record left by a settled entry can return an equal \
             payload that is still being handled"
        );
        Ok(())
    }
}

/// The members of the recovery set that carry one value.
#[derive(Debug, Default)]
struct Carriers {
    members: usize,
    /// The numbers of the ones a comparison added, which the next it adds has to avoid.
    marks: Vec<u64>,
}

/// Moves entries idle longer than `min_idle` from the processing list back to the main list.
///
/// Each due member is claimed for `min_idle` (see [`lease`]). The sweeper then `LPUSH`es its value
/// to main, `LREM`s it from the processing list and only then removes the member, so the value is on
/// one of the two lists and stays tracked whichever command is the last to run. A value with fewer
/// copies on the processing list than members that carry it has a member whose entry was settled,
/// and the due one is removed without a move.
///
/// Once per `min_idle`, and at the first read, the two are also compared the other way round: see
/// [`compare`]. A comparison that takes long is made less often, and a user without the right to it
/// sweeps the set alone, each member counted by itself.
pub(crate) async fn sweep_orphans(
    pool: &Pool,
    cfg: &RecoveryConfig,
    watch: &mut Watch,
    main_key: &str,
    processing_key: &str,
) -> Result<(), RedisError> {
    let now = cfg.now_ms();
    if !watch.blind && now >= watch.next_ms {
        let started = Instant::now();
        match compare(pool, cfg, watch, processing_key).await {
            Ok(()) => {
                let pause = cfg
                    .min_idle
                    .max(started.elapsed().saturating_mul(COMPARE_SHARE));
                watch.next_ms = now.saturating_add(millis(pause));
            }
            Err(failed) => watch.give_up(main_key, failed)?,
        }
    }
    let cutoff = as_score(cfg.now_ms().saturating_sub(millis(cfg.min_idle)));
    let client = pick(pool);
    let due: Vec<(Bytes, f64)> = redirect::once(|| {
        client.zrangebyscore(
            cfg.zset_key.as_str(),
            0.0,
            cutoff,
            true,
            Some((0, SWEEP_BATCH)),
        )
    })
    .await
    .map_err(RedisError::stream)?;
    if due.is_empty() {
        return Ok(());
    }
    let mut held_by = HashMap::new();
    if !watch.blind {
        match carriers(pool, cfg, &watch.hasher).await {
            Ok(read) => held_by = read,
            Err(failed) => watch.give_up(main_key, failed)?,
        }
    }

    for (member, score) in due {
        let Some(value) = value_from_member(&member) else {
            forget_member(pool, cfg, &member).await?;
            continue;
        };
        // The member's score is when it was claimed, so the claim of a sweep reads as a claim of
        // the value taken now: nothing takes it again for `min_idle`.
        let until = lease::until(cfg.now_ms(), Duration::ZERO);
        if !lease::claim(pool, &cfg.zset_key, &member, score, until)
            .await
            .map_err(RedisError::stream)?
        {
            continue;
        }
        let hash = watch.hasher.hash_one(value);
        let members = held_by.get(&hash).map_or(1, |held| held.members.max(1));
        let value = value.to_vec();
        let client = pick(pool);
        let wanted = i64::try_from(members).unwrap_or(i64::MAX);
        let copies: Vec<i64> =
            redirect::once(|| client.lpos(processing_key, value.clone(), None, Some(wanted), None))
                .await
                .map_err(RedisError::stream)?;
        if copies.len() >= members {
            if let Err(err) = push_back(pool, main_key, &value).await {
                lease::release(pool, &cfg.zset_key, &member, score, until).await;
                return Err(RedisError::stream(err));
            }
            // The entry is on the queue, so a failure here keeps the claim: moved again at the
            // next read, it would gain a copy with every read that fails.
            take_off(pool, processing_key, &value)
                .await
                .map_err(RedisError::stream)?;
        }
        forget_member(pool, cfg, &member).await?;
        if let Some(held) = held_by.get_mut(&hash) {
            held.members = held.members.saturating_sub(1);
        }
    }
    Ok(())
}

/// Counts the members a scan of the set returns, by the value each carries.
#[derive(Debug, Default)]
struct Tally {
    carriers: HashMap<u64, Carriers>,
    /// The members counted so far: `ZSCAN` may return one again while the set is rehashed.
    counted: HashSet<u64>,
}

impl Tally {
    fn count(&mut self, hasher: &RandomState, member: &[u8]) {
        let Some(value) = value_from_member(member) else {
            return;
        };
        if !self.counted.insert(hasher.hash_one(member)) {
            return;
        }
        let held = self.carriers.entry(hasher.hash_one(value)).or_default();
        held.members += 1;
        if let Some(mark) = mark_of(member) {
            held.marks.push(mark);
        }
    }
}

/// Reads the recovery set, a page at a time, as how many members carry each value.
async fn carriers(
    pool: &Pool,
    cfg: &RecoveryConfig,
    hasher: &RandomState,
) -> Result<HashMap<u64, Carriers>, Failed> {
    let client = pick(pool);
    let mut tally = Tally::default();
    let mut cursor = String::from("0");
    loop {
        // A command of its own: the client's scanning stream goes around the in-process server.
        let page: (String, Vec<Value>) = redirect::once(|| {
            client.custom(
                CustomCommand::new_static("ZSCAN", ClusterHash::FirstKey, false),
                vec![
                    Value::from(cfg.zset_key.as_str()),
                    Value::from(cursor.as_str()),
                    Value::from("COUNT"),
                    Value::from(PAGE),
                ],
            )
        })
        .await
        .map_err(|error| ("ZSCAN", error))?;
        // Members and scores alternate.
        for member in page.1.into_iter().step_by(2) {
            let Some(member) = member.into_bytes() else {
                continue;
            };
            tally.count(hasher, &member);
        }
        cursor = page.0;
        if cursor == "0" {
            return Ok(tally.carriers);
        }
    }
}

/// Tracks the entries of the processing list that have no member: a claim cut before its `ZADD`, or
/// a set that expired.
///
/// A value is tracked only when two comparisons in a row, a `min_idle` apart, both found more
/// copies of it than members, so a claim on its way is left alone. It is tracked with the time of
/// the comparison, so nothing comes back before a whole `min_idle` has passed. The members are
/// named by the value and a number, so instances that find the same copies write the same members.
///
/// The list is read from its old end, where orphans lie and where new claims do not move them.
async fn compare(
    pool: &Pool,
    cfg: &RecoveryConfig,
    watch: &mut Watch,
    processing_key: &str,
) -> Result<(), Failed> {
    let read_page = async |end: i64| {
        let client = pick(pool);
        let page: Result<Vec<Bytes>, Error> =
            redirect::once(|| client.lrange(processing_key, end - PAGE + 1, end)).await;
        page.map_err(|error| ("LRANGE", error))
    };
    let mut end = -1;
    let mut page = read_page(end).await?;
    if page.is_empty() {
        watch.suspects.clear();
        return Ok(());
    }
    let carriers = carriers(pool, cfg, &watch.hasher).await?;
    let mut unmatched: HashMap<u64, usize> = carriers
        .iter()
        .map(|(hash, held)| (*hash, held.members))
        .collect();
    let mut surplus: HashMap<u64, (usize, Bytes)> = HashMap::new();
    loop {
        let read = page.len();
        for value in page {
            let hash = watch.hasher.hash_one(&value[..]);
            match unmatched.get_mut(&hash) {
                Some(left) if *left > 0 => *left -= 1,
                _ => surplus.entry(hash).or_insert((0, value)).0 += 1,
            }
        }
        if i64::try_from(read).map_or(true, |read| read < PAGE) {
            break;
        }
        end -= PAGE;
        page = read_page(end).await?;
    }

    let score = as_score(cfg.now_ms());
    let mut found = Vec::new();
    let mut suspects = HashMap::new();
    for (hash, (count, value)) in surplus {
        let confirmed = watch.suspects.get(&hash).map_or(0, |seen| count.min(*seen));
        if count > confirmed {
            suspects.insert(hash, count - confirmed);
        }
        let taken = carriers.get(&hash).map_or(&[][..], |held| &held.marks);
        found.extend(
            (0..)
                .filter(|number| !taken.contains(number))
                .take(confirmed)
                .map(|number| (score, Value::Bytes(marked_member(number, &value).into()))),
        );
    }
    watch.suspects = suspects;
    if found.is_empty() {
        return Ok(());
    }
    for page in found.chunks(MARKS_PER_COMMAND) {
        let client = pick(pool);
        redirect::once(|| {
            client.zadd::<(), _, _>(
                cfg.zset_key.as_str(),
                Some(SetOptions::NX),
                None,
                false,
                false,
                page.to_vec(),
            )
        })
        .await
        .map_err(|error| ("ZADD", error))?;
    }
    if let Some(ttl) = cfg.ttl {
        let client = pick(pool);
        redirect::once(|| client.pexpire::<(), _>(cfg.zset_key.as_str(), ttl_millis(ttl), None))
            .await
            .map_err(|error| ("PEXPIRE", error))?;
    }
    Ok(())
}

/// Removes a member a sweep is done with.
async fn forget_member(
    pool: &Pool,
    cfg: &RecoveryConfig,
    member: &Bytes,
) -> Result<(), RedisError> {
    let client = pick(pool);
    redirect::once(|| client.zrem::<(), _, _>(cfg.zset_key.as_str(), member.clone()))
        .await
        .map_err(RedisError::stream)
}

/// Sends an orphaned `value` back to the main list.
async fn push_back(pool: &Pool, main_key: &str, value: &[u8]) -> Result<(), Error> {
    let client = pick(pool);
    redirect::once(|| client.lpush::<(), _, _>(main_key, value.to_vec())).await
}

/// Takes one copy of `value`, which is on the main list again, off the processing list.
async fn take_off(pool: &Pool, processing_key: &str, value: &[u8]) -> Result<(), Error> {
    let client = pick(pool);
    redirect::once(|| client.lrem::<(), _, _>(processing_key, 1, value.to_vec())).await
}

#[cfg(test)]
mod tests {
    use fred::error::ErrorKind;

    use super::*;

    #[test]
    fn member_carries_value_after_the_salt() {
        let member = claim_member(b"job-payload");
        assert_eq!(member.len(), SALT_LEN + b"job-payload".len());
        assert_eq!(value_from_member(&member), Some(b"job-payload".as_slice()));
    }

    #[test]
    fn equal_values_get_distinct_members() {
        let a = claim_member(b"dup");
        let b = claim_member(b"dup");
        assert_ne!(
            a, b,
            "the per-claim salt must keep equal values from colliding"
        );
        assert_eq!(value_from_member(&a), value_from_member(&b));
    }

    #[test]
    fn a_marked_member_carries_its_number_and_value() {
        let member = marked_member(3, b"job");
        assert_eq!(value_from_member(&member), Some(b"job".as_slice()));
        assert_eq!(mark_of(&member), Some(3));
        assert_eq!(mark_of(&claim_member(b"job")), None);
    }

    #[test]
    fn a_member_a_scan_returns_twice_counts_once() {
        let hasher = RandomState::new();
        let (claimed, marked) = (claim_member(b"job"), marked_member(0, b"job"));
        let mut tally = Tally::default();
        for member in [&claimed, &marked, &claimed, &marked] {
            tally.count(&hasher, member);
        }
        let held = &tally.carriers[&hasher.hash_one(&b"job"[..])];
        assert_eq!((held.members, held.marks.as_slice()), (2, &[0][..]));
    }

    #[test]
    fn only_a_refusal_for_rights_ends_the_comparisons() {
        let failed = |text: &'static str| ("LRANGE", Error::new(ErrorKind::Unknown, text));
        let mut watch = Watch::default();
        assert!(
            watch
                .give_up("jobs", failed("WRONGTYPE Operation"))
                .is_err()
        );
        assert!(!watch.blind);
        assert!(
            watch
                .give_up("jobs", failed("NOPERM no permissions"))
                .is_ok()
        );
        assert!(watch.blind);
    }

    #[test]
    fn short_member_has_no_value() {
        assert_eq!(value_from_member(&[0u8; SALT_LEN - 1]), None);
    }

    #[test]
    fn ttl_millis_clamps_sub_millisecond_to_one() {
        assert_eq!(ttl_millis(Duration::from_secs(30)), 30_000);
        assert_eq!(ttl_millis(Duration::ZERO), 1);
    }
}
