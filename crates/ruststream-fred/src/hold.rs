//! Holding a pending entry of a claiming subscription until its retry is due.

use std::collections::{BTreeSet, HashMap};
use std::fmt::{self, Debug, Formatter};
use std::mem::replace;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use fred::clients::Client;
use fred::error::Error as FredError;
use fred::interfaces::ClientInterface;
use fred::types::ClientUnblockFlag;
use fred::util::redis_keyslot;
use futures::future::{Either, join_all, select};
use ruststream::AckError;
use tokio::runtime::Handle;
use tokio::sync::{Mutex as RoundLock, Notify};
use tokio::time::{Instant, sleep};
use tracing::warn;

use crate::connection::Connection;
use crate::error::RedisError;
use crate::loopback::Loopback;

pub(crate) mod renewal;

use renewal::{Answer, Answers, Renewal, Way};

/// What a subscription that cannot hold loses, for the warning.
pub(crate) const UNHELD: &str = "the delay rounds up to min_idle on a claiming subscription, and \
                                 a retry on a reclaim one is a copy that starts the delivery count \
                                 over; through an envelope without headers no copy is made: the \
                                 entry stays pending and comes back after min_idle";

/// Whether the server turned a command down for want of a right, which a repeat cannot change.
/// A script's own refusal is worded apart from a command's, and differently before 7.0.
pub(crate) fn refused_for_rights(err: &FredError) -> bool {
    [
        "NOPERM",
        "ACL failure",
        "no permissions",
        "can't run this command",
    ]
    .iter()
    .any(|text| err.details().contains(text))
}

/// What the first command of a settlement found.
enum Claim {
    /// Renewed, with the idle time that was sent.
    Ours(Duration),
    /// Another read took the entry, or it was deleted.
    Gone,
    /// The server no longer runs the renewal for this user.
    Refused,
}

/// How many entries one renewal carries: one script, or one of each command per entry.
const PER_COMMAND: usize = 500;

/// How long after its due time, by this process's clock, a read looks for an entry: the server
/// counts from when it received the command. One that took longer on its way moves the look by that
/// much.
const MARGIN: Duration = Duration::from_millis(10);

/// The pause between two attempts to wake a blocked read.
const WAKE_AGAIN: Duration = Duration::from_millis(20);

/// Stands for a delay no clock can hold.
const FAR: Duration = Duration::from_hours(30 * 365 * 24);

/// The held entries of one claiming or reclaiming subscription.
///
/// A retry keeps its entry pending and this renews its idle time until the retry is due, so Redis
/// never counts the entry again before the delivery that the retry asked for. What the set holds is
/// an id, a count and a due time, never a payload.
pub(crate) struct Hold {
    connection: Arc<Connection>,
    key: Arc<str>,
    group: Arc<str>,
    consumer: String,
    min_idle: Duration,
    way: Way,
    slot: u16,
    /// The in-process server, whose readers a renewal by commands holds back.
    #[cfg_attr(
        not(feature = "testing"),
        allow(dead_code, reason = "read under `testing` only")
    )]
    loopback: Loopback,
    /// The broker's runtime, where the renewals run: the one that subscribes may stop earlier.
    runtime: Handle,
    /// The client a blocked read is on; `None` where the reader does not block on the server.
    blocked: Option<Client>,
    state: Mutex<State>,
    closing: Notify,
    due: Notify,
    /// Held by a round of renewals from its snapshot of the set until its answers are applied.
    round: RoundLock<()>,
    wake_refused: AtomicBool,
    /// Set by a refused renewal: the subscription then retries without a hold.
    refused: AtomicBool,
}

impl Debug for Hold {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Hold")
            .field("key", &self.key)
            .field("group", &self.group)
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct State {
    held: HashMap<String, Held>,
    /// When the entries released or held become readable.
    visible: BTreeSet<Instant>,
    /// The blocking read in flight: its number and when it ends by itself, if it does.
    read: Option<(u64, Option<Instant>)>,
    reads: u64,
    renewing: bool,
    closed: bool,
}

#[derive(Clone, Copy)]
struct Held {
    count: u64,
    due: Instant,
}

/// A retry a window owes: the entry, the count its delivery reported, and when it is due.
/// `None` is a retry with no delay.
#[derive(Debug)]
pub struct Retry {
    pub(crate) id: String,
    pub(crate) count: u64,
    pub(crate) due: Option<Instant>,
}

/// The instant `delay` from now.
pub(crate) fn due_after(delay: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(delay).unwrap_or_else(|| now + FAR)
}

/// The idle time to set on an entry due in `left`: zero, which starts it over, while it takes
/// another renewal, else what makes it fall due by itself.
///
/// The latter is never zero, not even with all of `min_idle` left: a renewal sent late adds the
/// time lost to it, and to a zero it adds nothing. The nanosecond is gone from what is sent.
fn idle_before(left: Duration, min_idle: Duration) -> Duration {
    if left > min_idle {
        Duration::ZERO
    } else {
        min_idle.saturating_sub(left).max(Duration::from_nanos(1))
    }
}

/// Ends the renewals when the subscription is dropped: what is held comes back after `min_idle`.
pub(crate) struct HoldGuard(pub(crate) Arc<Hold>);

impl Drop for HoldGuard {
    fn drop(&mut self) {
        self.0.state().closed = true;
        self.0.closing.notify_one();
    }
}

/// A blocking read in flight, ended with this: a cancelled read must not leave a wake that waits
/// for its end.
pub(crate) struct Reading<'a>(&'a Hold);

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        self.0.state().read = None;
    }
}

/// What a subscription's hold is made of.
pub(crate) struct Spec<'a> {
    pub(crate) connection: Arc<Connection>,
    pub(crate) key: &'a str,
    pub(crate) group: &'a str,
    pub(crate) consumer: &'a str,
    pub(crate) min_idle: Duration,
    /// Whether the renewals are made by the script.
    pub(crate) verify_owner: bool,
    /// The client a blocked read is on; `None` where the reader does not block on the server.
    pub(crate) blocked: Option<Client>,
    pub(crate) runtime: Handle,
    pub(crate) loopback: Loopback,
}

impl Hold {
    /// Asks, on the node that serves the stream, for what its renewals need.
    ///
    /// # Errors
    ///
    /// Why the subscription cannot hold: the command the user may not run, or the server's
    /// refusal.
    pub(crate) async fn load(spec: Spec<'_>) -> Result<Arc<Self>, String> {
        let slot = redis_keyslot(spec.key.as_bytes());
        let way = Way::start(
            &spec.connection,
            slot,
            spec.key,
            spec.group,
            spec.consumer,
            spec.verify_owner,
        )
        .await?;
        Ok(Arc::new(Self {
            connection: spec.connection,
            key: spec.key.into(),
            group: spec.group.into(),
            consumer: spec.consumer.to_owned(),
            min_idle: spec.min_idle,
            way,
            slot,
            loopback: spec.loopback,
            runtime: spec.runtime,
            blocked: spec.blocked,
            state: Mutex::default(),
            closing: Notify::new(),
            due: Notify::new(),
            round: RoundLock::default(),
            wake_refused: AtomicBool::new(false),
            refused: AtomicBool::new(false),
        }))
    }

    /// Whether a renewal was refused, after which nothing is held.
    pub(crate) fn refused(&self) -> bool {
        self.refused.load(Ordering::Relaxed)
    }

    #[cold]
    fn give_up(&self, error: &FredError) {
        self.state().held.clear();
        if !self.refused.swap(true, Ordering::Relaxed) {
            warn!(
                subscription = &*self.key,
                group = &*self.group,
                %error,
                cost = UNHELD,
                "a renewal was refused: a retry on this subscription no longer holds the entry"
            );
        }
    }

    /// Lets go of the held entries among those the subscription's own read delivers: each is a
    /// new delivery, and after a move of the group Redis counts it from one again, which the
    /// renewal cannot tell from the delivery it held.
    pub(crate) async fn delivered<'a>(&self, ids: impl Iterator<Item = &'a str>) {
        let mut taken = self.state().take(ids);
        if taken.is_empty() || self.round.try_lock().is_ok() {
            return;
        }
        // A round in flight may reach the server after the read did, and set the idle time of the
        // new delivery to the old one's. Once it has answered, that time starts over.
        drop(self.round.lock().await);
        // Boxed, as in `settle`: a read does not carry the renewal's future.
        let answers = Box::pin(self.renew(&mut taken, Instant::now(), None)).await;
        if let Some(error) = answers.error {
            warn!(
                subscription = &*self.key,
                group = &*self.group,
                entries = taken.len(),
                %error,
                "a delivered entry may keep the idle time of its hold and be claimed early"
            );
        }
    }

    /// Releases the entry to be claimed at once. `false` when the renewal is refused, and the
    /// retry is the caller's to make without a hold.
    pub(crate) async fn retry_now(
        self: &Arc<Self>,
        id: &str,
        count: u64,
    ) -> Result<bool, AckError> {
        match self.settle(id, count, self.min_idle).await? {
            Claim::Ours(_) => self.readable_at(Instant::now()),
            Claim::Gone => {}
            Claim::Refused => return Ok(false),
        }
        Ok(true)
    }

    /// Holds the entry until `delay` has passed. Resolves once Redis has the entry; `false` as in
    /// [`retry_now`](Self::retry_now).
    pub(crate) async fn retry_after(
        self: &Arc<Self>,
        id: &str,
        count: u64,
        delay: Duration,
    ) -> Result<bool, AckError> {
        let due = due_after(delay);
        // A delay within `min_idle` is one command: the entry falls due by itself.
        let idle = idle_before(delay, self.min_idle);
        match self.settle(id, count, idle).await? {
            Claim::Ours(sent) => self.keep(id.to_owned(), count, due, delay, sent),
            Claim::Gone => {}
            Claim::Refused => return Ok(false),
        }
        Ok(true)
    }

    /// Makes the retries a window owes, [`PER_COMMAND`] to a renewal, and says how many
    /// renewals that took. A refused renewal leaves the entries pending.
    ///
    /// # Errors
    ///
    /// The first failed command's; its entries stay pending and come back after `min_idle`.
    pub(crate) async fn retry_all(
        self: &Arc<Self>,
        mut retries: Vec<Retry>,
    ) -> (usize, Result<(), FredError>) {
        let mut commands = 0;
        let mut failed = Ok(());
        while !retries.is_empty() {
            let rest = retries.split_off(retries.len().min(PER_COMMAND));
            let now = Instant::now();
            let mut renewals: Vec<Renewal> = retries
                .iter()
                .map(|retry| Renewal {
                    id: retry.id.clone(),
                    count: retry.count,
                    idle: retry.due.map_or(self.min_idle, |due| {
                        idle_before(due.saturating_duration_since(now), self.min_idle)
                    }),
                })
                .collect();
            commands += 1;
            let answers = self.renew(&mut renewals, now, None).await;
            self.retried(retries, &renewals, &answers.each, now);
            match answers.error {
                Some(err) if refused_for_rights(&err) => {
                    self.give_up(&err);
                    break;
                }
                Some(err) => failed = failed.and(Err(err)),
                None => {}
            }
            retries = rest;
        }
        (commands, failed)
    }

    /// What follows one renewal of [`retry_all`](Self::retry_all), computed at `at`.
    fn retried(
        self: &Arc<Self>,
        retries: Vec<Retry>,
        renewals: &[Renewal],
        answers: &[Answer],
        at: Instant,
    ) {
        for ((retry, renewal), answer) in retries.into_iter().zip(renewals).zip(answers) {
            match (answer, retry.due) {
                (Answer::Held, Some(due)) => {
                    let left = due.saturating_duration_since(at);
                    self.keep(retry.id, retry.count, due, left, renewal.idle);
                }
                (Answer::Held, None) => self.readable_at(Instant::now()),
                (Answer::Gone, _) => self.lost(&retry.id),
                (Answer::Failed, _) => {}
            }
        }
    }

    /// Takes over an entry whose first renewal, computed `delay` before it is due and setting the
    /// idle time `sent`, was just answered: one due later than `min_idle` is renewed until then.
    fn keep(
        self: &Arc<Self>,
        id: String,
        count: u64,
        due: Instant,
        delay: Duration,
        sent: Duration,
    ) {
        // The server counts what is left from when the command reached it, at the latest now.
        let mut readable = due_after(self.min_idle.saturating_sub(sent));
        if delay > self.min_idle {
            readable = due;
            let mut state = self.state();
            // A dropped subscription renews nothing: the entry comes back after `min_idle`.
            if state.closed {
                return;
            }
            state.held.insert(id, Held { count, due });
            if !replace(&mut state.renewing, true) {
                self.runtime.spawn(Arc::clone(self).renew_until_empty());
            }
        }
        self.readable_at(readable + MARGIN);
    }

    /// The first renewal of a settlement.
    async fn settle(&self, id: &str, count: u64, idle: Duration) -> Result<Claim, AckError> {
        let mut renewal = [Renewal {
            id: id.to_owned(),
            count,
            idle,
        }];
        // Boxed, so that a delivery that is acknowledged does not carry the renewal's future.
        let answers = Box::pin(self.renew(&mut renewal, Instant::now(), None)).await;
        match answers {
            Answers {
                error: Some(err), ..
            } if refused_for_rights(&err) => {
                self.give_up(&err);
                Ok(Claim::Refused)
            }
            Answers {
                error: Some(err), ..
            } => Err(AckError::Broker(Box::new(RedisError::stream(err)))),
            Answers { each, .. } if each.contains(&Answer::Gone) => {
                self.lost(id);
                Ok(Claim::Gone)
            }
            Answers { .. } => Ok(Claim::Ours(renewal[0].idle)),
        }
    }

    #[cold]
    fn lost(&self, id: &str) {
        warn!(
            subscription = &*self.key,
            group = &*self.group,
            entry = id,
            "a held entry is no longer this consumer's: another read took it, or it was deleted"
        );
    }

    fn period(&self) -> Duration {
        (self.min_idle / 3).max(Duration::from_millis(1))
    }

    async fn renew_until_empty(self: Arc<Self>) {
        let mut next = Instant::now() + self.period();
        loop {
            select(
                pin!(self.connection.sleep_until_or_closed(next)),
                pin!(self.closing.notified()),
            )
            .await;
            next = Instant::now() + self.period();
            let in_flight = self.round.lock().await;
            let mut round = {
                let mut state = self.state();
                if state.closed || self.connection.is_closed() {
                    state.renewing = false;
                    return;
                }
                state.round(self.min_idle)
            };
            // The commands of a round leave together, before anything else runs: in process, a
            // clock moved past several periods makes the server's idle timers fall due with this
            // round, and a read between two commands would claim entries that are not due yet.
            // One period for the whole round, so that a failed one still leaves a whole one before
            // `min_idle`.
            let at = Instant::now();
            let until = at + self.period();
            let chunks = round.chunks_mut(PER_COMMAND);
            let answers =
                join_all(chunks.map(|renewals| self.renew(renewals, at, Some(until)))).await;
            for (renewals, answers) in round.chunks(PER_COMMAND).zip(answers) {
                self.renewed(renewals, answers);
            }
            drop(in_flight);
            if self.idle() {
                return;
            }
        }
    }

    /// Whether nothing is left to renew, which ends the task.
    fn idle(&self) -> bool {
        let mut state = self.state();
        state.renewing = !state.held.is_empty();
        !state.renewing
    }

    /// Drops from the set what one renewal of a round finished with: the entries that are no
    /// longer the consumer's, and those that now fall due by themselves.
    fn renewed(&self, renewals: &[Renewal], answers: Answers) {
        match answers.error {
            Some(error) if refused_for_rights(&error) => return self.give_up(&error),
            Some(error) => warn!(
                subscription = &*self.key,
                group = &*self.group,
                entries = answers.each.iter().filter(|answer| **answer == Answer::Failed).count(),
                %error,
                "renewing held entries failed; they are tried again"
            ),
            None => {}
        }
        let now = Instant::now();
        let mut late = false;
        let mut state = self.state();
        for (renewal, answer) in renewals.iter().zip(answers.each) {
            // A later delivery of the same entry may be held by now, at a higher count.
            let Some(entry) = state
                .held
                .get(&renewal.id)
                .copied()
                .filter(|entry| entry.count == renewal.count)
            else {
                continue;
            };
            match answer {
                Answer::Gone => {
                    state.held.remove(&renewal.id);
                    self.lost(&renewal.id);
                }
                Answer::Held if !renewal.idle.is_zero() => {
                    state.held.remove(&renewal.id);
                    // The server counts what is left from when the renewal reached it, at the
                    // latest now: past the due time of a renewal long on its way.
                    let readable = now + self.min_idle.saturating_sub(renewal.idle);
                    if readable > entry.due + MARGIN {
                        state.visible.insert(readable + MARGIN);
                        late = true;
                    }
                }
                Answer::Held | Answer::Failed => {}
            }
        }
        drop(state);
        if late {
            self.due.notify_one();
        }
    }

    /// Records when an entry becomes readable and wakes a reader that would sleep past it.
    fn readable_at(self: &Arc<Self>, at: Instant) {
        let mut state = self.state();
        state.visible.insert(at);
        let read = state.read;
        drop(state);
        self.due.notify_one();
        if let Some((read, until)) = read
            && until.is_none_or(|until| at < until)
            && self.blocked.is_some()
            && !self.wake_refused.load(Ordering::Relaxed)
        {
            self.runtime.spawn(Arc::clone(self).wake(read, until));
        }
    }

    /// Ends the blocking read `read`, which would otherwise keep the wake-up time it saw first.
    async fn wake(self: Arc<Self>, read: u64, until: Option<Instant>) {
        let Some(client) = &self.blocked else {
            return;
        };
        // Repeated while the same read is in flight: `CLIENT UNBLOCK` that overtakes the read on
        // its way to the server does nothing.
        while until.is_none_or(|until| Instant::now() < until)
            && self.state().read.is_some_and(|(now, _)| now == read)
        {
            if let Err(error) = client.unblock_self(Some(ClientUnblockFlag::Timeout)).await
                && !error.details().contains("not blocked")
            {
                self.wake_refused.store(true, Ordering::Relaxed);
                warn!(
                    subscription = &*self.key,
                    %error,
                    "a blocked read cannot be woken; a retry may be late by up to one block"
                );
                return;
            }
            sleep(WAKE_AGAIN).await;
        }
    }

    /// Starts a blocking read: how long it may block without sleeping past a held entry. Zero is
    /// the server's wait without a limit. The read is in flight until the guard is dropped.
    pub(crate) fn begin_read(&self, block: Duration) -> (Duration, Reading<'_>) {
        let now = Instant::now();
        let mut state = self.state();
        state.passed(now);
        let unlimited = block.is_zero();
        let block = if unlimited && state.visible.is_empty() {
            block
        } else {
            state.until_next(now, if unlimited { Duration::MAX } else { block })
        };
        state.reads += 1;
        let until = (!block.is_zero()).then(|| due_after(block));
        state.read = Some((state.reads, until));
        drop(state);
        (block, Reading(self))
    }

    /// Whether an entry became readable since the last call.
    pub(crate) fn take_due(&self) -> bool {
        self.state().passed(Instant::now())
    }

    /// Sleeps between two reads that do not block on the server: `block`, or until a held entry is
    /// readable.
    pub(crate) async fn pause(&self, block: Duration) {
        let until = due_after(block);
        loop {
            let now = Instant::now();
            let left = self
                .state()
                .until_next(now, until.saturating_duration_since(now));
            // A new entry may be due before the sleep ends.
            let woken = self.due.notified();
            if matches!(
                select(pin!(sleep(left)), pin!(woken)).await,
                Either::Left(_)
            ) {
                return;
            }
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("held entries poisoned")
    }
}

impl State {
    /// Takes the named entries out of the set, and answers a renewal for each that was in it: its
    /// delivery count started over, and its idle time is to start now.
    fn take<'a>(&mut self, ids: impl Iterator<Item = &'a str>) -> Vec<Renewal> {
        if self.held.is_empty() {
            return Vec::new();
        }
        ids.filter_map(|id| {
            self.held.remove(id).map(|_| Renewal {
                id: id.to_owned(),
                count: 1,
                idle: Duration::ZERO,
            })
        })
        .collect()
    }

    /// The renewal each held entry is due now.
    fn round(&self, min_idle: Duration) -> Vec<Renewal> {
        let now = Instant::now();
        self.held
            .iter()
            .map(|(id, held)| {
                let left = held.due.saturating_duration_since(now);
                Renewal {
                    id: id.clone(),
                    count: held.count,
                    // Zero keeps the entry; anything else is its last renewal.
                    idle: idle_before(left, min_idle),
                }
            })
            .collect()
    }

    /// Forgets the instants that have passed, telling whether there was one.
    fn passed(&mut self, now: Instant) -> bool {
        let mut passed = false;
        while self.visible.first().is_some_and(|at| *at <= now) {
            self.visible.pop_first();
            passed = true;
        }
        passed
    }

    /// `limit`, cut short at the next instant an entry becomes readable.
    fn until_next(&self, now: Instant, limit: Duration) -> Duration {
        self.visible
            .first()
            .map_or(limit, |at| limit.min(at.saturating_duration_since(now)))
            // A due entry must not turn into `BLOCK 0`, which waits for ever.
            .max(Duration::from_millis(1))
    }
}
