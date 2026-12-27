//! The two ways a hold renews the idle time of its entries: what each asks for at the start, and
//! how it sends a renewal.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use std::{mem, ptr};

use fred::clients::Client;
use fred::error::{Error as FredError, ErrorKind};
use fred::interfaces::ClientLike;
use fred::types::config::Options;
use fred::types::{ClusterHash, CustomCommand, Value};
use futures::future::join_all;
use tokio::time::Instant;

use super::{Hold, refused_for_rights};
use crate::connection::{Connection, pick};
#[cfg(feature = "testing")]
use crate::in_process::Server;
use crate::redirect;

/// Renews the idle time of the entries that are still the consumer's, checking and renewing each in
/// one step on the server.
///
/// `KEYS[1]` is the stream. `ARGV` is the group, the consumer, then for each entry its id, the
/// delivery count the read reported and the idle time to set in milliseconds. The answer lists the
/// ids still held.
///
/// The delivery count is the guard: every claim of an entry raises it, so a count that moved means
/// another read took the entry, this consumer's own included. `JUSTID` leaves the count as it is,
/// which makes a repeat of the script safe.
/// A read of new entries after a move of the group starts the count over instead; the reader takes
/// what it delivers out of the set ([`Hold::delivered`]).
pub(crate) const RENEW_SCRIPT: &str = r"
local held = {}
for i = 3, #ARGV, 3 do
  local id = ARGV[i]
  local p = redis.call('XPENDING', KEYS[1], ARGV[1], id, id, 1)[1]
  if p and p[2] == ARGV[2] and p[4] == tonumber(ARGV[i + 1]) then
    if redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, id, 'IDLE', ARGV[i + 2], 'JUSTID')[1] then
      held[#held + 1] = id
    end
  end
end
return held
";

/// Names the first command of a scripted renewal the user may not run, or nothing.
///
/// `KEYS[1]` is the stream, `ARGV` the group and the consumer. `redis.acl_check_cmd` runs none of
/// them, so the probe touches nothing, and running it through `EVAL` proves that right. A server
/// that cannot be asked (older than 7.0) answers nothing, and its first refused renewal tells.
pub(crate) const PROBE_SCRIPT: &str = r"
local may = redis.acl_check_cmd
if not may then return '' end
if not may('EVALSHA', '0', 1, KEYS[1]) then return 'EVALSHA' end
if not may('XPENDING', KEYS[1], ARGV[1], '-', '+', 1) then return 'XPENDING' end
if not may('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, '0-0') then return 'XCLAIM' end
return ''
";

/// How many times a renewal is tried: by commands it asks and then claims, by script it runs it.
const ATTEMPTS: usize = 2;

/// The error of a command that was not sent, because its deadline had passed.
const NO_TIME_LEFT: &str = "no time is left to renew the held entries";

/// How a subscription renews the entries it holds.
pub(super) enum Way {
    /// `XPENDING`, then an `XCLAIM` guarded by the idle time the server reported.
    Commands,
    /// [`RENEW_SCRIPT`], which `RedisStream::verify_owner` asks for.
    Script { sha: String },
}

/// One entry to renew.
pub(super) struct Renewal {
    pub(super) id: String,
    pub(super) count: u64,
    /// The idle time to set. Zero starts it over. A value above zero aims at a due time, so a
    /// renewal adds what passed before it was sent, and leaves here what it sent.
    pub(super) idle: Duration,
}

/// What a renewal found of one entry.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Answer {
    Held,
    /// Another read took the entry, or it was deleted.
    Gone,
    /// No answer: the entry may still be the consumer's.
    Failed,
}

/// What a renewal found of its entries, in their order, and why some have no answer.
pub(super) struct Answers {
    pub(super) each: Vec<Answer>,
    /// Set whenever an entry [`Failed`](Answer::Failed).
    pub(super) error: Option<FredError>,
    /// Whether an error of the latest attempt keeps the repeat on the client that got it.
    keep: bool,
}

impl Answers {
    /// Notes an entry's error, and whether it keeps the client. `error` holds the last one only, so
    /// one that keeps the client is remembered apart.
    fn fail(&mut self, error: FredError, keep: bool) {
        self.keep |= keep;
        self.error = Some(error);
    }
}

impl Way {
    /// Asks for what the renewals of the stream in `slot` need, touching no entry.
    ///
    /// # Errors
    ///
    /// Why the subscription cannot hold this way: the command the user may not run, or the
    /// server's refusal.
    pub(super) async fn start(
        connection: &Arc<Connection>,
        slot: u16,
        key: &str,
        group: &str,
        consumer: &str,
        verify_owner: bool,
    ) -> Result<Self, String> {
        if verify_owner {
            return Self::load(connection, slot, key, group, consumer).await;
        }
        // No entry can have the id `0-0`, so neither command touches one. `XCLAIM` creates the
        // consumer all the same, which the subscription's first read does anyway.
        for (name, args) in [
            ("XPENDING", vec![key, group, "0-0", "0-0", "1"]),
            ("XCLAIM", vec![key, group, consumer, "0", "0-0", "JUSTID"]),
        ] {
            let asked = redirect::once(|| {
                let command = CustomCommand::new_static(name, ClusterHash::Custom(slot), false);
                pick(connection.pool()).custom::<Value, &str>(command, args.clone())
            })
            .await;
            match asked {
                Ok(_) => {}
                Err(err) if refused_for_rights(&err) => {
                    return Err(format!("no right to run {name}"));
                }
                Err(err) => return Err(err.details().to_owned()),
            }
        }
        Ok(Self::Commands)
    }

    /// Asks for the rights of a scripted renewal and loads its script.
    async fn load(
        connection: &Arc<Connection>,
        slot: u16,
        key: &str,
        group: &str,
        consumer: &str,
    ) -> Result<Self, String> {
        let missing: String = redirect::once(|| {
            let command = CustomCommand::new_static("EVAL", ClusterHash::Custom(slot), false);
            let args = vec![PROBE_SCRIPT, "1", key, group, consumer];
            pick(connection.pool()).custom(command, args)
        })
        .await
        .map_err(|err| err.details().to_owned())?;
        if !missing.is_empty() {
            return Err(format!("no right to run {missing}"));
        }
        let sha: String = redirect::once(|| {
            let command = CustomCommand::new_static("SCRIPT", ClusterHash::Custom(slot), false);
            pick(connection.pool()).custom(command, vec!["LOAD", RENEW_SCRIPT])
        })
        .await
        .map_err(|err: FredError| err.details().to_owned())?;
        Ok(Self::Script { sha })
    }
}

impl Hold {
    /// Renews `renewals`, whose idle times were computed at `at`.
    ///
    /// `until` bounds both attempts together; without it each attempt has a
    /// [`period`](Self::period) of its own.
    pub(super) async fn renew(
        &self,
        renewals: &mut [Renewal],
        at: Instant,
        until: Option<Instant>,
    ) -> Answers {
        match &self.way {
            Way::Commands => self.ask_then_claim(renewals, at, until).await,
            Way::Script { sha } => self.run_script(sha, renewals, at, until).await,
        }
    }

    async fn ask_then_claim(
        &self,
        renewals: &mut [Renewal],
        at: Instant,
        until: Option<Instant>,
    ) -> Answers {
        // On a server the second trip follows the first at once; the test clock can be moved past
        // several idle times between them, so the in-process readers wait it out.
        #[cfg(feature = "testing")]
        let _between = self.loopback.server().map(Server::hold_reads);
        let mut answers = Answers {
            each: vec![Answer::Failed; renewals.len()],
            error: None,
            keep: false,
        };
        let mut client = pick(self.connection.pool());
        for attempt in 0..ATTEMPTS {
            let open: Vec<usize> = (0..renewals.len())
                .filter(|&entry| answers.each[entry] == Answer::Failed)
                .collect();
            let now = Instant::now();
            let deadline = until.unwrap_or_else(|| now + self.period());
            if open.is_empty() || (attempt > 0 && deadline <= now) {
                break;
            }
            // A claim that timed out may still be on its way, and a repeat on another connection
            // would overtake it and take back an entry that fell due and was claimed in between;
            // after a redirect this client is the one that has the new slot map. A question that
            // timed out only reads, so its repeat may overtake it. Any other error leaves nothing
            // queued here. A connection that broke may still report itself connected.
            if attempt > 0 {
                let pool = self.connection.pool().clients();
                client = repeat_on(
                    pool,
                    client,
                    mem::take(&mut answers.keep),
                    Client::is_connected,
                );
            }
            let ours = self
                .ask(client, renewals, &open, deadline, &mut answers)
                .await;
            self.claim(client, renewals, &ours, at, deadline, &mut answers)
                .await;
            if answers.error.as_ref().is_some_and(refused_for_rights) {
                break;
            }
        }
        if !answers.each.contains(&Answer::Failed) {
            answers.error = None;
        }
        answers
    }

    /// Which of the `open` entries are still the consumer's at the count held, each with the idle
    /// time the server reports.
    async fn ask(
        &self,
        client: &Client,
        renewals: &[Renewal],
        open: &[usize],
        deadline: Instant,
        answers: &mut Answers,
    ) -> Vec<(usize, u64)> {
        let commands = || {
            open.iter().map(|&entry| {
                let id = &renewals[entry].id;
                vec![
                    self.key.to_string(),
                    self.group.to_string(),
                    id.clone(),
                    id.clone(),
                    "1".to_owned(),
                ]
            })
        };
        let mut rows = self
            .send(client, "XPENDING", commands(), deadline, None)
            .await;
        // It only reads, so one a redirect refused is simply asked again.
        if rows
            .iter()
            .any(|row| row.as_ref().is_err_and(redirect::refused))
        {
            rows = self
                .send(client, "XPENDING", commands(), deadline, None)
                .await;
        }
        let mut ours = Vec::with_capacity(open.len());
        for (&entry, row) in open.iter().zip(rows) {
            match row.and_then(Value::convert::<Vec<(String, String, u64, u64)>>) {
                Ok(row) => match row.first() {
                    Some((_, consumer, idle, count))
                        if *consumer == self.consumer && *count == renewals[entry].count =>
                    {
                        ours.push((entry, *idle));
                    }
                    _ => answers.each[entry] = Answer::Gone,
                },
                Err(err) => {
                    let keep = redirect::refused(&err);
                    answers.fail(err, keep);
                }
            }
        }
        ours
    }

    /// Claims what [`ask`](Self::ask) found, each entry only if nothing has started its idle time
    /// over since: that time is the least the claim accepts.
    async fn claim(
        &self,
        client: &Client,
        renewals: &mut [Renewal],
        ours: &[(usize, u64)],
        at: Instant,
        deadline: Instant,
        answers: &mut Answers,
    ) {
        let late = at.elapsed();
        let commands = ours.iter().map(|&(entry, seen)| {
            let renewal = &renewals[entry];
            vec![
                self.key.to_string(),
                self.group.to_string(),
                self.consumer.clone(),
                seen.to_string(),
                renewal.id.clone(),
                "IDLE".to_owned(),
                aimed(renewal.idle, late).as_millis().to_string(),
                "JUSTID".to_owned(),
            ]
        });
        // Sent once: a second run finds the idle time the first one set and answers that the entry
        // is not there to claim. One without an answer is asked for again instead.
        let claimed = self
            .send(client, "XCLAIM", commands, deadline, Some(1))
            .await;
        for (&(entry, _), claimed) in ours.iter().zip(claimed) {
            match claimed.and_then(Value::convert::<Vec<String>>) {
                Ok(ids) if ids.is_empty() => answers.each[entry] = Answer::Gone,
                Ok(_) => {
                    answers.each[entry] = Answer::Held;
                    renewals[entry].idle = aimed(renewals[entry].idle, late);
                }
                Err(err) => {
                    let keep = claim_keeps_client(&err);
                    answers.fail(err, keep);
                }
            }
        }
    }

    /// Sends one `name` command for each set of arguments, all before the first answer, and answers
    /// for each.
    ///
    /// Not a fred `Pipeline`: one that waits for a reconnect is sent after it even when its caller
    /// has given up, and a claim that late may take back an entry the repeat has let go. A command
    /// of its own is dropped then.
    async fn send(
        &self,
        client: &Client,
        name: &'static str,
        commands: impl Iterator<Item = Vec<String>>,
        deadline: Instant,
        max_attempts: Option<u32>,
    ) -> Vec<Result<Value, FredError>> {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            let late = FredError::new(ErrorKind::Timeout, NO_TIME_LEFT);
            return commands.map(|_| Err(late.clone())).collect();
        }
        let options = Options {
            timeout: Some(left),
            max_attempts,
            ..Options::default()
        };
        let client = client.with_options(&options);
        let client = &client;
        join_all(commands.map(|args| {
            let command = CustomCommand::new_static(name, ClusterHash::Custom(self.slot), false);
            async move { client.custom::<Value, String>(command, args).await }
        }))
        .await
    }

    /// Runs [`RENEW_SCRIPT`], and again on another client when the first run gets no answer.
    /// Unlike a claim, a run held up is safe to overtake: the script itself checks the consumer
    /// and the delivery count.
    async fn run_script(
        &self,
        sha: &str,
        renewals: &mut [Renewal],
        at: Instant,
        until: Option<Instant>,
    ) -> Answers {
        let mut answers = Answers {
            each: vec![Answer::Failed; renewals.len()],
            error: None,
            keep: false,
        };
        let mut client = pick(self.connection.pool());
        for attempt in 0..ATTEMPTS {
            let now = Instant::now();
            let deadline = until.unwrap_or_else(|| now + self.period());
            if attempt > 0 {
                if deadline <= now {
                    break;
                }
                let pool = self.connection.pool().clients();
                client = repeat_on(
                    pool,
                    client,
                    mem::take(&mut answers.keep),
                    Client::is_connected,
                );
            }
            let late = at.elapsed();
            let mut args = vec![
                "1".to_owned(),
                self.key.to_string(),
                self.group.to_string(),
                self.consumer.clone(),
            ];
            for renewal in renewals.iter() {
                args.push(renewal.id.clone());
                args.push(renewal.count.to_string());
                args.push(aimed(renewal.idle, late).as_millis().to_string());
            }
            // The repeat may meet a connection that broke with the first and has not noticed. No
            // other one follows it, so its client keeps it for the reconnect.
            let max_attempts = (attempt + 1 < ATTEMPTS).then_some(1);
            let run = |name, script| self.eval(client, name, script, &args, deadline, max_attempts);
            let held = match redirect::once(|| run("EVALSHA", sha)).await {
                // The node that serves the key now never had the script; `EVAL` leaves it there.
                Err(err) if err.details().starts_with("NOSCRIPT") => {
                    redirect::once(|| run("EVAL", RENEW_SCRIPT)).await
                }
                other => other,
            };
            match held {
                Ok(held) => {
                    let held: HashSet<String> = held.into_iter().collect();
                    for (renewal, answer) in renewals.iter_mut().zip(&mut answers.each) {
                        *answer = if held.contains(&renewal.id) {
                            renewal.idle = aimed(renewal.idle, late);
                            Answer::Held
                        } else {
                            Answer::Gone
                        };
                    }
                    answers.error = None;
                    break;
                }
                Err(err) if refused_for_rights(&err) => {
                    answers.fail(err, false);
                    break;
                }
                Err(err) => {
                    let keep = redirect::refused(&err);
                    answers.fail(err, keep);
                }
            }
        }
        answers
    }

    /// Sends one run of the renewal script, `script` being its text or its hash as `name` asks.
    ///
    /// With `max_attempts` of one, a connection that breaks under it fails it at once: a client
    /// that kept it for its own reconnect would leave the repeat no time. A run sent again is safe,
    /// see [`RENEW_SCRIPT`].
    async fn eval(
        &self,
        client: &Client,
        name: &'static str,
        script: &str,
        args: &[String],
        deadline: Instant,
        max_attempts: Option<u32>,
    ) -> Result<Vec<String>, FredError> {
        let left = deadline.saturating_duration_since(Instant::now());
        // `fred` takes a timeout of zero for none at all.
        if left.is_zero() {
            return Err(FredError::new(ErrorKind::Timeout, NO_TIME_LEFT));
        }
        let options = Options {
            timeout: Some(left),
            max_attempts,
            ..Options::default()
        };
        let mut all = vec![script.to_owned()];
        all.extend_from_slice(args);
        let command = CustomCommand::new_static(name, ClusterHash::Custom(self.slot), false);
        client.with_options(&options).custom(command, all).await
    }
}

/// The idle time to set `late` after it was computed: zero starts the idle time over, and a value
/// above zero aims at a due time.
fn aimed(idle: Duration, late: Duration) -> Duration {
    if idle.is_zero() { idle } else { idle + late }
}

/// Whether `err`, a claim's, keeps the repeat on the client that got it. A claim that was not sent
/// is not on its way.
fn claim_keeps_client(err: &FredError) -> bool {
    (*err.kind() == ErrorKind::Timeout && err.details() != NO_TIME_LEFT) || redirect::refused(err)
}

/// The client of the attempt that follows one on `failed`: `failed` itself where it is kept and
/// still connected, else the next connected one of the pool, and `failed` when there is no other.
///
/// Not `Pool::next_connected`, which may answer `failed` again.
fn repeat_on<'pool, C>(
    pool: &'pool [C],
    failed: &'pool C,
    keep: bool,
    connected: impl Fn(&C) -> bool,
) -> &'pool C {
    if keep && connected(failed) {
        return failed;
    }
    let after = pool
        .iter()
        .position(|client| ptr::eq(client, failed))
        .map_or(0, |at| at + 1);
    pool.iter()
        .cycle()
        .skip(after)
        .take(pool.len())
        .find(|&client| !ptr::eq(client, failed) && connected(client))
        .unwrap_or(failed)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Which of the pool `[0, 1, 2]` the repeat goes to after one on `failed`.
    fn after(failed: usize, keep: bool, connected: [bool; 3]) -> usize {
        let pool = [0, 1, 2];
        *repeat_on(&pool, &pool[failed], keep, |&client| connected[client])
    }

    #[test]
    fn an_idle_time_sent_late_still_aims_at_the_due_time() {
        let late = Duration::from_millis(300);
        let second = Duration::from_secs(1);
        assert_eq!(aimed(second, late), Duration::from_millis(1300));
        // Zero starts the idle time over whenever it is sent.
        assert_eq!(aimed(Duration::ZERO, late), Duration::ZERO);
    }

    #[test]
    fn the_repeat_leaves_the_client_for_another_connected_one() {
        assert_eq!(after(0, false, [true, true, true]), 1);
        assert_eq!(after(1, false, [true, true, true]), 2);
        assert_eq!(after(2, false, [true, true, true]), 0);
        assert_eq!(after(0, false, [true, false, true]), 2);
    }

    #[test]
    fn with_no_other_client_connected_the_repeat_stays() {
        assert_eq!(after(1, false, [false, true, false]), 1);
        assert_eq!(after(1, false, [false, false, false]), 1);
        let pool = [0];
        assert_eq!(*repeat_on(&pool, &pool[0], false, |_| true), 0);
    }

    #[test]
    fn a_kept_client_is_left_only_once_it_is_disconnected() {
        assert_eq!(after(1, true, [true, true, true]), 1);
        assert_eq!(after(1, true, [true, false, true]), 2);
    }

    #[test]
    fn a_claims_timeout_and_a_redirect_keep_the_client() {
        let timeout = FredError::new(ErrorKind::Timeout, "Request timed out.");
        let redirect = FredError::new(ErrorKind::Routing, "Too many redirections.");
        assert!(claim_keeps_client(&timeout));
        assert!(claim_keeps_client(&redirect));
    }

    #[test]
    fn any_other_error_of_a_claim_lets_the_client_go() {
        for (kind, details) in [
            (ErrorKind::IO, "Connection closed."),
            (ErrorKind::Unknown, "Failed to route command."),
            (ErrorKind::Routing, "Failed to route command."),
            (ErrorKind::Unknown, "ERR unknown command"),
            (ErrorKind::Timeout, NO_TIME_LEFT),
        ] {
            let error = FredError::new(kind, details);
            assert!(!claim_keeps_client(&error), "{error:?}");
        }
    }
}
