//! Claims on the in-process server: `XAUTOCLAIM`, `XCLAIM`, and the timers that make a pending
//! entry claimable.

use std::time::Duration;

use bytes::Bytes;
use fred::error::Error;
use fred::types::Value;
use tokio::time::Instant;

use super::{Id, entry_value, no_group};
use crate::in_process::args::{Args, server_error, syntax};
use crate::in_process::{Server, State};

impl State {
    /// Times every entry pending in `group` to come due for a reader that claims at `min_idle`:
    /// one idle long enough already is due now.
    pub(in crate::in_process) fn arm_claims(
        &mut self,
        server: &Server,
        key: &Bytes,
        group: &Bytes,
        min_idle: Duration,
    ) {
        let now = Server::now();
        let pending: Vec<Id> = self
            .keys
            .stream(key, now)
            .ok()
            .flatten()
            .and_then(|stream| stream.groups.get(group))
            .map(|group| group.pending.keys().copied().collect())
            .unwrap_or_default();
        for id in pending {
            self.time_claim(server, key, group, id, min_idle);
        }
    }

    /// Marks `id` claimable once it has been idle for `min_idle`: now, or on a timer.
    fn time_claim(
        &mut self,
        server: &Server,
        key: &Bytes,
        group: &Bytes,
        id: Id,
        min_idle: Duration,
    ) {
        let Some(idle) = self.idle_of(key, group, id) else {
            return;
        };
        if idle >= min_idle {
            self.claim_came_due(server, key, group, id);
            return;
        }
        let (key, group) = (key.clone(), group.clone());
        server.schedule(min_idle.saturating_sub(idle), move |server| {
            {
                let mut state = server.lock();
                state.claim_came_due(server, &key, &group, id);
            }
            server.changed.notify_waiters();
        });
    }

    /// How long `id` has been pending in `group`, when it is.
    fn idle_of(&self, key: &Bytes, group: &Bytes, id: Id) -> Option<Duration> {
        let now = Server::now();
        let stream = self.keys.stream(key, now).ok().flatten()?;
        let pending = stream.groups.get(group)?.pending.get(&id)?;
        Some(pending.idle(now))
    }

    /// Takes in the idle times a claim command set, which hands nothing to a subscription: each
    /// entry comes due at its new time, and one no longer pending is owed to nobody.
    fn retimed(&mut self, server: &Server, key: &Bytes, group: &Bytes, ids: &[Id]) {
        let claim = self.group_readers(key, group).claim;
        let slot = (key.clone(), group.clone());
        for id in ids.iter().copied() {
            let idle = self.idle_of(key, group, id);
            // A server leaves a blocked read with the wake-up time it saw first; in production
            // `Hold::wake` ends that read with `CLIENT UNBLOCK`, and waking it here stands in for
            // that, so a second reader of the group may see the entry earlier than on a server.
            // An entry that is due at once stays counted: releasing it and counting it again would
            // let a settling harness see nothing owed in between.
            if let (Some(idle), Some(min_idle)) = (idle, claim)
                && idle >= min_idle
            {
                self.claim_came_due(server, key, group, id);
                continue;
            }
            if let Some(due) = self.claim_due.get_mut(&slot) {
                due.remove(&id);
            }
            if self
                .stream_owed
                .get_mut(&slot)
                .is_some_and(|owed| owed.remove(&id))
            {
                server.released(1);
            }
            if let Some(min_idle) = claim {
                self.time_claim(server, key, group, id, min_idle);
            }
        }
    }

    /// Marks a pending entry claimable and counts the delivery a claiming reader owes it. A
    /// timer set before the entry was delivered or retimed again finds it not idle enough, and
    /// does nothing.
    pub(super) fn claim_came_due(&mut self, server: &Server, key: &Bytes, group: &Bytes, id: Id) {
        let readers = self.group_readers(key, group);
        let still = self
            .idle_of(key, group, id)
            .is_some_and(|idle| readers.claim.is_none_or(|min_idle| idle >= min_idle));
        if !still {
            return;
        }
        let slot = (key.clone(), group.clone());
        self.claim_due.entry(slot.clone()).or_default().insert(id);
        if readers.any
            && readers.claim.is_some()
            && self.stream_owed.entry(slot).or_default().insert(id)
        {
            server.owe(1);
        }
    }

    /// `XAUTOCLAIM key group consumer min-idle start [COUNT n] [JUSTID]`.
    pub(in crate::in_process) fn xautoclaim(
        &mut self,
        server: &Server,
        args: &mut Args<'_>,
        now: Instant,
    ) -> Result<Value, Error> {
        let key = args.bytes()?;
        let group_name = args.bytes()?;
        let consumer = args.bytes()?;
        let min_idle = Duration::from_millis(args.int()?.unsigned_abs());
        let start: Id = args.text()?.parse()?;
        let mut count = 100;
        let mut just_id = false;
        while args.left() > 0 {
            if args.word("COUNT") {
                count = usize::try_from(args.int()?).unwrap_or(0);
            } else if args.word("JUSTID") {
                just_id = true;
            } else {
                return Err(syntax());
            }
        }
        let stream = self
            .keys
            .stream_mut(&key, now, false)?
            .ok_or_else(|| no_group(&key, &group_name, "XAUTOCLAIM"))?;
        let group = stream
            .groups
            .get_mut(&group_name)
            .ok_or_else(|| no_group(&key, &group_name, "XAUTOCLAIM"))?;
        group.consumers.insert(consumer.clone());
        let candidates: Vec<Id> = group
            .pending
            .range(start..)
            .filter(|(_, pending)| pending.idle(now) >= min_idle)
            .map(|(id, _)| *id)
            .collect();
        let mut claimed = Vec::new();
        let mut replies = Vec::new();
        let mut deleted = Vec::new();
        let mut next = Id::default();
        for id in candidates {
            if claimed.len() >= count {
                next = id;
                break;
            }
            let Some(fields) = stream.entries.get(&id) else {
                group.pending.remove(&id);
                deleted.push(id.text());
                continue;
            };
            let pending = group.pending.get_mut(&id).expect("listed above");
            // `JUSTID` claims without counting a delivery, as the server does.
            if !just_id {
                pending.count += 1;
            }
            pending.at = now;
            pending.backdated = Duration::ZERO;
            pending.consumer = consumer.clone();
            replies.push(if just_id {
                id.text()
            } else {
                Value::Array(entry_value(id, fields))
            });
            claimed.push(id);
        }
        if just_id {
            self.retimed(server, &key, &group_name, &claimed);
        } else {
            self.handed_out(server, &key, &group_name, &consumer, &claimed, &[], false);
        }
        Ok(Value::Array(vec![
            next.text(),
            Value::Array(replies),
            Value::Array(deleted),
        ]))
    }

    /// `XCLAIM key group consumer min-idle id.. [IDLE ms] [RETRYCOUNT n] [JUSTID]`.
    pub(in crate::in_process) fn xclaim(
        &mut self,
        server: &Server,
        args: &mut Args<'_>,
        now: Instant,
    ) -> Result<Value, Error> {
        let key = args.bytes()?;
        let group_name = args.bytes()?;
        let consumer = args.bytes()?;
        let min_idle = millis_of(args, "min-idle-time")?;
        let mut ids: Vec<Id> = vec![args.text()?.parse()?];
        let (mut idle, mut retry_count, mut just_id) = (Duration::ZERO, None, false);
        while args.left() > 0 {
            if args.word("IDLE") {
                idle = millis_of(args, "IDLE option")?;
            } else if args.word("RETRYCOUNT") {
                retry_count = u64::try_from(args.int()?).ok();
            } else if args.word("JUSTID") {
                just_id = true;
            } else {
                let word = args.text()?;
                if let Ok(id) = word.parse() {
                    ids.push(id);
                    continue;
                }
                return Err(server_error(
                    if ["TIME", "FORCE", "LASTID"]
                        .iter()
                        .any(|option| word.eq_ignore_ascii_case(option))
                    {
                        format!(
                            "ERR XCLAIM {word} is not modelled: the in-process Redis takes IDLE, \
                             RETRYCOUNT and JUSTID; test this handler against a real server"
                        )
                    } else {
                        format!("ERR Unrecognized XCLAIM option '{word}'")
                    },
                ));
            }
        }
        let stream = self
            .keys
            .stream_mut(&key, now, false)?
            .ok_or_else(|| no_group(&key, &group_name, "XCLAIM"))?;
        let group = stream
            .groups
            .get_mut(&group_name)
            .ok_or_else(|| no_group(&key, &group_name, "XCLAIM"))?;
        let mut replies = Vec::new();
        let mut touched = Vec::new();
        for id in ids {
            let Some(pending) = group.pending.get_mut(&id) else {
                continue;
            };
            // An entry deleted from the stream leaves the pending list with the claim.
            let Some(fields) = stream.entries.get(&id) else {
                group.pending.remove(&id);
                touched.push(id);
                continue;
            };
            if pending.idle(now) < min_idle {
                continue;
            }
            pending.consumer = consumer.clone();
            pending.at = now;
            pending.backdated = idle;
            match retry_count {
                Some(count) => pending.count = count,
                None if !just_id => pending.count += 1,
                None => {}
            }
            group.consumers.insert(consumer.clone());
            replies.push(if just_id {
                id.text()
            } else {
                Value::Array(entry_value(id, fields))
            });
            touched.push(id);
        }
        self.retimed(server, &key, &group_name, &touched);
        Ok(Value::Array(replies))
    }
}

/// A duration argument in milliseconds; a negative one counts as zero, as on the server.
fn millis_of(args: &mut Args<'_>, what: &str) -> Result<Duration, Error> {
    let millis = args
        .int()
        .map_err(|_| server_error(format!("ERR Invalid {what} argument for XCLAIM")))?;
    Ok(Duration::from_millis(u64::try_from(millis).unwrap_or(0)))
}

#[cfg(test)]
mod tests {
    //! Every body here runs in process and against the stand: `REDIS_TEST_URL`, and
    //! `REDIS_84_TEST_URL` for the reads that take `CLAIM`.

    use std::env;
    use std::sync::Arc;
    use std::time::Duration;

    use fred::clients::Client;
    use fred::interfaces::{ClientLike, KeysInterface, StreamsInterface};
    use fred::types::config::Config;
    use fred::types::{Builder, ClusterHash, CustomCommand, Value};
    use tokio::time::{Instant, sleep, sleep_until, timeout};

    use crate::hold::renewal::RENEW_SCRIPT;
    use crate::in_process::{Server, connect};

    const GROUP: &str = "g";
    /// An idle time no test waits out: an entry comes due under it only when it is released.
    const HELD_IDLE: Duration = Duration::from_secs(60);
    /// The `BLOCK` of a read the server is left to end by itself.
    const RELEASE_BLOCK: Duration = Duration::from_secs(3);
    /// The idle threshold of a blocked read whose entry is renewed, and when after the delivery it
    /// is: a reader that counts from the delivery takes the entry that much too early.
    const RENEWED_IDLE: Duration = Duration::from_secs(4);
    const RENEWED_AFTER: Duration = Duration::from_secs(2);
    /// How long a blocked read is waited for, past every due time it can have.
    const BLOCKED: Duration = Duration::from_secs(10);

    struct Redis {
        client: Client,
        /// The connection of a blocked read, which holds it until the read answers.
        reader: Client,
        /// The id a server gave `reader`.
        reader_id: String,
        /// The in-process server, which takes a blocked read's wait itself.
        server: Option<Arc<Server>>,
    }

    /// One row of the extended `XPENDING`: id, consumer, idle milliseconds, delivery count.
    type Row = (String, String, u64, u64);

    async fn in_process() -> Redis {
        let config = Config::from_url("redis://localhost:6379").expect("url");
        let (pool, _, server) = connect(&config, 1, false).await.expect("in process");
        Redis {
            client: pool.next().clone(),
            reader: pool.next().clone(),
            reader_id: String::new(),
            server: Some(server),
        }
    }

    async fn live(variable: &str) -> Option<Redis> {
        let Ok(url) = env::var(variable) else {
            assert!(
                env::var_os("RUSTSTREAM_REQUIRE_LIVE").is_none(),
                "{variable} is not set"
            );
            return None;
        };
        let builder = Builder::from_config(Config::from_url(&url).expect("url"));
        let (client, reader) = (
            builder.build().expect("client"),
            builder.build().expect("client"),
        );
        client.init().await.expect("connect");
        reader.init().await.expect("connect");
        let id = send(&reader, &["CLIENT", "ID"]).await.expect("client id");
        Some(Redis {
            client,
            reader,
            reader_id: id.as_string().expect("an id"),
            server: None,
        })
    }

    async fn send(client: &Client, words: &[&str]) -> Result<Value, fred::error::Error> {
        let name = CustomCommand::new(words[0].to_owned(), ClusterHash::FirstKey, false);
        client.custom(name, words[1..].to_vec()).await
    }

    impl Redis {
        async fn run(&self, words: &[&str]) -> Result<Value, fred::error::Error> {
            send(&self.client, words).await
        }

        async fn done(&self, words: &[&str]) -> Value {
            self.run(words)
                .await
                .unwrap_or_else(|err| panic!("{words:?}: {err}"))
        }

        async fn refusal(&self, words: &[&str]) -> String {
            match self.run(words).await {
                Ok(reply) => panic!("{words:?} answered {reply:?}"),
                Err(err) => err.details().to_owned(),
            }
        }

        /// A fresh stream at `key` with the entries `ids`, all read by consumer `a`.
        async fn pending_at_a(&self, key: &str, ids: &[&str]) {
            let _: i64 = self.client.del(key).await.expect("del");
            for id in ids {
                self.done(&["XADD", key, id, "f", "v"]).await;
            }
            let _: () = self
                .client
                .xgroup_create(key, GROUP, "0", false)
                .await
                .expect("group");
            self.done(&["XREADGROUP", "GROUP", GROUP, "a", "STREAMS", key, ">"])
                .await;
        }

        async fn pending(&self, key: &str) -> Vec<Row> {
            self.done(&["XPENDING", key, GROUP, "-", "+", "10"])
                .await
                .convert()
                .expect("rows")
        }

        /// Waits until the read of [`blocked_claim`](Self::blocked_claim) is blocked.
        async fn blocked(&self) {
            if self.server.is_some() {
                // The paused clock moves once every task waits, the read among them.
                sleep(Duration::from_millis(1)).await;
                return;
            }
            let list = ["CLIENT", "LIST", "ID", &self.reader_id];
            timeout(BLOCKED, async {
                loop {
                    let line = self.done(&list).await.as_string().expect("a client");
                    if line.contains(" flags=b") {
                        break;
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the read never blocked");
        }

        /// The ids a claiming read by `b` takes once it has something, as a reader blocked on the
        /// server gets them; none if it has nothing for `block`.
        async fn blocked_claim(
            &self,
            key: &str,
            min_idle: Duration,
            block: Duration,
        ) -> Vec<String> {
            let reader = self
                .server
                .as_ref()
                .map(|server| server.attach_stream(key, GROUP, "b", Some(min_idle), true, None));
            if let (Some(server), Some(reader)) = (&self.server, reader)
                && timeout(block, server.readable(reader)).await.is_err()
            {
                return Vec::new();
            }
            let min_idle = min_idle.as_millis().to_string();
            let block_ms = block.as_millis().to_string();
            let read = [
                "XREADGROUP",
                "GROUP",
                GROUP,
                "b",
                "BLOCK",
                &block_ms,
                "CLAIM",
                &min_idle,
                "STREAMS",
                key,
                ">",
            ];
            // An empty reply is the server's own end of the read; running out of this limit is not.
            let reply = timeout(block + BLOCKED, send(&self.reader, &read))
                .await
                .expect("the server never ended the read")
                .expect("a claiming read");
            if reply.is_null() {
                return Vec::new();
            }
            let mut streams: Vec<(String, Vec<Vec<Value>>)> = match reply {
                Value::Array(streams) => streams
                    .into_iter()
                    .map(|stream| {
                        let mut parts = stream.into_array().into_iter();
                        let name = parts.next().and_then(Value::into_string).expect("key");
                        let entries = parts.next().expect("entries").into_array();
                        (name, entries.into_iter().map(Value::into_array).collect())
                    })
                    .collect(),
                Value::Map(map) => map
                    .inner()
                    .into_iter()
                    .map(|(name, entries)| {
                        let entries = entries.into_array();
                        (
                            name.as_str_lossy().into_owned(),
                            entries.into_iter().map(Value::into_array).collect(),
                        )
                    })
                    .collect(),
                other => panic!("{other:?}"),
            };
            streams
                .remove(0)
                .1
                .into_iter()
                .map(|entry| entry[0].as_string().expect("id"))
                .collect()
        }
    }

    fn ids(reply: Value) -> Vec<String> {
        reply.convert().expect("ids")
    }

    async fn a_justid_autoclaim_leaves_the_delivery_count(redis: Redis) {
        let key = "claims.justid";
        redis.pending_at_a(key, &["1-1"]).await;
        redis
            .done(&["XAUTOCLAIM", key, GROUP, "b", "0", "0", "JUSTID"])
            .await;
        let row = redis.pending(key).await.remove(0);
        assert_eq!((row.1.as_str(), row.3), ("b", 1));
        redis.done(&["XAUTOCLAIM", key, GROUP, "a", "0", "0"]).await;
        let row = redis.pending(key).await.remove(0);
        assert_eq!((row.1.as_str(), row.3), ("a", 2));
    }

    async fn xclaim_takes_what_is_idle_enough(redis: Redis) {
        let key = "claims.xclaim";
        redis.pending_at_a(key, &["1-1"]).await;
        let claim = |rest: &[&'static str]| {
            let mut words = vec!["XCLAIM", key, GROUP];
            words.extend_from_slice(rest);
            words
        };

        let early = redis.done(&claim(&["b", "60000", "1-1", "JUSTID"])).await;
        assert_eq!(ids(early).len(), 0);
        assert_eq!(redis.pending(key).await[0].1, "a");

        let taken = redis.done(&claim(&["b", "0", "1-1", "JUSTID"])).await;
        assert_eq!(ids(taken), ["1-1"]);
        let row = redis.pending(key).await.remove(0);
        assert_eq!((row.1.as_str(), row.3), ("b", 1));

        let entries = redis.done(&claim(&["a", "0", "1-1"])).await.into_array();
        assert_eq!(entries.len(), 1);
        assert_eq!(redis.pending(key).await[0].3, 2);

        redis
            .done(&claim(&["a", "0", "1-1", "IDLE", "30000", "JUSTID"]))
            .await;
        let row = redis.pending(key).await.remove(0);
        assert!((30_000..90_000).contains(&row.2), "idle {}", row.2);
        assert_eq!(row.3, 2);

        redis
            .done(&claim(&["a", "0", "1-1", "RETRYCOUNT", "7", "JUSTID"]))
            .await;
        assert_eq!(redis.pending(key).await[0].3, 7);

        let unknown = redis.done(&claim(&["a", "0", "9-9", "JUSTID"])).await;
        assert_eq!(ids(unknown).len(), 0);
        let refusal = redis.refusal(&claim(&["a", "0", "1-1", "BOGUS"])).await;
        assert!(refusal.contains("Unrecognized XCLAIM option"), "{refusal}");
        let refusal = redis
            .refusal(&["XCLAIM", key, "nobody", "a", "0", "1-1"])
            .await;
        assert!(refusal.starts_with("NOGROUP"), "{refusal}");

        redis.done(&["XDEL", key, "1-1"]).await;
        let deleted = redis.done(&claim(&["a", "0", "1-1", "JUSTID"])).await;
        assert_eq!(ids(deleted).len(), 0);
        assert_eq!(redis.pending(key).await.len(), 0);
    }

    async fn the_renewal_script_holds_only_what_is_still_the_consumers(redis: Redis) {
        let key = "claims.script";
        redis.pending_at_a(key, &["1-1", "1-2"]).await;
        let sha = redis
            .done(&["SCRIPT", "LOAD", RENEW_SCRIPT])
            .await
            .as_string()
            .expect("sha");
        // 1-2 was delivered once, so the count 9 is not its count.
        let renew = [
            "EVALSHA", &sha, "1", key, GROUP, "a", "1-1", "1", "5000", "1-2", "9", "5000",
        ];
        assert_eq!(ids(redis.done(&renew).await), ["1-1"]);
        // A repeat changes nothing.
        assert_eq!(ids(redis.done(&renew).await), ["1-1"]);
        let rows = redis.pending(key).await;
        assert!(rows[0].2 >= 5000 && rows[0].3 == 1, "{rows:?}");
        assert!(rows[1].2 < 5000 && rows[1].3 == 1, "{rows:?}");

        let other = redis
            .done(&["EVAL", RENEW_SCRIPT, "1", key, GROUP, "b", "1-1", "1", "0"])
            .await;
        assert_eq!(ids(other).len(), 0);
        assert_eq!(redis.pending(key).await[0].1, "a");

        let refusal = redis
            .refusal(&["EVALSHA", &"0".repeat(40), "1", key, GROUP, "a"])
            .await;
        assert!(refusal.starts_with("NOSCRIPT"), "{refusal}");
        let refusal = redis
            .refusal(&["EVALSHA", &sha, "1", key, "nobody", "a", "1-1", "1", "0"])
            .await;
        assert!(refusal.contains("NOGROUP"), "{refusal}");
    }

    async fn a_blocked_reader_gets_a_renewed_entry_at_its_new_time(redis: Redis) {
        let key = "claims.renewed";
        redis.pending_at_a(key, &["1-1"]).await;
        let delivered = Instant::now();
        let renew = async {
            redis.blocked().await;
            sleep_until(delivered + RENEWED_AFTER).await;
            let renewed = Instant::now();
            let renew = ["EVAL", RENEW_SCRIPT, "1", key, GROUP, "a", "1-1", "1", "0"];
            assert_eq!(ids(redis.done(&renew).await), ["1-1"]);
            renewed
        };
        let claim = async {
            let claimed = redis.blocked_claim(key, RENEWED_IDLE, BLOCKED).await;
            (claimed, Instant::now())
        };
        let ((claimed, at), renewed) = tokio::join!(claim, renew);
        assert_eq!(claimed, ["1-1"]);
        let waited = at - renewed;
        // The server counts the idle time in whole milliseconds.
        assert!(
            waited + Duration::from_millis(50) >= RENEWED_IDLE,
            "claimed {waited:?} after the renewal"
        );
    }

    /// Releases `1-1` of consumer `a`: idle for [`HELD_IDLE`] at once, so due.
    async fn release(redis: &Redis, key: &str) {
        let due = HELD_IDLE.as_millis().to_string();
        let release = ["EVAL", RENEW_SCRIPT, "1", key, GROUP, "a", "1-1", "1", &due];
        assert_eq!(ids(redis.done(&release).await), ["1-1"]);
    }

    /// The in-process server wakes a blocked read for a released entry, standing in for the
    /// `CLIENT UNBLOCK` the crate sends to a server.
    #[tokio::test(start_paused = true)]
    async fn released_in_process() {
        let redis = in_process().await;
        let key = "claims.released";
        redis.pending_at_a(key, &["1-1"]).await;
        let delivered = Instant::now();
        let released = async {
            redis.blocked().await;
            release(&redis, key).await;
        };
        let (claimed, ()) = tokio::join!(redis.blocked_claim(key, HELD_IDLE, BLOCKED), released);
        assert_eq!(claimed, ["1-1"]);
        let waited = delivered.elapsed();
        assert!(waited < Duration::from_secs(1), "claimed after {waited:?}");
    }

    /// A server does not wake a blocked read for a released entry, which is why the crate ends
    /// that read itself; a read started afterwards takes the entry at once.
    #[tokio::test]
    async fn released_live() {
        let Some(redis) = live("REDIS_84_TEST_URL").await else {
            return;
        };
        let key = "claims.released";
        redis.pending_at_a(key, &["1-1"]).await;
        let released = async {
            redis.blocked().await;
            release(&redis, key).await;
        };
        let (claimed, ()) =
            tokio::join!(redis.blocked_claim(key, HELD_IDLE, RELEASE_BLOCK), released);
        assert_eq!(claimed, Vec::<String>::new(), "the server woke the read");
        assert_eq!(
            redis.blocked_claim(key, HELD_IDLE, RELEASE_BLOCK).await,
            ["1-1"]
        );
    }

    macro_rules! both_modes {
        ($($body:ident on $variable:literal as $local:ident, $stand:ident;)*) => {$(
            #[tokio::test(start_paused = true)]
            async fn $local() {
                $body(in_process().await).await;
            }

            #[tokio::test]
            async fn $stand() {
                let Some(redis) = live($variable).await else {
                    return;
                };
                $body(redis).await;
            }
        )*};
    }

    both_modes! {
        a_justid_autoclaim_leaves_the_delivery_count on "REDIS_TEST_URL"
            as justid_in_process, justid_live;
        xclaim_takes_what_is_idle_enough on "REDIS_TEST_URL"
            as xclaim_in_process, xclaim_live;
        the_renewal_script_holds_only_what_is_still_the_consumers on "REDIS_TEST_URL"
            as script_in_process, script_live;
        a_blocked_reader_gets_a_renewed_entry_at_its_new_time on "REDIS_84_TEST_URL"
            as renewed_in_process, renewed_live;
    }

    #[tokio::test]
    async fn what_is_not_modelled_says_so() {
        let redis = in_process().await;
        let key = "claims.refused";
        redis.pending_at_a(key, &["1-1"]).await;
        for option in ["TIME", "FORCE", "LASTID"] {
            let refusal = redis
                .refusal(&["XCLAIM", key, GROUP, "a", "0", "1-1", option, "1"])
                .await;
            assert!(refusal.contains("is not modelled"), "{option}: {refusal}");
        }
        for script in [
            &["EVAL", "return 1", "0"][..],
            &["SCRIPT", "LOAD", "return 1"],
        ] {
            let refusal = redis.refusal(script).await;
            assert!(refusal.contains("runs no"), "{refusal}");
        }
    }
}
