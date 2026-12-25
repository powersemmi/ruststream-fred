//! A move of a slot between two masters of the stand's cluster, done the way `redis-cli` does it,
//! and a failover of one shard, both always put back. The crate's own live tests include this file as well.

// Each of the two test binaries that include this file uses a part of it.
#![allow(dead_code)]

use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::time::Duration;

use fred::interfaces::ClientLike;
use fred::prelude::{Client, Config};
use fred::types::{ClusterHash, CustomCommand, FromValue, Value};
use futures::FutureExt;
use tokio::time::{Instant, sleep};

pub(crate) struct Node {
    pub(crate) port: u16,
    pub(crate) id: String,
    pub(crate) client: Client,
}

pub(crate) async fn command<R: FromValue>(client: &Client, args: &[&str]) -> R {
    let name = CustomCommand::new(args[0].to_owned(), ClusterHash::Random, false);
    let args: Vec<String> = args[1..].iter().map(|arg| (*arg).to_owned()).collect();
    client
        .custom(name, args.clone())
        .await
        .unwrap_or_else(|err| panic!("{args:?}: {err}"))
}

/// The node on `port`, with the slots it owns as a master.
async fn node(host: &str, port: u16) -> (Node, Vec<(u16, u16)>) {
    let config = Config::from_url(&format!("redis://{host}:{port}")).expect("node url");
    let client = Client::new(config, None, None, None);
    client.init().await.expect("node is up");
    let table: String = command(&client, &["CLUSTER", "NODES"]).await;
    let line = table
        .lines()
        .find(|line| line.contains("myself"))
        .expect("own line");
    let fields: Vec<&str> = line.split_whitespace().collect();
    let slots = fields[8..]
        .iter()
        .filter(|range| fields[2].contains("master") && !range.starts_with('['))
        .map(|range| {
            let (from, to) = range.split_once('-').unwrap_or((range, range));
            (from.parse().expect("slot"), to.parse().expect("slot"))
        })
        .collect();
    let id = fields[0].to_owned();
    (Node { port, id, client }, slots)
}

/// A slot on the way from the master that owns it to another one.
pub(crate) struct Move {
    pub(crate) masters: Vec<Node>,
    pub(crate) slot: u16,
    pub(crate) source: usize,
    pub(crate) target: usize,
}

impl Move {
    /// The slot of the hash tag `tag`, on the cluster that `url` is a node of.
    pub(crate) async fn of(url: &str, tag: &str) -> Self {
        let host = url.rsplit_once(':').expect("host:port").0;
        let slot = fred::util::redis_keyslot(tag.as_bytes());
        let (mut masters, mut owner) = (Vec::new(), None);
        for port in 7000..7006 {
            let (node, slots) = node(host, port).await;
            if slots.is_empty() {
                continue;
            }
            if slots.iter().any(|(a, b)| (*a..=*b).contains(&slot)) {
                owner = Some(masters.len());
            }
            masters.push(node);
        }
        let source = owner.expect("a master owns the slot");
        let target = (source + 1) % masters.len();
        Self {
            masters,
            slot,
            source,
            target,
        }
    }

    /// A hash tag whose slot the master `on` owns.
    pub(crate) async fn tag_on(&self, on: usize, prefix: &str) -> String {
        for i in 0.. {
            let tag = format!("{{{prefix}{i}}}");
            // A node answers `MOVED` to a key of a slot it does not own.
            let name = CustomCommand::new_static("EXISTS", ClusterHash::Random, false);
            let answer: Result<Value, _> = self.masters[on]
                .client
                .custom(name, vec![tag.clone()])
                .await;
            if answer.is_ok() {
                return tag;
            }
        }
        unreachable!("every master owns a slot")
    }

    async fn set_slot(&self, on: usize, state: &str, id: &str) {
        let slot = self.slot.to_string();
        let args = ["CLUSTER", "SETSLOT", &slot, state, id];
        let _: Value = command(&self.masters[on].client, &args).await;
    }

    /// Marks the slot as moving, its keys still on the old owner: that one answers `ASK` for a key
    /// it does not hold.
    pub(crate) async fn mark(&self, from: usize, to: usize) {
        self.set_slot(to, "IMPORTING", &self.masters[from].id).await;
        self.set_slot(from, "MIGRATING", &self.masters[to].id).await;
    }

    /// Marks the slot as moving and takes its keys along: the old owner answers `ASK` from then.
    pub(crate) async fn begin(&self, from: usize, to: usize) {
        self.mark(from, to).await;
        self.migrate(from, to).await;
    }

    async fn migrate(&self, from: usize, to: usize) {
        let slot = self.slot.to_string();
        let source = &self.masters[from].client;
        let port = self.masters[to].port.to_string();
        loop {
            let keys: Vec<String> =
                command(source, &["CLUSTER", "GETKEYSINSLOT", &slot, "100"]).await;
            if keys.is_empty() {
                return;
            }
            let mut args = vec!["MIGRATE", "127.0.0.1", &port, "", "0", "5000", "KEYS"];
            args.extend(keys.iter().map(String::as_str));
            let _: Value = command(source, &args).await;
        }
    }

    /// Hands the slot to `to`: every other node answers `MOVED` from then on.
    pub(crate) async fn finish(&self, from: usize, to: usize) {
        self.migrate(from, to).await;
        // Importing first: only then does the new owner claim the slot with a newer epoch. Without
        // one, a heartbeat of the old owner that arrives in between takes the slot back. A node
        // that owns the slot already refuses the mark and needs none.
        let slot = self.slot.to_string();
        let mark = ["SETSLOT", &slot, "IMPORTING", &self.masters[from].id].map(str::to_owned);
        let name = CustomCommand::new_static("CLUSTER", ClusterHash::Random, false);
        let _: Result<Value, _> = self.masters[to].client.custom(name, mark.to_vec()).await;
        let id = self.masters[to].id.clone();
        let rest = (0..self.masters.len()).filter(|on| *on != from && *on != to);
        for on in [to, from].into_iter().chain(rest) {
            self.set_slot(on, "NODE", &id).await;
        }
    }

    /// Returns the slot to its first owner from wherever a test left it.
    async fn put_back(&self) {
        self.finish(self.source, self.target).await;
        self.begin(self.target, self.source).await;
        self.finish(self.target, self.source).await;
    }
}

/// Runs `body` and puts the slot back, whether it passed or panicked.
pub(crate) async fn moving<F, Fut>(url: &str, tag: &str, body: F)
where
    F: FnOnce(Arc<Move>) -> Fut,
    Fut: Future<Output = ()>,
{
    let slot = Arc::new(Move::of(url, tag).await);
    let ran = AssertUnwindSafe(body(Arc::clone(&slot)))
        .catch_unwind()
        .await;
    slot.put_back().await;
    if let Err(failed) = ran {
        panic::resume_unwind(failed);
    }
}

async fn role(client: &Client) -> String {
    let answer: Vec<Value> = command(client, &["ROLE"]).await;
    answer[0].clone().convert().expect("role name")
}

/// Waits until `replica` has caught up with its master: before that it cannot take its place.
async fn caught_up(replica: &Client) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let info: String = command(replica, &["INFO", "replication"]).await;
        if info.contains("master_link_status:up") {
            return;
        }
        assert!(Instant::now() < deadline, "the replica never caught up");
        sleep(Duration::from_millis(100)).await;
    }
}

/// Waits until `replica` has caught up with its master, then makes it the master.
async fn take_over(replica: &Client) {
    caught_up(replica).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    let _: Value = command(replica, &["CLUSTER", "FAILOVER"]).await;
    while role(replica).await != "master" {
        assert!(Instant::now() < deadline, "the replica never took over");
        sleep(Duration::from_millis(100)).await;
    }
}

/// The replica of `master`, waited for: after a failover it takes a moment to be listed as one.
async fn replica_of(host: &str, master: &Node) -> Node {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let table: String = command(&master.client, &["CLUSTER", "NODES"]).await;
        let port: Option<u16> = table
            .lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>())
            .find(|fields| fields[2].contains("slave") && fields[3] == master.id)
            .and_then(|fields| fields[1].split(['@', ':']).nth(1)?.parse().ok());
        if let Some(port) = port {
            return node(host, port).await.0;
        }
        assert!(Instant::now() < deadline, "the master has no replica");
        sleep(Duration::from_millis(100)).await;
    }
}

/// Runs `body` after the replica of the master that owns `tag` has taken over, giving it that new
/// master, and hands the shard back, whether it passed or panicked.
pub(crate) async fn failed_over<F, Fut>(url: &str, tag: &str, body: F)
where
    F: FnOnce(Client) -> Fut,
    Fut: Future<Output = ()>,
{
    let host = url.rsplit_once(':').expect("host:port").0;
    let shard = Move::of(url, tag).await;
    let master = &shard.masters[shard.source];
    let replica = replica_of(host, master).await;
    take_over(&replica.client).await;
    let ran = AssertUnwindSafe(body(replica.client.clone()))
        .catch_unwind()
        .await;
    take_over(&master.client).await;
    if let Err(failed) = ran {
        panic::resume_unwind(failed);
    }
}

/// Keeps a node busy for the seconds it is given, answering nobody and closing no connection. The
/// clock is the processor's, since `TIME` stands still inside a script.
const HANG: &str = "local till = os.clock() + ARGV[1] while os.clock() < till do end";

/// Runs `body` while the master that owns `tag` hangs for `seconds` with its connections open, and
/// its replica has been elected in its place, giving it that new master. Hands the shard back once
/// the old one answers again, whether `body` passed or panicked.
pub(crate) async fn hung<F, Fut>(url: &str, tag: &str, seconds: u64, body: F)
where
    F: FnOnce(Client) -> Fut,
    Fut: Future<Output = ()>,
{
    let host = url.rsplit_once(':').expect("host:port").0;
    let shard = Move::of(url, tag).await;
    let master = &shard.masters[shard.source];
    let replica = replica_of(host, master).await;
    caught_up(&replica.client).await;
    let threshold = "busy-reply-threshold";
    let before: Vec<String> = command(&master.client, &["CONFIG", "GET", threshold]).await;
    // With the default a slow script answers `BUSY` after a while, and the node its peers.
    let _: Value = command(&master.client, &["CONFIG", "SET", threshold, "0"]).await;
    let seconds = seconds.to_string();
    let hang = ["EVAL", HANG, "0", &seconds];
    let ran = async {
        let deadline = Instant::now() + Duration::from_secs(20);
        while role(&replica.client).await != "master" {
            assert!(Instant::now() < deadline, "the replica was never elected");
            sleep(Duration::from_millis(100)).await;
        }
        body(replica.client.clone()).await;
    };
    let (_, ran) = tokio::join!(
        command::<Value>(&master.client, &hang),
        AssertUnwindSafe(ran).catch_unwind(),
    );
    let _: Value = command(&master.client, &["CONFIG", "SET", threshold, &before[1]]).await;
    take_over(&master.client).await;
    if let Err(failed) = ran {
        panic::resume_unwind(failed);
    }
}

/// Sends `CLUSTER <args> <slot> <tail>` for every slot in one pipeline and gives the answers.
async fn each_slot(client: &Client, verb: &str, slots: &[u16], tail: &[&str]) -> Vec<Value> {
    let pipeline = client.pipeline();
    for slot in slots {
        let mut args = vec![verb.to_owned(), slot.to_string()];
        args.extend(tail.iter().map(|arg| (*arg).to_owned()));
        let name = CustomCommand::new_static("CLUSTER", ClusterHash::Random, false);
        let () = pipeline.custom(name, args).await.expect("queued");
    }
    pipeline.all().await.expect("cluster commands")
}

async fn hand_over(masters: &[Node], from: usize, to: usize, slots: &[u16]) {
    let id = masters[to].id.clone();
    // Importing first: only then does the new owner claim the slot with a newer epoch, which the
    // rest of the cluster cannot argue with.
    let source = ["IMPORTING", &masters[from].id];
    each_slot(&masters[to].client, "SETSLOT", slots, &source).await;
    let rest = (0..masters.len()).filter(|on| *on != from && *on != to);
    for on in [to, from].into_iter().chain(rest) {
        each_slot(&masters[on].client, "SETSLOT", slots, &["NODE", &id]).await;
    }
}

/// Runs `body` with the master `from` reduced to one slot and the slots that hold keys, the rest
/// handed to `to`, and hands them back, whether it passed or panicked.
pub(crate) async fn drained<F, Fut>(url: &str, masters: &[Node], from: usize, to: usize, body: F)
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = ()>,
{
    let host = url.rsplit_once(':').expect("host:port").0;
    let (_, ranges) = node(host, masters[from].port).await;
    let owned: Vec<u16> = ranges.iter().flat_map(|(a, b)| *a..=*b).collect();
    let keys = each_slot(&masters[from].client, "COUNTKEYSINSLOT", &owned, &[]).await;
    let mut empty: Vec<u16> = owned
        .iter()
        .zip(keys)
        .filter(|(_, keys)| keys.as_u64() == Some(0))
        .map(|(slot, _)| *slot)
        .collect();
    // The master stays one: a node with no slot left is another story.
    empty.truncate(owned.len() - 1);
    hand_over(masters, from, to, &empty).await;
    let ran = AssertUnwindSafe(body()).catch_unwind().await;
    hand_over(masters, to, from, &empty).await;
    if let Err(failed) = ran {
        panic::resume_unwind(failed);
    }
}

/// The masters of the cluster that `url` is a node of.
pub(crate) async fn masters(url: &str) -> Vec<Node> {
    Move::of(url, "any").await.masters
}
