//! A move of a slot between two masters of the stand's cluster, done the way `redis-cli` does it
//! and always put back. The crate's own live tests include this file as well.

// Each of the two test binaries that include this file uses a part of it.
#![allow(dead_code)]

use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;

use fred::interfaces::ClientLike;
use fred::prelude::{Client, Config};
use fred::types::{ClusterHash, CustomCommand, FromValue, Value};
use futures::FutureExt;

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
